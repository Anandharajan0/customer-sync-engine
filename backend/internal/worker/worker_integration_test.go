package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"

	"github.com/Anandharajan0/customer-sync-engine/internal/db"
	"github.com/Anandharajan0/customer-sync-engine/internal/ingestion"
	"github.com/Anandharajan0/customer-sync-engine/internal/intelligence"
	"github.com/Anandharajan0/customer-sync-engine/internal/jobs"
	"github.com/Anandharajan0/customer-sync-engine/internal/observability"
	"github.com/Anandharajan0/customer-sync-engine/internal/projection"
	"github.com/Anandharajan0/customer-sync-engine/internal/tenant"
	"github.com/Anandharajan0/customer-sync-engine/internal/testutil"
	"github.com/Anandharajan0/customer-sync-engine/internal/worker"
)

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", msg)
}

func startTestWorker(t *testing.T, tdb *testutil.TestDB, hooks worker.FaultHooks) *river.Client[pgx.Tx] {
	t.Helper()
	workers := river.NewWorkers()
	river.AddWorker(workers, worker.NewProcessAggregateEventWorker(
		tdb.AppPool,
		observability.NewLogger("test-worker", "error"),
		hooks,
	))
	rc, err := river.NewClient(riverpgxv5.New(tdb.AppPool), &river.Config{
		Queues: map[string]river.QueueConfig{
			river.QueueDefault: {MaxWorkers: 8},
		},
		Workers: workers,
	})
	if err != nil {
		t.Fatalf("new worker river client: %v", err)
	}
	if err := rc.Start(context.Background()); err != nil {
		t.Fatalf("start river worker: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rc.Stop(stopCtx)
	})
	return rc
}

func TestWorkerCrashBeforeAndAfterCommitRecovery(t *testing.T) {
	tdb := testutil.SetupTestDB(t)
	ctx := context.Background()

	tnt, err := tenant.CreateTenant(ctx, tdb.AppPool, "acme-crash", "Acme Crash")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}

	var beforeAttempts atomic.Int32
	var afterAttempts atomic.Int32

	// Fail attempt 1 before commit on agg_seq=1, and fail attempt 1 AFTER commit on agg_seq=2.
	rc := startTestWorker(t, tdb, worker.FaultHooks{
		BeforeCommit: func(_ context.Context, args jobs.ProcessAggregateEventArgs) error {
			if args.AggSeq == 1 && beforeAttempts.Add(1) == 1 {
				return errors.New("simulated crash before commit")
			}
			return nil
		},
		AfterCommit: func(_ context.Context, args jobs.ProcessAggregateEventArgs) error {
			if args.AggSeq == 2 && afterAttempts.Add(1) == 1 {
				return errors.New("simulated crash after commit before ack")
			}
			return nil
		},
	})

	svc := ingestion.NewService(tdb.AppPool, rc, 16, ingestion.FaultHooks{})
	t0 := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)

	_, err = svc.Ingest(ctx, ingestion.IngestRequest{
		TenantID: tnt.TenantID, Source: "hubspot", IdempotencyKey: "c1",
		EventType: "account.created", AggregateType: "customer", AggregateID: "cust_crash",
		OccurredAt: t0, SchemaVersion: 1,
		Payload: json.RawMessage(`{"account_name":"CrashCorp","plan_tier":"enterprise","mrr_cents":40000,"seat_count":20}`),
	})
	if err != nil {
		t.Fatalf("ingest c1: %v", err)
	}

	_, err = svc.Ingest(ctx, ingestion.IngestRequest{
		TenantID: tnt.TenantID, Source: "stripe", IdempotencyKey: "c2",
		EventType: "invoice.payment_failed", AggregateType: "customer", AggregateID: "cust_crash",
		OccurredAt: t0.Add(time.Minute), SchemaVersion: 1,
		Payload: json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatalf("ingest c2: %v", err)
	}

	waitUntil(t, 10*time.Second, func() bool {
		var completed int
		_ = tdb.AppPool.QueryRow(ctx, `SELECT COUNT(*) FROM river_job WHERE state = 'completed'`).Scan(&completed)
		return completed == 2
	}, "both jobs to complete after simulated crashes")

	var lastSeq int64
	var stateRaw []byte
	var snapCount int
	err = db.WithTenantTx(ctx, tdb.AppPool, tnt.TenantID, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `
			SELECT last_applied_agg_seq, state FROM customer_projections WHERE aggregate_id = 'cust_crash'
		`).Scan(&lastSeq, &stateRaw); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `
			SELECT COUNT(*) FROM customer_health_snapshots WHERE aggregate_id = 'cust_crash'
		`).Scan(&snapCount)
	})
	if err != nil {
		t.Fatalf("query final projection: %v", err)
	}
	var st projection.CustomerState
	_ = json.Unmarshal(stateRaw, &st)

	if lastSeq != 2 || snapCount != 2 || st.TotalEvents != 2 || !st.UnresolvedPaymentFailure {
		t.Fatalf("unexpected state after crash recovery: lastSeq=%d snapCount=%d state=%+v", lastSeq, snapCount, st)
	}
}

func TestPoisonPillIsolationAndOutOfOrderWorkerSnooze(t *testing.T) {
	tdb := testutil.SetupTestDB(t)
	ctx := context.Background()

	tnt, err := tenant.CreateTenant(ctx, tdb.AppPool, "acme-poison", "Acme Poison")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}

	// Force agg_seq=2 job to arrive BEFORE agg_seq=1 exists so OnSnooze is genuinely exercised.
	var snoozeCount atomic.Int32
	rc := startTestWorker(t, tdb, worker.FaultHooks{
		OnSnooze: func(_ context.Context, args jobs.ProcessAggregateEventArgs) {
			if args.AggregateID == "cust_ooo" && args.AggSeq == 2 {
				snoozeCount.Add(1)
			}
		},
	})

	svc := ingestion.NewService(tdb.AppPool, rc, 16, ingestion.FaultHooks{})
	t0 := time.Date(2026, 12, 7, 11, 0, 0, 0, time.UTC)

	// Enqueue out-of-order job for agg_seq=2 before any event is ingested on cust_ooo.
	if _, err := rc.Insert(ctx, jobs.ProcessAggregateEventArgs{
		TenantID: tnt.TenantID, EventID: uuid.New(),
		AggregateType: "customer", AggregateID: "cust_ooo", AggSeq: 2, LedgerSeq: 99,
	}, nil); err != nil {
		t.Fatalf("insert out-of-order job: %v", err)
	}
	waitUntil(t, 5*time.Second, func() bool {
		return snoozeCount.Load() >= 1
	}, "worker to snooze when agg_seq=2 arrives before agg_seq=1")

	// Insert poison event on cust_poison AND out-of-order occurred_at events on cust_ooo.
	_, err = svc.Ingest(ctx, ingestion.IngestRequest{
		TenantID: tnt.TenantID, Source: "webhook", IdempotencyKey: "poison_1",
		EventType: "invoice.paid", AggregateType: "customer", AggregateID: "cust_poison",
		OccurredAt: t0, SchemaVersion: 1,
		Payload: json.RawMessage(`{"__poison":true}`),
	})
	if err != nil {
		t.Fatalf("ingest poison: %v", err)
	}

	_, err = svc.Ingest(ctx, ingestion.IngestRequest{
		TenantID: tnt.TenantID, Source: "stripe", IdempotencyKey: "ooo_1",
		EventType: "invoice.paid", AggregateType: "customer", AggregateID: "cust_ooo",
		OccurredAt: t0.Add(5 * time.Minute), SchemaVersion: 1,
		Payload: json.RawMessage(`{"mrr_cents":30000}`),
	})
	if err != nil {
		t.Fatalf("ingest ooo_1: %v", err)
	}
	_, err = svc.Ingest(ctx, ingestion.IngestRequest{
		TenantID: tnt.TenantID, Source: "stripe", IdempotencyKey: "ooo_2",
		EventType: "invoice.payment_failed", AggregateType: "customer", AggregateID: "cust_ooo",
		OccurredAt: t0.Add(1 * time.Minute), SchemaVersion: 1,
		Payload: json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatalf("ingest ooo_2: %v", err)
	}

	waitUntil(t, 10*time.Second, func() bool {
		var discarded, completed int
		_ = tdb.AppPool.QueryRow(ctx, `SELECT COUNT(*) FROM river_job WHERE state = $1`, rivertype.JobStateCancelled).Scan(&discarded)
		_ = tdb.AppPool.QueryRow(ctx, `SELECT COUNT(*) FROM river_job WHERE state = $1`, rivertype.JobStateCompleted).Scan(&completed)
		return discarded == 1 && completed == 3
	}, "poison job cancelled and all cust_ooo jobs (including snoozed job) completed")

	// Verify DLQ anomaly recorded and healthy aggregate reconciled out-of-order correctly (10:05 paid > 10:01 failed).
	var dlqCount int
	var rawState []byte
	_ = db.WithTenantTx(ctx, tdb.AppPool, tnt.TenantID, func(tx pgx.Tx) error {
		_ = tx.QueryRow(ctx, `SELECT COUNT(*) FROM event_dlq_anomalies WHERE aggregate_id = 'cust_poison'`).Scan(&dlqCount)
		return tx.QueryRow(ctx, `SELECT state FROM customer_projections WHERE aggregate_id = 'cust_ooo'`).Scan(&rawState)
	})
	var st projection.CustomerState
	_ = json.Unmarshal(rawState, &st)
	if dlqCount != 1 {
		t.Fatalf("expected 1 DLQ anomaly, got %d", dlqCount)
	}
	if st.UnresolvedPaymentFailure || st.LastPaymentStatus != "paid" || st.OutOfOrderEvents != 1 || st.LastAppliedAggSeq != 2 {
		t.Fatalf("unexpected out-of-order reconciled state: %+v", st)
	}
}

func TestReplayIsolationDiffAndConcurrentPromotionRace(t *testing.T) {
	tdb := testutil.SetupTestDB(t)
	ctx := context.Background()

	tnt, err := tenant.CreateTenant(ctx, tdb.AppPool, "acme-replay", "Acme Replay")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}

	rc := startTestWorker(t, tdb, worker.FaultHooks{})
	svc := ingestion.NewService(tdb.AppPool, rc, 16, ingestion.FaultHooks{})
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

	inputs := []ingestion.IngestRequest{
		{
			TenantID: tnt.TenantID, Source: "hubspot", IdempotencyKey: "r1",
			EventType: "account.created", AggregateType: "customer", AggregateID: "cust_rep",
			OccurredAt: t0, SchemaVersion: 1,
			Payload: json.RawMessage(`{"account_name":"ReplayCo","plan_tier":"growth","mrr_cents":25000,"seat_count":20}`),
		},
		{
			TenantID: tnt.TenantID, Source: "analytics", IdempotencyKey: "r2",
			EventType: "usage.reported", AggregateType: "customer", AggregateID: "cust_rep",
			OccurredAt: t0.Add(time.Minute), SchemaVersion: 1,
			Payload: json.RawMessage(`{"active_users_30d":8}`), // 40% utilization: v1=100, v2 penalizes <50% -> 95!
		},
		{
			TenantID: tnt.TenantID, Source: "stripe", IdempotencyKey: "r3",
			EventType: "invoice.payment_failed", AggregateType: "customer", AggregateID: "cust_rep",
			OccurredAt: t0.Add(2 * time.Minute), SchemaVersion: 1,
			Payload: json.RawMessage(`{}`),
		},
	}
	for _, in := range inputs {
		if _, err := svc.Ingest(ctx, in); err != nil {
			t.Fatalf("ingest %s: %v", in.IdempotencyKey, err)
		}
	}

	waitUntil(t, 10*time.Second, func() bool {
		var completed int
		_ = tdb.AppPool.QueryRow(ctx, `SELECT COUNT(*) FROM river_job WHERE state = 'completed'`).Scan(&completed)
		return completed == 3
	}, "live v1 jobs completed")

	replaySvc := projection.NewReplayService(tdb.AppPool, func(state projection.CustomerState, scorerVer, reducerVer string) (int, string, []byte, []uuid.UUID, error) {
		res, err := intelligence.Score(state, scorerVer, reducerVer)
		if err != nil {
			return 0, "", nil, nil, err
		}
		b, _ := json.Marshal(res.Explanation)
		return res.Score, string(res.RiskTier), b, res.EvidenceEventIDs, nil
	})

	// 1. Failed generation cannot be promoted.
	badGen, err := replaySvc.CreateGeneration(ctx, tnt.TenantID, "v2", "bad_scorer", 0)
	if err != nil {
		t.Fatalf("create bad generation: %v", err)
	}
	if err := replaySvc.ExecuteReplay(ctx, tnt.TenantID, badGen.GenerationID, nil); err == nil {
		t.Fatal("expected unsupported scorer_version replay to fail")
	}
	if err := replaySvc.PromoteGeneration(ctx, tnt.TenantID, badGen.GenerationID); !errors.Is(err, projection.ErrInvalidGenerationState) {
		t.Fatalf("expected ErrInvalidGenerationState promoting failed gen, got %v", err)
	}

	// 2. Valid v2 replay must run strictly in replayMode=true (zero external side effects).
	gen2, err := replaySvc.CreateGeneration(ctx, tnt.TenantID, "v2", "v2", 0)
	if err != nil {
		t.Fatalf("create gen2: %v", err)
	}
	var replayedCount int
	err = replaySvc.ExecuteReplay(ctx, tnt.TenantID, gen2.GenerationID, func(_ context.Context, _ projection.LedgerEvent, replayMode bool) error {
		if !replayMode {
			return projection.ErrSideEffectForbiddenInReplay
		}
		replayedCount++
		return nil
	})
	if err != nil {
		t.Fatalf("execute gen2 replay: %v", err)
	}
	if replayedCount != 3 {
		t.Fatalf("expected 3 replayed events, got %d", replayedCount)
	}

	// 3. Compare v1 (gen 1) vs v2 (gen 2) for time-travel debugging!
	diff, err := replaySvc.CompareGenerations(ctx, tnt.TenantID, 1, gen2.GenerationID, "customer", "cust_rep")
	if err != nil {
		t.Fatalf("compare generations: %v", err)
	}
	if diff.ScoreA == diff.ScoreB {
		t.Fatalf("expected v1 and v2 scorers to produce distinct scores, both gave %d", diff.ScoreA)
	}

	// 4. Concurrent promotion race: 5 goroutines race to promote gen2 -> exactly 1 succeeds!
	var wg sync.WaitGroup
	var wins, losses atomic.Int32
	barrier := make(chan struct{})
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-barrier
			if err := replaySvc.PromoteGeneration(ctx, tnt.TenantID, gen2.GenerationID); err == nil {
				wins.Add(1)
			} else {
				losses.Add(1)
			}
		}()
	}
	close(barrier)
	wg.Wait()

	if wins.Load() != 1 || losses.Load() != 4 {
		t.Fatalf("expected exactly 1 promotion winner and 4 losers, got wins=%d losses=%d", wins.Load(), losses.Load())
	}
}

func TestReplaySkipsQuarantinedPoisonEvent(t *testing.T) {
	tdb := testutil.SetupTestDB(t)
	ctx := context.Background()

	tnt, err := tenant.CreateTenant(ctx, tdb.AppPool, "acme-poison-replay", "Acme Poison Replay")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	rc := startTestWorker(t, tdb, worker.FaultHooks{})
	svc := ingestion.NewService(tdb.AppPool, rc, 16, ingestion.FaultHooks{})
	t0 := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)

	if _, err := svc.Ingest(ctx, ingestion.IngestRequest{
		TenantID: tnt.TenantID, Source: "salesforce", IdempotencyKey: "ok_1",
		EventType: "account.created", AggregateType: "customer", AggregateID: "cust_ok",
		OccurredAt: t0, SchemaVersion: 1,
		Payload: json.RawMessage(`{"account_name":"HealthyCo","seat_count":20,"active_users_30d":6}`),
	}); err != nil {
		t.Fatalf("ingest ok_1: %v", err)
	}
	if _, err := svc.Ingest(ctx, ingestion.IngestRequest{
		TenantID: tnt.TenantID, Source: "webhook", IdempotencyKey: "poison_1",
		EventType: "invoice.paid", AggregateType: "customer", AggregateID: "cust_bad",
		OccurredAt: t0.Add(time.Minute), SchemaVersion: 1,
		Payload: json.RawMessage(`{"__poison":true}`),
	}); err != nil {
		t.Fatalf("ingest poison_1: %v", err)
	}

	waitUntil(t, 10*time.Second, func() bool {
		var projSeq, dlq int
		_ = db.WithTenantTx(ctx, tdb.AppPool, tnt.TenantID, func(tx pgx.Tx) error {
			_ = tx.QueryRow(ctx, `SELECT COALESCE(MAX(last_applied_agg_seq), 0) FROM customer_projections WHERE aggregate_id = 'cust_ok'`).Scan(&projSeq)
			return tx.QueryRow(ctx, `SELECT COUNT(*) FROM event_dlq_anomalies`).Scan(&dlq)
		})
		return projSeq == 1 && dlq == 1
	}, "live projection and DLQ anomaly settled")

	replaySvc := projection.NewReplayService(tdb.AppPool, func(state projection.CustomerState, scorerVer, reducerVer string) (int, string, []byte, []uuid.UUID, error) {
		res, err := intelligence.Score(state, scorerVer, reducerVer)
		if err != nil {
			return 0, "", nil, nil, err
		}
		b, _ := json.Marshal(res.Explanation)
		return res.Score, string(res.RiskTier), b, res.EvidenceEventIDs, nil
	})

	gen2, err := replaySvc.CreateGeneration(ctx, tnt.TenantID, "v2", "v2", 0)
	if err != nil {
		t.Fatalf("create gen2: %v", err)
	}
	if err := replaySvc.ExecuteReplay(ctx, tnt.TenantID, gen2.GenerationID, nil); err != nil {
		t.Fatalf("expected replay to skip quarantined poison event and finish cleanly, got: %v", err)
	}
	diff, err := replaySvc.CompareGenerations(ctx, tnt.TenantID, 1, gen2.GenerationID, "customer", "cust_ok")
	if err != nil {
		t.Fatalf("compare healthy aggregate across gen1 and gen2: %v", err)
	}
	if diff.ScoreA == diff.ScoreB {
		t.Fatalf("expected v1 vs v2 diff on healthy aggregate (30%% utilization), got both %d", diff.ScoreA)
	}
}
