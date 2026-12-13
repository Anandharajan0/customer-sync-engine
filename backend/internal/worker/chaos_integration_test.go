package worker_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"github.com/Anandharajan0/customer-sync-engine/internal/db"
	"github.com/Anandharajan0/customer-sync-engine/internal/ingestion"
	"github.com/Anandharajan0/customer-sync-engine/internal/observability"
	"github.com/Anandharajan0/customer-sync-engine/internal/tenant"
	"github.com/Anandharajan0/customer-sync-engine/internal/testutil"
	"github.com/Anandharajan0/customer-sync-engine/internal/worker"
)

func TestNetworkChaosMidFlightResetAndLatency(t *testing.T) {
	tdb := testutil.SetupTestDB(t)
	ctx := context.Background()

	tnt, err := tenant.CreateTenant(ctx, tdb.AppPool, "chaos-ingest", "Chaos Ingest")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}

	proxy := testutil.NewChaosProxy(t, testutil.HostPortFromDSN(tdb.AppURL))
	proxiedDSN := testutil.ReplaceHostPort(tdb.AppURL, proxy.Addr())
	proxiedPool, err := db.NewPool(ctx, proxiedDSN, 1, 8)
	if err != nil {
		t.Fatalf("connect proxied pool: %v", err)
	}
	defer proxiedPool.Close()

	proxiedRC, err := river.NewClient(riverpgxv5.New(proxiedPool), &river.Config{})
	if err != nil {
		t.Fatalf("proxied river client: %v", err)
	}
	svc := ingestion.NewService(proxiedPool, proxiedRC, 16, ingestion.FaultHooks{})

	// 1. Sever TCP socket mid-transaction via real RST after PostgreSQL wire bytes start flowing.
	proxy.ArmResetAfterBytes(40)
	req := ingestion.IngestRequest{
		TenantID:       tnt.TenantID,
		Source:         "stripe",
		IdempotencyKey: "chaos_rst_1",
		EventType:      "invoice.paid",
		AggregateType:  "customer",
		AggregateID:    "cust_chaos",
		OccurredAt:     time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC),
		SchemaVersion:  1,
		Payload:        json.RawMessage(`{"mrr_cents":50000}`),
	}
	if _, err := svc.Ingest(ctx, req); err == nil {
		t.Fatalf("expected ingestion failure when TCP socket was reset mid-flight")
	}
	proxy.DisarmReset()

	// Verify Postgres rolled back the severed transaction cleanly with zero leaked state.
	var evCount, headCount, jobCount int
	if err := db.WithTenantTx(ctx, tdb.AppPool, tnt.TenantID, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM events`).Scan(&evCount); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM aggregate_heads`).Scan(&headCount); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT COUNT(*) FROM river_job`).Scan(&jobCount)
	}); err != nil {
		t.Fatalf("verify rollback state: %v", err)
	}
	if evCount != 0 || headCount != 0 || jobCount != 0 {
		t.Fatalf("aborted TCP reset leaked partial rows: events=%d heads=%d jobs=%d", evCount, headCount, jobCount)
	}

	// Retry exact same event after link heals; verify clean acceptance at agg_seq=1.
	rec, err := svc.Ingest(ctx, req)
	if err != nil {
		t.Fatalf("retry ingest after tcp reset: %v", err)
	}
	if rec.Status != ingestion.StatusAccepted || rec.AggSeq != 1 {
		t.Fatalf("unexpected retry receipt: %+v", rec)
	}

	// 2. Inject real wire latency across concurrent writers on the same customer aggregate.
	proxy.SetDelay(10 * time.Millisecond)
	const concurrentEvents = 8
	var wg sync.WaitGroup
	errs := make(chan error, concurrentEvents)
	for i := 0; i < concurrentEvents; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := svc.Ingest(ctx, ingestion.IngestRequest{
				TenantID:       tnt.TenantID,
				Source:         "stripe",
				IdempotencyKey: fmt.Sprintf("chaos_slow_%d", i),
				EventType:      "usage.reported",
				AggregateType:  "customer",
				AggregateID:    "cust_chaos",
				OccurredAt:     req.OccurredAt.Add(time.Duration(i+1) * time.Minute),
				SchemaVersion:  1,
				Payload:        json.RawMessage(`{"active_users_30d":25}`),
			})
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	proxy.SetDelay(0)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent ingestion under wire latency failed: %v", err)
		}
	}

	var totalCount, maxSeq, minSeq, gapViolations int
	if err := db.WithTenantTx(ctx, tdb.AppPool, tnt.TenantID, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `
			SELECT COUNT(*), MIN(agg_seq), MAX(agg_seq)
			FROM events WHERE aggregate_id = 'cust_chaos'
		`).Scan(&totalCount, &minSeq, &maxSeq); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `
			SELECT COUNT(*) FROM (
				SELECT aggregate_id FROM events
				GROUP BY aggregate_id
				HAVING COUNT(*) <> MAX(agg_seq) OR MIN(agg_seq) <> 1
			) bad
		`).Scan(&gapViolations)
	}); err != nil {
		t.Fatalf("verify contiguous seq after wire latency: %v", err)
	}
	if totalCount != 1+concurrentEvents || minSeq != 1 || maxSeq != 1+concurrentEvents || gapViolations != 0 {
		t.Fatalf("sequence invariant broken under wire latency: count=%d min=%d max=%d gaps=%d", totalCount, minSeq, maxSeq, gapViolations)
	}
}

func TestWorkerRecoveryAfterDatabaseTCPBlackout(t *testing.T) {
	tdb := testutil.SetupTestDB(t)
	ctx := context.Background()

	tnt, err := tenant.CreateTenant(ctx, tdb.AppPool, "chaos-worker", "Chaos Worker")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}

	proxy := testutil.NewChaosProxy(t, testutil.HostPortFromDSN(tdb.AppURL))
	proxiedDSN := testutil.ReplaceHostPort(tdb.AppURL, proxy.Addr())
	workerPool, err := db.NewPool(ctx, proxiedDSN, 1, 8)
	if err != nil {
		t.Fatalf("connect worker proxied pool: %v", err)
	}
	defer workerPool.Close()

	workers := river.NewWorkers()
	river.AddWorker(workers, worker.NewProcessAggregateEventWorker(
		workerPool,
		observability.NewLogger("test-chaos-worker", "error"),
		worker.FaultHooks{},
	))
	workerRC, err := river.NewClient(riverpgxv5.New(workerPool), &river.Config{
		Queues: map[string]river.QueueConfig{
			river.QueueDefault: {MaxWorkers: 4},
		},
		Workers: workers,
	})
	if err != nil {
		t.Fatalf("new worker river client: %v", err)
	}
	if err := workerRC.Start(ctx); err != nil {
		t.Fatalf("start worker river client: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = workerRC.Stop(stopCtx)
	}()

	apiRC, err := river.NewClient(riverpgxv5.New(tdb.AppPool), &river.Config{})
	if err != nil {
		t.Fatalf("new api river client: %v", err)
	}

	// API ingests directly to tdb.AppPool while worker reads/writes over ChaosProxy.
	apiSvc := ingestion.NewService(tdb.AppPool, apiRC, 16, ingestion.FaultHooks{})
	t0 := time.Date(2026, 12, 13, 11, 0, 0, 0, time.UTC)

	if _, err := apiSvc.Ingest(ctx, ingestion.IngestRequest{
		TenantID: tnt.TenantID, Source: "salesforce", IdempotencyKey: "cw_1",
		EventType: "account.created", AggregateType: "customer", AggregateID: "cust_blackout",
		OccurredAt: t0, SchemaVersion: 1,
		Payload: json.RawMessage(`{"account_name":"Vanguard","plan_tier":"enterprise","seat_count":20,"active_users_30d":18}`),
	}); err != nil {
		t.Fatalf("ingest cw_1: %v", err)
	}

	waitUntil(t, 5*time.Second, func() bool {
		var seq int64
		_ = db.WithTenantTx(ctx, tdb.AppPool, tnt.TenantID, func(tx pgx.Tx) error {
			return tx.QueryRow(ctx, `SELECT last_applied_agg_seq FROM customer_projections WHERE aggregate_id = 'cust_blackout'`).Scan(&seq)
		})
		return seq == 1
	}, "worker processes agg_seq=1 before blackout")

	// Sever the worker's TCP connection to PostgreSQL while API continues accepting writes.
	proxy.SetBlackout(true)

	for idx, key := range []string{"cw_2", "cw_3"} {
		evType := "invoice.paid"
		payload := json.RawMessage(`{"mrr_cents":80000}`)
		if idx == 1 {
			evType = "invoice.payment_failed"
		}
		if _, err := apiSvc.Ingest(ctx, ingestion.IngestRequest{
			TenantID: tnt.TenantID, Source: "stripe", IdempotencyKey: key,
			EventType: evType, AggregateType: "customer", AggregateID: "cust_blackout",
			OccurredAt: t0.Add(time.Duration(idx+1) * time.Minute), SchemaVersion: 1,
			Payload: payload,
		}); err != nil {
			t.Fatalf("ingest %s during worker blackout: %v", key, err)
		}
	}

	time.Sleep(250 * time.Millisecond)
	proxy.SetBlackout(false)

	waitUntil(t, 10*time.Second, func() bool {
		var seq int64
		_ = db.WithTenantTx(ctx, tdb.AppPool, tnt.TenantID, func(tx pgx.Tx) error {
			return tx.QueryRow(ctx, `SELECT last_applied_agg_seq FROM customer_projections WHERE aggregate_id = 'cust_blackout'`).Scan(&seq)
		})
		return seq == 3
	}, "worker recovers after TCP blackout and drains agg_seq 2..3")

	var snapCount int
	var lastPayment string
	if err := db.WithTenantTx(ctx, tdb.AppPool, tnt.TenantID, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM customer_health_snapshots WHERE aggregate_id = 'cust_blackout'`).Scan(&snapCount); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT state->>'last_payment_status' FROM customer_projections WHERE aggregate_id = 'cust_blackout'`).Scan(&lastPayment)
	}); err != nil {
		t.Fatalf("verify recovered worker projection: %v", err)
	}
	if snapCount != 3 || lastPayment != "failed" {
		t.Fatalf("unexpected state after blackout recovery: snapCount=%d lastPayment=%q", snapCount, lastPayment)
	}
}
