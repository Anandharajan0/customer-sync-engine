package ingestion_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"github.com/Anandharajan0/customer-sync-engine/internal/api"
	"github.com/Anandharajan0/customer-sync-engine/internal/db"
	"github.com/Anandharajan0/customer-sync-engine/internal/ingestion"
	"github.com/Anandharajan0/customer-sync-engine/internal/observability"
	"github.com/Anandharajan0/customer-sync-engine/internal/tenant"
	"github.com/Anandharajan0/customer-sync-engine/internal/testutil"
)

func TestConcurrentIngestionContiguousSequences(t *testing.T) {
	tdb := testutil.SetupTestDB(t)
	ctx := context.Background()

	tnt, err := tenant.CreateTenant(ctx, tdb.AppPool, "acme-concurrent", "Acme Concurrent")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	riverClient, err := river.NewClient(riverpgxv5.New(tdb.AppPool), &river.Config{})
	if err != nil {
		t.Fatalf("new river client: %v", err)
	}
	svc := ingestion.NewService(tdb.AppPool, riverClient, 64, ingestion.FaultHooks{})

	const n = 35
	startBarrier := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, n)
	seqs := make(chan int64, n)

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startBarrier
			rec, err := svc.Ingest(ctx, ingestion.IngestRequest{
				TenantID:       tnt.TenantID,
				Source:         "stripe",
				IdempotencyKey: fmt.Sprintf("evt_hot_%d", idx),
				EventType:      "invoice.paid",
				AggregateType:  "customer",
				AggregateID:    "cust_hot",
				OccurredAt:     time.Date(2026, 12, 7, 12, 0, idx, 0, time.UTC),
				SchemaVersion:  1,
				Payload:        json.RawMessage(fmt.Sprintf(`{"idx":%d,"amount":100}`, idx)),
			})
			if err != nil {
				errs <- err
				return
			}
			seqs <- rec.AggSeq
		}(i)
	}

	close(startBarrier)
	wg.Wait()
	close(errs)
	close(seqs)

	for err := range errs {
		t.Fatalf("concurrent ingest error: %v", err)
	}

	seen := make(map[int64]bool, n)
	for s := range seqs {
		if seen[s] {
			t.Fatalf("duplicate agg_seq %d issued", s)
		}
		seen[s] = true
	}
	for i := int64(1); i <= n; i++ {
		if !seen[i] {
			t.Fatalf("missing contiguous agg_seq %d", i)
		}
	}

	// Verify exact counts in events, aggregate_heads, and river_job.
	var evCount, jobCount int
	var headSeq int64
	if err := db.WithTenantTx(ctx, tdb.AppPool, tnt.TenantID, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM events WHERE aggregate_id = 'cust_hot'`).Scan(&evCount); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT last_seq FROM aggregate_heads WHERE aggregate_id = 'cust_hot'`).Scan(&headSeq); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT COUNT(*) FROM river_job WHERE kind = 'syncit.process_aggregate_event'`).Scan(&jobCount)
	}); err != nil {
		t.Fatalf("verify counts: %v", err)
	}
	if evCount != n || headSeq != n || jobCount != n {
		t.Fatalf("expected all %d, got events=%d head=%d jobs=%d", n, evCount, headSeq, jobCount)
	}
}

func TestDuplicateStormAndConflictingIdentity(t *testing.T) {
	tdb := testutil.SetupTestDB(t)
	ctx := context.Background()

	tnt, err := tenant.CreateTenant(ctx, tdb.AppPool, "acme-storm", "Acme Storm")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	riverClient, err := river.NewClient(riverpgxv5.New(tdb.AppPool), &river.Config{})
	if err != nil {
		t.Fatalf("new river client: %v", err)
	}
	svc := ingestion.NewService(tdb.AppPool, riverClient, 64, ingestion.FaultHooks{})

	const stormSize = 25
	barrier := make(chan struct{})
	var wg sync.WaitGroup
	var acceptedCount, dupCount atomic.Int32
	receipts := make(chan ingestion.Receipt, stormSize)
	errs := make(chan error, stormSize)
	ts := time.Date(2026, 12, 7, 13, 0, 0, 0, time.UTC)

	for i := 0; i < stormSize; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-barrier
			// Alternate JSON key ordering to verify canonical hash stability under storms.
			payload := `{"amount":250,"currency":"usd"}`
			if idx%2 == 1 {
				payload = `{ "currency": "usd", "amount": 250 }`
			}
			rec, err := svc.Ingest(ctx, ingestion.IngestRequest{
				TenantID:       tnt.TenantID,
				Source:         "stripe",
				IdempotencyKey: "storm_key_1",
				EventType:      "invoice.paid",
				AggregateType:  "customer",
				AggregateID:    "cust_storm",
				OccurredAt:     ts,
				SchemaVersion:  1,
				Payload:        json.RawMessage(payload),
			})
			if err != nil {
				errs <- err
				return
			}
			if rec.Status == ingestion.StatusAccepted {
				acceptedCount.Add(1)
			} else if rec.Status == ingestion.StatusDuplicateAccepted {
				dupCount.Add(1)
			}
			receipts <- rec
		}(i)
	}
	close(barrier)
	wg.Wait()
	close(errs)
	close(receipts)

	for err := range errs {
		t.Fatalf("storm ingest failed: %v", err)
	}
	if acceptedCount.Load() != 1 || dupCount.Load() != stormSize-1 {
		t.Fatalf("expected 1 accepted and %d duplicates, got accepted=%d dup=%d", stormSize-1, acceptedCount.Load(), dupCount.Load())
	}

	var firstEventID uuid.UUID
	for rec := range receipts {
		if firstEventID == uuid.Nil {
			firstEventID = rec.EventID
		} else if rec.EventID != firstEventID || rec.AggSeq != 1 {
			t.Fatalf("inconsistent duplicate receipt: got (%s, %d), want (%s, 1)", rec.EventID, rec.AggSeq, firstEventID)
		}
	}

	// Conflicting reuse on a DIFFERENT aggregate must fail 409 AND must NOT advance cust_other's sequence!
	_, err = svc.Ingest(ctx, ingestion.IngestRequest{
		TenantID:       tnt.TenantID,
		Source:         "stripe",
		IdempotencyKey: "storm_key_1",
		EventType:      "invoice.paid",
		AggregateType:  "customer",
		AggregateID:    "cust_other",
		OccurredAt:     ts,
		SchemaVersion:  1,
		Payload:        json.RawMessage(`{"amount":999,"currency":"usd"}`),
	})
	if !errors.Is(err, ingestion.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
	}

	var otherHeads, totalEvents, totalJobs int
	_ = db.WithTenantTx(ctx, tdb.AppPool, tnt.TenantID, func(tx pgx.Tx) error {
		_ = tx.QueryRow(ctx, `SELECT COUNT(*) FROM aggregate_heads WHERE aggregate_id = 'cust_other'`).Scan(&otherHeads)
		_ = tx.QueryRow(ctx, `SELECT COUNT(*) FROM events`).Scan(&totalEvents)
		return tx.QueryRow(ctx, `SELECT COUNT(*) FROM river_job`).Scan(&totalJobs)
	})
	if otherHeads != 0 || totalEvents != 1 || totalJobs != 1 {
		t.Fatalf("storm/conflict corrupted state: otherHeads=%d events=%d jobs=%d", otherHeads, totalEvents, totalJobs)
	}
}

func TestAtomicRollbackAndAmbiguousCommitRecovery(t *testing.T) {
	tdb := testutil.SetupTestDB(t)
	ctx := context.Background()

	tnt, err := tenant.CreateTenant(ctx, tdb.AppPool, "acme-faults", "Acme Faults")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	riverClient, err := river.NewClient(riverpgxv5.New(tdb.AppPool), &river.Config{})
	if err != nil {
		t.Fatalf("new river client: %v", err)
	}

	// 1. Mid-tx abort before commit: zero persisted rows.
	abortErr := errors.New("simulated crash before commit")
	abortSvc := ingestion.NewService(tdb.AppPool, riverClient, 10, ingestion.FaultHooks{
		BeforeCommit: func(context.Context) error { return abortErr },
	})

	ts := time.Date(2026, 12, 7, 14, 0, 0, 0, time.UTC)
	_, err = abortSvc.Ingest(ctx, ingestion.IngestRequest{
		TenantID:       tnt.TenantID,
		Source:         "hubspot",
		IdempotencyKey: "abort_1",
		EventType:      "deal.updated",
		AggregateType:  "customer",
		AggregateID:    "cust_fault",
		OccurredAt:     ts,
		SchemaVersion:  1,
		Payload:        json.RawMessage(`{"stage":"closed_won"}`),
	})
	if !errors.Is(err, abortErr) {
		t.Fatalf("expected abortErr, got %v", err)
	}

	var evCount, jobCount, headCount int
	_ = db.WithTenantTx(ctx, tdb.AppPool, tnt.TenantID, func(tx pgx.Tx) error {
		_ = tx.QueryRow(ctx, `SELECT COUNT(*) FROM events`).Scan(&evCount)
		_ = tx.QueryRow(ctx, `SELECT COUNT(*) FROM river_job`).Scan(&jobCount)
		return tx.QueryRow(ctx, `SELECT COUNT(*) FROM aggregate_heads`).Scan(&headCount)
	})
	if evCount != 0 || jobCount != 0 || headCount != 0 {
		t.Fatalf("aborted tx leaked state: events=%d jobs=%d heads=%d", evCount, jobCount, headCount)
	}

	// 2. Ambiguous commit: commit succeeds, network drops before receipt returned, client safely retries.
	ambigErr := errors.New("simulated tcp reset after commit")
	var committedReceipt ingestion.Receipt
	ambigSvc := ingestion.NewService(tdb.AppPool, riverClient, 10, ingestion.FaultHooks{
		AfterCommit: func(_ context.Context, r ingestion.Receipt) error {
			committedReceipt = r
			return ambigErr
		},
	})

	req := ingestion.IngestRequest{
		TenantID:       tnt.TenantID,
		Source:         "hubspot",
		IdempotencyKey: "ambig_1",
		EventType:      "deal.updated",
		AggregateType:  "customer",
		AggregateID:    "cust_fault",
		OccurredAt:     ts,
		SchemaVersion:  1,
		Payload:        json.RawMessage(`{"stage":"closed_won"}`),
	}

	_, err = ambigSvc.Ingest(ctx, req)
	if !errors.Is(err, ambigErr) {
		t.Fatalf("expected ambigErr, got %v", err)
	}

	// Retry on healthy service recovers the exact committed receipt.
	healthySvc := ingestion.NewService(tdb.AppPool, riverClient, 10, ingestion.FaultHooks{})
	recovered, err := healthySvc.Ingest(ctx, req)
	if err != nil {
		t.Fatalf("retry after ambiguous commit failed: %v", err)
	}
	if recovered.Status != ingestion.StatusDuplicateAccepted ||
		recovered.EventID != committedReceipt.EventID ||
		recovered.AggSeq != 1 ||
		recovered.LedgerSeq != committedReceipt.LedgerSeq {
		t.Fatalf("unexpected recovered receipt: %+v vs committed %+v", recovered, committedReceipt)
	}
}

func TestHTTPIngestionGatewayAuthConflictAndBackpressure(t *testing.T) {
	tdb := testutil.SetupTestDB(t)
	ctx := context.Background()

	tnt, err := tenant.CreateTenant(ctx, tdb.AppPool, "acme-http", "Acme HTTP")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	issued, err := tenant.IssueAPIKey(ctx, tdb.AppPool, tnt.TenantID, "ci-test")
	if err != nil {
		t.Fatalf("issue api key: %v", err)
	}

	riverClient, err := river.NewClient(riverpgxv5.New(tdb.AppPool), &river.Config{})
	if err != nil {
		t.Fatalf("new river client: %v", err)
	}

	// Gate held open during slowHook to verify 429 backpressure on capacity=1.
	gateEntered := make(chan struct{})
	releaseGate := make(chan struct{})
	var gateActive atomic.Bool

	svc := ingestion.NewService(tdb.AppPool, riverClient, 1, ingestion.FaultHooks{
		BeforeCommit: func(context.Context) error {
			if gateActive.Load() {
				close(gateEntered)
				<-releaseGate
			}
			return nil
		},
	})
	handler := api.NewHandler(api.ServerConfig{
		Pool:     tdb.AppPool,
		Ingestor: svc,
		Logger:   observability.NewLogger("test-api", "error"),
	})
	srv := httptest.NewServer(handler)
	defer srv.Close()

	// 1. Missing auth -> 401
	reqBody := `{"source":"stripe","idempotency_key":"http_1","event_type":"invoice.paid","aggregate_type":"customer","aggregate_id":"cust_http","occurred_at":"2026-12-07T10:00:00Z","schema_version":1,"payload":{"mrr":500}}`
	resp, err := http.Post(srv.URL+"/v1/events", "application/json", bytes.NewBufferString(reqBody))
	if err != nil {
		t.Fatalf("post unauth: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", resp.StatusCode)
	}

	// 2. Valid auth -> 202 Accepted
	postAuthed := func(body string) *http.Response {
		r, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/events", bytes.NewBufferString(body))
		r.Header.Set("Authorization", "Bearer "+issued.RawKey)
		r.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatalf("do request: %v", err)
		}
		return res
	}

	r1 := postAuthed(reqBody)
	_ = r1.Body.Close()
	if r1.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", r1.StatusCode)
	}

	// 3. Duplicate -> 200 OK
	r2 := postAuthed(reqBody)
	_ = r2.Body.Close()
	if r2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 duplicate, got %d", r2.StatusCode)
	}

	// 4. Conflicting payload -> 409 Conflict
	conflictBody := `{"source":"stripe","idempotency_key":"http_1","event_type":"invoice.paid","aggregate_type":"customer","aggregate_id":"cust_http","occurred_at":"2026-12-07T10:00:00Z","schema_version":1,"payload":{"mrr":999}}`
	r3 := postAuthed(conflictBody)
	_ = r3.Body.Close()
	if r3.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 conflict, got %d", r3.StatusCode)
	}

	// 5. Backpressure -> 429 Too Many Requests when inflight=1 slot is occupied.
	gateActive.Store(true)
	doneCh := make(chan int, 1)
	go func() {
		b := `{"source":"stripe","idempotency_key":"http_slow","event_type":"invoice.paid","aggregate_type":"customer","aggregate_id":"cust_http","occurred_at":"2026-12-07T10:01:00Z","schema_version":1,"payload":{"mrr":500}}`
		r := postAuthed(b)
		_ = r.Body.Close()
		doneCh <- r.StatusCode
	}()
	<-gateEntered

	shedBody := `{"source":"stripe","idempotency_key":"http_shed","event_type":"invoice.paid","aggregate_type":"customer","aggregate_id":"cust_http","occurred_at":"2026-12-07T10:02:00Z","schema_version":1,"payload":{"mrr":500}}`
	r4 := postAuthed(shedBody)
	_ = r4.Body.Close()
	if r4.StatusCode != http.StatusTooManyRequests {
		close(releaseGate)
		t.Fatalf("expected 429 backpressure, got %d", r4.StatusCode)
	}
	close(releaseGate)
	if code := <-doneCh; code != http.StatusAccepted {
		t.Fatalf("expected blocked inflight request to finish 202, got %d", code)
	}
}
