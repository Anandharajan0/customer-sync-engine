package worker_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"github.com/Anandharajan0/customer-sync-engine/internal/ai"
	"github.com/Anandharajan0/customer-sync-engine/internal/api"
	"github.com/Anandharajan0/customer-sync-engine/internal/connectors"
	"github.com/Anandharajan0/customer-sync-engine/internal/db"
	"github.com/Anandharajan0/customer-sync-engine/internal/ingestion"
	"github.com/Anandharajan0/customer-sync-engine/internal/observability"
	"github.com/Anandharajan0/customer-sync-engine/internal/tenant"
	"github.com/Anandharajan0/customer-sync-engine/internal/testutil"
	"github.com/Anandharajan0/customer-sync-engine/internal/worker"
	"github.com/Anandharajan0/customer-sync-engine/internal/workflow"
)

func TestEndToEndSignedWebhookToDurableWorkflowAlert(t *testing.T) {
	tdb := testutil.SetupTestDB(t)
	ctx := context.Background()

	tnt, err := tenant.CreateTenant(ctx, tdb.AppPool, "acme-e2e", "Acme E2E")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	issued, err := tenant.IssueAPIKey(ctx, tdb.AppPool, tnt.TenantID, "webhook-e2e")
	if err != nil {
		t.Fatalf("issue key: %v", err)
	}

	// Outbound alert receiver (Slack/CRM mock).
	var mu sync.Mutex
	var received []map[string]any
	var receivedIdemKey string
	alertSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		receivedIdemKey = r.Header.Get("Idempotency-Key")
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		received = append(received, body)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer alertSrv.Close()

	logger := observability.NewLogger("e2e-test", "error")
	wfEngine := workflow.NewEngine(tdb.AppPool, connectors.NewDispatcher(2*time.Second, nil), ai.DeterministicBriefProvider{}, ai.Policy{
		MaxTokens: 500,
	})
	if _, err := wfEngine.CreateRule(ctx, workflow.Rule{
		TenantID:      tnt.TenantID,
		Name:          "Payment Failure Alert",
		ConditionType: "unresolved_payment_failure",
		ActionKind:    "slack_alert",
		Enabled:       true,
	}); err != nil {
		t.Fatalf("create workflow rule: %v", err)
	}

	projWorker := worker.NewProcessAggregateEventWorker(tdb.AppPool, logger, worker.FaultHooks{})
	workers := river.NewWorkers()
	river.AddWorker(workers, projWorker)
	river.AddWorker(workers, worker.NewDispatchWorkflowStepWorker(wfEngine, logger))

	rc, err := river.NewClient(riverpgxv5.New(tdb.AppPool), &river.Config{
		Queues: map[string]river.QueueConfig{
			river.QueueDefault: {MaxWorkers: 4},
		},
		Workers: workers,
	})
	if err != nil {
		t.Fatalf("new river client: %v", err)
	}
	projWorker.WithWorkflows(wfEngine, rc, alertSrv.URL)

	if err := rc.Start(ctx); err != nil {
		t.Fatalf("start river client: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rc.Stop(stopCtx)
	}()

	const webhookSecret = "whsec_e2e_secret"
	ingestor := ingestion.NewService(tdb.AppPool, rc, 32, ingestion.FaultHooks{})
	apiSrv := httptest.NewServer(api.NewHandler(api.ServerConfig{
		Pool:          tdb.AppPool,
		Ingestor:      ingestor,
		Logger:        logger,
		WebhookSecret: webhookSecret,
	}))
	defer apiSrv.Close()

	webhookBody := []byte(`{"id":"evt_wh_1","type":"invoice.payment_failed","customer_id":"cust_e2e","occurred_at":"2026-12-08T02:00:00Z","data":{"mrr_cents":45000}}`)

	// 1. Bad HMAC signature must be rejected 401.
	badReq, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/v1/webhooks/stripe", bytes.NewReader(webhookBody))
	badReq.Header.Set("Authorization", "Bearer "+issued.RawKey)
	badReq.Header.Set("X-Syncit-Signature", "deadbeef")
	badResp, err := http.DefaultClient.Do(badReq)
	if err != nil {
		t.Fatalf("post bad sig: %v", err)
	}
	_ = badResp.Body.Close()
	if badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on invalid HMAC, got %d", badResp.StatusCode)
	}

	// 2. Valid HMAC-signed Stripe webhook triggers ingestion -> projection worker -> workflow step -> outbound HTTP alert.
	mac := hmac.New(sha256.New, []byte(webhookSecret))
	_, _ = mac.Write(webhookBody)
	sig := hex.EncodeToString(mac.Sum(nil))

	goodReq, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/v1/webhooks/stripe", bytes.NewReader(webhookBody))
	goodReq.Header.Set("Authorization", "Bearer "+issued.RawKey)
	goodReq.Header.Set("X-Syncit-Signature", sig)
	goodReq.Header.Set("Content-Type", "application/json")
	goodResp, err := http.DefaultClient.Do(goodReq)
	if err != nil {
		t.Fatalf("post valid webhook: %v", err)
	}
	_ = goodResp.Body.Close()
	if goodResp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d", goodResp.StatusCode)
	}

	waitUntil(t, 10*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(received) == 1
	}, "outbound workflow alert to be dispatched")

	mu.Lock()
	gotAlert := received[0]
	idem := receivedIdemKey
	mu.Unlock()

	if gotAlert["aggregate_id"] != "cust_e2e" || idem == "" {
		t.Fatalf("unexpected outbound alert payload=%+v idempotency=%q", gotAlert, idem)
	}

	var wfStatus string
	err = db.WithTenantTx(ctx, tdb.AppPool, tnt.TenantID, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT status FROM workflow_executions WHERE aggregate_id = 'cust_e2e'`).Scan(&wfStatus)
	})
	if err != nil || wfStatus != "completed" {
		t.Fatalf("expected completed workflow execution, got status=%q err=%v", wfStatus, err)
	}
}
