package workflow_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Anandharajan0/customer-sync-engine/internal/ai"
	"github.com/Anandharajan0/customer-sync-engine/internal/connectors"
	"github.com/Anandharajan0/customer-sync-engine/internal/db"
	"github.com/Anandharajan0/customer-sync-engine/internal/intelligence"
	"github.com/Anandharajan0/customer-sync-engine/internal/projection"
	"github.com/Anandharajan0/customer-sync-engine/internal/tenant"
	"github.com/Anandharajan0/customer-sync-engine/internal/testutil"
	"github.com/Anandharajan0/customer-sync-engine/internal/workflow"
)

type fakeBadProvider struct {
	raw    string
	tokens int
}

func (f fakeBadProvider) Name() string { return "fake-bad" }
func (f fakeBadProvider) Complete(context.Context, string) (string, int, int64, error) {
	return f.raw, f.tokens, 10, nil
}

func TestExhaustedRetryRecoveryAndReplayGuard(t *testing.T) {
	tdb := testutil.SetupTestDB(t)
	ctx := context.Background()

	tnt, err := tenant.CreateTenant(ctx, tdb.AppPool, "acme-wf", "Acme WF")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}

	var failEndpoint atomic.Bool
	failEndpoint.Store(true)
	var lastIdemHeader string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastIdemHeader = r.Header.Get("Idempotency-Key")
		if failEndpoint.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"slack_ts":"170000.1"}`))
	}))
	defer srv.Close()

	eng := workflow.NewEngine(tdb.AppPool, connectors.NewDispatcher(0, connectors.NewCircuitBreaker(10, 0)), nil, ai.Policy{
		MaxTokens:     500,
		MaxCostMicros: 1000,
	})
	_, err = eng.CreateRule(ctx, workflow.Rule{
		TenantID:      tnt.TenantID,
		Name:          "Critical Slack Alert",
		ConditionType: "score_below",
		Threshold:     50,
		ActionKind:    "slack_alert",
		Enabled:       true,
	})
	if err != nil {
		t.Fatalf("create rule: %v", err)
	}

	evID := uuid.New()
	state := projection.CustomerState{AggregateID: "cust_wf", UnresolvedPaymentFailure: true}
	health := intelligence.HealthResult{
		Score:            30,
		RiskTier:         intelligence.RiskAtRisk,
		EvidenceEventIDs: []uuid.UUID{evID},
	}

	// 1. Replay mode must NEVER trigger workflows.
	if _, err := eng.EvaluateAndTrigger(ctx, tnt.TenantID, "customer", "cust_wf", 1, state, health, true); !errors.Is(err, workflow.ErrReplaySideEffectBlocked) {
		t.Fatalf("expected ErrReplaySideEffectBlocked, got %v", err)
	}

	// 2. Live evaluation triggers once and deduplicates repeat evaluations for same agg_seq.
	ids1, err := eng.EvaluateAndTrigger(ctx, tnt.TenantID, "customer", "cust_wf", 1, state, health, false)
	if err != nil || len(ids1) != 1 {
		t.Fatalf("expected 1 workflow triggered, got %v err=%v", ids1, err)
	}
	ids2, err := eng.EvaluateAndTrigger(ctx, tnt.TenantID, "customer", "cust_wf", 1, state, health, false)
	if err != nil || len(ids2) != 0 {
		t.Fatalf("expected 0 duplicate triggers, got %v err=%v", ids2, err)
	}
	execID := ids1[0]

	// 3. Three failed attempts exhaust the durable step.
	for i := 0; i < 2; i++ {
		if err := eng.DispatchStep(ctx, tnt.TenantID, execID, srv.URL); err == nil {
			t.Fatalf("expected attempt %d failure", i+1)
		}
	}
	if err := eng.DispatchStep(ctx, tnt.TenantID, execID, srv.URL); !errors.Is(err, workflow.ErrRetriesExhausted) {
		t.Fatalf("expected ErrRetriesExhausted on 3rd failure, got %v", err)
	}

	// 4. Heal endpoint, redrive exhausted execution, and verify completion + incremented epoch header (:2).
	if !strings.HasSuffix(lastIdemHeader, ":1") {
		t.Fatalf("expected initial Idempotency-Key epoch :1, got %q", lastIdemHeader)
	}
	failEndpoint.Store(false)
	if err := eng.ApproveAndRedrive(ctx, tnt.TenantID, execID, "sre-operator"); err != nil {
		t.Fatalf("redrive failed: %v", err)
	}
	if err := eng.DispatchStep(ctx, tnt.TenantID, execID, srv.URL); err != nil {
		t.Fatalf("dispatch after redrive failed: %v", err)
	}
	if !strings.HasSuffix(lastIdemHeader, ":2") {
		t.Fatalf("expected re-driven Idempotency-Key epoch :2, got %q", lastIdemHeader)
	}

	var status string
	_ = db.WithTenantTx(ctx, tdb.AppPool, tnt.TenantID, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT status FROM workflow_executions WHERE execution_id = $1`, execID).Scan(&status)
	})
	if status != "completed" {
		t.Fatalf("expected completed status after redrive, got %q", status)
	}
}

func TestControlledAIApprovalGateAndPolicyGuardrails(t *testing.T) {
	tdb := testutil.SetupTestDB(t)
	ctx := context.Background()

	tnt, err := tenant.CreateTenant(ctx, tdb.AppPool, "acme-ai", "Acme AI")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}

	evID := uuid.New()
	state := projection.CustomerState{AggregateID: "cust_ai"}
	health := intelligence.HealthResult{
		Score:            20,
		RiskTier:         intelligence.RiskCritical,
		EvidenceEventIDs: []uuid.UUID{evID},
	}

	// 1. Ungrounded citation rejected by ExecuteGuardedBrief.
	badCiteProvider := fakeBadProvider{
		tokens: 50,
		raw:    `{"summary":"bad","severity":"critical","recommended_action":"page","evidence_citations":["00000000-0000-0000-0000-000000000001"]}`,
	}
	if _, err := ai.ExecuteGuardedBrief(ctx, badCiteProvider, ai.Policy{MaxTokens: 500}, state, health); !errors.Is(err, ai.ErrSchemaViolation) {
		t.Fatalf("expected ErrSchemaViolation for ungrounded citation, got %v", err)
	}

	// 2. Token budget exceeded rejected.
	if _, err := ai.ExecuteGuardedBrief(ctx, ai.DeterministicBriefProvider{}, ai.Policy{MaxTokens: 10}, state, health); !errors.Is(err, ai.ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded, got %v", err)
	}

	// 3. Approval-gated AI workflow pauses in awaiting_approval until operator approves.
	eng := workflow.NewEngine(tdb.AppPool, connectors.NewDispatcher(0, nil), ai.DeterministicBriefProvider{}, ai.Policy{
		MaxTokens:       500,
		MaxCostMicros:   1000,
		RequireApproval: true,
	})
	_, err = eng.CreateRule(ctx, workflow.Rule{
		TenantID:         tnt.TenantID,
		Name:             "AI Brief",
		ConditionType:    "risk_tier_critical",
		ActionKind:       "ai_escalation_brief",
		RequiresApproval: true,
		Enabled:          true,
	})
	if err != nil {
		t.Fatalf("create ai rule: %v", err)
	}

	ids, err := eng.EvaluateAndTrigger(ctx, tnt.TenantID, "customer", "cust_ai", 1, state, health, false)
	if err != nil || len(ids) != 1 {
		t.Fatalf("expected 1 AI workflow, got %v err=%v", ids, err)
	}

	// Dispatch before approval must fail cleanly.
	if err := eng.DispatchStep(ctx, tnt.TenantID, ids[0], "http://127.0.0.1:1/unused"); err == nil {
		t.Fatal("expected dispatch before human approval to be blocked")
	}
}

func TestConcurrentDispatchBarrierPreventsDoubleFire(t *testing.T) {
	tdb := testutil.SetupTestDB(t)
	ctx := context.Background()

	tnt, err := tenant.CreateTenant(ctx, tdb.AppPool, "acme-concurrent-wf", "Acme Concurrent WF")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}

	const racers = 5
	var calls atomic.Int32
	var succeeded, blocked atomic.Int32
	releaseHTTP := make(chan struct{})
	inFlight := make(chan struct{}, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		select {
		case inFlight <- struct{}{}:
		default:
		}
		select {
		case <-releaseHTTP:
		case <-time.After(5 * time.Second):
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	eng := workflow.NewEngine(tdb.AppPool, connectors.NewDispatcher(0, nil), nil, ai.Policy{MaxTokens: 500})
	if _, err := eng.CreateRule(ctx, workflow.Rule{
		TenantID: tnt.TenantID, Name: "Slack Alert", ConditionType: "score_below",
		Threshold: 60, ActionKind: "slack_alert", Enabled: true,
	}); err != nil {
		t.Fatalf("create rule: %v", err)
	}

	state := projection.CustomerState{AggregateID: "cust_race"}
	health := intelligence.HealthResult{Score: 30, RiskTier: intelligence.RiskAtRisk, EvidenceEventIDs: []uuid.UUID{uuid.New()}}
	ids, err := eng.EvaluateAndTrigger(ctx, tnt.TenantID, "customer", "cust_race", 1, state, health, false)
	if err != nil || len(ids) != 1 {
		t.Fatalf("trigger workflow: %v", err)
	}

	barrier := make(chan struct{})
	var wg sync.WaitGroup

	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-barrier
			err := eng.DispatchStep(ctx, tnt.TenantID, ids[0], srv.URL)
			if err == nil {
				succeeded.Add(1)
			} else if errors.Is(err, workflow.ErrStepAlreadyRunning) {
				blocked.Add(1)
			} else {
				t.Errorf("unexpected concurrent dispatch error: %v", err)
			}
		}()
	}
	close(barrier)
	<-inFlight
	deadline := time.Now().Add(5 * time.Second)
	for blocked.Load() < racers-1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	close(releaseHTTP)
	wg.Wait()

	if calls.Load() != 1 || succeeded.Load() != 1 || blocked.Load() != racers-1 {
		t.Fatalf("expected exactly 1 HTTP dispatch and %d lease blocks, got calls=%d ok=%d blocked=%d",
			racers-1, calls.Load(), succeeded.Load(), blocked.Load())
	}
}
