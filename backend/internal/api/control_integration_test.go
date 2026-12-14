package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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

func TestControlCenterEndpointsAndFailureLab(t *testing.T) {
	tdb := testutil.SetupTestDB(t)
	ctx := context.Background()

	tnt, err := tenant.CreateTenant(ctx, tdb.AppPool, "acme-control", "Acme Control")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	issued, err := tenant.IssueAPIKey(ctx, tdb.AppPool, tnt.TenantID, "control-ui")
	if err != nil {
		t.Fatalf("issue key: %v", err)
	}

	rc, err := river.NewClient(riverpgxv5.New(tdb.AppPool), &river.Config{})
	if err != nil {
		t.Fatalf("river client: %v", err)
	}

	svc := ingestion.NewService(tdb.AppPool, rc, 32, ingestion.FaultHooks{})
	srv := httptest.NewServer(api.NewHandler(api.ServerConfig{
		Pool:              tdb.AppPool,
		Ingestor:          svc,
		RiverClient:       rc,
		Logger:            observability.NewLogger("test-control-api", "error"),
		PprofEnabled:      true,
		WorkflowTargetURL: "http://example.invalid/webhook",
		CORSOrigins:       []string{"http://localhost:5173"},
	}))
	defer srv.Close()

	doReq := func(method, path, body string) *http.Response {
		req, _ := http.NewRequest(method, srv.URL+path, bytes.NewBufferString(body))
		req.Header.Set("Authorization", "Bearer "+issued.RawKey)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s failed: %v", method, path, err)
		}
		return resp
	}

	// 1. Trigger duplicate_storm via Failure Simulation Laboratory endpoint.
	labResp := doReq(http.MethodPost, "/v1/control/lab/run", `{"scenario":"duplicate_storm"}`)
	defer labResp.Body.Close()
	if labResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from lab/run, got %d", labResp.StatusCode)
	}
	var labResult struct {
		Accepted             int  `json:"accepted"`
		DuplicatesSuppressed int  `json:"duplicates_suppressed"`
		SequenceGapInvariant bool `json:"sequence_gap_invariant"`
	}
	_ = json.NewDecoder(labResp.Body).Decode(&labResult)
	if labResult.Accepted != 1 || labResult.DuplicatesSuppressed != 14 || !labResult.SequenceGapInvariant {
		t.Fatalf("unexpected lab result: %+v", labResult)
	}

	// 2. Verify overview and events reflect the single persisted event.
	ovResp := doReq(http.MethodGet, "/v1/control/overview", "")
	defer ovResp.Body.Close()
	if ovResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from overview, got %d", ovResp.StatusCode)
	}
	var ov struct {
		TotalEvents int64 `json:"total_events"`
	}
	_ = json.NewDecoder(ovResp.Body).Decode(&ov)
	if ov.TotalEvents != 1 {
		t.Fatalf("expected 1 persisted event in overview, got %d", ov.TotalEvents)
	}

	// 3. Invalid generation_id returns 400 Bad Request.
	badTimelineResp := doReq(http.MethodGet, "/v1/control/customers/cust_1/timeline?generation_id=not-a-number", "")
	badTimelineResp.Body.Close()
	if badTimelineResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid generation_id, got %d", badTimelineResp.StatusCode)
	}

	// 4. Customer projection without health snapshot returns null score and risk_tier.
	if err := db.WithTenantTx(ctx, tdb.AppPool, tnt.TenantID, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO customer_projections (tenant_id, generation_id, aggregate_type, aggregate_id, last_applied_agg_seq, state)
			VALUES ($1, 1, 'customer', 'cust_unscored', 1, '{"plan":"starter"}'::jsonb)
		`, tnt.TenantID)
		return err
	}); err != nil {
		t.Fatalf("insert customer projection: %v", err)
	}
	custResp := doReq(http.MethodGet, "/v1/control/customers", "")
	defer custResp.Body.Close()
	if custResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from customers, got %d", custResp.StatusCode)
	}
	var custPayload struct {
		Customers []struct {
			AggregateID string  `json:"aggregate_id"`
			Score       *int    `json:"score"`
			RiskTier    *string `json:"risk_tier"`
		} `json:"customers"`
	}
	if err := json.NewDecoder(custResp.Body).Decode(&custPayload); err != nil {
		t.Fatalf("decode customers: %v", err)
	}
	if len(custPayload.Customers) != 1 || custPayload.Customers[0].AggregateID != "cust_unscored" || custPayload.Customers[0].Score != nil || custPayload.Customers[0].RiskTier != nil {
		t.Fatalf("expected null score and risk_tier for unscored projection, got %+v", custPayload.Customers)
	}

	// 5. /debug/pprof/ requires bearer auth when enabled.
	unauthPprof, err := http.Get(srv.URL + "/debug/pprof/")
	if err != nil {
		t.Fatalf("unauth pprof request: %v", err)
	}
	unauthPprof.Body.Close()
	if unauthPprof.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated /debug/pprof/, got %d", unauthPprof.StatusCode)
	}
	authPprof := doReq(http.MethodGet, "/debug/pprof/", "")
	authPprof.Body.Close()
	if authPprof.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for authenticated /debug/pprof/, got %d", authPprof.StatusCode)
	}

	// 6. CORS allowlist echoes allowed origin and omits disallowed origins.
	preflightReq, _ := http.NewRequest(http.MethodOptions, srv.URL+"/v1/control/overview", nil)
	preflightReq.Header.Set("Origin", "http://localhost:5173")
	preflightResp, err := http.DefaultClient.Do(preflightReq)
	if err != nil {
		t.Fatalf("cors preflight: %v", err)
	}
	preflightResp.Body.Close()
	if preflightResp.StatusCode != http.StatusNoContent || preflightResp.Header.Get("Access-Control-Allow-Origin") != "http://localhost:5173" {
		t.Fatalf("unexpected allowed CORS response: status=%d header=%q", preflightResp.StatusCode, preflightResp.Header.Get("Access-Control-Allow-Origin"))
	}
	disallowedReq, _ := http.NewRequest(http.MethodOptions, srv.URL+"/v1/control/overview", nil)
	disallowedReq.Header.Set("Origin", "https://evil.example")
	disallowedResp, err := http.DefaultClient.Do(disallowedReq)
	if err != nil {
		t.Fatalf("cors disallowed preflight: %v", err)
	}
	disallowedResp.Body.Close()
	if disallowedResp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("expected empty Access-Control-Allow-Origin for disallowed origin, got %q", disallowedResp.Header.Get("Access-Control-Allow-Origin"))
	}

	// 7. POST /v1/control/workflows/{id}/approve unlocks awaiting_approval execution and enqueues River job.
	execID := uuid.New()
	if err := db.WithTenantTx(ctx, tdb.AppPool, tnt.TenantID, func(tx pgx.Tx) error {
		ruleID := uuid.New()
		if _, err := tx.Exec(ctx, `
			INSERT INTO workflow_rules (rule_id, tenant_id, name, condition_type, threshold, action_kind, requires_approval)
			VALUES ($1, $2, 'critical-alert', 'score_below', 40, 'slack_alert', true)
		`, ruleID, tnt.TenantID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO workflow_executions (execution_id, tenant_id, rule_id, aggregate_type, aggregate_id, trigger_agg_seq, trigger_score, status, evidence_event_ids)
			VALUES ($1, $2, $3, 'customer', 'cust_unscored', 1, 25, 'awaiting_approval', '{}'::uuid[])
		`, execID, tnt.TenantID, ruleID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO ai_agent_runs (run_id, tenant_id, execution_id, aggregate_id, model_name, tokens_used, cost_micros, structured_output, approval_status)
			VALUES ($1, $2, $3, 'cust_unscored', 'test-model', 10, 100, '{"summary":"escalate"}'::jsonb, 'pending_approval')
		`, uuid.New(), tnt.TenantID, execID)
		return err
	}); err != nil {
		t.Fatalf("seed workflow execution: %v", err)
	}

	missingApprove := doReq(http.MethodPost, "/v1/control/workflows/"+uuid.NewString()+"/approve", `{}`)
	missingApprove.Body.Close()
	if missingApprove.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown workflow execution, got %d", missingApprove.StatusCode)
	}

	approveResp := doReq(http.MethodPost, "/v1/control/workflows/"+execID.String()+"/approve", `{"approver":"ops-lead"}`)
	defer approveResp.Body.Close()
	if approveResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from workflow approve, got %d", approveResp.StatusCode)
	}
	var approveBody struct {
		Status     string `json:"status"`
		ApprovedBy string `json:"approved_by"`
		Dispatched bool   `json:"dispatched"`
	}
	if err := json.NewDecoder(approveResp.Body).Decode(&approveBody); err != nil {
		t.Fatalf("decode approve body: %v", err)
	}
	if approveBody.Status != "pending" || approveBody.ApprovedBy != "ops-lead" || !approveBody.Dispatched {
		t.Fatalf("unexpected approve response: %+v", approveBody)
	}

	var wfStatus, approvalStatus string
	var riverJobs int
	if err := db.WithTenantTx(ctx, tdb.AppPool, tnt.TenantID, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT status FROM workflow_executions WHERE execution_id = $1`, execID).Scan(&wfStatus); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT approval_status FROM ai_agent_runs WHERE execution_id = $1`, execID).Scan(&approvalStatus); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT COUNT(*) FROM river_job WHERE kind = 'syncit.dispatch_workflow_step'`).Scan(&riverJobs)
	}); err != nil {
		t.Fatalf("verify workflow approval db state: %v", err)
	}
	if wfStatus != "pending" || approvalStatus != "approved" || riverJobs < 1 {
		t.Fatalf("unexpected DB state after approve: wfStatus=%q approvalStatus=%q riverJobs=%d", wfStatus, approvalStatus, riverJobs)
	}

	// 8. POST /v1/dev/mock-webhook is disabled when DevMockWebhook=false, and returns delivered receipt when enabled.
	disabledMockResp, err := http.Post(srv.URL+"/v1/dev/mock-webhook", "application/json", bytes.NewBufferString(`{"hello":"world"}`))
	if err != nil {
		t.Fatalf("post disabled mock webhook: %v", err)
	}
	disabledMockResp.Body.Close()
	if disabledMockResp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 when DevMockWebhook=false, got %d", disabledMockResp.StatusCode)
	}

	devSrv := httptest.NewServer(api.NewHandler(api.ServerConfig{
		Pool:           tdb.AppPool,
		Ingestor:       svc,
		Logger:         observability.NewLogger("test-dev-webhook", "error"),
		DevMockWebhook: true,
	}))
	defer devSrv.Close()

	mockReq, _ := http.NewRequest(http.MethodPost, devSrv.URL+"/v1/dev/mock-webhook", bytes.NewBufferString(`{"execution_id":"`+execID.String()+`"}`))
	mockReq.Header.Set("Content-Type", "application/json")
	mockReq.Header.Set("Idempotency-Key", execID.String()+":slack_alert:2")
	mockResp, err := http.DefaultClient.Do(mockReq)
	if err != nil {
		t.Fatalf("post enabled mock webhook: %v", err)
	}
	defer mockResp.Body.Close()
	if mockResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from dev mock webhook, got %d", mockResp.StatusCode)
	}
	var mockOut struct {
		Status         string `json:"status"`
		IdempotencyKey string `json:"idempotency_key"`
	}
	if err := json.NewDecoder(mockResp.Body).Decode(&mockOut); err != nil {
		t.Fatalf("decode mock webhook body: %v", err)
	}
	if mockOut.Status != "delivered" || mockOut.IdempotencyKey != execID.String()+":slack_alert:2" {
		t.Fatalf("unexpected mock webhook response: %+v", mockOut)
	}
}

func TestControlRulesGenerationsAnomaliesAndMetrics(t *testing.T) {
	tdb := testutil.SetupTestDB(t)
	ctx := context.Background()

	t1, err := tenant.CreateTenant(ctx, tdb.AppPool, "tenant-one", "Tenant One")
	if err != nil {
		t.Fatalf("create tenant 1: %v", err)
	}
	k1, err := tenant.IssueAPIKey(ctx, tdb.AppPool, t1.TenantID, "k1")
	if err != nil {
		t.Fatalf("issue key 1: %v", err)
	}

	t2, err := tenant.CreateTenant(ctx, tdb.AppPool, "tenant-two", "Tenant Two")
	if err != nil {
		t.Fatalf("create tenant 2: %v", err)
	}
	k2, err := tenant.IssueAPIKey(ctx, tdb.AppPool, t2.TenantID, "k2")
	if err != nil {
		t.Fatalf("issue key 2: %v", err)
	}

	rc, err := river.NewClient(riverpgxv5.New(tdb.AppPool), &river.Config{})
	if err != nil {
		t.Fatalf("river client: %v", err)
	}
	svc := ingestion.NewService(tdb.AppPool, rc, 16, ingestion.FaultHooks{})
	metrics := observability.NewMetrics()
	srv := httptest.NewServer(api.NewHandler(api.ServerConfig{
		Pool:     tdb.AppPool,
		Ingestor: svc,
		Logger:   observability.NewLogger("test-ctrl-ext", "error"),
		Metrics:  metrics,
	}))
	defer srv.Close()

	doAuth := func(key, method, path, body string) *http.Response {
		req, _ := http.NewRequest(method, srv.URL+path, bytes.NewBufferString(body))
		req.Header.Set("Authorization", "Bearer "+key)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s failed: %v", method, path, err)
		}
		return resp
	}

	// 1. Create rule validation error -> 400.
	badRuleResp := doAuth(k1.RawKey, http.MethodPost, "/v1/control/rules", `{"name":"x","condition_type":"bad_cond","action_kind":"slack_alert"}`)
	badRuleResp.Body.Close()
	if badRuleResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid rule condition, got %d", badRuleResp.StatusCode)
	}

	// 2. Create valid rule for tenant 1 -> 201, toggle with PATCH, verify tenant 2 isolation (404).
	createRuleResp := doAuth(k1.RawKey, http.MethodPost, "/v1/control/rules", `{"name":"Low Health Alert","condition_type":"score_below","threshold":55,"action_kind":"slack_alert","requires_approval":false}`)
	defer createRuleResp.Body.Close()
	if createRuleResp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 creating rule, got %d", createRuleResp.StatusCode)
	}
	var created struct {
		RuleID  string `json:"rule_id"`
		Enabled bool   `json:"enabled"`
	}
	if err := json.NewDecoder(createRuleResp.Body).Decode(&created); err != nil {
		t.Fatalf("decode created rule: %v", err)
	}
	if created.RuleID == "" || !created.Enabled {
		t.Fatalf("unexpected created rule payload: %+v", created)
	}

	crossTenantPatch := doAuth(k2.RawKey, http.MethodPatch, "/v1/control/rules/"+created.RuleID, `{"enabled":false}`)
	crossTenantPatch.Body.Close()
	if crossTenantPatch.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 when tenant 2 patches tenant 1 rule, got %d", crossTenantPatch.StatusCode)
	}

	patchResp := doAuth(k1.RawKey, http.MethodPatch, "/v1/control/rules/"+created.RuleID, `{"enabled":false}`)
	defer patchResp.Body.Close()
	if patchResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 toggling rule, got %d", patchResp.StatusCode)
	}

	rulesResp := doAuth(k1.RawKey, http.MethodGet, "/v1/control/rules", "")
	defer rulesResp.Body.Close()
	var rulesOut struct {
		Rules []struct {
			RuleID  string `json:"rule_id"`
			Enabled bool   `json:"enabled"`
		} `json:"rules"`
	}
	if err := json.NewDecoder(rulesResp.Body).Decode(&rulesOut); err != nil {
		t.Fatalf("decode rules list: %v", err)
	}
	if len(rulesOut.Rules) != 1 || rulesOut.Rules[0].Enabled {
		t.Fatalf("expected 1 disabled rule for tenant 1, got %+v", rulesOut.Rules)
	}

	// 3. Generations endpoint returns initial active gen_1.
	genResp := doAuth(k1.RawKey, http.MethodGet, "/v1/control/generations", "")
	defer genResp.Body.Close()
	if genResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from generations, got %d", genResp.StatusCode)
	}
	var gensOut struct {
		Generations []struct {
			GenerationID int64  `json:"generation_id"`
			Status       string `json:"status"`
		} `json:"generations"`
	}
	if err := json.NewDecoder(genResp.Body).Decode(&gensOut); err != nil {
		t.Fatalf("decode generations: %v", err)
	}
	if len(gensOut.Generations) != 1 || gensOut.Generations[0].GenerationID != 1 || gensOut.Generations[0].Status != "active" {
		t.Fatalf("unexpected generations response: %+v", gensOut.Generations)
	}

	// 4. Anomalies endpoint returns DLQ rows scoped by tenant RLS.
	if err := db.WithTenantTx(ctx, tdb.AppPool, t1.TenantID, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO event_dlq_anomalies (anomaly_id, tenant_id, aggregate_type, aggregate_id, agg_seq, failure_class, error_message)
			VALUES ($1, $2, 'customer', 'cust_poison', 1, 'permanent', 'explicit poison marker')
		`, uuid.New(), t1.TenantID)
		return err
	}); err != nil {
		t.Fatalf("seed dlq anomaly: %v", err)
	}

	t1AnomResp := doAuth(k1.RawKey, http.MethodGet, "/v1/control/anomalies", "")
	defer t1AnomResp.Body.Close()
	var t1Anom struct {
		Anomalies []struct {
			AggregateID  string `json:"aggregate_id"`
			FailureClass string `json:"failure_class"`
		} `json:"anomalies"`
	}
	_ = json.NewDecoder(t1AnomResp.Body).Decode(&t1Anom)
	if len(t1Anom.Anomalies) != 1 || t1Anom.Anomalies[0].AggregateID != "cust_poison" {
		t.Fatalf("expected 1 anomaly for tenant 1, got %+v", t1Anom.Anomalies)
	}

	t2AnomResp := doAuth(k2.RawKey, http.MethodGet, "/v1/control/anomalies", "")
	defer t2AnomResp.Body.Close()
	var t2Anom struct {
		Anomalies []any `json:"anomalies"`
	}
	_ = json.NewDecoder(t2AnomResp.Body).Decode(&t2Anom)
	if len(t2Anom.Anomalies) != 0 {
		t.Fatalf("expected 0 anomalies for tenant 2 under RLS, got %d", len(t2Anom.Anomalies))
	}

	// 5. /metrics exposes Prometheus text telemetry + pgxpool gauges.
	metricsResp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatalf("get /metrics: %v", err)
	}
	defer metricsResp.Body.Close()
	if metricsResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from /metrics, got %d", metricsResp.StatusCode)
	}
	bodyBytes, _ := io.ReadAll(metricsResp.Body)
	bodyText := string(bodyBytes)
	if !strings.Contains(bodyText, "syncit_http_requests_total") || !strings.Contains(bodyText, "syncit_db_pool_total_conns") {
		t.Fatalf("expected Prometheus metrics in /metrics output, got:\n%s", bodyText)
	}
}
