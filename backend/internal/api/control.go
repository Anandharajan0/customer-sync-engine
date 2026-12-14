package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Anandharajan0/customer-sync-engine/internal/ai"
	"github.com/Anandharajan0/customer-sync-engine/internal/db"
	"github.com/Anandharajan0/customer-sync-engine/internal/ingestion"
	"github.com/Anandharajan0/customer-sync-engine/internal/intelligence"
	"github.com/Anandharajan0/customer-sync-engine/internal/jobs"
	"github.com/Anandharajan0/customer-sync-engine/internal/projection"
	"github.com/Anandharajan0/customer-sync-engine/internal/tenant"
	"github.com/Anandharajan0/customer-sync-engine/internal/workflow"
)

func (h *handlerEnv) authenticate(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	token := extractBearerToken(r.Header.Get("Authorization"))
	tenantID, err := tenant.Authenticate(r.Context(), h.cfg.Pool, token)
	if err != nil {
		if errors.Is(err, tenant.ErrUnauthorized) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return uuid.Nil, false
		}
		h.cfg.Logger.Error("tenant authentication error", "error", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "authentication failure"})
		return uuid.Nil, false
	}
	return tenantID, true
}

func (h *handlerEnv) handleControlOverview(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := h.authenticate(w, r)
	if !ok {
		return
	}

	type overviewResp struct {
		TenantID           uuid.UUID      `json:"tenant_id"`
		ActiveGenerationID int64          `json:"active_generation_id"`
		TotalEvents        int64          `json:"total_events"`
		TotalCustomers     int64          `json:"total_customers"`
		DLQAnomalies       int64          `json:"dlq_anomalies"`
		QueueCounts        map[string]int `json:"queue_counts"`
	}

	resp := overviewResp{
		TenantID:    tenantID,
		QueueCounts: map[string]int{},
	}

	err := db.WithTenantTx(r.Context(), h.cfg.Pool, tenantID, func(tx pgx.Tx) error {
		if err := tx.QueryRow(r.Context(), `SELECT active_generation_id FROM tenants WHERE tenant_id = $1`, tenantID).Scan(&resp.ActiveGenerationID); err != nil {
			return err
		}
		if err := tx.QueryRow(r.Context(), `SELECT COUNT(*) FROM events`).Scan(&resp.TotalEvents); err != nil {
			return err
		}
		if err := tx.QueryRow(r.Context(), `SELECT COUNT(*) FROM customer_projections WHERE generation_id = $1`, resp.ActiveGenerationID).Scan(&resp.TotalCustomers); err != nil {
			return err
		}
		if err := tx.QueryRow(r.Context(), `SELECT COUNT(*) FROM event_dlq_anomalies`).Scan(&resp.DLQAnomalies); err != nil {
			return err
		}
		rows, err := tx.Query(r.Context(), `SELECT state::text, COUNT(*) FROM river_job GROUP BY state`)
		if err == nil {
			for rows.Next() {
				var st string
				var cnt int
				if scanErr := rows.Scan(&st, &cnt); scanErr == nil {
					resp.QueueCounts[st] = cnt
				}
			}
			rows.Close()
		}
		return nil
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *handlerEnv) handleControlEvents(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	type eventRow struct {
		EventID        uuid.UUID       `json:"event_id"`
		LedgerSeq      int64           `json:"ledger_seq"`
		AggSeq         int64           `json:"agg_seq"`
		Source         string          `json:"source"`
		IdempotencyKey string          `json:"idempotency_key"`
		AggregateType  string          `json:"aggregate_type"`
		AggregateID    string          `json:"aggregate_id"`
		EventType      string          `json:"event_type"`
		OccurredAt     time.Time       `json:"occurred_at"`
		IngestedAt     time.Time       `json:"ingested_at"`
		TraceID        string          `json:"trace_id"`
		Payload        json.RawMessage `json:"payload"`
	}

	var out []eventRow
	err := db.WithTenantTx(r.Context(), h.cfg.Pool, tenantID, func(tx pgx.Tx) error {
		rows, err := tx.Query(r.Context(), `
			SELECT event_id, ledger_seq, agg_seq, source, idempotency_key,
			       aggregate_type, aggregate_id, event_type, occurred_at, ingested_at, trace_id, payload
			FROM events
			ORDER BY ledger_seq DESC
			LIMIT 50
		`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var row eventRow
			if err := rows.Scan(
				&row.EventID, &row.LedgerSeq, &row.AggSeq, &row.Source, &row.IdempotencyKey,
				&row.AggregateType, &row.AggregateID, &row.EventType, &row.OccurredAt, &row.IngestedAt, &row.TraceID, &row.Payload,
			); err != nil {
				return err
			}
			out = append(out, row)
		}
		return rows.Err()
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if out == nil {
		out = []eventRow{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": out})
}

func (h *handlerEnv) handleControlAnomalies(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	type anomalyRow struct {
		AnomalyID     uuid.UUID  `json:"anomaly_id"`
		EventID       *uuid.UUID `json:"event_id,omitempty"`
		RiverJobID    *int64     `json:"river_job_id,omitempty"`
		AggregateType string     `json:"aggregate_type"`
		AggregateID   string     `json:"aggregate_id"`
		AggSeq        *int64     `json:"agg_seq,omitempty"`
		FailureClass  string     `json:"failure_class"`
		ErrorMessage  string     `json:"error_message"`
		CreatedAt     time.Time  `json:"created_at"`
	}

	var out []anomalyRow
	err := db.WithTenantTx(r.Context(), h.cfg.Pool, tenantID, func(tx pgx.Tx) error {
		rows, err := tx.Query(r.Context(), `
			SELECT anomaly_id, event_id, river_job_id, aggregate_type, aggregate_id, agg_seq,
			       failure_class, error_message, created_at
			FROM event_dlq_anomalies
			ORDER BY created_at DESC
			LIMIT 50
		`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var row anomalyRow
			if err := rows.Scan(
				&row.AnomalyID, &row.EventID, &row.RiverJobID, &row.AggregateType, &row.AggregateID, &row.AggSeq,
				&row.FailureClass, &row.ErrorMessage, &row.CreatedAt,
			); err != nil {
				return err
			}
			out = append(out, row)
		}
		return rows.Err()
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if out == nil {
		out = []anomalyRow{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"anomalies": out})
}

func (h *handlerEnv) handleControlGenerations(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	var out []projection.Generation
	err := db.WithTenantTx(r.Context(), h.cfg.Pool, tenantID, func(tx pgx.Tx) error {
		rows, err := tx.Query(r.Context(), `
			SELECT tenant_id, generation_id, status, reducer_version, scorer_version,
			       COALESCE(target_ledger_seq, 0), error_message, created_at, promoted_at
			FROM projection_generations
			ORDER BY generation_id DESC
			LIMIT 25
		`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var g projection.Generation
			if err := rows.Scan(
				&g.TenantID, &g.GenerationID, &g.Status, &g.ReducerVersion, &g.ScorerVersion,
				&g.TargetLedgerSeq, &g.ErrorMessage, &g.CreatedAt, &g.PromotedAt,
			); err != nil {
				return err
			}
			out = append(out, g)
		}
		return rows.Err()
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if out == nil {
		out = []projection.Generation{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"generations": out})
}

func (h *handlerEnv) handleControlRules(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	type ruleRow struct {
		RuleID           uuid.UUID `json:"rule_id"`
		Name             string    `json:"name"`
		ConditionType    string    `json:"condition_type"`
		Threshold        int       `json:"threshold"`
		ActionKind       string    `json:"action_kind"`
		RequiresApproval bool      `json:"requires_approval"`
		Enabled          bool      `json:"enabled"`
		CreatedAt        time.Time `json:"created_at"`
	}
	var out []ruleRow
	err := db.WithTenantTx(r.Context(), h.cfg.Pool, tenantID, func(tx pgx.Tx) error {
		rows, err := tx.Query(r.Context(), `
			SELECT rule_id, name, condition_type, threshold, action_kind, requires_approval, enabled, created_at
			FROM workflow_rules
			ORDER BY created_at DESC
			LIMIT 50
		`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var row ruleRow
			if err := rows.Scan(
				&row.RuleID, &row.Name, &row.ConditionType, &row.Threshold,
				&row.ActionKind, &row.RequiresApproval, &row.Enabled, &row.CreatedAt,
			); err != nil {
				return err
			}
			out = append(out, row)
		}
		return rows.Err()
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if out == nil {
		out = []ruleRow{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"rules": out})
}

func (h *handlerEnv) handleCreateRule(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	var req struct {
		Name             string `json:"name"`
		ConditionType    string `json:"condition_type"`
		Threshold        int    `json:"threshold"`
		ActionKind       string `json:"action_kind"`
		RequiresApproval bool   `json:"requires_approval"`
		Enabled          *bool  `json:"enabled"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "rule name is required"})
		return
	}
	switch req.ConditionType {
	case "score_below", "unresolved_payment_failure", "risk_tier_critical":
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid condition_type"})
		return
	}
	switch req.ActionKind {
	case "slack_alert", "hubspot_task", "ai_escalation_brief":
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid action_kind"})
		return
	}
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}

	eng := workflow.NewEngine(h.cfg.Pool, nil, nil, ai.Policy{})
	rule, err := eng.CreateRule(r.Context(), workflow.Rule{
		TenantID:         tenantID,
		Name:             name,
		ConditionType:    req.ConditionType,
		Threshold:        req.Threshold,
		ActionKind:       req.ActionKind,
		RequiresApproval: req.RequiresApproval,
		Enabled:          enabled,
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"rule_id":           rule.RuleID,
		"name":              rule.Name,
		"condition_type":    rule.ConditionType,
		"threshold":         rule.Threshold,
		"action_kind":       rule.ActionKind,
		"requires_approval": rule.RequiresApproval,
		"enabled":           rule.Enabled,
	})
}

func (h *handlerEnv) handleUpdateRule(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	ruleID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid rule id"})
		return
	}
	var req struct {
		Enabled bool `json:"enabled"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}

	var updated int64
	err = db.WithTenantTx(r.Context(), h.cfg.Pool, tenantID, func(tx pgx.Tx) error {
		tag, err := tx.Exec(r.Context(), `
			UPDATE workflow_rules SET enabled = $2 WHERE rule_id = $1
		`, ruleID, req.Enabled)
		if err != nil {
			return err
		}
		updated = tag.RowsAffected()
		return nil
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if updated == 0 {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "workflow rule not found"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"rule_id": ruleID,
		"enabled": req.Enabled,
	})
}

func (h *handlerEnv) handleControlCustomers(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	type customerRow struct {
		AggregateType string          `json:"aggregate_type"`
		AggregateID   string          `json:"aggregate_id"`
		GenerationID  int64           `json:"generation_id"`
		LastSeq       int64           `json:"last_applied_agg_seq"`
		State         json.RawMessage `json:"state"`
		Score         *int            `json:"score"`
		RiskTier      *string         `json:"risk_tier"`
	}

	var out []customerRow
	err := db.WithTenantTx(r.Context(), h.cfg.Pool, tenantID, func(tx pgx.Tx) error {
		var activeGen int64
		if err := tx.QueryRow(r.Context(), `SELECT active_generation_id FROM tenants WHERE tenant_id = $1`, tenantID).Scan(&activeGen); err != nil {
			return err
		}
		rows, err := tx.Query(r.Context(), `
			SELECT p.aggregate_type, p.aggregate_id, p.generation_id, p.last_applied_agg_seq, p.state,
			       s.score, s.risk_tier
			FROM customer_projections p
			LEFT JOIN customer_health_snapshots s
			  ON s.tenant_id = p.tenant_id AND s.generation_id = p.generation_id
			 AND s.aggregate_type = p.aggregate_type AND s.aggregate_id = p.aggregate_id
			 AND s.agg_seq = p.last_applied_agg_seq
			WHERE p.generation_id = $1
			ORDER BY p.updated_at DESC
			LIMIT 50
		`, activeGen)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var row customerRow
			if err := rows.Scan(&row.AggregateType, &row.AggregateID, &row.GenerationID, &row.LastSeq, &row.State, &row.Score, &row.RiskTier); err != nil {
				return err
			}
			out = append(out, row)
		}
		return rows.Err()
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if out == nil {
		out = []customerRow{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"customers": out})
}

func (h *handlerEnv) handleCustomerTimeline(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	aggID := r.PathValue("id")
	genParam := r.URL.Query().Get("generation_id")
	var parsedGenID *int64
	if genParam != "" {
		parsed, err := strconv.ParseInt(genParam, 10, 64)
		if err != nil || parsed < 1 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid generation_id"})
			return
		}
		parsedGenID = &parsed
	}

	type snapRow struct {
		AggSeq         int64           `json:"agg_seq"`
		OccurredAt     time.Time       `json:"occurred_at"`
		Score          int             `json:"score"`
		RiskTier       string          `json:"risk_tier"`
		ReducerVersion string          `json:"reducer_version"`
		ScorerVersion  string          `json:"scorer_version"`
		Explanation    json.RawMessage `json:"explanation"`
		EvidenceIDs    []uuid.UUID     `json:"evidence_event_ids"`
	}

	var out []snapRow
	err := db.WithTenantTx(r.Context(), h.cfg.Pool, tenantID, func(tx pgx.Tx) error {
		var genID int64
		if parsedGenID != nil {
			genID = *parsedGenID
		} else {
			if err := tx.QueryRow(r.Context(), `SELECT active_generation_id FROM tenants WHERE tenant_id = $1`, tenantID).Scan(&genID); err != nil {
				return err
			}
		}

		rows, err := tx.Query(r.Context(), `
			SELECT agg_seq, occurred_at, score, risk_tier, reducer_version, scorer_version, explanation, evidence_event_ids
			FROM customer_health_snapshots
			WHERE generation_id = $1 AND aggregate_type = 'customer' AND aggregate_id = $2
			ORDER BY agg_seq ASC
		`, genID, aggID)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var row snapRow
			if err := rows.Scan(&row.AggSeq, &row.OccurredAt, &row.Score, &row.RiskTier, &row.ReducerVersion, &row.ScorerVersion, &row.Explanation, &row.EvidenceIDs); err != nil {
				return err
			}
			out = append(out, row)
		}
		return rows.Err()
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if out == nil {
		out = []snapRow{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"aggregate_id": aggID, "snapshots": out})
}

func (h *handlerEnv) handleControlReplay(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	var req struct {
		ReducerVersion  string `json:"reducer_version"`
		ScorerVersion   string `json:"scorer_version"`
		TargetLedgerSeq int64  `json:"target_ledger_seq"`
		AggregateID     string `json:"aggregate_id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}

	replaySvc := projection.NewReplayService(h.cfg.Pool, func(state projection.CustomerState, scorerVer, reducerVer string) (int, string, []byte, []uuid.UUID, error) {
		res, err := intelligence.Score(state, scorerVer, reducerVer)
		if err != nil {
			return 0, "", nil, nil, err
		}
		b, err := json.Marshal(res.Explanation)
		if err != nil {
			return 0, "", nil, nil, fmt.Errorf("marshal explanation: %w", err)
		}
		return res.Score, string(res.RiskTier), b, res.EvidenceEventIDs, nil
	})

	gen, err := replaySvc.CreateGeneration(r.Context(), tenantID, req.ReducerVersion, req.ScorerVersion, req.TargetLedgerSeq)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := replaySvc.ExecuteReplay(r.Context(), tenantID, gen.GenerationID, nil); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error(), "generation_id": gen.GenerationID})
		return
	}

	var diff *projection.GenerationDiff
	if req.AggregateID != "" {
		var activeGen int64
		_ = db.WithTenantTx(r.Context(), h.cfg.Pool, tenantID, func(tx pgx.Tx) error {
			return tx.QueryRow(r.Context(), `SELECT active_generation_id FROM tenants WHERE tenant_id = $1`, tenantID).Scan(&activeGen)
		})
		if d, err := replaySvc.CompareGenerations(r.Context(), tenantID, activeGen, gen.GenerationID, "customer", req.AggregateID); err == nil {
			diff = &d
		}
	}

	writeJSON(w, http.StatusCreated, map[string]any{
		"generation": gen,
		"status":     "ready",
		"diff":       diff,
	})
}

func (h *handlerEnv) handlePromoteGeneration(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	genID, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid generation id"})
		return
	}
	replaySvc := projection.NewReplayService(h.cfg.Pool, nil)
	if err := replaySvc.PromoteGeneration(r.Context(), tenantID, genID); err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, projection.ErrInvalidGenerationState) {
			status = http.StatusConflict
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "active", "active_generation_id": genID})
}

func (h *handlerEnv) handleControlWorkflows(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	type wfRow struct {
		ExecutionID  uuid.UUID       `json:"execution_id"`
		AggregateID  string          `json:"aggregate_id"`
		TriggerSeq   int64           `json:"trigger_agg_seq"`
		TriggerScore int             `json:"trigger_score"`
		Status       string          `json:"status"`
		CreatedAt    time.Time       `json:"created_at"`
		AIOutput     json.RawMessage `json:"ai_output,omitempty"`
	}
	var out []wfRow
	err := db.WithTenantTx(r.Context(), h.cfg.Pool, tenantID, func(tx pgx.Tx) error {
		rows, err := tx.Query(r.Context(), `
			SELECT x.execution_id, x.aggregate_id, x.trigger_agg_seq, x.trigger_score, x.status, x.created_at,
			       COALESCE(a.structured_output, '{}'::jsonb)
			FROM workflow_executions x
			LEFT JOIN ai_agent_runs a ON a.execution_id = x.execution_id
			ORDER BY x.created_at DESC
			LIMIT 50
		`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var row wfRow
			if err := rows.Scan(&row.ExecutionID, &row.AggregateID, &row.TriggerSeq, &row.TriggerScore, &row.Status, &row.CreatedAt, &row.AIOutput); err != nil {
				return err
			}
			out = append(out, row)
		}
		return rows.Err()
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if out == nil {
		out = []wfRow{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"workflows": out})
}

func (h *handlerEnv) handleApproveWorkflow(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	executionID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid workflow execution id"})
		return
	}

	var req struct {
		Approver string `json:"approver"`
	}
	if r.Body != nil {
		_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&req)
	}
	approver := req.Approver
	if approver == "" {
		approver = "control-center"
	}

	var actionKind string
	var exists bool
	err = db.WithTenantTx(r.Context(), h.cfg.Pool, tenantID, func(tx pgx.Tx) error {
		err := tx.QueryRow(r.Context(), `
			SELECT COALESCE(r.action_kind, 'slack_alert')
			FROM workflow_executions x
			LEFT JOIN workflow_rules r ON r.rule_id = x.rule_id
			WHERE x.execution_id = $1
		`, executionID).Scan(&actionKind)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		exists = true
		return nil
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if !exists {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "workflow execution not found"})
		return
	}

	eng := workflow.NewEngine(h.cfg.Pool, nil, nil, ai.Policy{})
	if err := eng.ApproveAndRedrive(r.Context(), tenantID, executionID, approver); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	dispatched := false
	if h.cfg.RiverClient != nil && h.cfg.WorkflowTargetURL != "" {
		traceID := uuid.NewString()
		err := db.WithTenantTx(r.Context(), h.cfg.Pool, tenantID, func(tx pgx.Tx) error {
			_, err := h.cfg.RiverClient.InsertTx(r.Context(), tx, jobs.DispatchWorkflowStepArgs{
				TenantID:    tenantID,
				ExecutionID: executionID,
				ActionKind:  actionKind,
				TargetURL:   h.cfg.WorkflowTargetURL,
				TraceID:     traceID,
			}, nil)
			return err
		})
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		dispatched = true
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"status":       "pending",
		"execution_id": executionID,
		"approved_by":  approver,
		"dispatched":   dispatched,
	})
}

func (h *handlerEnv) handleFailureLabRun(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	var req struct {
		Scenario string `json:"scenario"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}

	runTag := fmt.Sprintf("lab_%d", time.Now().UnixNano())
	aggID := "lab_cust_" + runTag
	ts := time.Now().UTC()

	var accepted, duplicates, conflicts int
	switch req.Scenario {
	case "duplicate_storm":
		var wg sync.WaitGroup
		var mu sync.Mutex
		for i := 0; i < 15; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rec, err := h.cfg.Ingestor.Ingest(r.Context(), ingestion.IngestRequest{
					TenantID: tenantID, Source: "stripe", IdempotencyKey: runTag + "_storm",
					EventType: "invoice.paid", AggregateType: "customer", AggregateID: aggID,
					OccurredAt: ts, SchemaVersion: 1, Payload: json.RawMessage(`{"mrr_cents":45000}`),
				})
				mu.Lock()
				defer mu.Unlock()
				if err == nil {
					if rec.Status == ingestion.StatusAccepted {
						accepted++
					} else {
						duplicates++
					}
				}
			}()
		}
		wg.Wait()
	case "conflicting_id":
		_, _ = h.cfg.Ingestor.Ingest(r.Context(), ingestion.IngestRequest{
			TenantID: tenantID, Source: "stripe", IdempotencyKey: runTag + "_k",
			EventType: "invoice.paid", AggregateType: "customer", AggregateID: aggID,
			OccurredAt: ts, SchemaVersion: 1, Payload: json.RawMessage(`{"mrr_cents":10000}`),
		})
		accepted = 1
		_, err := h.cfg.Ingestor.Ingest(r.Context(), ingestion.IngestRequest{
			TenantID: tenantID, Source: "stripe", IdempotencyKey: runTag + "_k",
			EventType: "invoice.paid", AggregateType: "customer", AggregateID: aggID,
			OccurredAt: ts, SchemaVersion: 1, Payload: json.RawMessage(`{"mrr_cents":99999}`),
		})
		if errors.Is(err, ingestion.ErrIdempotencyConflict) {
			conflicts = 1
		}
	case "out_of_order_batch":
		_, _ = h.cfg.Ingestor.Ingest(r.Context(), ingestion.IngestRequest{
			TenantID: tenantID, Source: "stripe", IdempotencyKey: runTag + "_2",
			EventType: "invoice.paid", AggregateType: "customer", AggregateID: aggID,
			OccurredAt: ts.Add(5 * time.Minute), SchemaVersion: 1, Payload: json.RawMessage(`{"mrr_cents":50000}`),
		})
		_, _ = h.cfg.Ingestor.Ingest(r.Context(), ingestion.IngestRequest{
			TenantID: tenantID, Source: "stripe", IdempotencyKey: runTag + "_1",
			EventType: "invoice.payment_failed", AggregateType: "customer", AggregateID: aggID,
			OccurredAt: ts, SchemaVersion: 1, Payload: json.RawMessage(`{}`),
		})
		accepted = 2
	case "poison_pill":
		_, _ = h.cfg.Ingestor.Ingest(r.Context(), ingestion.IngestRequest{
			TenantID: tenantID, Source: "webhook", IdempotencyKey: runTag + "_poison",
			EventType: "invoice.paid", AggregateType: "customer", AggregateID: aggID,
			OccurredAt: ts, SchemaVersion: 1, Payload: json.RawMessage(`{"__poison":true}`),
		})
		accepted = 1
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unknown scenario"})
		return
	}

	// Run Invariant Auditor on the lab aggregate!
	var gapViolations int
	_ = db.WithTenantTx(r.Context(), h.cfg.Pool, tenantID, func(tx pgx.Tx) error {
		return tx.QueryRow(r.Context(), `
			SELECT COUNT(*) FROM (
				SELECT aggregate_id
				FROM events
				GROUP BY aggregate_id
				HAVING COUNT(*) <> MAX(agg_seq) OR MIN(agg_seq) <> 1
			) bad
		`).Scan(&gapViolations)
	})

	writeJSON(w, http.StatusOK, map[string]any{
		"scenario":               req.Scenario,
		"aggregate_id":           aggID,
		"accepted":               accepted,
		"duplicates_suppressed":  duplicates,
		"conflicts_rejected":     conflicts,
		"sequence_gap_invariant": gapViolations == 0,
	})
}
