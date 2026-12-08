package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Anandharajan0/customer-sync-engine/internal/ai"
	"github.com/Anandharajan0/customer-sync-engine/internal/connectors"
	"github.com/Anandharajan0/customer-sync-engine/internal/db"
	"github.com/Anandharajan0/customer-sync-engine/internal/intelligence"
	"github.com/Anandharajan0/customer-sync-engine/internal/projection"
)

var (
	// ErrReplaySideEffectBlocked guarantees workflow triggers never execute during replay.
	ErrReplaySideEffectBlocked = errors.New("workflows cannot trigger in replay mode")
	// ErrRetriesExhausted indicates a durable workflow step hit max_attempts.
	ErrRetriesExhausted = errors.New("workflow step retries exhausted")
	// ErrStepAlreadyRunning indicates another worker currently holds an active dispatch lease on the step.
	ErrStepAlreadyRunning = errors.New("workflow step already running")
)

// Rule defines when a customer state/score transition creates a durable workflow.
type Rule struct {
	RuleID           uuid.UUID
	TenantID         uuid.UUID
	Name             string
	ConditionType    string
	Threshold        int
	ActionKind       string
	RequiresApproval bool
	Enabled          bool
}

// Engine manages durable workflow triggers, step execution, exhaustion, and AI approval gates.
type Engine struct {
	pool       *pgxpool.Pool
	dispatcher *connectors.Dispatcher
	aiProvider ai.ModelProvider
	aiPolicy   ai.Policy
}

// NewEngine creates a durable workflow Engine.
func NewEngine(pool *pgxpool.Pool, dispatcher *connectors.Dispatcher, provider ai.ModelProvider, aiPolicy ai.Policy) *Engine {
	if provider == nil {
		provider = ai.DeterministicBriefProvider{}
	}
	return &Engine{
		pool:       pool,
		dispatcher: dispatcher,
		aiProvider: provider,
		aiPolicy:   aiPolicy,
	}
}

// CreateRule persists an automated workflow rule for a tenant.
func (e *Engine) CreateRule(ctx context.Context, r Rule) (Rule, error) {
	if r.RuleID == uuid.Nil {
		r.RuleID = uuid.New()
	}
	err := db.WithTenantTx(ctx, e.pool, r.TenantID, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO workflow_rules (rule_id, tenant_id, name, condition_type, threshold, action_kind, requires_approval, enabled)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		`, r.RuleID, r.TenantID, r.Name, r.ConditionType, r.Threshold, r.ActionKind, r.RequiresApproval, r.Enabled)
		return err
	})
	return r, err
}

// TriggeredExecution summarizes a workflow created during rule evaluation.
type TriggeredExecution struct {
	ExecutionID uuid.UUID
	ActionKind  string
	Status      string
}

// EvaluateAndTrigger checks enabled rules for a customer health update (strictly disabled in replayMode)
// and creates idempotent workflow_executions + workflow_steps.
func (e *Engine) EvaluateAndTrigger(
	ctx context.Context,
	tenantID uuid.UUID,
	aggType, aggID string,
	aggSeq int64,
	state projection.CustomerState,
	health intelligence.HealthResult,
	replayMode bool,
) ([]uuid.UUID, error) {
	if replayMode {
		return nil, ErrReplaySideEffectBlocked
	}

	var ids []uuid.UUID
	err := db.WithTenantTx(ctx, e.pool, tenantID, func(tx pgx.Tx) error {
		triggered, err := e.EvaluateAndTriggerTx(ctx, tx, tenantID, aggType, aggID, aggSeq, state, health, replayMode)
		if err != nil {
			return err
		}
		for _, t := range triggered {
			ids = append(ids, t.ExecutionID)
		}
		return nil
	})
	return ids, err
}

// EvaluateAndTriggerTx evaluates enabled tenant rules inside an existing tenant-scoped transaction.
func (e *Engine) EvaluateAndTriggerTx(
	ctx context.Context,
	tx pgx.Tx,
	tenantID uuid.UUID,
	aggType, aggID string,
	aggSeq int64,
	state projection.CustomerState,
	health intelligence.HealthResult,
	replayMode bool,
) ([]TriggeredExecution, error) {
	if replayMode {
		return nil, ErrReplaySideEffectBlocked
	}

	rows, err := tx.Query(ctx, `
		SELECT rule_id, name, condition_type, threshold, action_kind, requires_approval
		FROM workflow_rules
		WHERE enabled = true
	`)
	if err != nil {
		return nil, fmt.Errorf("load workflow rules: %w", err)
	}
	var rules []Rule
	for rows.Next() {
		var r Rule
		r.TenantID = tenantID
		if err := rows.Scan(&r.RuleID, &r.Name, &r.ConditionType, &r.Threshold, &r.ActionKind, &r.RequiresApproval); err != nil {
			rows.Close()
			return nil, err
		}
		rules = append(rules, r)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	var created []TriggeredExecution
	for _, r := range rules {
		if !ruleMatches(r, state, health) {
			continue
		}

		execID := uuid.New()
		var insertedID uuid.UUID
		err := tx.QueryRow(ctx, `
			INSERT INTO workflow_executions (
				execution_id, tenant_id, rule_id, aggregate_type, aggregate_id,
				trigger_agg_seq, trigger_score, status, evidence_event_ids
			) VALUES ($1, $2, $3, $4, $5, $6, $7, 'pending', $8)
			ON CONFLICT (tenant_id, rule_id, aggregate_type, aggregate_id, trigger_agg_seq) DO NOTHING
			RETURNING execution_id
		`, execID, tenantID, r.RuleID, aggType, aggID, aggSeq, health.Score, health.EvidenceEventIDs).Scan(&insertedID)
		if errors.Is(err, pgx.ErrNoRows) {
			continue // Already triggered for this exact (rule, aggregate, agg_seq)
		}
		if err != nil {
			return nil, fmt.Errorf("insert workflow execution: %w", err)
		}

		stepToken := fmt.Sprintf("%s:%s:1", insertedID.String(), r.ActionKind)
		if _, err := tx.Exec(ctx, `
			INSERT INTO workflow_steps (
				step_id, tenant_id, execution_id, step_name, idempotency_token, max_attempts, status
			) VALUES ($1, $2, $3, $4, $5, 3, 'pending')
		`, uuid.New(), tenantID, insertedID, r.ActionKind, stepToken); err != nil {
			return nil, fmt.Errorf("insert workflow step: %w", err)
		}

		execStatus := "pending"
		if r.ActionKind == "ai_escalation_brief" {
			pol := e.aiPolicy
			if r.RequiresApproval {
				pol.RequireApproval = true
			}
			res, aiErr := ai.ExecuteGuardedBrief(ctx, e.aiProvider, pol, state, health)
			if aiErr != nil {
				_, _ = tx.Exec(ctx, `
					INSERT INTO ai_agent_runs (
						run_id, tenant_id, execution_id, aggregate_id, model_name,
						tokens_used, cost_micros, structured_output, approval_status
					) VALUES ($1, $2, $3, $4, $5, 0, 0, $6::jsonb, 'policy_blocked')
				`, uuid.New(), tenantID, insertedID, aggID, e.aiProvider.Name(), fmt.Sprintf(`{"error":%q}`, aiErr.Error()))
				_, _ = tx.Exec(ctx, `UPDATE workflow_executions SET status = 'rejected', updated_at = now() WHERE execution_id = $1`, insertedID)
				continue
			}
			outBytes, _ := json.Marshal(res.Brief)
			if _, err := tx.Exec(ctx, `
				INSERT INTO ai_agent_runs (
					run_id, tenant_id, execution_id, aggregate_id, model_name,
					tokens_used, cost_micros, structured_output, approval_status
				) VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9)
			`, uuid.New(), tenantID, insertedID, aggID, res.ModelName, res.TokensUsed, res.CostMicros, string(outBytes), res.ApprovalStatus); err != nil {
				return nil, err
			}
			if res.ApprovalStatus == "pending_approval" {
				execStatus = "awaiting_approval"
				_, _ = tx.Exec(ctx, `UPDATE workflow_executions SET status = 'awaiting_approval', updated_at = now() WHERE execution_id = $1`, insertedID)
			}
		}

		created = append(created, TriggeredExecution{
			ExecutionID: insertedID,
			ActionKind:  r.ActionKind,
			Status:      execStatus,
		})
	}
	return created, nil
}

// DispatchStep atomically claims a lease on a pending/failed workflow step and executes it against targetURL.
// Concurrent callers see the active lease and return ErrStepAlreadyRunning without double-firing external HTTP calls.
func (e *Engine) DispatchStep(ctx context.Context, tenantID, executionID uuid.UUID, targetURL string) error {
	var stepID uuid.UUID
	var stepName, token, stepStatus, execStatus string
	var attempts, maxAttempts int
	var leasedUntil *time.Time
	var aggID string
	var triggerScore int
	var alreadyCompleted bool

	err := db.WithTenantTx(ctx, e.pool, tenantID, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `
			SELECT s.step_id, s.step_name, s.idempotency_token, s.status, s.leased_until,
			       s.attempt_count, s.max_attempts, x.status, x.aggregate_id, x.trigger_score
			FROM workflow_steps s
			JOIN workflow_executions x ON x.execution_id = s.execution_id
			WHERE s.execution_id = $1
			FOR UPDATE OF s, x
		`, executionID).Scan(
			&stepID, &stepName, &token, &stepStatus, &leasedUntil,
			&attempts, &maxAttempts, &execStatus, &aggID, &triggerScore,
		); err != nil {
			return err
		}

		if execStatus == "awaiting_approval" || execStatus == "rejected" {
			return fmt.Errorf("execution %s is in status %q and cannot dispatch", executionID, execStatus)
		}
		if execStatus == "completed" || stepStatus == "completed" {
			alreadyCompleted = true
			return nil
		}
		if stepStatus == "running" && leasedUntil != nil && leasedUntil.After(time.Now().UTC()) {
			return ErrStepAlreadyRunning
		}
		if attempts >= maxAttempts || stepStatus == "exhausted" {
			return ErrRetriesExhausted
		}

		if _, err := tx.Exec(ctx, `
			UPDATE workflow_steps
			SET status = 'running', leased_until = now() + interval '30 seconds', updated_at = now()
			WHERE step_id = $1
		`, stepID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE workflow_executions
			SET status = 'running', updated_at = now()
			WHERE execution_id = $1
		`, executionID); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, ErrStepAlreadyRunning) || errors.Is(err, ErrRetriesExhausted) {
			return err
		}
		return fmt.Errorf("claim workflow step: %w", err)
	}
	if alreadyCompleted {
		return nil
	}

	res, postErr := e.dispatcher.PostJSON(ctx, targetURL, token, map[string]any{
		"execution_id":  executionID,
		"step_name":     stepName,
		"aggregate_id":  aggID,
		"trigger_score": triggerScore,
	})

	var returnErr error
	txErr := db.WithTenantTx(ctx, e.pool, tenantID, func(tx pgx.Tx) error {
		newAttempts := attempts + 1
		if postErr != nil {
			stepStatus := "failed"
			execNext := "running"
			if newAttempts >= maxAttempts {
				stepStatus = "exhausted"
				execNext = "exhausted"
			}
			if _, err := tx.Exec(ctx, `
				UPDATE workflow_steps
				SET attempt_count = $2, status = $3, leased_until = NULL, last_error = $4, updated_at = now()
				WHERE step_id = $1
			`, stepID, newAttempts, stepStatus, postErr.Error()); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `
				UPDATE workflow_executions SET status = $2, updated_at = now() WHERE execution_id = $1
			`, executionID, execNext); err != nil {
				return err
			}
			if stepStatus == "exhausted" {
				returnErr = fmt.Errorf("%w: %v", ErrRetriesExhausted, postErr)
			} else {
				returnErr = postErr
			}
			return nil // Commit durable failure state & attempt count!
		}

		receiptBytes, _ := json.Marshal(res)
		if _, err := tx.Exec(ctx, `
			UPDATE workflow_steps
			SET attempt_count = $2, status = 'completed', leased_until = NULL, last_error = '', external_receipt = $3::jsonb, updated_at = now()
			WHERE step_id = $1
		`, stepID, newAttempts, string(receiptBytes)); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE workflow_executions SET status = 'completed', updated_at = now() WHERE execution_id = $1
		`, executionID); err != nil {
			return err
		}
		return nil
	})
	if txErr != nil {
		return txErr
	}
	return returnErr
}

// ApproveAndRedrive unlocks an awaiting_approval or exhausted execution for safe re-dispatch
// and increments the step's epoch + idempotency_token suffix.
func (e *Engine) ApproveAndRedrive(ctx context.Context, tenantID, executionID uuid.UUID, approver string) error {
	return db.WithTenantTx(ctx, e.pool, tenantID, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			UPDATE ai_agent_runs
			SET approval_status = 'approved', approved_by = $2
			WHERE execution_id = $1 AND approval_status = 'pending_approval'
		`, executionID, approver); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE workflow_steps
			SET epoch = epoch + 1,
			    idempotency_token = execution_id::text || ':' || step_name || ':' || (epoch + 1)::text,
			    attempt_count = 0,
			    status = 'pending',
			    leased_until = NULL,
			    last_error = '',
			    updated_at = now()
			WHERE execution_id = $1 AND status IN ('exhausted', 'failed')
		`, executionID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
			UPDATE workflow_executions
			SET status = 'pending', updated_at = now()
			WHERE execution_id = $1 AND status IN ('awaiting_approval', 'exhausted')
		`, executionID)
		return err
	})
}

func ruleMatches(r Rule, state projection.CustomerState, health intelligence.HealthResult) bool {
	switch r.ConditionType {
	case "score_below":
		return health.Score < r.Threshold
	case "unresolved_payment_failure":
		return state.UnresolvedPaymentFailure
	case "risk_tier_critical":
		return health.RiskTier == intelligence.RiskCritical
	default:
		return false
	}
}
