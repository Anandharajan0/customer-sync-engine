package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/Anandharajan0/customer-sync-engine/internal/db"
	"github.com/Anandharajan0/customer-sync-engine/internal/intelligence"
	"github.com/Anandharajan0/customer-sync-engine/internal/jobs"
	"github.com/Anandharajan0/customer-sync-engine/internal/observability"
	"github.com/Anandharajan0/customer-sync-engine/internal/projection"
	"github.com/Anandharajan0/customer-sync-engine/internal/workflow"
)

// FaultHooks enables deterministic crash and barrier injection for testing worker recovery.
type FaultHooks struct {
	OnEnter      func(ctx context.Context, args jobs.ProcessAggregateEventArgs) error
	OnSnooze     func(ctx context.Context, args jobs.ProcessAggregateEventArgs)
	BeforeCommit func(ctx context.Context, args jobs.ProcessAggregateEventArgs) error
	AfterCommit  func(ctx context.Context, args jobs.ProcessAggregateEventArgs) error
}

// ProcessAggregateEventWorker processes immutable ledger events into deterministic
// customer projections and explainable health snapshots inside a single ACID transaction.
type ProcessAggregateEventWorker struct {
	river.WorkerDefaults[jobs.ProcessAggregateEventArgs]
	pool              *pgxpool.Pool
	logger            *slog.Logger
	hooks             FaultHooks
	wfEngine          *workflow.Engine
	riverClient       *river.Client[pgx.Tx]
	workflowTargetURL string
	metrics           *observability.Metrics
}

// NewProcessAggregateEventWorker constructs a distributed projection worker.
func NewProcessAggregateEventWorker(pool *pgxpool.Pool, logger *slog.Logger, hooks FaultHooks) *ProcessAggregateEventWorker {
	return &ProcessAggregateEventWorker{
		pool:   pool,
		logger: logger,
		hooks:  hooks,
	}
}

// WithWorkflows enables live workflow rule evaluation and River step dispatch after projection updates.
func (w *ProcessAggregateEventWorker) WithWorkflows(engine *workflow.Engine, rc *river.Client[pgx.Tx], targetURL string) *ProcessAggregateEventWorker {
	w.wfEngine = engine
	w.riverClient = rc
	w.workflowTargetURL = targetURL
	return w
}

// WithMetrics attaches an in-process observability metrics registry to the projection worker.
func (w *ProcessAggregateEventWorker) WithMetrics(m *observability.Metrics) *ProcessAggregateEventWorker {
	w.metrics = m
	return w
}

func (w *ProcessAggregateEventWorker) Work(ctx context.Context, job *river.Job[jobs.ProcessAggregateEventArgs]) error {
	args := job.Args
	ctx = observability.WithTraceID(ctx, args.TraceID)
	if w.hooks.OnEnter != nil {
		if err := w.hooks.OnEnter(ctx, args); err != nil {
			return err
		}
	}

	var snooze bool
	var poisonErr error

	err := db.WithTenantTx(ctx, w.pool, args.TenantID, func(tx pgx.Tx) error {
		var genID int64
		var reducerVer, scorerVer string
		if err := tx.QueryRow(ctx, `
			SELECT t.active_generation_id, g.reducer_version, g.scorer_version
			FROM tenants t
			JOIN projection_generations g
			  ON g.tenant_id = t.tenant_id AND g.generation_id = t.active_generation_id
			WHERE t.tenant_id = $1
		`, args.TenantID).Scan(&genID, &reducerVer, &scorerVer); err != nil {
			return fmt.Errorf("load active generation: %w", err)
		}

		// Ensure projection row exists, then lock strictly per (tenant, gen, aggregate).
		if _, err := tx.Exec(ctx, `
			INSERT INTO customer_projections (tenant_id, generation_id, aggregate_type, aggregate_id, last_applied_agg_seq, state)
			VALUES ($1, $2, $3, $4, 0, $5::jsonb)
			ON CONFLICT (tenant_id, generation_id, aggregate_type, aggregate_id) DO NOTHING
		`, args.TenantID, genID, args.AggregateType, args.AggregateID, fmt.Sprintf(`{"aggregate_id":%q}`, args.AggregateID)); err != nil {
			return fmt.Errorf("init projection row: %w", err)
		}

		var lastApplied int64
		var rawState []byte
		if err := tx.QueryRow(ctx, `
			SELECT last_applied_agg_seq, state
			FROM customer_projections
			WHERE tenant_id = $1 AND generation_id = $2 AND aggregate_type = $3 AND aggregate_id = $4
			FOR UPDATE
		`, args.TenantID, genID, args.AggregateType, args.AggregateID).Scan(&lastApplied, &rawState); err != nil {
			return fmt.Errorf("lock projection row: %w", err)
		}

		// Idempotent recovery: if already applied (e.g., crash after commit before ack), exit cleanly.
		if args.AggSeq <= lastApplied {
			return nil
		}

		rows, err := tx.Query(ctx, `
			SELECT event_id, ledger_seq, agg_seq, source, event_type, schema_version, occurred_at, payload
			FROM events
			WHERE tenant_id = $1 AND aggregate_type = $2 AND aggregate_id = $3 AND agg_seq > $4
			ORDER BY agg_seq ASC
		`, args.TenantID, args.AggregateType, args.AggregateID, lastApplied)
		if err != nil {
			return fmt.Errorf("query unapplied events: %w", err)
		}

		var pending []projection.LedgerEvent
		for rows.Next() {
			var ev projection.LedgerEvent
			if scanErr := rows.Scan(
				&ev.EventID, &ev.LedgerSeq, &ev.AggSeq, &ev.Source,
				&ev.EventType, &ev.SchemaVersion, &ev.OccurredAt, &ev.Payload,
			); scanErr != nil {
				rows.Close()
				return fmt.Errorf("scan ledger event: %w", scanErr)
			}
			pending = append(pending, ev)
		}
		if rowsErr := rows.Err(); rowsErr != nil {
			rows.Close()
			return fmt.Errorf("iterate ledger events: %w", rowsErr)
		}
		rows.Close()

		if len(pending) == 0 || pending[0].AggSeq != lastApplied+1 {
			// Out-of-order scheduling or uncommitted predecessor: snooze without burning attempts.
			snooze = true
			return nil
		}

		var state projection.CustomerState
		if err := json.Unmarshal(rawState, &state); err != nil {
			return fmt.Errorf("unmarshal projection state: %w", err)
		}
		if state.AggregateID == "" {
			state.AggregateID = args.AggregateID
		}

		var latestOccurred time.Time
		var lastHealth intelligence.HealthResult
		var processedAny bool
		expectedSeq := lastApplied + 1
		for _, ev := range pending {
			if ev.AggSeq != expectedSeq {
				break
			}
			nextState, redErr := projection.Reduce(state, ev, reducerVer)
			if redErr != nil {
				if errors.Is(redErr, projection.ErrPoisonEvent) {
					poisonErr = redErr
				}
				return redErr
			}

			health, scoreErr := intelligence.Score(nextState, scorerVer, reducerVer)
			if scoreErr != nil {
				return fmt.Errorf("compute health score: %w", scoreErr)
			}
			explBytes, err := json.Marshal(health.Explanation)
			if err != nil {
				return fmt.Errorf("marshal health explanation: %w", err)
			}

			if _, err := tx.Exec(ctx, `
				INSERT INTO customer_health_snapshots (
					tenant_id, generation_id, aggregate_type, aggregate_id, agg_seq,
					occurred_at, score, risk_tier, reducer_version, scorer_version,
					explanation, evidence_event_ids
				) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb, $12)
				ON CONFLICT (tenant_id, generation_id, aggregate_type, aggregate_id, agg_seq) DO NOTHING
			`,
				args.TenantID, genID, args.AggregateType, args.AggregateID, ev.AggSeq,
				ev.OccurredAt.UTC(), health.Score, string(health.RiskTier), reducerVer, scorerVer,
				string(explBytes), health.EvidenceEventIDs,
			); err != nil {
				return fmt.Errorf("insert health snapshot: %w", err)
			}

			state = nextState
			lastApplied = ev.AggSeq
			latestOccurred = state.MaxOccurredAt
			lastHealth = health
			processedAny = true
			expectedSeq++
		}

		stateBytes, err := json.Marshal(state)
		if err != nil {
			return fmt.Errorf("marshal projection state: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE customer_projections
			SET last_applied_agg_seq = $5,
			    reconciled_watermark_at = $6,
			    state = $7::jsonb,
			    updated_at = now()
			WHERE tenant_id = $1 AND generation_id = $2 AND aggregate_type = $3 AND aggregate_id = $4
		`, args.TenantID, genID, args.AggregateType, args.AggregateID, lastApplied, latestOccurred, string(stateBytes)); err != nil {
			return fmt.Errorf("update projection cursor: %w", err)
		}

		if processedAny && w.wfEngine != nil {
			triggered, wfErr := w.wfEngine.EvaluateAndTriggerTx(
				ctx, tx, args.TenantID, args.AggregateType, args.AggregateID,
				lastApplied, state, lastHealth, false,
			)
			if wfErr != nil {
				return fmt.Errorf("evaluate workflow rules: %w", wfErr)
			}
			if w.riverClient != nil && w.workflowTargetURL != "" {
				for _, t := range triggered {
					if t.Status != "pending" {
						continue
					}
					if _, err := w.riverClient.InsertTx(ctx, tx, jobs.DispatchWorkflowStepArgs{
						TenantID:    args.TenantID,
						ExecutionID: t.ExecutionID,
						ActionKind:  t.ActionKind,
						TargetURL:   w.workflowTargetURL,
						TraceID:     args.TraceID,
					}, nil); err != nil {
						return fmt.Errorf("enqueue workflow dispatch job: %w", err)
					}
				}
			}
		}

		if w.hooks.BeforeCommit != nil {
			if err := w.hooks.BeforeCommit(ctx, args); err != nil {
				return err
			}
		}
		return nil
	})

	if snooze {
		w.metrics.IncWorker("projection", "snoozed")
		if w.hooks.OnSnooze != nil {
			w.hooks.OnSnooze(ctx, args)
		}
		return river.JobSnooze(50 * time.Millisecond)
	}
	if poisonErr != nil {
		w.metrics.IncWorker("projection", "poison_dlq")
		// Record anomaly in a separate committed tx, then permanently cancel the River job.
		_ = db.WithTenantTx(ctx, w.pool, args.TenantID, func(tx pgx.Tx) error {
			_, recErr := tx.Exec(ctx, `
				INSERT INTO event_dlq_anomalies (
					anomaly_id, tenant_id, event_id, river_job_id,
					aggregate_type, aggregate_id, agg_seq, failure_class, error_message
				) VALUES ($1, $2, $3, $4, $5, $6, $7, 'permanent', $8)
			`, uuid.New(), args.TenantID, args.EventID, job.ID, args.AggregateType, args.AggregateID, args.AggSeq, poisonErr.Error())
			return recErr
		})
		return river.JobCancel(poisonErr)
	}
	if err != nil {
		w.metrics.IncWorker("projection", "failed")
		return err
	}

	w.metrics.IncWorker("projection", "succeeded")
	if w.hooks.AfterCommit != nil {
		if err := w.hooks.AfterCommit(ctx, args); err != nil {
			return err
		}
	}
	return nil
}
