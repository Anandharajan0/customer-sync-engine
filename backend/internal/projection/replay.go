package projection

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Anandharajan0/customer-sync-engine/internal/db"
)

var (
	// ErrInvalidGenerationState indicates an illegal state transition such as promoting a building or failed generation.
	ErrInvalidGenerationState = errors.New("generation is not in ready state")
	// ErrSideEffectForbiddenInReplay guards against any live external dispatch during replay.
	ErrSideEffectForbiddenInReplay = errors.New("external side effects are strictly forbidden during replay")
)

// ScoreFunc decouples replay scoring from package import cycles.
type ScoreFunc func(state CustomerState, scorerVersion, reducerVersion string) (score int, riskTier string, explanationJSON []byte, evidenceIDs []uuid.UUID, err error)

// Generation describes a versioned, isolated projection & scoring namespace.
type Generation struct {
	TenantID        uuid.UUID  `json:"tenant_id"`
	GenerationID    int64      `json:"generation_id"`
	Status          string     `json:"status"`
	ReducerVersion  string     `json:"reducer_version"`
	ScorerVersion   string     `json:"scorer_version"`
	TargetLedgerSeq int64      `json:"target_ledger_seq"`
	ErrorMessage    string     `json:"error_message,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
	PromotedAt      *time.Time `json:"promoted_at,omitempty"`
}

// ReplayService manages isolated historical replay generations and atomic promotions.
type ReplayService struct {
	pool   *pgxpool.Pool
	scorer ScoreFunc
}

// NewReplayService creates a ReplayService backed by PostgreSQL and a pure deterministic scorer.
func NewReplayService(pool *pgxpool.Pool, scorer ScoreFunc) *ReplayService {
	return &ReplayService{pool: pool, scorer: scorer}
}

// CreateGeneration allocates a new isolated 'building' generation targeting events up to targetLedgerSeq.
func (s *ReplayService) CreateGeneration(ctx context.Context, tenantID uuid.UUID, reducerVersion, scorerVersion string, targetLedgerSeq int64) (Generation, error) {
	if reducerVersion == "" {
		reducerVersion = "v1"
	}
	if scorerVersion == "" {
		scorerVersion = "v1"
	}

	var gen Generation
	err := db.WithTenantTx(ctx, s.pool, tenantID, func(tx pgx.Tx) error {
		if targetLedgerSeq <= 0 {
			if err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(ledger_seq), 0) FROM events`).Scan(&targetLedgerSeq); err != nil {
				return fmt.Errorf("resolve max ledger_seq: %w", err)
			}
		}

		var nextID int64
		if err := tx.QueryRow(ctx, `
			SELECT COALESCE(MAX(generation_id), 0) + 1 FROM projection_generations
		`).Scan(&nextID); err != nil {
			return fmt.Errorf("allocate generation_id: %w", err)
		}

		if err := tx.QueryRow(ctx, `
			INSERT INTO projection_generations (
				tenant_id, generation_id, status, reducer_version, scorer_version, target_ledger_seq
			) VALUES ($1, $2, 'building', $3, $4, $5)
			RETURNING created_at
		`, tenantID, nextID, reducerVersion, scorerVersion, targetLedgerSeq).Scan(&gen.CreatedAt); err != nil {
			return fmt.Errorf("insert building generation: %w", err)
		}

		gen.TenantID = tenantID
		gen.GenerationID = nextID
		gen.Status = "building"
		gen.ReducerVersion = reducerVersion
		gen.ScorerVersion = scorerVersion
		gen.TargetLedgerSeq = targetLedgerSeq
		return nil
	})
	return gen, err
}

// ReplayHook allows deterministic fault or side-effect sentinel assertions during replay.
type ReplayHook func(ctx context.Context, ev LedgerEvent, replayMode bool) error

// ExecuteReplay deterministically rebuilds all aggregates up to TargetLedgerSeq in an isolated generation.
// It never touches active projections and never dispatches external side effects.
func (s *ReplayService) ExecuteReplay(ctx context.Context, tenantID uuid.UUID, generationID int64, hook ReplayHook) error {
	var gen Generation
	err := db.WithTenantTx(ctx, s.pool, tenantID, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `
			SELECT status, reducer_version, scorer_version, COALESCE(target_ledger_seq, 0)
			FROM projection_generations
			WHERE generation_id = $1
			FOR UPDATE
		`, generationID).Scan(&gen.Status, &gen.ReducerVersion, &gen.ScorerVersion, &gen.TargetLedgerSeq)
	})
	if err != nil {
		return fmt.Errorf("load replay generation: %w", err)
	}
	if gen.Status != "building" {
		return fmt.Errorf("generation %d status is %q, expected 'building'", generationID, gen.Status)
	}
	if gen.ReducerVersion != "v1" && gen.ReducerVersion != "v2" {
		err := fmt.Errorf("%w: unsupported reducer_version %q", ErrPoisonEvent, gen.ReducerVersion)
		_ = db.WithTenantTx(ctx, s.pool, tenantID, func(tx pgx.Tx) error {
			_, _ = tx.Exec(ctx, `
				UPDATE projection_generations
				SET status = 'failed', error_message = $3
				WHERE tenant_id = $1 AND generation_id = $2
			`, tenantID, generationID, err.Error())
			return nil
		})
		return err
	}

	replayErr := db.WithTenantTx(ctx, s.pool, tenantID, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT event_id, ledger_seq, agg_seq, source, event_type, schema_version, occurred_at, payload, aggregate_type, aggregate_id
			FROM events
			WHERE ledger_seq <= $1
			ORDER BY aggregate_type ASC, aggregate_id ASC, agg_seq ASC
		`, gen.TargetLedgerSeq)
		if err != nil {
			return fmt.Errorf("query replay events: %w", err)
		}

		type aggKey struct {
			aggType string
			aggID   string
		}
		var currentKey aggKey
		var currentState CustomerState
		hasCurrent := false
		hasReduced := false

		flushProjection := func() error {
			if !hasCurrent || !hasReduced {
				return nil
			}
			stateBytes, err := json.Marshal(currentState)
			if err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `
				INSERT INTO customer_projections (
					tenant_id, generation_id, aggregate_type, aggregate_id,
					last_applied_agg_seq, reconciled_watermark_at, state, updated_at
				) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, now())
				ON CONFLICT (tenant_id, generation_id, aggregate_type, aggregate_id)
				DO UPDATE SET
					last_applied_agg_seq = EXCLUDED.last_applied_agg_seq,
					reconciled_watermark_at = EXCLUDED.reconciled_watermark_at,
					state = EXCLUDED.state,
					updated_at = now()
			`, tenantID, generationID, currentKey.aggType, currentKey.aggID,
				currentState.LastAppliedAggSeq, currentState.MaxOccurredAt, string(stateBytes))
			return err
		}

		type replayRow struct {
			ev      LedgerEvent
			aggType string
			aggID   string
		}
		var batch []replayRow
		for rows.Next() {
			var r replayRow
			if err := rows.Scan(
				&r.ev.EventID, &r.ev.LedgerSeq, &r.ev.AggSeq, &r.ev.Source,
				&r.ev.EventType, &r.ev.SchemaVersion, &r.ev.OccurredAt, &r.ev.Payload,
				&r.aggType, &r.aggID,
			); err != nil {
				rows.Close()
				return fmt.Errorf("scan replay event: %w", err)
			}
			batch = append(batch, r)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()

		for _, r := range batch {
			if hook != nil {
				if err := hook(ctx, r.ev, true); err != nil {
					return err
				}
			}
			k := aggKey{aggType: r.aggType, aggID: r.aggID}
			if !hasCurrent || k != currentKey {
				if err := flushProjection(); err != nil {
					return err
				}
				currentKey = k
				currentState = CustomerState{AggregateID: r.aggID}
				hasCurrent = true
				hasReduced = false
			}

			nextState, err := Reduce(currentState, r.ev, gen.ReducerVersion)
			if errors.Is(err, ErrPoisonEvent) {
				// Quarantine-isolated: skip poison ledger rows so healthy customer aggregates still replay cleanly.
				continue
			}
			if err != nil {
				return err
			}
			score, tier, explBytes, evIDs, err := s.scorer(nextState, gen.ScorerVersion, gen.ReducerVersion)
			if err != nil {
				return err
			}

			if _, err := tx.Exec(ctx, `
				INSERT INTO customer_health_snapshots (
					tenant_id, generation_id, aggregate_type, aggregate_id, agg_seq,
					occurred_at, score, risk_tier, reducer_version, scorer_version,
					explanation, evidence_event_ids
				) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb, $12)
				ON CONFLICT (tenant_id, generation_id, aggregate_type, aggregate_id, agg_seq) DO NOTHING
			`, tenantID, generationID, r.aggType, r.aggID, r.ev.AggSeq,
				r.ev.OccurredAt.UTC(), score, tier, gen.ReducerVersion, gen.ScorerVersion,
				string(explBytes), evIDs); err != nil {
				return fmt.Errorf("insert replay snapshot: %w", err)
			}
			currentState = nextState
			hasReduced = true
		}

		if err := flushProjection(); err != nil {
			return err
		}

		if _, err := tx.Exec(ctx, `
			UPDATE projection_generations
			SET status = 'ready'
			WHERE tenant_id = $1 AND generation_id = $2 AND status = 'building'
		`, tenantID, generationID); err != nil {
			return fmt.Errorf("mark generation ready: %w", err)
		}
		return nil
	})

	if replayErr != nil {
		_ = db.WithTenantTx(ctx, s.pool, tenantID, func(tx pgx.Tx) error {
			_, _ = tx.Exec(ctx, `
				UPDATE projection_generations
				SET status = 'failed', error_message = $3
				WHERE tenant_id = $1 AND generation_id = $2
			`, tenantID, generationID, replayErr.Error())
			return nil
		})
		return replayErr
	}
	return nil
}

// PromoteGeneration atomically promotes a 'ready' generation to 'active', archiving the prior active generation.
// Concurrent promotions serialize on the tenant row; failed or building generations cannot be promoted.
func (s *ReplayService) PromoteGeneration(ctx context.Context, tenantID uuid.UUID, generationID int64) error {
	return db.WithTenantTx(ctx, s.pool, tenantID, func(tx pgx.Tx) error {
		var currentActive int64
		if err := tx.QueryRow(ctx, `
			SELECT active_generation_id FROM tenants WHERE tenant_id = $1 FOR UPDATE
		`, tenantID).Scan(&currentActive); err != nil {
			return fmt.Errorf("lock tenant row: %w", err)
		}

		var targetStatus string
		if err := tx.QueryRow(ctx, `
			SELECT status FROM projection_generations WHERE tenant_id = $1 AND generation_id = $2 FOR UPDATE
		`, tenantID, generationID).Scan(&targetStatus); err != nil {
			return fmt.Errorf("lock target generation: %w", err)
		}

		if targetStatus != "ready" {
			return fmt.Errorf("%w: generation %d has status %q", ErrInvalidGenerationState, generationID, targetStatus)
		}

		if _, err := tx.Exec(ctx, `
			UPDATE projection_generations
			SET status = 'archived'
			WHERE tenant_id = $1 AND status = 'active'
		`, tenantID); err != nil {
			return fmt.Errorf("archive previous active generation: %w", err)
		}

		if _, err := tx.Exec(ctx, `
			UPDATE projection_generations
			SET status = 'active', promoted_at = now()
			WHERE tenant_id = $1 AND generation_id = $2
		`, tenantID, generationID); err != nil {
			return fmt.Errorf("activate target generation: %w", err)
		}

		if _, err := tx.Exec(ctx, `
			UPDATE tenants SET active_generation_id = $2 WHERE tenant_id = $1
		`, tenantID, generationID); err != nil {
			return fmt.Errorf("update tenant active_generation_id: %w", err)
		}
		return nil
	})
}

// GenerationDiff captures side-by-side customer state & health score comparison for time-travel debugging.
type GenerationDiff struct {
	AggregateID string          `json:"aggregate_id"`
	GenA        int64           `json:"gen_a"`
	GenB        int64           `json:"gen_b"`
	ScoreA      int             `json:"score_a"`
	ScoreB      int             `json:"score_b"`
	TierA       string          `json:"tier_a"`
	TierB       string          `json:"tier_b"`
	ExplA       json.RawMessage `json:"explanation_a"`
	ExplB       json.RawMessage `json:"explanation_b"`
}

// CompareGenerations returns the latest health score & explanation diff between genA and genB for an aggregate.
func (s *ReplayService) CompareGenerations(ctx context.Context, tenantID uuid.UUID, genA, genB int64, aggType, aggID string) (GenerationDiff, error) {
	diff := GenerationDiff{AggregateID: aggID, GenA: genA, GenB: genB}
	err := db.WithTenantTx(ctx, s.pool, tenantID, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `
			SELECT score, risk_tier, explanation
			FROM customer_health_snapshots
			WHERE generation_id = $1 AND aggregate_type = $2 AND aggregate_id = $3
			ORDER BY agg_seq DESC LIMIT 1
		`, genA, aggType, aggID).Scan(&diff.ScoreA, &diff.TierA, &diff.ExplA); err != nil {
			return fmt.Errorf("load genA snapshot: %w", err)
		}
		if err := tx.QueryRow(ctx, `
			SELECT score, risk_tier, explanation
			FROM customer_health_snapshots
			WHERE generation_id = $1 AND aggregate_type = $2 AND aggregate_id = $3
			ORDER BY agg_seq DESC LIMIT 1
		`, genB, aggType, aggID).Scan(&diff.ScoreB, &diff.TierB, &diff.ExplB); err != nil {
			return fmt.Errorf("load genB snapshot: %w", err)
		}
		return nil
	})
	return diff, err
}
