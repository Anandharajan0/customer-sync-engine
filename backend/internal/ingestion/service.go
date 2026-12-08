package ingestion

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/Anandharajan0/customer-sync-engine/internal/db"
	"github.com/Anandharajan0/customer-sync-engine/internal/jobs"
)

var (
	// ErrValidation indicates malformed or missing event fields.
	ErrValidation = errors.New("invalid event payload")
	// ErrIdempotencyConflict indicates reuse of an idempotency key with a differing payload hash.
	ErrIdempotencyConflict = errors.New("idempotency key conflict: payload differs from original event")
	// ErrBackpressure indicates the ingestion gateway is saturated and shedding load.
	ErrBackpressure = errors.New("ingestion gateway saturated")

	errConcurrentDuplicate = errors.New("concurrent duplicate detected; rollback sequence increment")
)

// ReceiptStatus distinguishes newly accepted events from idempotent duplicates.
type ReceiptStatus string

const (
	StatusAccepted          ReceiptStatus = "accepted"
	StatusDuplicateAccepted ReceiptStatus = "duplicate_accepted"
)

// IngestRequest represents a validated incoming event from an external connector or client.
type IngestRequest struct {
	TenantID       uuid.UUID       `json:"-"`
	Source         string          `json:"source"`
	IdempotencyKey string          `json:"idempotency_key"`
	EventType      string          `json:"event_type"`
	AggregateType  string          `json:"aggregate_type"`
	AggregateID    string          `json:"aggregate_id"`
	OccurredAt     time.Time       `json:"occurred_at"`
	SchemaVersion  int             `json:"schema_version"`
	Payload        json.RawMessage `json:"payload"`
	TraceID        string          `json:"-"`
}

// Receipt is issued strictly after database commit (or verified duplicate lookup).
type Receipt struct {
	Status    ReceiptStatus `json:"status"`
	EventID   uuid.UUID     `json:"event_id"`
	LedgerSeq int64         `json:"ledger_seq"`
	AggSeq    int64         `json:"agg_seq"`
}

// FaultHooks allows deterministic fault injection in tests and the Failure Simulation Lab.
type FaultHooks struct {
	BeforeCommit func(ctx context.Context) error
	AfterCommit  func(ctx context.Context, receipt Receipt) error
}

// Service implements fault-tolerant, atomic event ingestion with bounded backpressure.
type Service struct {
	pool        *pgxpool.Pool
	riverClient *river.Client[pgx.Tx]
	sem         chan struct{}
	hooks       FaultHooks
}

// NewService creates an ingestion Service with an in-flight concurrency gate.
func NewService(pool *pgxpool.Pool, riverClient *river.Client[pgx.Tx], maxInflight int, hooks FaultHooks) *Service {
	if maxInflight < 1 {
		maxInflight = 1
	}
	return &Service{
		pool:        pool,
		riverClient: riverClient,
		sem:         make(chan struct{}, maxInflight),
		hooks:       hooks,
	}
}

// Ingest validates, hashes, atomically persists an event + sequence + River job, and returns a receipt.
func (s *Service) Ingest(ctx context.Context, req IngestRequest) (Receipt, error) {
	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	default:
		return Receipt{}, ErrBackpressure
	}

	if err := validateRequest(req); err != nil {
		return Receipt{}, fmt.Errorf("%w: %v", ErrValidation, err)
	}

	payloadHash, err := ComputePayloadHash(Envelope{
		Source:        req.Source,
		EventType:     req.EventType,
		AggregateType: req.AggregateType,
		AggregateID:   req.AggregateID,
		OccurredAt:    req.OccurredAt,
		SchemaVersion: req.SchemaVersion,
		Payload:       req.Payload,
	})
	if err != nil {
		return Receipt{}, fmt.Errorf("%w: %v", ErrValidation, err)
	}

	canonPayload, err := CanonicalizeJSON(req.Payload)
	if err != nil {
		return Receipt{}, fmt.Errorf("%w: %v", ErrValidation, err)
	}

	var receipt Receipt
	err = db.WithTenantTx(ctx, s.pool, req.TenantID, func(tx pgx.Tx) error {
		// 1. Check fast-path existing idempotency record before touching aggregate_heads.
		existing, found, err := lookupExisting(ctx, tx, req.TenantID, req.Source, req.IdempotencyKey)
		if err != nil {
			return err
		}
		if found {
			if !bytes.Equal(existing.payloadHash, payloadHash) {
				return ErrIdempotencyConflict
			}
			receipt = Receipt{
				Status:    StatusDuplicateAccepted,
				EventID:   existing.eventID,
				LedgerSeq: existing.ledgerSeq,
				AggSeq:    existing.aggSeq,
			}
			return nil
		}

		// 2. Acquire row lock on aggregate_heads and allocate next contiguous agg_seq.
		var aggSeq int64
		err = tx.QueryRow(ctx, `
			INSERT INTO aggregate_heads (tenant_id, aggregate_type, aggregate_id, last_seq)
			VALUES ($1, $2, $3, 1)
			ON CONFLICT (tenant_id, aggregate_type, aggregate_id)
			DO UPDATE SET last_seq = aggregate_heads.last_seq + 1, updated_at = now()
			RETURNING last_seq
		`, req.TenantID, req.AggregateType, req.AggregateID).Scan(&aggSeq)
		if err != nil {
			return fmt.Errorf("allocate aggregate sequence: %w", err)
		}

		// 3. Insert immutable event; ON CONFLICT handles concurrent duplicate races safely.
		eventID := uuid.New()
		var ledgerSeq int64
		err = tx.QueryRow(ctx, `
			INSERT INTO events (
				event_id, tenant_id, source, idempotency_key, payload_hash,
				aggregate_type, aggregate_id, agg_seq, event_type, schema_version,
				occurred_at, trace_id, payload
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13::jsonb)
			ON CONFLICT (tenant_id, source, idempotency_key) DO NOTHING
			RETURNING ledger_seq
		`,
			eventID, req.TenantID, req.Source, req.IdempotencyKey, payloadHash,
			req.AggregateType, req.AggregateID, aggSeq, req.EventType, req.SchemaVersion,
			req.OccurredAt.UTC(), req.TraceID, string(canonPayload),
		).Scan(&ledgerSeq)
		if errors.Is(err, pgx.ErrNoRows) {
			// Roll back aggregate_heads bump so no sequence gap is left behind.
			return errConcurrentDuplicate
		}
		if err != nil {
			return fmt.Errorf("insert event: %w", err)
		}

		// 4. Atomically enqueue initial River job in the exact same transaction.
		if _, err := s.riverClient.InsertTx(ctx, tx, jobs.ProcessAggregateEventArgs{
			TenantID:      req.TenantID,
			EventID:       eventID,
			AggregateType: req.AggregateType,
			AggregateID:   req.AggregateID,
			AggSeq:        aggSeq,
			LedgerSeq:     ledgerSeq,
			TraceID:       req.TraceID,
		}, nil); err != nil {
			return fmt.Errorf("enqueue river job: %w", err)
		}

		if s.hooks.BeforeCommit != nil {
			if err := s.hooks.BeforeCommit(ctx); err != nil {
				return err
			}
		}

		receipt = Receipt{
			Status:    StatusAccepted,
			EventID:   eventID,
			LedgerSeq: ledgerSeq,
			AggSeq:    aggSeq,
		}
		return nil
	})

	if errors.Is(err, errConcurrentDuplicate) {
		// Winner transaction committed; inspect committed row in a clean read transaction.
		err = db.WithTenantTx(ctx, s.pool, req.TenantID, func(tx pgx.Tx) error {
			existing, found, lookupErr := lookupExisting(ctx, tx, req.TenantID, req.Source, req.IdempotencyKey)
			if lookupErr != nil {
				return lookupErr
			}
			if !found {
				return fmt.Errorf("concurrent duplicate missing after rollback")
			}
			if !bytes.Equal(existing.payloadHash, payloadHash) {
				return ErrIdempotencyConflict
			}
			receipt = Receipt{
				Status:    StatusDuplicateAccepted,
				EventID:   existing.eventID,
				LedgerSeq: existing.ledgerSeq,
				AggSeq:    existing.aggSeq,
			}
			return nil
		})
	}
	if err != nil {
		return Receipt{}, err
	}

	if receipt.Status == StatusAccepted && s.hooks.AfterCommit != nil {
		if err := s.hooks.AfterCommit(ctx, receipt); err != nil {
			return Receipt{}, err
		}
	}

	return receipt, nil
}

type existingEvent struct {
	eventID     uuid.UUID
	ledgerSeq   int64
	aggSeq      int64
	payloadHash []byte
}

func lookupExisting(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, source, key string) (existingEvent, bool, error) {
	var res existingEvent
	err := tx.QueryRow(ctx, `
		SELECT event_id, ledger_seq, agg_seq, payload_hash
		FROM events
		WHERE tenant_id = $1 AND source = $2 AND idempotency_key = $3
	`, tenantID, source, key).Scan(&res.eventID, &res.ledgerSeq, &res.aggSeq, &res.payloadHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return existingEvent{}, false, nil
	}
	if err != nil {
		return existingEvent{}, false, fmt.Errorf("lookup idempotency record: %w", err)
	}
	return res, true, nil
}

func validateRequest(req IngestRequest) error {
	if req.TenantID == uuid.Nil {
		return fmt.Errorf("tenant_id is required")
	}
	if strings.TrimSpace(req.Source) == "" {
		return fmt.Errorf("source is required")
	}
	if strings.TrimSpace(req.IdempotencyKey) == "" || len(req.IdempotencyKey) > 256 {
		return fmt.Errorf("idempotency_key must be 1..256 bytes")
	}
	if strings.TrimSpace(req.EventType) == "" {
		return fmt.Errorf("event_type is required")
	}
	if strings.TrimSpace(req.AggregateType) == "" {
		return fmt.Errorf("aggregate_type is required")
	}
	if strings.TrimSpace(req.AggregateID) == "" {
		return fmt.Errorf("aggregate_id is required")
	}
	if req.OccurredAt.IsZero() {
		return fmt.Errorf("occurred_at is required")
	}
	if req.SchemaVersion < 1 {
		return fmt.Errorf("schema_version must be >= 1")
	}
	trimmed := bytes.TrimSpace(req.Payload)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return fmt.Errorf("payload must be a JSON object")
	}
	return nil
}
