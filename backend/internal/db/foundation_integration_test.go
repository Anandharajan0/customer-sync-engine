package db_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"github.com/Anandharajan0/customer-sync-engine/internal/db"
	"github.com/Anandharajan0/customer-sync-engine/internal/migrate"
	"github.com/Anandharajan0/customer-sync-engine/internal/testutil"
)

type testJobArgs struct {
	EventID uuid.UUID `json:"event_id"`
}

func (testJobArgs) Kind() string { return "test.foundation_job" }

func TestFoundationMigrationIdempotencyRLSAndImmutability(t *testing.T) {
	tdb := testutil.SetupTestDB(t)
	ctx := context.Background()

	// 1. Re-running migrations must be idempotent.
	if err := migrate.Run(ctx, tdb.AdminPool); err != nil {
		t.Fatalf("second migrate.Run failed: %v", err)
	}

	// 2. Seed two tenants via app role.
	tenantA := uuid.New()
	tenantB := uuid.New()
	for _, pair := range []struct {
		id   uuid.UUID
		slug string
	}{{tenantA, "acme"}, {tenantB, "globex"}} {
		_, err := tdb.AppPool.Exec(ctx,
			`INSERT INTO tenants (tenant_id, slug, name) VALUES ($1, $2, $3)`,
			pair.id, pair.slug, pair.slug,
		)
		if err != nil {
			t.Fatalf("insert tenant %s: %v", pair.slug, err)
		}
	}

	// 3. Insert an event for Tenant A inside Tenant A RLS context + atomic River InsertTx.
	riverClient, err := river.NewClient(riverpgxv5.New(tdb.AppPool), &river.Config{})
	if err != nil {
		t.Fatalf("new river client: %v", err)
	}

	eventA := uuid.New()
	payloadHash := sha256.Sum256([]byte(`{"amount":100}`))
	err = db.WithTenantTx(ctx, tdb.AppPool, tenantA, func(tx pgx.Tx) error {
		var aggSeq int64
		if err := tx.QueryRow(ctx, `
			INSERT INTO aggregate_heads (tenant_id, aggregate_type, aggregate_id, last_seq)
			VALUES ($1, 'customer', 'cust_1', 1)
			ON CONFLICT (tenant_id, aggregate_type, aggregate_id)
			DO UPDATE SET last_seq = aggregate_heads.last_seq + 1, updated_at = now()
			RETURNING last_seq
		`, tenantA).Scan(&aggSeq); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO events (
				event_id, tenant_id, source, idempotency_key, payload_hash,
				aggregate_type, aggregate_id, agg_seq, event_type, schema_version,
				occurred_at, trace_id, payload
			) VALUES ($1, $2, 'stripe', 'idem_1', $3, 'customer', 'cust_1', $4, 'invoice.paid', 1, $5, 'trace_1', '{"amount":100}'::jsonb)
		`, eventA, tenantA, payloadHash[:], aggSeq, time.Now().UTC()); err != nil {
			return err
		}
		_, err := riverClient.InsertTx(ctx, tx, testJobArgs{EventID: eventA}, nil)
		return err
	})
	if err != nil {
		t.Fatalf("insert tenant A event + river job: %v", err)
	}

	// 4. Tenant B RLS context must see 0 events from Tenant A and be blocked from inserting into Tenant A.
	err = db.WithTenantTx(ctx, tdb.AppPool, tenantB, func(tx pgx.Tx) error {
		var count int
		if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM events`).Scan(&count); err != nil {
			return err
		}
		if count != 0 {
			t.Fatalf("expected 0 events visible under Tenant B RLS, got %d", count)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("tenant B RLS read check failed: %v", err)
	}

	err = db.WithTenantTx(ctx, tdb.AppPool, tenantB, func(tx pgx.Tx) error {
		_, insertErr := tx.Exec(ctx, `
			INSERT INTO events (
				event_id, tenant_id, source, idempotency_key, payload_hash,
				aggregate_type, aggregate_id, agg_seq, event_type, schema_version,
				occurred_at, trace_id, payload
			) VALUES ($1, $2, 'stripe', 'spoof', $3, 'customer', 'cust_1', 2, 'invoice.paid', 1, $4, '', '{}'::jsonb)
		`, uuid.New(), tenantA, payloadHash[:], time.Now().UTC())
		return insertErr
	})
	if err == nil {
		t.Fatal("expected RLS violation inserting Tenant A row from Tenant B session")
	}

	// 5. Immutable ledger: syncit_app cannot UPDATE or DELETE committed events even under Tenant A context.
	err = db.WithTenantTx(ctx, tdb.AppPool, tenantA, func(tx pgx.Tx) error {
		_, updErr := tx.Exec(ctx, `UPDATE events SET event_type = 'tampered' WHERE event_id = $1`, eventA)
		return updErr
	})
	if err == nil {
		t.Fatal("expected UPDATE on events to be denied for syncit_app")
	}

	err = db.WithTenantTx(ctx, tdb.AppPool, tenantA, func(tx pgx.Tx) error {
		_, delErr := tx.Exec(ctx, `DELETE FROM events WHERE event_id = $1`, eventA)
		return delErr
	})
	if err == nil {
		t.Fatal("expected DELETE on events to be denied for syncit_app")
	}

	// 6. Transaction rollback atomicity: forced error after event + river insert must leave zero new rows.
	sentinelErr := errors.New("abort before commit")
	eventRollback := uuid.New()
	err = db.WithTenantTx(ctx, tdb.AppPool, tenantA, func(tx pgx.Tx) error {
		var aggSeq int64
		if err := tx.QueryRow(ctx, `
			INSERT INTO aggregate_heads (tenant_id, aggregate_type, aggregate_id, last_seq)
			VALUES ($1, 'customer', 'cust_1', 1)
			ON CONFLICT (tenant_id, aggregate_type, aggregate_id)
			DO UPDATE SET last_seq = aggregate_heads.last_seq + 1, updated_at = now()
			RETURNING last_seq
		`, tenantA).Scan(&aggSeq); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO events (
				event_id, tenant_id, source, idempotency_key, payload_hash,
				aggregate_type, aggregate_id, agg_seq, event_type, schema_version,
				occurred_at, trace_id, payload
			) VALUES ($1, $2, 'stripe', 'idem_rollback', $3, 'customer', 'cust_1', $4, 'invoice.paid', 1, $5, '', '{}'::jsonb)
		`, eventRollback, tenantA, payloadHash[:], aggSeq, time.Now().UTC()); err != nil {
			return err
		}
		if _, err := riverClient.InsertTx(ctx, tx, testJobArgs{EventID: eventRollback}, nil); err != nil {
			return err
		}
		return sentinelErr
	})
	if !errors.Is(err, sentinelErr) {
		t.Fatalf("expected sentinelErr, got %v", err)
	}

	var eventCount, jobCount int
	var headSeq int64
	_ = db.WithTenantTx(ctx, tdb.AppPool, tenantA, func(tx pgx.Tx) error {
		_ = tx.QueryRow(ctx, `SELECT COUNT(*) FROM events`).Scan(&eventCount)
		_ = tx.QueryRow(ctx, `SELECT last_seq FROM aggregate_heads WHERE aggregate_id = 'cust_1'`).Scan(&headSeq)
		_ = tx.QueryRow(ctx, `SELECT COUNT(*) FROM river_job`).Scan(&jobCount)
		return nil
	})
	if eventCount != 1 || headSeq != 1 || jobCount != 1 {
		t.Fatalf("rollback leaked state: eventCount=%d headSeq=%d jobCount=%d", eventCount, headSeq, jobCount)
	}
}
