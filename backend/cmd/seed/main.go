package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"github.com/Anandharajan0/customer-sync-engine/internal/db"
	"github.com/Anandharajan0/customer-sync-engine/internal/ingestion"
	"github.com/Anandharajan0/customer-sync-engine/internal/observability"
	"github.com/Anandharajan0/customer-sync-engine/internal/tenant"
)

const (
	demoSlug = "demo-tenant"
	demoName = "Demo Tenant"
)

type seedRule struct {
	name             string
	conditionType    string
	threshold        int
	actionKind       string
	requiresApproval bool
}

func main() {
	withDemoEvents := flag.Bool("with-demo-events", false, "Ingest sample customer lifecycle events into the demo tenant")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger := observability.NewLogger("syncit-seed", os.Getenv("SYNCIT_LOG_LEVEL"))

	dbURL := os.Getenv("SYNCIT_ADMIN_DATABASE_URL")
	if dbURL == "" {
		dbURL = os.Getenv("SYNCIT_DATABASE_URL")
	}
	if dbURL == "" {
		logger.Error("SYNCIT_ADMIN_DATABASE_URL or SYNCIT_DATABASE_URL is required")
		os.Exit(1)
	}

	pool, err := db.NewPool(ctx, dbURL, 1, 4)
	if err != nil {
		logger.Error("connect database failed", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	var tenantID uuid.UUID
	err = pool.QueryRow(ctx, `SELECT tenant_id FROM tenants WHERE slug = $1`, demoSlug).Scan(&tenantID)
	if errors.Is(err, pgx.ErrNoRows) {
		tnt, createErr := tenant.CreateTenant(ctx, pool, demoSlug, demoName)
		if createErr != nil {
			logger.Error("create demo tenant failed", "error", createErr)
			os.Exit(1)
		}
		tenantID = tnt.TenantID
	} else if err != nil {
		logger.Error("lookup demo tenant failed", "error", err)
		os.Exit(1)
	}

	issuedKey, err := tenant.IssueAPIKey(ctx, pool, tenantID, "demo-control-center")
	if err != nil {
		logger.Error("issue demo api key failed", "error", err)
		os.Exit(1)
	}

	rules := []seedRule{
		{
			name:             "demo-score-below-60",
			conditionType:    "score_below",
			threshold:        60,
			actionKind:       "slack_alert",
			requiresApproval: false,
		},
		{
			name:             "demo-risk-tier-critical",
			conditionType:    "risk_tier_critical",
			threshold:        0,
			actionKind:       "ai_escalation_brief",
			requiresApproval: true,
		},
	}

	if err := db.WithTenantTx(ctx, pool, tenantID, func(tx pgx.Tx) error {
		for _, r := range rules {
			var exists bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM workflow_rules WHERE name = $1)`, r.name).Scan(&exists); err != nil {
				return fmt.Errorf("check workflow rule %s: %w", r.name, err)
			}
			if exists {
				continue
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO workflow_rules (rule_id, tenant_id, name, condition_type, threshold, action_kind, requires_approval, enabled)
				VALUES ($1, $2, $3, $4, $5, $6, $7, true)
			`, uuid.New(), tenantID, r.name, r.conditionType, r.threshold, r.actionKind, r.requiresApproval); err != nil {
				return fmt.Errorf("insert workflow rule %s: %w", r.name, err)
			}
		}
		return nil
	}); err != nil {
		logger.Error("seed workflow rules failed", "error", err)
		os.Exit(1)
	}

	var ingestedNew, ingestedDup int
	if *withDemoEvents {
		rc, err := river.NewClient(riverpgxv5.New(pool), &river.Config{})
		if err != nil {
			logger.Error("create river client for demo events failed", "error", err)
			os.Exit(1)
		}
		ingestor := ingestion.NewService(pool, rc, 16, ingestion.FaultHooks{})
		baseTime := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

		demoEvents := []ingestion.IngestRequest{
			{
				TenantID:       tenantID,
				Source:         "salesforce",
				IdempotencyKey: "demo_v1_lin_1",
				EventType:      "account.created",
				AggregateType:  "customer",
				AggregateID:    "cust_linear_org",
				OccurredAt:     baseTime,
				SchemaVersion:  1,
				TraceID:        "trace-demo-lin-1",
				Payload:        json.RawMessage(`{"account_name":"Linear","plan_tier":"enterprise","seat_count":50,"active_users_30d":46,"mrr_cents":120000}`),
			},
			{
				TenantID:       tenantID,
				Source:         "stripe",
				IdempotencyKey: "demo_v1_lin_2",
				EventType:      "invoice.paid",
				AggregateType:  "customer",
				AggregateID:    "cust_linear_org",
				OccurredAt:     baseTime.Add(24 * time.Hour),
				SchemaVersion:  1,
				TraceID:        "trace-demo-lin-2",
				Payload:        json.RawMessage(`{"mrr_cents":120000}`),
			},
			{
				TenantID:       tenantID,
				Source:         "salesforce",
				IdempotencyKey: "demo_v1_fig_1",
				EventType:      "account.created",
				AggregateType:  "customer",
				AggregateID:    "cust_figma_team",
				OccurredAt:     baseTime,
				SchemaVersion:  1,
				TraceID:        "trace-demo-fig-1",
				Payload:        json.RawMessage(`{"account_name":"Figma Design Ops","plan_tier":"enterprise","seat_count":40,"active_users_30d":35,"mrr_cents":95000}`),
			},
			{
				TenantID:       tenantID,
				Source:         "stripe",
				IdempotencyKey: "demo_v1_fig_2",
				EventType:      "invoice.paid",
				AggregateType:  "customer",
				AggregateID:    "cust_figma_team",
				OccurredAt:     baseTime.Add(24 * time.Hour),
				SchemaVersion:  1,
				TraceID:        "trace-demo-fig-2",
				Payload:        json.RawMessage(`{"mrr_cents":95000}`),
			},
			{
				TenantID:       tenantID,
				Source:         "analytics",
				IdempotencyKey: "demo_v1_fig_3",
				EventType:      "usage.reported",
				AggregateType:  "customer",
				AggregateID:    "cust_figma_team",
				OccurredAt:     baseTime.Add(48 * time.Hour),
				SchemaVersion:  1,
				TraceID:        "trace-demo-fig-3",
				Payload:        json.RawMessage(`{"active_users_30d":4}`),
			},
			{
				TenantID:       tenantID,
				Source:         "stripe",
				IdempotencyKey: "demo_v1_fig_4",
				EventType:      "invoice.payment_failed",
				AggregateType:  "customer",
				AggregateID:    "cust_figma_team",
				OccurredAt:     baseTime.Add(60 * time.Hour),
				SchemaVersion:  1,
				TraceID:        "trace-demo-fig-4",
				Payload:        json.RawMessage(`{"mrr_cents":95000}`),
			},
			{
				TenantID:       tenantID,
				Source:         "slack",
				IdempotencyKey: "demo_v1_fig_5",
				EventType:      "support.escalation_opened",
				AggregateType:  "customer",
				AggregateID:    "cust_figma_team",
				OccurredAt:     baseTime.Add(66 * time.Hour),
				SchemaVersion:  1,
				TraceID:        "trace-demo-fig-5",
				Payload:        json.RawMessage(`{"open_escalations":2}`),
			},
		}

		for _, ev := range demoEvents {
			rec, ingestErr := ingestor.Ingest(ctx, ev)
			if ingestErr != nil {
				logger.Error("ingest demo event failed", "idempotency_key", ev.IdempotencyKey, "error", ingestErr)
				os.Exit(1)
			}
			if rec.Status == ingestion.StatusAccepted {
				ingestedNew++
			} else {
				ingestedDup++
			}
		}
	}

	fmt.Printf("Demo Tenant: %s (slug=%s, tenant_id=%s)\n", demoName, demoSlug, tenantID)
	fmt.Println("Workflow Rules Ensured:")
	fmt.Println("  1. demo-score-below-60: score_below < 60 -> slack_alert (requires_approval=false)")
	fmt.Println("  2. demo-risk-tier-critical: risk_tier_critical -> ai_escalation_brief (requires_approval=true)")
	if *withDemoEvents {
		fmt.Printf("Demo Events Seeded: accepted=%d duplicate_suppressed=%d (run cmd/worker to project & trigger workflows)\n", ingestedNew, ingestedDup)
	}
	fmt.Println("")
	fmt.Println("Bearer API Key (paste into Control Center UI):")
	fmt.Println(issuedKey.RawKey)
}
