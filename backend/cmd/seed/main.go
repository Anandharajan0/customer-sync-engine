package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Anandharajan0/customer-sync-engine/internal/db"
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

	fmt.Printf("Demo Tenant: %s (slug=%s, tenant_id=%s)\n", demoName, demoSlug, tenantID)
	fmt.Println("Workflow Rules Ensured:")
	fmt.Println("  1. demo-score-below-60: score_below < 60 -> slack_alert (requires_approval=false)")
	fmt.Println("  2. demo-risk-tier-critical: risk_tier_critical -> ai_escalation_brief (requires_approval=true)")
	fmt.Println("")
	fmt.Println("Bearer API Key (paste into Control Center UI):")
	fmt.Println(issuedKey.RawKey)
}
