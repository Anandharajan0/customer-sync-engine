package ai

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"

	"github.com/Anandharajan0/customer-sync-engine/internal/intelligence"
	"github.com/Anandharajan0/customer-sync-engine/internal/projection"
)

var (
	// ErrBudgetExceeded rejects AI execution when token or cost ceilings are exceeded.
	ErrBudgetExceeded = errors.New("ai token or cost budget exceeded")
	// ErrSchemaViolation rejects AI outputs failing strict JSON schema or citation grounding.
	ErrSchemaViolation = errors.New("ai output failed schema or citation validation")
)

// Policy configures strict guardrails for controlled AI agent execution.
type Policy struct {
	MaxTokens       int
	MaxCostMicros   int64
	RequireApproval bool
}

// EscalationBrief is the strictly validated structured output produced by the AI agent.
type EscalationBrief struct {
	Summary           string   `json:"summary"`
	Severity          string   `json:"severity"`
	RecommendedAction string   `json:"recommended_action"`
	EvidenceCitations []string `json:"evidence_citations"`
}

// ModelProvider abstracts deterministic local/mocked or remote LLM completion.
type ModelProvider interface {
	Name() string
	Complete(ctx context.Context, prompt string) (rawJSON string, tokensUsed int, costMicros int64, err error)
}

// DeterministicBriefProvider is a safe built-in provider for offline tests and demos.
type DeterministicBriefProvider struct{}

func (DeterministicBriefProvider) Name() string { return "syncit-deterministic-brief-v1" }

func (DeterministicBriefProvider) Complete(_ context.Context, prompt string) (string, int, int64, error) {
	var in struct {
		AggregateID string      `json:"aggregate_id"`
		Score       int         `json:"score"`
		RiskTier    string      `json:"risk_tier"`
		EvidenceIDs []uuid.UUID `json:"evidence_ids"`
	}
	if err := json.Unmarshal([]byte(prompt), &in); err != nil {
		return "", 0, 0, err
	}
	cites := make([]string, 0, len(in.EvidenceIDs))
	for _, id := range in.EvidenceIDs {
		cites = append(cites, id.String())
	}
	brief := EscalationBrief{
		Summary:           fmt.Sprintf("Account %s entered %s tier (score=%d) based on %d verified ledger events.", in.AggregateID, in.RiskTier, in.Score, len(cites)),
		Severity:          in.RiskTier,
		RecommendedAction: "Notify account CSM in Slack and schedule executive billing/adoption check-in.",
		EvidenceCitations: cites,
	}
	b, _ := json.Marshal(brief)
	return string(b), 120, 40, nil
}

// RunResult captures the audited AI execution outcome.
type RunResult struct {
	ModelName      string
	TokensUsed     int
	CostMicros     int64
	Brief          EscalationBrief
	ApprovalStatus string
}

// ExecuteGuardedBrief runs the AI provider inside budget, schema, and citation-grounding guardrails.
func ExecuteGuardedBrief(ctx context.Context, provider ModelProvider, policy Policy, state projection.CustomerState, health intelligence.HealthResult) (RunResult, error) {
	promptBytes, _ := json.Marshal(map[string]any{
		"aggregate_id": state.AggregateID,
		"score":        health.Score,
		"risk_tier":    health.RiskTier,
		"factors":      health.Explanation.Factors,
		"evidence_ids": health.EvidenceEventIDs,
	})

	raw, tokens, cost, err := provider.Complete(ctx, string(promptBytes))
	if err != nil {
		return RunResult{}, fmt.Errorf("ai provider completion: %w", err)
	}
	if policy.MaxTokens > 0 && tokens > policy.MaxTokens {
		return RunResult{}, fmt.Errorf("%w: used %d > max %d", ErrBudgetExceeded, tokens, policy.MaxTokens)
	}
	if policy.MaxCostMicros > 0 && cost > policy.MaxCostMicros {
		return RunResult{}, fmt.Errorf("%w: cost %d > max %d", ErrBudgetExceeded, cost, policy.MaxCostMicros)
	}

	var brief EscalationBrief
	if err := json.Unmarshal([]byte(raw), &brief); err != nil {
		return RunResult{}, fmt.Errorf("%w: invalid json: %v", ErrSchemaViolation, err)
	}
	if strings.TrimSpace(brief.Summary) == "" || strings.TrimSpace(brief.RecommendedAction) == "" {
		return RunResult{}, fmt.Errorf("%w: summary and recommended_action are required", ErrSchemaViolation)
	}
	switch brief.Severity {
	case "healthy", "watch", "at_risk", "critical":
	default:
		return RunResult{}, fmt.Errorf("%w: invalid severity %q", ErrSchemaViolation, brief.Severity)
	}
	if len(brief.EvidenceCitations) == 0 {
		return RunResult{}, fmt.Errorf("%w: at least one evidence citation is required", ErrSchemaViolation)
	}

	allowed := make(map[string]bool, len(health.EvidenceEventIDs))
	for _, id := range health.EvidenceEventIDs {
		allowed[id.String()] = true
	}
	for _, cite := range brief.EvidenceCitations {
		if !allowed[cite] {
			return RunResult{}, fmt.Errorf("%w: ungrounded citation %q", ErrSchemaViolation, cite)
		}
	}

	approval := "approved"
	if policy.RequireApproval {
		approval = "pending_approval"
	}

	return RunResult{
		ModelName:      provider.Name(),
		TokensUsed:     tokens,
		CostMicros:     cost,
		Brief:          brief,
		ApprovalStatus: approval,
	}, nil
}
