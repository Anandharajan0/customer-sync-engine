package intelligence

import (
	"fmt"

	"github.com/google/uuid"

	"github.com/Anandharajan0/customer-sync-engine/internal/projection"
)

// RiskTier classifies customer health cleanly for alerting and workflows.
type RiskTier string

const (
	RiskHealthy  RiskTier = "healthy"
	RiskWatch    RiskTier = "watch"
	RiskAtRisk   RiskTier = "at_risk"
	RiskCritical RiskTier = "critical"
)

// ScoreFactor documents a single deterministic contribution to the final health score.
type ScoreFactor struct {
	Name             string      `json:"name"`
	Delta            int         `json:"delta"`
	ObservedValue    string      `json:"observed_value"`
	Rule             string      `json:"rule"`
	EvidenceEventIDs []uuid.UUID `json:"evidence_event_ids,omitempty"`
}

// Explanation provides full auditability for every automated score and workflow trigger.
type Explanation struct {
	BaseScore      int           `json:"base_score"`
	FinalScore     int           `json:"final_score"`
	ScorerVersion  string        `json:"scorer_version"`
	ReducerVersion string        `json:"reducer_version"`
	Factors        []ScoreFactor `json:"factors"`
}

// HealthResult combines the bounded [0..100] score, risk tier, and structured explanation.
type HealthResult struct {
	Score            int         `json:"score"`
	RiskTier         RiskTier    `json:"risk_tier"`
	Explanation      Explanation `json:"explanation"`
	EvidenceEventIDs []uuid.UUID `json:"evidence_event_ids"`
}

// Score deterministically computes a customer's health score and explainable evidence lineage.
func Score(state projection.CustomerState, scorerVersion, reducerVersion string) (HealthResult, error) {
	if scorerVersion == "" {
		scorerVersion = "v1"
	}
	if reducerVersion == "" {
		reducerVersion = "v1"
	}

	base := 100
	score := base
	var factors []ScoreFactor
	evidence := append([]uuid.UUID(nil), state.RecentEvidenceIDs...)

	switch scorerVersion {
	case "v1":
		if state.UnresolvedPaymentFailure {
			score -= 35
			factors = append(factors, ScoreFactor{
				Name:             "unresolved_payment_failure",
				Delta:            -35,
				ObservedValue:    state.LastPaymentStatus,
				Rule:             "unresolved_payment_failure == true -> -35",
				EvidenceEventIDs: evidence,
			})
		}
		if state.FailedPaymentsTotal > 0 {
			penalty := minInt(state.FailedPaymentsTotal*10, 25)
			score -= penalty
			factors = append(factors, ScoreFactor{
				Name:          "historical_failed_payments",
				Delta:         -penalty,
				ObservedValue: fmt.Sprintf("%d", state.FailedPaymentsTotal),
				Rule:          "-10 per failed payment (cap -25)",
			})
		}
		if state.SeatCount > 0 {
			util := float64(state.ActiveUsers30d) / float64(state.SeatCount)
			if util < 0.30 {
				score -= 20
				factors = append(factors, ScoreFactor{
					Name:          "low_seat_utilization",
					Delta:         -20,
					ObservedValue: fmt.Sprintf("%.2f (%d/%d)", util, state.ActiveUsers30d, state.SeatCount),
					Rule:          "utilization < 0.30 -> -20",
				})
			}
		}
		if state.OpenEscalations > 0 {
			penalty := minInt(state.OpenEscalations*10, 20)
			score -= penalty
			factors = append(factors, ScoreFactor{
				Name:          "open_escalations",
				Delta:         -penalty,
				ObservedValue: fmt.Sprintf("%d", state.OpenEscalations),
				Rule:          "-10 per open escalation (cap -20)",
			})
		}
		if state.PlanTier == "enterprise" {
			score += 5
			factors = append(factors, ScoreFactor{
				Name:          "enterprise_commitment",
				Delta:         5,
				ObservedValue: "enterprise",
				Rule:          "enterprise tier -> +5",
			})
		}

	case "v2":
		if state.UnresolvedPaymentFailure {
			score -= 40
			factors = append(factors, ScoreFactor{
				Name:             "unresolved_payment_failure",
				Delta:            -40,
				ObservedValue:    state.LastPaymentStatus,
				Rule:             "v2 stricter unresolved payment penalty -> -40",
				EvidenceEventIDs: evidence,
			})
		}
		if state.SeatCount > 0 {
			util := float64(state.ActiveUsers30d) / float64(state.SeatCount)
			if util < 0.50 {
				penalty := int((0.50 - util) * 50)
				if penalty > 0 {
					score -= penalty
					factors = append(factors, ScoreFactor{
						Name:          "continuous_utilization_gap",
						Delta:         -penalty,
						ObservedValue: fmt.Sprintf("%.2f (%d/%d)", util, state.ActiveUsers30d, state.SeatCount),
						Rule:          "utilization < 0.50 -> proportional penalty",
					})
				}
			} else if util >= 0.85 {
				score += 8
				factors = append(factors, ScoreFactor{
					Name:          "expansion_utilization_signal",
					Delta:         8,
					ObservedValue: fmt.Sprintf("%.2f (%d/%d)", util, state.ActiveUsers30d, state.SeatCount),
					Rule:          "utilization >= 0.85 -> +8 expansion readiness",
				})
			}
		}
		if state.OpenEscalations > 0 {
			penalty := minInt(state.OpenEscalations*12, 30)
			score -= penalty
			factors = append(factors, ScoreFactor{
				Name:          "open_escalations",
				Delta:         -penalty,
				ObservedValue: fmt.Sprintf("%d", state.OpenEscalations),
				Rule:          "v2 escalation weight -12 each (cap -30)",
			})
		}

	default:
		return HealthResult{}, fmt.Errorf("unsupported scorer_version %q", scorerVersion)
	}

	if score < 0 {
		score = 0
	}
	if score > 100 {
		score = 100
	}

	return HealthResult{
		Score:    score,
		RiskTier: classifyTier(score),
		Explanation: Explanation{
			BaseScore:      base,
			FinalScore:     score,
			ScorerVersion:  scorerVersion,
			ReducerVersion: reducerVersion,
			Factors:        factors,
		},
		EvidenceEventIDs: evidence,
	}, nil
}

func classifyTier(score int) RiskTier {
	switch {
	case score >= 75:
		return RiskHealthy
	case score >= 50:
		return RiskWatch
	case score >= 25:
		return RiskAtRisk
	default:
		return RiskCritical
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
