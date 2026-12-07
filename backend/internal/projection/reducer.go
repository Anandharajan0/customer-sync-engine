package projection

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// ErrPoisonEvent marks an event whose payload or semantics are permanently invalid
// and cannot succeed on retry.
var ErrPoisonEvent = errors.New("poison event")

// LedgerEvent is the immutable event record consumed by deterministic reducers.
type LedgerEvent struct {
	EventID       uuid.UUID
	LedgerSeq     int64
	AggSeq        int64
	Source        string
	EventType     string
	SchemaVersion int
	OccurredAt    time.Time
	Payload       json.RawMessage
}

// Watermark orders domain updates deterministically by (occurred_at, agg_seq).
type Watermark struct {
	OccurredAt time.Time `json:"occurred_at"`
	AggSeq     int64     `json:"agg_seq"`
}

func (w Watermark) Before(other Watermark) bool {
	if w.OccurredAt.IsZero() {
		return true
	}
	if !w.OccurredAt.Equal(other.OccurredAt) {
		return w.OccurredAt.Before(other.OccurredAt)
	}
	return w.AggSeq < other.AggSeq
}

// CustomerState is the deterministic projected state for a customer aggregate.
type CustomerState struct {
	AggregateID              string    `json:"aggregate_id"`
	AccountName              string    `json:"account_name,omitempty"`
	PlanTier                 string    `json:"plan_tier,omitempty"`
	MRRCents                 int64     `json:"mrr_cents"`
	SeatCount                int       `json:"seat_count"`
	ActiveUsers30d           int       `json:"active_users_30d"`
	LastPaymentStatus        string    `json:"last_payment_status,omitempty"`
	UnresolvedPaymentFailure bool      `json:"unresolved_payment_failure"`
	FailedPaymentsTotal      int       `json:"failed_payments_total"`
	OpenEscalations          int       `json:"open_escalations"`
	TotalEvents              int       `json:"total_events"`
	OutOfOrderEvents         int       `json:"out_of_order_events"`
	LastAppliedAggSeq        int64     `json:"last_applied_agg_seq"`
	MaxOccurredAt            time.Time `json:"max_occurred_at,omitempty"`

	// Per-attribute causal watermarks guarantee LWW convergence across out-of-order arrivals.
	AccountNameWatermark Watermark `json:"account_name_watermark"`
	PlanWatermark        Watermark `json:"plan_watermark"`
	MRRWatermark         Watermark `json:"mrr_watermark"`
	SeatWatermark        Watermark `json:"seat_watermark"`
	PaymentWatermark     Watermark `json:"payment_watermark"`
	ActiveUsersWatermark Watermark `json:"active_users_watermark"`
	EscalationWatermark  Watermark `json:"escalation_watermark"`

	RecentEvidenceIDs []uuid.UUID `json:"recent_evidence_ids,omitempty"`
}

// Reduce applies a single LedgerEvent onto state deterministically according to reducerVersion.
func Reduce(state CustomerState, ev LedgerEvent, reducerVersion string) (CustomerState, error) {
	if reducerVersion == "" {
		reducerVersion = "v1"
	}
	if reducerVersion != "v1" && reducerVersion != "v2" {
		return state, fmt.Errorf("%w: unsupported reducer_version %q", ErrPoisonEvent, reducerVersion)
	}

	var body map[string]any
	if err := json.Unmarshal(ev.Payload, &body); err != nil {
		return state, fmt.Errorf("%w: invalid json payload: %v", ErrPoisonEvent, err)
	}
	if poison, _ := body["__poison"].(bool); poison {
		return state, fmt.Errorf("%w: explicit poison payload marker", ErrPoisonEvent)
	}

	next := state
	next.TotalEvents++
	if !next.MaxOccurredAt.IsZero() && ev.OccurredAt.Before(next.MaxOccurredAt) {
		next.OutOfOrderEvents++
	}
	if next.MaxOccurredAt.IsZero() || ev.OccurredAt.After(next.MaxOccurredAt) {
		next.MaxOccurredAt = ev.OccurredAt.UTC()
	}
	next.LastAppliedAggSeq = ev.AggSeq
	next.RecentEvidenceIDs = appendBoundedEvidence(next.RecentEvidenceIDs, ev.EventID, 20)

	wm := Watermark{OccurredAt: ev.OccurredAt.UTC(), AggSeq: ev.AggSeq}

	applyAttrUpdates := func() {
		if name, ok := strField(body, "account_name"); ok && next.AccountNameWatermark.Before(wm) {
			next.AccountName = name
			next.AccountNameWatermark = wm
		}
		if tier, ok := strField(body, "plan_tier"); ok && next.PlanWatermark.Before(wm) {
			next.PlanTier = tier
			next.PlanWatermark = wm
		}
		if mrr, ok := int64Field(body, "mrr_cents"); ok && mrr >= 0 && next.MRRWatermark.Before(wm) {
			next.MRRCents = mrr
			next.MRRWatermark = wm
		}
		if seats, ok := intField(body, "seat_count"); ok && seats >= 0 && next.SeatWatermark.Before(wm) {
			next.SeatCount = seats
			next.SeatWatermark = wm
		}
		if active, ok := intField(body, "active_users_30d"); ok && active >= 0 && next.ActiveUsersWatermark.Before(wm) {
			next.ActiveUsers30d = active
			next.ActiveUsersWatermark = wm
		}
	}

	switch ev.EventType {
	case "account.created", "account.updated", "deal.updated", "subscription.updated", "usage.reported":
		applyAttrUpdates()

	case "invoice.paid":
		applyAttrUpdates()
		if next.PaymentWatermark.Before(wm) {
			next.LastPaymentStatus = "paid"
			next.UnresolvedPaymentFailure = false
			next.PaymentWatermark = wm
		}

	case "invoice.payment_failed":
		next.FailedPaymentsTotal++
		applyAttrUpdates()
		if next.PaymentWatermark.Before(wm) {
			next.LastPaymentStatus = "failed"
			next.UnresolvedPaymentFailure = true
			next.PaymentWatermark = wm
		}

	case "support.escalation_opened":
		if next.EscalationWatermark.Before(wm) {
			if cnt, ok := intField(body, "open_escalations"); ok && cnt >= 0 {
				next.OpenEscalations = cnt
			} else {
				next.OpenEscalations++
			}
			next.EscalationWatermark = wm
		}

	case "support.escalation_resolved":
		if next.EscalationWatermark.Before(wm) {
			if cnt, ok := intField(body, "open_escalations"); ok && cnt >= 0 {
				next.OpenEscalations = cnt
			} else if next.OpenEscalations > 0 {
				next.OpenEscalations--
			}
			next.EscalationWatermark = wm
		}

	default:
		if reducerVersion == "v2" {
			applyAttrUpdates()
		}
	}

	return next, nil
}

func appendBoundedEvidence(existing []uuid.UUID, id uuid.UUID, max int) []uuid.UUID {
	out := make([]uuid.UUID, 0, len(existing)+1)
	out = append(out, existing...)
	out = append(out, id)
	if len(out) > max {
		out = out[len(out)-max:]
	}
	return out
}

func strField(m map[string]any, key string) (string, bool) {
	v, ok := m[key]
	if !ok {
		return "", false
	}
	s, ok := v.(string)
	return s, ok && s != ""
}

func intField(m map[string]any, key string) (int, bool) {
	v, ok := int64Field(m, key)
	return int(v), ok
}

func int64Field(m map[string]any, key string) (int64, bool) {
	v, ok := m[key]
	if !ok {
		return 0, false
	}
	switch num := v.(type) {
	case float64:
		return int64(num), true
	case int64:
		return num, true
	case int:
		return int64(num), true
	case json.Number:
		parsed, err := num.Int64()
		return parsed, err == nil
	default:
		return 0, false
	}
}
