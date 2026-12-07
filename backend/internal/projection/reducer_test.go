package projection

import (
	"encoding/json"
	"math/rand"
	"sort"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestOutOfOrderReconciliationMatchesReferenceModel(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)

	ordered := []LedgerEvent{
		{
			EventID:       uuid.New(),
			AggSeq:        1,
			Source:        "hubspot",
			EventType:     "account.created",
			SchemaVersion: 1,
			OccurredAt:    t0,
			Payload:       json.RawMessage(`{"account_name":"Acme","plan_tier":"enterprise","mrr_cents":50000,"seat_count":50}`),
		},
		{
			EventID:       uuid.New(),
			AggSeq:        2,
			Source:        "stripe",
			EventType:     "invoice.payment_failed",
			SchemaVersion: 1,
			OccurredAt:    t0.Add(1 * time.Minute),
			Payload:       json.RawMessage(`{}`),
		},
		{
			EventID:       uuid.New(),
			AggSeq:        3,
			Source:        "stripe",
			EventType:     "invoice.paid",
			SchemaVersion: 1,
			OccurredAt:    t0.Add(5 * time.Minute),
			Payload:       json.RawMessage(`{"mrr_cents":60000}`),
		},
		{
			EventID:       uuid.New(),
			AggSeq:        4,
			Source:        "analytics",
			EventType:     "usage.reported",
			SchemaVersion: 1,
			OccurredAt:    t0.Add(6 * time.Minute),
			Payload:       json.RawMessage(`{"active_users_30d":45}`),
		},
	}

	// Reference model: reduce strictly in occurred_at order.
	refState := CustomerState{AggregateID: "cust_1"}
	var err error
	for _, ev := range ordered {
		refState, err = Reduce(refState, ev, "v1")
		if err != nil {
			t.Fatalf("ref reduce: %v", err)
		}
	}

	// Out-of-order arrival: invoice.paid (t0+5m) arrives BEFORE invoice.payment_failed (t0+1m)!
	outOfOrder := []LedgerEvent{ordered[0], ordered[2], ordered[1], ordered[3]}
	outOfOrder[1].AggSeq = 2
	outOfOrder[2].AggSeq = 3

	oooState := CustomerState{AggregateID: "cust_1"}
	for _, ev := range outOfOrder {
		oooState, err = Reduce(oooState, ev, "v1")
		if err != nil {
			t.Fatalf("ooo reduce: %v", err)
		}
	}

	if oooState.LastPaymentStatus != refState.LastPaymentStatus ||
		oooState.UnresolvedPaymentFailure != refState.UnresolvedPaymentFailure ||
		oooState.MRRCents != refState.MRRCents ||
		oooState.ActiveUsers30d != refState.ActiveUsers30d ||
		oooState.SeatCount != refState.SeatCount ||
		oooState.PlanTier != refState.PlanTier {
		t.Fatalf("out-of-order state diverged from reference model:\n  ooo: %+v\n  ref: %+v", oooState, refState)
	}
	if oooState.OutOfOrderEvents != 1 {
		t.Fatalf("expected 1 out_of_order_events recorded, got %d", oooState.OutOfOrderEvents)
	}
}

func TestSeededModelBasedPermutations(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	for trial := 0; trial < 25; trial++ {
		events := make([]LedgerEvent, 0, 12)
		for i := 0; i < 12; i++ {
			ts := base.Add(time.Duration(i*10+1) * time.Minute)
			var evType, payload string
			switch i % 4 {
			case 0:
				evType = "subscription.updated"
				payload = `{"plan_tier":"growth","mrr_cents":20000,"seat_count":20}`
			case 1:
				evType = "invoice.payment_failed"
				payload = `{}`
			case 2:
				evType = "invoice.paid"
				payload = `{"mrr_cents":25000}`
			case 3:
				evType = "usage.reported"
				payload = `{"active_users_30d":15}`
			}
			events = append(events, LedgerEvent{
				EventID:       uuid.New(),
				Source:        "sim",
				EventType:     evType,
				SchemaVersion: 1,
				OccurredAt:    ts,
				Payload:       json.RawMessage(payload),
			})
		}

		// Independent reference order sorted by OccurredAt
		refEvents := append([]LedgerEvent(nil), events...)
		sort.Slice(refEvents, func(i, j int) bool {
			return refEvents[i].OccurredAt.Before(refEvents[j].OccurredAt)
		})
		ref := CustomerState{AggregateID: "cust_seed"}
		for idx := range refEvents {
			refEvents[idx].AggSeq = int64(idx + 1)
			var err error
			ref, err = Reduce(ref, refEvents[idx], "v1")
			if err != nil {
				t.Fatalf("trial %d ref reduce: %v", trial, err)
			}
		}

		// Random permutation simulating arbitrary webhook delivery order
		perm := append([]LedgerEvent(nil), events...)
		rng.Shuffle(len(perm), func(i, j int) { perm[i], perm[j] = perm[j], perm[i] })
		got := CustomerState{AggregateID: "cust_seed"}
		for idx := range perm {
			perm[idx].AggSeq = int64(idx + 1)
			var err error
			got, err = Reduce(got, perm[idx], "v1")
			if err != nil {
				t.Fatalf("trial %d perm reduce: %v", trial, err)
			}
		}

		if got.LastPaymentStatus != ref.LastPaymentStatus ||
			got.UnresolvedPaymentFailure != ref.UnresolvedPaymentFailure ||
			got.MRRCents != ref.MRRCents ||
			got.ActiveUsers30d != ref.ActiveUsers30d ||
			got.SeatCount != ref.SeatCount {
			t.Fatalf("trial %d permutation diverged:\n  got: %+v\n  ref: %+v", trial, got, ref)
		}
	}
}

func FuzzReduceDoesNotPanic(f *testing.F) {
	f.Add("invoice.paid", `{"mrr_cents":1000}`)
	f.Add("usage.reported", `{"active_users_30d":5,"seat_count":10}`)
	f.Add("bad", `{not-json`)
	f.Add("invoice.payment_failed", `{"__poison":true}`)

	f.Fuzz(func(t *testing.T, eventType, rawPayload string) {
		ev := LedgerEvent{
			EventID:       uuid.New(),
			AggSeq:        1,
			Source:        "fuzz",
			EventType:     eventType,
			SchemaVersion: 1,
			OccurredAt:    time.Now().UTC(),
			Payload:       json.RawMessage(rawPayload),
		}
		_, _ = Reduce(CustomerState{AggregateID: "fuzz"}, ev, "v1")
	})
}
