package projection

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
)

func BenchmarkReduceEvent(b *testing.B) {
	ev := LedgerEvent{
		EventID:       uuid.New(),
		AggSeq:        1,
		Source:        "stripe",
		EventType:     "invoice.paid",
		SchemaVersion: 1,
		OccurredAt:    time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC),
		Payload:       json.RawMessage(`{"mrr_cents":45000,"plan_tier":"enterprise","seat_count":30}`),
	}
	state := CustomerState{AggregateID: "bench_cust"}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ev.AggSeq = int64(i + 1)
		ev.OccurredAt = ev.OccurredAt.Add(time.Millisecond)
		var err error
		state, err = Reduce(state, ev, "v1")
		if err != nil {
			b.Fatal(err)
		}
	}
}
