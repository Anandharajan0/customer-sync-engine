package ingestion

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"
)

func TestComputePayloadHashDeterministicAcrossKeyOrderAndWhitespace(t *testing.T) {
	ts := time.Date(2026, 12, 7, 10, 0, 0, 123456000, time.UTC)

	a := Envelope{
		Source:        "stripe",
		EventType:     "invoice.payment_failed",
		AggregateType: "customer",
		AggregateID:   "acct_42",
		OccurredAt:    ts,
		SchemaVersion: 1,
		Payload:       json.RawMessage(`{ "z": 100.50, "a": { "d": true, "c": [1, "x", null] } }`),
	}
	b := Envelope{
		Source:        "stripe",
		EventType:     "invoice.payment_failed",
		AggregateType: "customer",
		AggregateID:   "acct_42",
		OccurredAt:    ts.In(time.FixedZone("IST", 5*3600+30*60)),
		SchemaVersion: 1,
		Payload:       json.RawMessage(`{"a":{"c":[1,"x",null],"d":true},"z":100.50}`),
	}

	h1, err := ComputePayloadHash(a)
	if err != nil {
		t.Fatalf("hash a: %v", err)
	}
	h2, err := ComputePayloadHash(b)
	if err != nil {
		t.Fatalf("hash b: %v", err)
	}
	if !bytes.Equal(h1, h2) {
		t.Fatalf("expected identical hashes across key order/timezone/whitespace, got %x vs %x", h1, h2)
	}

	// Changing a single value must change the digest.
	c := b
	c.Payload = json.RawMessage(`{"a":{"c":[1,"y",null],"d":true},"z":100.50}`)
	h3, err := ComputePayloadHash(c)
	if err != nil {
		t.Fatalf("hash c: %v", err)
	}
	if bytes.Equal(h1, h3) {
		t.Fatal("expected different hash when payload value changes")
	}

	// Changing schema_version must change the digest.
	d := b
	d.SchemaVersion = 2
	h4, err := ComputePayloadHash(d)
	if err != nil {
		t.Fatalf("hash d: %v", err)
	}
	if bytes.Equal(h1, h4) {
		t.Fatal("expected different hash when schema_version changes")
	}
}

func TestCanonicalizeJSONRejectsInvalid(t *testing.T) {
	if _, err := CanonicalizeJSON([]byte(`   `)); err == nil {
		t.Fatal("expected error for empty json")
	}
	if _, err := CanonicalizeJSON([]byte(`{"a":1}{"b":2}`)); err == nil {
		t.Fatal("expected error for trailing json tokens")
	}
}
