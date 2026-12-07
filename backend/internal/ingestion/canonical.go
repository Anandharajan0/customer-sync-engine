package ingestion

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Envelope represents the normalized fields hashed for idempotency conflict detection.
type Envelope struct {
	Source        string
	EventType     string
	AggregateType string
	AggregateID   string
	OccurredAt    time.Time
	SchemaVersion int
	Payload       json.RawMessage
}

// ComputePayloadHash returns a deterministic SHA-256 digest over the normalized envelope
// and canonicalized JSON payload (sorted object keys, insignificant whitespace stripped).
func ComputePayloadHash(env Envelope) ([]byte, error) {
	canonPayload, err := CanonicalizeJSON(env.Payload)
	if err != nil {
		return nil, fmt.Errorf("canonicalize payload: %w", err)
	}

	h := sha256.New()
	writeField := func(s string) {
		var lenBuf [8]byte
		n := len(s)
		for i := 7; i >= 0; i-- {
			lenBuf[i] = byte(n)
			n >>= 8
		}
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write([]byte(s))
	}

	writeField(strings.TrimSpace(env.Source))
	writeField(strings.TrimSpace(env.EventType))
	writeField(strings.TrimSpace(env.AggregateType))
	writeField(strings.TrimSpace(env.AggregateID))
	writeField(env.OccurredAt.UTC().Format(time.RFC3339Nano))
	writeField(strconv.Itoa(env.SchemaVersion))
	_, _ = h.Write(canonPayload)

	sum := h.Sum(nil)
	return sum, nil
}

// CanonicalizeJSON parses raw JSON (preserving numbers via json.Number) and emits
// compact JSON with lexicographically sorted object keys at every nesting level.
func CanonicalizeJSON(raw []byte) ([]byte, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, fmt.Errorf("empty json payload")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("decode json: %w", err)
	}
	if dec.More() {
		return nil, fmt.Errorf("unexpected trailing json tokens")
	}

	var buf bytes.Buffer
	if err := writeCanonicalValue(&buf, v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func writeCanonicalValue(buf *bytes.Buffer, v any) error {
	switch val := v.(type) {
	case nil:
		buf.WriteString("null")
	case bool:
		if val {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case json.Number:
		buf.WriteString(val.String())
	case string:
		b, err := json.Marshal(val)
		if err != nil {
			return err
		}
		buf.Write(b)
	case []any:
		buf.WriteByte('[')
		for i, elem := range val {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeCanonicalValue(buf, elem); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(val))
		for k := range val {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			kb, err := json.Marshal(k)
			if err != nil {
				return err
			}
			buf.Write(kb)
			buf.WriteByte(':')
			if err := writeCanonicalValue(buf, val[k]); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	default:
		return fmt.Errorf("unsupported json value type %T", v)
	}
	return nil
}
