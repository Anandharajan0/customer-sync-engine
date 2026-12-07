package connectors

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/Anandharajan0/customer-sync-engine/internal/ingestion"
)

var (
	// ErrInvalidSignature indicates failed webhook HMAC verification.
	ErrInvalidSignature = errors.New("invalid webhook signature")
	// ErrCircuitOpen indicates the outbound connector circuit breaker is open.
	ErrCircuitOpen = errors.New("connector circuit breaker open")
)

// VerifyHMACSHA256 verifies a hex-encoded HMAC-SHA256 signature in constant time.
func VerifyHMACSHA256(secret string, payload []byte, signatureHex string) error {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)
	expected := mac.Sum(nil)

	got, err := hex.DecodeString(signatureHex)
	if err != nil || !hmac.Equal(expected, got) {
		return ErrInvalidSignature
	}
	return nil
}

// NormalizeWebhook translates source-specific payloads (stripe, hubspot, salesforce, slack, sheets, analytics)
// into Syncit's canonical IngestRequest envelope.
func NormalizeWebhook(source string, raw []byte) (ingestion.IngestRequest, error) {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return ingestion.IngestRequest{}, fmt.Errorf("decode %s webhook: %w", source, err)
	}

	str := func(k string) string {
		if v, ok := m[k].(string); ok {
			return v
		}
		return ""
	}

	occurredAt := time.Now().UTC()
	if ts := str("occurred_at"); ts != "" {
		if parsed, err := time.Parse(time.RFC3339, ts); err == nil {
			occurredAt = parsed.UTC()
		}
	}

	switch source {
	case "stripe", "hubspot", "salesforce", "slack", "sheets", "analytics":
		idKey := str("id")
		if idKey == "" {
			idKey = str("idempotency_key")
		}
		evType := str("type")
		if evType == "" {
			evType = str("event_type")
		}
		aggID := str("customer_id")
		if aggID == "" {
			aggID = str("aggregate_id")
		}
		dataBytes, _ := json.Marshal(m)
		if sub, ok := m["data"].(map[string]any); ok {
			dataBytes, _ = json.Marshal(sub)
		}
		return ingestion.IngestRequest{
			Source:         source,
			IdempotencyKey: idKey,
			EventType:      evType,
			AggregateType:  "customer",
			AggregateID:    aggID,
			OccurredAt:     occurredAt,
			SchemaVersion:  1,
			Payload:        dataBytes,
		}, nil
	default:
		return ingestion.IngestRequest{}, fmt.Errorf("unsupported connector source %q", source)
	}
}

// CircuitBreaker guards outbound external API calls against cascading failure.
type CircuitBreaker struct {
	mu           sync.Mutex
	failures     int
	threshold    int
	openUntil    time.Time
	resetTimeout time.Duration
}

// NewCircuitBreaker creates a breaker tripping after threshold consecutive failures.
func NewCircuitBreaker(threshold int, resetTimeout time.Duration) *CircuitBreaker {
	if threshold < 1 {
		threshold = 3
	}
	if resetTimeout <= 0 {
		resetTimeout = 30 * time.Second
	}
	return &CircuitBreaker{threshold: threshold, resetTimeout: resetTimeout}
}

func (cb *CircuitBreaker) Allow(now time.Time) bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.failures < cb.threshold {
		return true
	}
	return !now.Before(cb.openUntil)
}

func (cb *CircuitBreaker) RecordSuccess() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.failures = 0
	cb.openUntil = time.Time{}
}

func (cb *CircuitBreaker) RecordFailure(now time.Time) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.failures++
	if cb.failures >= cb.threshold {
		cb.openUntil = now.Add(cb.resetTimeout)
	}
}

// OutboundResult captures the receipt from an external API dispatch (at-least-once semantics).
type OutboundResult struct {
	StatusCode int             `json:"status_code"`
	Body       json.RawMessage `json:"body"`
}

// Dispatcher sends idempotency-headered requests to an external endpoint behind a circuit breaker.
type Dispatcher struct {
	client  *http.Client
	breaker *CircuitBreaker
}

// NewDispatcher creates a timeout-bounded HTTP dispatcher with circuit breaker protection.
func NewDispatcher(timeout time.Duration, breaker *CircuitBreaker) *Dispatcher {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	if breaker == nil {
		breaker = NewCircuitBreaker(3, 10*time.Second)
	}
	return &Dispatcher{
		client:  &http.Client{Timeout: timeout},
		breaker: breaker,
	}
}

// PostJSON sends a JSON payload with an Idempotency-Key header and updates circuit breaker state.
func (d *Dispatcher) PostJSON(ctx context.Context, url, idempotencyToken string, payload any) (OutboundResult, error) {
	now := time.Now()
	if !d.breaker.Allow(now) {
		return OutboundResult{}, ErrCircuitOpen
	}

	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return OutboundResult{}, fmt.Errorf("marshal outbound payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bodyBytes))
	if err != nil {
		return OutboundResult{}, fmt.Errorf("build outbound request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", idempotencyToken)

	resp, err := d.client.Do(req)
	if err != nil {
		d.breaker.RecordFailure(time.Now())
		return OutboundResult{}, fmt.Errorf("execute outbound post: %w", err)
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests {
		d.breaker.RecordFailure(time.Now())
		return OutboundResult{StatusCode: resp.StatusCode}, fmt.Errorf("external endpoint status %d: %s", resp.StatusCode, string(respBody))
	}
	if resp.StatusCode >= 400 {
		return OutboundResult{StatusCode: resp.StatusCode}, fmt.Errorf("external endpoint rejected %d: %s", resp.StatusCode, string(respBody))
	}

	d.breaker.RecordSuccess()
	if !json.Valid(respBody) || len(bytes.TrimSpace(respBody)) == 0 {
		respBody = []byte(`{"ok":true}`)
	}
	return OutboundResult{StatusCode: resp.StatusCode, Body: respBody}, nil
}
