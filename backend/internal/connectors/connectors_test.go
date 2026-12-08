package connectors

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestVerifyHMACAndNormalizeWebhooks(t *testing.T) {
	secret := "whsec_test_123"
	body := []byte(`{"id":"evt_99","type":"invoice.paid","customer_id":"cust_1","occurred_at":"2026-12-07T10:00:00Z","data":{"mrr_cents":5000}}`)

	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	sig := hex.EncodeToString(mac.Sum(nil))

	if err := VerifyHMACSHA256(secret, body, sig); err != nil {
		t.Fatalf("expected valid hmac, got %v", err)
	}
	if err := VerifyHMACSHA256(secret, body, "deadbeef"); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature, got %v", err)
	}

	for _, src := range []string{"stripe", "hubspot", "salesforce", "slack", "sheets", "analytics"} {
		req, err := NormalizeWebhook(src, body)
		if err != nil {
			t.Fatalf("normalize %s: %v", src, err)
		}
		if req.Source != src || req.IdempotencyKey != "evt_99" || req.AggregateID != "cust_1" {
			t.Fatalf("unexpected normalized %s request: %+v", src, req)
		}
	}
}

func TestDispatcherCircuitBreakerTripsAndRecovers(t *testing.T) {
	var failMode atomic.Bool
	failMode.Store(true)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failMode.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"down"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	cb := NewCircuitBreaker(2, 60*time.Millisecond)
	d := NewDispatcher(time.Second, cb)
	ctx := context.Background()

	// 2 consecutive 500s open the circuit.
	for i := 0; i < 2; i++ {
		if _, err := d.PostJSON(ctx, srv.URL, "tok_1", map[string]string{"a": "b"}); err == nil {
			t.Fatalf("expected 500 error on attempt %d", i+1)
		}
	}

	// Next call fails fast without hitting server.
	if _, err := d.PostJSON(ctx, srv.URL, "tok_1", map[string]string{"a": "b"}); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen, got %v", err)
	}

	// After reset timeout and healthy server, half-open call succeeds and closes breaker.
	time.Sleep(80 * time.Millisecond)
	failMode.Store(false)
	res, err := d.PostJSON(ctx, srv.URL, "tok_1", map[string]string{"a": "b"})
	if err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("expected recovery 200, got res=%+v err=%v", res, err)
	}
}
