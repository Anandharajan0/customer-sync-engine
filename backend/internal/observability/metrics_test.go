package observability

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestMetricsPrometheusExposition(t *testing.T) {
	m := NewMetrics()
	m.ObserveHTTP("/v1/events", 202, 7*time.Millisecond)
	m.ObserveHTTP("/v1/events", 409, 30*time.Millisecond)
	m.IncIngest("accepted")
	m.IncIngest("conflict")
	m.IncWorker("projection", "succeeded")

	var buf bytes.Buffer
	m.WritePrometheus(&buf, nil)
	out := buf.String()

	required := []string{
		`syncit_http_requests_total{route="/v1/events",status="2xx"} 1`,
		`syncit_http_requests_total{route="/v1/events",status="4xx"} 1`,
		`syncit_http_request_duration_ms_bucket{route="/v1/events",le="5"} 0`,
		`syncit_http_request_duration_ms_bucket{route="/v1/events",le="10"} 1`,
		`syncit_http_request_duration_ms_bucket{route="/v1/events",le="50"} 2`,
		`syncit_http_request_duration_ms_count{route="/v1/events"} 2`,
		`syncit_ingest_events_total{outcome="accepted"} 1`,
		`syncit_ingest_events_total{outcome="conflict"} 1`,
		`syncit_worker_jobs_total{worker="projection",outcome="succeeded"} 1`,
	}
	for _, needle := range required {
		if !strings.Contains(out, needle) {
			t.Fatalf("missing expected metric line %q in output:\n%s", needle, out)
		}
	}
}
