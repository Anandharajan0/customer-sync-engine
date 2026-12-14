package observability

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

var latencyBucketsMs = []float64{5, 10, 25, 50, 100, 250, 500, 1000, 2500}

type httpKey struct {
	route  string
	status string
}

type histogram struct {
	mu      sync.Mutex
	buckets []uint64
	count   uint64
	sumMs   float64
}

func newHistogram() *histogram {
	return &histogram{buckets: make([]uint64, len(latencyBucketsMs))}
}

func (h *histogram) observe(d time.Duration) {
	ms := float64(d.Microseconds()) / 1000.0
	h.mu.Lock()
	for i, bound := range latencyBucketsMs {
		if ms <= bound {
			h.buckets[i]++
		}
	}
	h.count++
	h.sumMs += ms
	h.mu.Unlock()
}

func (h *histogram) snapshot() (buckets []uint64, count uint64, sumMs float64) {
	h.mu.Lock()
	buckets = append([]uint64(nil), h.buckets...)
	count = h.count
	sumMs = h.sumMs
	h.mu.Unlock()
	return buckets, count, sumMs
}

// Metrics tracks HTTP latency, ingestion outcomes, worker execution results, and DB pool gauges
// without adding external dependency surface.
type Metrics struct {
	httpMu     sync.Mutex
	httpCounts map[httpKey]*atomic.Int64
	httpHist   map[string]*histogram

	ingestMu     sync.Mutex
	ingestCounts map[string]*atomic.Int64

	workerMu     sync.Mutex
	workerCounts map[httpKey]*atomic.Int64
}

// NewMetrics constructs an initialized in-process metrics registry.
func NewMetrics() *Metrics {
	return &Metrics{
		httpCounts:   make(map[httpKey]*atomic.Int64),
		httpHist:     make(map[string]*histogram),
		ingestCounts: make(map[string]*atomic.Int64),
		workerCounts: make(map[httpKey]*atomic.Int64),
	}
}

// ObserveHTTP records a completed HTTP request count and duration for route and status code.
func (m *Metrics) ObserveHTTP(route string, statusCode int, dur time.Duration) {
	if m == nil {
		return
	}
	statusClass := fmt.Sprintf("%dxx", statusCode/100)
	key := httpKey{route: route, status: statusClass}

	m.httpMu.Lock()
	ctr, ok := m.httpCounts[key]
	if !ok {
		ctr = &atomic.Int64{}
		m.httpCounts[key] = ctr
	}
	hist, ok := m.httpHist[route]
	if !ok {
		hist = newHistogram()
		m.httpHist[route] = hist
	}
	m.httpMu.Unlock()

	ctr.Add(1)
	hist.observe(dur)
}

// IncIngest records an ingestion outcome (accepted, duplicate, conflict, backpressure, invalid, error).
func (m *Metrics) IncIngest(outcome string) {
	if m == nil {
		return
	}
	m.ingestMu.Lock()
	ctr, ok := m.ingestCounts[outcome]
	if !ok {
		ctr = &atomic.Int64{}
		m.ingestCounts[outcome] = ctr
	}
	m.ingestMu.Unlock()
	ctr.Add(1)
}

// IncWorker records a River worker execution outcome.
func (m *Metrics) IncWorker(workerName, outcome string) {
	if m == nil {
		return
	}
	key := httpKey{route: workerName, status: outcome}
	m.workerMu.Lock()
	ctr, ok := m.workerCounts[key]
	if !ok {
		ctr = &atomic.Int64{}
		m.workerCounts[key] = ctr
	}
	m.workerMu.Unlock()
	ctr.Add(1)
}

// WritePrometheus formats registered counters, latency histograms, and pgxpool gauges in Prometheus text format.
func (m *Metrics) WritePrometheus(w io.Writer, pool *pgxpool.Pool) {
	if m == nil {
		return
	}

	var b strings.Builder

	b.WriteString("# HELP syncit_http_requests_total Total HTTP requests handled by route and status class.\n")
	b.WriteString("# TYPE syncit_http_requests_total counter\n")
	m.httpMu.Lock()
	httpKeys := make([]httpKey, 0, len(m.httpCounts))
	for k := range m.httpCounts {
		httpKeys = append(httpKeys, k)
	}
	sort.Slice(httpKeys, func(i, j int) bool {
		if httpKeys[i].route != httpKeys[j].route {
			return httpKeys[i].route < httpKeys[j].route
		}
		return httpKeys[i].status < httpKeys[j].status
	})
	for _, k := range httpKeys {
		fmt.Fprintf(&b, "syncit_http_requests_total{route=%q,status=%q} %d\n", k.route, k.status, m.httpCounts[k].Load())
	}

	histRoutes := make([]string, 0, len(m.httpHist))
	for r := range m.httpHist {
		histRoutes = append(histRoutes, r)
	}
	sort.Strings(histRoutes)
	hists := make(map[string]*histogram, len(histRoutes))
	for _, r := range histRoutes {
		hists[r] = m.httpHist[r]
	}
	m.httpMu.Unlock()

	b.WriteString("# HELP syncit_http_request_duration_ms HTTP request duration in milliseconds.\n")
	b.WriteString("# TYPE syncit_http_request_duration_ms histogram\n")
	for _, r := range histRoutes {
		buckets, count, sumMs := hists[r].snapshot()
		for i, bound := range latencyBucketsMs {
			fmt.Fprintf(&b, "syncit_http_request_duration_ms_bucket{route=%q,le=\"%g\"} %d\n", r, bound, buckets[i])
		}
		fmt.Fprintf(&b, "syncit_http_request_duration_ms_bucket{route=%q,le=\"+Inf\"} %d\n", r, count)
		fmt.Fprintf(&b, "syncit_http_request_duration_ms_sum{route=%q} %.3f\n", r, sumMs)
		fmt.Fprintf(&b, "syncit_http_request_duration_ms_count{route=%q} %d\n", r, count)
	}

	b.WriteString("# HELP syncit_ingest_events_total Total event ingestion outcomes.\n")
	b.WriteString("# TYPE syncit_ingest_events_total counter\n")
	m.ingestMu.Lock()
	outcomes := make([]string, 0, len(m.ingestCounts))
	for o := range m.ingestCounts {
		outcomes = append(outcomes, o)
	}
	sort.Strings(outcomes)
	for _, o := range outcomes {
		fmt.Fprintf(&b, "syncit_ingest_events_total{outcome=%q} %d\n", o, m.ingestCounts[o].Load())
	}
	m.ingestMu.Unlock()

	b.WriteString("# HELP syncit_worker_jobs_total Total background worker job outcomes.\n")
	b.WriteString("# TYPE syncit_worker_jobs_total counter\n")
	m.workerMu.Lock()
	wKeys := make([]httpKey, 0, len(m.workerCounts))
	for k := range m.workerCounts {
		wKeys = append(wKeys, k)
	}
	sort.Slice(wKeys, func(i, j int) bool {
		if wKeys[i].route != wKeys[j].route {
			return wKeys[i].route < wKeys[j].route
		}
		return wKeys[i].status < wKeys[j].status
	})
	for _, k := range wKeys {
		fmt.Fprintf(&b, "syncit_worker_jobs_total{worker=%q,outcome=%q} %d\n", k.route, k.status, m.workerCounts[k].Load())
	}
	m.workerMu.Unlock()

	if pool != nil {
		st := pool.Stat()
		b.WriteString("# HELP syncit_db_pool_total_conns Total connections in PostgreSQL pool.\n")
		b.WriteString("# TYPE syncit_db_pool_total_conns gauge\n")
		fmt.Fprintf(&b, "syncit_db_pool_total_conns %d\n", st.TotalConns())
		b.WriteString("# HELP syncit_db_pool_acquired_conns Currently acquired connections in PostgreSQL pool.\n")
		b.WriteString("# TYPE syncit_db_pool_acquired_conns gauge\n")
		fmt.Fprintf(&b, "syncit_db_pool_acquired_conns %d\n", st.AcquiredConns())
		b.WriteString("# HELP syncit_db_pool_idle_conns Currently idle connections in PostgreSQL pool.\n")
		b.WriteString("# TYPE syncit_db_pool_idle_conns gauge\n")
		fmt.Fprintf(&b, "syncit_db_pool_idle_conns %d\n", st.IdleConns())
	}

	_, _ = io.WriteString(w, b.String())
}
