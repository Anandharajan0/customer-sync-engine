package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"github.com/Anandharajan0/customer-sync-engine/internal/db"
	"github.com/Anandharajan0/customer-sync-engine/internal/ingestion"
	"github.com/Anandharajan0/customer-sync-engine/internal/tenant"
)

func main() {
	totalEvents := flag.Int("events", 1000, "Total events to ingest against PostgreSQL")
	concurrency := flag.Int("concurrency", 16, "Concurrent ingestion workers")
	aggregates := flag.Int("aggregates", 100, "Distinct customer aggregates")
	maxConns := flag.Int("max-conns", 25, "PostgreSQL pool max connections")
	flag.Parse()

	dbURL := os.Getenv("SYNCIT_DATABASE_URL")
	if dbURL == "" {
		dbURL = os.Getenv("SYNCIT_ADMIN_DATABASE_URL")
	}
	if dbURL == "" {
		fmt.Fprintln(os.Stderr, "SYNCIT_DATABASE_URL or SYNCIT_ADMIN_DATABASE_URL is required")
		os.Exit(1)
	}

	ctx := context.Background()
	pool, err := db.NewPool(ctx, dbURL, 2, int32(*maxConns))
	if err != nil {
		fmt.Fprintf(os.Stderr, "connect database: %v\n", err)
		os.Exit(1)
	}
	defer pool.Close()

	rc, err := river.NewClient(riverpgxv5.New(pool), &river.Config{})
	if err != nil {
		fmt.Fprintf(os.Stderr, "create river client: %v\n", err)
		os.Exit(1)
	}

	runID := time.Now().UnixNano()
	tnt, err := tenant.CreateTenant(ctx, pool, fmt.Sprintf("bench-%d", runID), "Benchmark Tenant")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create bench tenant: %v\n", err)
		os.Exit(1)
	}

	ingestor := ingestion.NewService(pool, rc, *concurrency*2, ingestion.FaultHooks{})
	latencies := make([]time.Duration, *totalEvents)
	var errCount atomic.Int64
	var idx atomic.Int64

	baseTime := time.Now().UTC()
	payload := json.RawMessage(`{"account_name":"Bench Corp","plan_tier":"enterprise","seat_count":50,"active_users_30d":42,"mrr_cents":120000}`)

	wallStart := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < *concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(idx.Add(1) - 1)
				if i >= *totalEvents {
					return
				}
				aggID := fmt.Sprintf("bench_cust_%03d", i%*aggregates)
				opStart := time.Now()
				_, ingestErr := ingestor.Ingest(ctx, ingestion.IngestRequest{
					TenantID:       tnt.TenantID,
					Source:         "stripe",
					IdempotencyKey: fmt.Sprintf("bench_%d_%d", runID, i),
					EventType:      "invoice.paid",
					AggregateType:  "customer",
					AggregateID:    aggID,
					OccurredAt:     baseTime.Add(time.Duration(i) * time.Millisecond),
					SchemaVersion:  1,
					TraceID:        fmt.Sprintf("trace-bench-%d", i),
					Payload:        payload,
				})
				latencies[i] = time.Since(opStart)
				if ingestErr != nil {
					errCount.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	wallElapsed := time.Since(wallStart)

	var persistedEvents int64
	var gapViolations int64
	if err := db.WithTenantTx(ctx, pool, tnt.TenantID, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM events`).Scan(&persistedEvents); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `
			SELECT COUNT(*) FROM (
				SELECT aggregate_id
				FROM events
				GROUP BY aggregate_id
				HAVING COUNT(*) <> MAX(agg_seq) OR MIN(agg_seq) <> 1
			) bad
		`).Scan(&gapViolations)
	}); err != nil {
		fmt.Fprintf(os.Stderr, "post-run invariant check: %v\n", err)
		os.Exit(1)
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	pct := func(p float64) time.Duration {
		if len(latencies) == 0 {
			return 0
		}
		pos := int(float64(len(latencies)-1) * p)
		return latencies[pos]
	}

	throughput := float64(*totalEvents) / wallElapsed.Seconds()
	fmt.Printf("events=%d concurrency=%d aggregates=%d max_conns=%d\n", *totalEvents, *concurrency, *aggregates, *maxConns)
	fmt.Printf("wall_time=%s throughput_eps=%.2f errors=%d\n", wallElapsed.Round(time.Millisecond), throughput, errCount.Load())
	fmt.Printf("latency_p50=%s latency_p95=%s latency_p99=%s latency_max=%s\n",
		pct(0.50).Round(time.Microsecond),
		pct(0.95).Round(time.Microsecond),
		pct(0.99).Round(time.Microsecond),
		latencies[len(latencies)-1].Round(time.Microsecond),
	)
	fmt.Printf("invariant_events_persisted=%d invariant_gap_violations=%d\n", persistedEvents, gapViolations)

	if errCount.Load() != 0 || persistedEvents != int64(*totalEvents) || gapViolations != 0 {
		os.Exit(1)
	}
}
