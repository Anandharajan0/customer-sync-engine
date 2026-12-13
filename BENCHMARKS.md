# BENCHMARKS.md — Performance Targets, Methodology & Verified Results

> [!IMPORTANT]
> **Strict Honesty Policy:** This document separates **proposed long-term targets** from **verified benchmark measurements**. No benchmark figure may be recorded unless actually executed on documented hardware against reproducible code, accompanied by post-run correctness verification.

## 1. Long-Term Proposed Targets (Unverified at Multi-Node Scale)

These are engineering goals for dedicated multi-node benchmark infrastructure, **not** laptop claims:

- Process **10,000,000 synthetic events** end-to-end with zero invariant violations.
- Target **10,000 events/sec** sustained ingestion on dedicated multi-core benchmark hardware.
- Target ingestion **p99 latency < 50 ms** under a defined production workload.
- **0 lost acknowledged events** within the tested process-crash failure model.
- **0 duplicate committed database effects**.
- **100% deterministic reconstruction** matching an independent reference model.

## 2. Benchmark Hardware & Environment Specification

### Local Development Node (Measured 2026-12-13)
- **OS:** Microsoft Windows 11 Home Single Language (`windows/amd64`)
- **CPU:** AMD Ryzen 5 5600H with Radeon Graphics (12 hardware threads)
- **RAM:** 7.34 GB total physical memory
- **Go Toolchain:** `go version go1.27.4 windows/amd64`
- **Database:** Local PostgreSQL `16.16` on `127.0.0.1:55432` (`synchronous_commit = on`, `shared_buffers = 128MB`, `max_connections = 100`)

## 3. Standard Benchmark Protocol

Every recorded benchmark run captures:
1. Exact Git commit SHA and Go/PostgreSQL versions.
2. PostgreSQL configuration (`shared_buffers`, `max_connections`, `synchronous_commit = on`).
3. Workload profile (payload shape, event count, aggregate cardinality, concurrency).
4. Latency distribution (`p50`, `p95`, `p99`, `max`) and sustained throughput (`events/sec`).
5. **Mandatory Post-Run Invariant Check:** Contiguous `agg_seq` per aggregate (`COUNT(*) == MAX(agg_seq)` and `MIN(agg_seq) == 1`), `0` ingestion errors, and `0` gaps.

## 4. Verified Benchmark Runs

### Run 1 — Pure Deterministic Reducer Microbenchmark (2026-12-13)
- **Baseline Commit:** `6697699` (branch `feat/demo-events-benchmarks-and-docs` adding `cmd/bench`)
- **Command:** `go test -bench=BenchmarkReduceEvent -benchmem ./internal/projection`
- **Measured Result (`BenchmarkReduceEvent-12`):**
  - `536,912` iterations
  - `1,968 ns/op` (`~508,130 events/sec` single-event state transition speed)
  - `792 B/op`, `12 allocs/op`

### Run 2 — Real PostgreSQL 16 Concurrent Ingestion + Atomic River Outbox (2026-12-13)
- **Baseline Commit:** `6697699` (`cmd/bench` exercising `ingestion.Service.Ingest`: canonical JSON SHA-256 hash, row-locked `aggregate_heads` sequence allocation, immutable `events` append, and atomic `riverClient.InsertTx` under `syncit_app` RLS)
- **Command:** `go run ./cmd/bench -events 5000 -concurrency 16 -aggregates 100 -max-conns 25`
- **Workload:** `5,000` events, `16` concurrent goroutines, `100` customer aggregates, `max_conns = 25`, `synchronous_commit = on`
- **Measured Result:**
  - **Wall Time:** `1.655s`
  - **Sustained Throughput:** `3,020.96 events/sec`
  - **Errors:** `0`
  - **Latency:** `p50 = 4.258ms` | `p95 = 10.573ms` | `p99 = 18.67ms` | `max = 176.085ms`
  - **Post-Run SQL Invariant Audit:** `invariant_events_persisted = 5000`, `invariant_gap_violations = 0` (`PASS`)
