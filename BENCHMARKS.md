# BENCHMARKS.md — Performance Targets, Methodology & Verified Results

> [!IMPORTANT]
> **Strict Honesty Policy:** This document separates **proposed long-term targets** from **verified benchmark measurements**. No benchmark figure may be recorded unless actually executed on documented hardware against reproducible code, accompanied by post-run correctness verification.

## 1. Long-Term Proposed Targets (Unverified)

These are engineering goals for later performance & scale phases (Phase 8), **not** current achievements:

- Process **10,000,000 synthetic events** end-to-end with zero invariant violations.
- Target **10,000 events/sec** sustained ingestion on specified benchmark hardware.
- Target ingestion **p99 latency < 50 ms** under a defined workload.
- **0 lost acknowledged events** within the tested process-crash failure model.
- **0 duplicate committed database effects**.
- **100% deterministic reconstruction** matching an independent reference model.

## 2. Benchmark Hardware & Environment Specification

### Local Development Baseline (Observed 2026-12-07)
- **OS:** Microsoft Windows 11 Home Single Language
- **RAM:** 7.34 GB total physical memory
- **Storage:** Local SSD (`D:\` 73.06 GB free, `C:\` 52.57 GB free)
- **Database:** Local PostgreSQL 16 (native Windows process)
- **Purpose of Local Node:** Functional verification, concurrency/race tests, failure simulation, and baseline profiling (`pprof`). High-volume 10,000 events/sec targets require dedicated multi-core benchmark infrastructure (to be documented separately when provisioned).

## 3. Standard Benchmark Protocol

Every recorded benchmark run in Phase 8+ must capture:
1. Exact Git commit SHA and Go/PostgreSQL versions.
2. PostgreSQL configuration (`shared_buffers`, `max_connections`, `synchronous_commit = on`).
3. Workload profile (payload bytes, tenant count, aggregate cardinality / hot-key skew, concurrency VUs via `k6`).
4. Latency distribution (p50, p95, p99, max) and throughput (events/sec).
5. **Mandatory Post-Run Invariant Check:** Contiguous `agg_seq`, zero duplicates, projection parity against reference model.

## 4. Verified Benchmark Runs

*No benchmarks executed yet (Phase 1 baseline initialization).*
