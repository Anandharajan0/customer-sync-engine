# Syncit (`customer-sync-engine`)

Deterministic, replayable, fault-tolerant customer intelligence and durable workflow automation infrastructure.

> [!NOTE]
> **Project Status:** Phase 1 (Project restoration and engineering foundations) — actively restoring and building from a clean baseline after local project files were lost. No benchmarks or production guarantees are claimed until verified against real source code and tests.

## Why Syncit Exists

B2B customer success teams rely on fragmented signals across Salesforce, HubSpot, Stripe, Slack, spreadsheets, and product analytics. Most integration pipelines are fragile CRUD sync scripts that silently drop events, double-fire webhooks under retries, corrupt state on out-of-order delivery, and cannot explain why a customer health score dropped or why an automated workflow triggered.

Syncit treats customer synchronization and intelligence as a **deterministic distributed systems problem**:

- **Immutable Event Ledger:** Every external signal is validated and recorded once per tenant-scoped identity with contiguous per-aggregate sequences.
- **Transactional Outbox via River Queue:** Event persistence, sequence allocation, and River job insertion happen inside a single PostgreSQL `SERIALIZABLE` / row-locked transaction.
- **Deterministic Projections & Time-Travel Replay:** Customer state, health scores, and decision lineage are derived from ordered event streams into isolated projection generations—allowing engineers to replay history, compare algorithm versions, and audit every automated decision without triggering live external side effects.
- **Controlled Durable Workflows:** Multi-step workflow actions and bounded AI agent proposals execute with explicit idempotency keys, circuit breakers, and full audit trails.

## Architecture Overview

```
External Apps (Stripe, HubSpot, Salesforce, Slack, Analytics)
        │
        ▼
Go Ingestion Gateway (Validation, Tenant Auth, Backpressure, OTel)
        │  Single ACID PostgreSQL Transaction
        ▼
PostgreSQL Immutable Event Ledger + Aggregate Sequence + River Job
        │
        ▼
Concurrent Distributed River Workers (Row/Ad-hoc Concurrency, Retries, Crash Recovery)
        │
        ▼
Deterministic Reducers & Projection Cursors (Versioned Generations)
        │
        ▼
Explainable Intelligence Engine (Lineage-backed Health Scoring & Risk Detection)
        │
        ▼
Durable Workflow Orchestration (Idempotent Side Effects & Guarded AI Agents)
        │
        ▼
Engineering Control Center (React + TypeScript + Tailwind + shadcn/ui + Failure Lab)
```

## Documentation Map

| Document | Purpose |
| :--- | :--- |
| [AGENTS.md](./AGENTS.md) | Operating rules, workspace layout, verification discipline, and agent collaboration protocol |
| [SPECIFICATION.md](./SPECIFICATION.md) | Functional and non-functional requirements, API contracts, tenant model, and correctness semantics |
| [ARCHITECTURE.md](./ARCHITECTURE.md) | Modular Go monolith structure, data flow, PostgreSQL schema design, River integration, and UI architecture |
| [INVARIANTS.md](./INVARIANTS.md) | System invariants, enforcement mechanisms, formal verification targets (TLA+), and explicit guarantee limits |
| [FAILURE_MODEL.md](./FAILURE_MODEL.md) | Threat/failure taxonomy (crashes, duplicates, network partitions, DB outages, poison pills) and recovery proofs |
| [ROADMAP.md](./ROADMAP.md) | 9-phase incremental engineering roadmap from foundations to outreach |
| [DECISIONS.md](./DECISIONS.md) | Architecture Decision Records (ADRs) with alternatives considered and tradeoffs |
| [BENCHMARKS.md](./BENCHMARKS.md) | Benchmark methodology, hardware specification, targets vs. verified results |
| [PROJECT_CONTEXT.md](./PROJECT_CONTEXT.md) | Mission, business context, domain vocabulary, and target integrations |
| [PROGRESS.md](./PROGRESS.md) | Verified milestone tracker (only verified code & passing tests count) |
| [SESSION_REPORT.md](./SESSION_REPORT.md) | Live engineering log: commits, PRs, test evidence, blockers, and next steps |

## Technology Stack

- **Backend:** Go (modular monolith: API gateway + distributed River worker processes)
- **Database & Queue:** PostgreSQL 16 + [River Queue](https://riverqueue.com/)
- **Frontend:** React, TypeScript, TailwindCSS, shadcn/ui
- **Observability:** OpenTelemetry, Go `pprof`
- **Testing & Verification:** Real PostgreSQL integration tests, `go test -race`, fuzzing, seeded model-based tests, k6, Toxiproxy, TLA+/TLC, `govulncheck`, Trivy

## Quick Start

*(Build and run commands will be populated as Phase 2 establishes the Go module, database migrations, and local runner scripts.)*
