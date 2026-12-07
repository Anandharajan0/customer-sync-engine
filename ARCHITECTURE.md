# ARCHITECTURE.md — System Architecture

## 1. Architectural Style: Modular Go Monolith with Split Process Roles

Syncit uses a **single Go codebase** compiled into distinct, independently scalable binaries (`api`, `worker`, `migrate`), backed by **PostgreSQL 16** and **River Queue**:

```
                  ┌──────────────────────────────────────┐
                  │        External Connectors           │
                  │ Stripe · HubSpot · Salesforce · Slack│
                  └──────────────────┬───────────────────┘
                                     │ HTTPS / Webhooks
                                     ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                         cmd/api (Ingestion & Control)                   │
│  Auth Middleware │ Backpressure Limiter │ Canonical Hash │ Control API │
└────────────────────────────────────┬────────────────────────────────────┘
                                     │ Single ACID TX (pgx + river.InsertTx)
                                     ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                             PostgreSQL 16                               │
│  ┌───────────────┐  ┌─────────────────┐  ┌───────────────────────────┐  │
│  │events (ledger)│  │ aggregate_heads │  │ river_job (transactional) │  │
│  └───────────────┘  └─────────────────┘  └───────────────────────────┘  │
│  ┌──────────────────────────┐  ┌──────────────────────────────────────┐ │
│  │customer_projections (gen)│  │ health_scores & workflow_executions  │ │
│  └──────────────────────────┘  └──────────────────────────────────────┘ │
│                    Enforced by Composite Keys + RLS                     │
└────────────────────────────────────┬────────────────────────────────────┘
                                     │ LISTEN/NOTIFY + Poll (River)
                                     ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                      cmd/worker (Distributed Workers)                   │
│  Projection Workers │ Replay Workers │ Intelligence │ Workflow Runners  │
└────────────────────────────────────┬────────────────────────────────────┘
                                     │ Outbound (Circuit Breaker + Audit)
                                     ▼
                  ┌──────────────────────────────────────┐
                  │   Slack / CRM / Email / AI Sandbox   │
                  └──────────────────────────────────────┘
```

### Why Not Kafka + Microservices Right Now?
1. **Single transactional boundary:** Using PostgreSQL + River eliminates the dual-write problem between database state and Kafka offsets/topics without needing distributed 2PC or Debezium CDC plumbing.
2. **Contiguous per-aggregate ordering:** PostgreSQL row-level locking on `aggregate_heads` gives exact contiguous `agg_seq` allocation atomically with event persistence.
3. **Operational simplicity:** Two binaries + PostgreSQL can run deterministically in integration tests, laptops, and production ECS clusters, scaling API and worker pools independently.

## 2. Core Data Model (Planned Phase 2–6 Schema)

1. **`tenants`**: Tenant registry, status, active `generation_id`, rate limits, and hashed API key store (`tenant_api_keys`).
2. **`aggregate_heads`**: `(tenant_id, aggregate_type, aggregate_id) PK`, `last_seq BIGINT`, `updated_at`. Locked via `SELECT ... FOR UPDATE` or atomic `INSERT ... ON CONFLICT DO UPDATE RETURNING last_seq` during ingestion.
3. **`events` (Immutable Ledger)**:
   - `ledger_seq BIGINT GENERATED ALWAYS AS IDENTITY`
   - `event_id UUID NOT NULL`
   - `tenant_id UUID NOT NULL`
   - `source TEXT NOT NULL`
   - `idempotency_key TEXT NOT NULL`
   - `payload_hash BYTEA NOT NULL`
   - `aggregate_type TEXT NOT NULL`
   - `aggregate_id TEXT NOT NULL`
   - `agg_seq BIGINT NOT NULL`
   - `event_type TEXT NOT NULL`
   - `schema_version INT NOT NULL`
   - `occurred_at TIMESTAMPTZ NOT NULL`
   - `ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()`
   - `trace_id TEXT`, `payload JSONB NOT NULL`
   - Unique constraints:
     - `(tenant_id, source, idempotency_key)`
     - `(tenant_id, aggregate_type, aggregate_id, agg_seq)`
4. **`projection_generations`**: `generation_id`, `tenant_id`, `status` (`building`, `ready`, `active`, `failed`, `archived`), `reducer_version`, `scorer_version`, `target_ledger_seq`, `created_at`, `promoted_at`.
5. **`customer_projections`**: Composite key `(tenant_id, generation_id, aggregate_type, aggregate_id)`, `last_applied_agg_seq`, `state JSONB`, `reconciled_watermark_at`, `updated_at`.
6. **`customer_health_snapshots`**: Historical append-only snapshots keyed by `(tenant_id, generation_id, aggregate_id, agg_seq)` storing `score`, `risk_tier`, `explanation JSONB`, `evidence_event_ids UUID[]`.
7. **`workflow_executions` & `workflow_steps`**: Durable step log, idempotency tokens, retry metadata, and external response audit records.

## 3. Concurrency & Ordering Design

- **Ingestion Contention:** Locking `aggregate_heads` serializes writes *only* for the same `(tenant_id, aggregate_type, aggregate_id)`. Different accounts and different tenants ingest in full parallel.
- **Worker Contention:** Workers process events per `(tenant_id, generation_id, aggregate_id)`. If an event arrives at a worker with `agg_seq > last_applied_agg_seq + 1` (e.g., worker scheduling race across concurrent transactions), the worker either waits/snoozes briefly or processes in strict `agg_seq` order from the ledger (`WHERE agg_seq > last_applied_agg_seq ORDER BY agg_seq ASC`) so out-of-order worker execution **never** corrupts state.
- **Ambiguous Commit Recovery:** If a client times out after DB commit but before receiving the HTTP `202` response, retrying with the same `idempotency_key` and payload hits the unique constraint, verifies `payload_hash` matches, and returns the exact committed receipt safely.

## 4. Engineering Control Center (Frontend)

- React + TypeScript + Vite + TailwindCSS + shadcn/ui.
- Views:
  1. **Overview & Health Telemetry:** Ingestion rate, queue depth, worker health, p99 latency, active alerts.
  2. **Customer 360 & Time-Travel Debugger:** Scrub across `agg_seq` / time, inspect state diffs, view score breakdown & raw evidence events, compare generation A vs B.
  3. **Event Ledger & River Queue Inspector:** Filterable immutable events, trace IDs, job states, retry attempts, dead-letter triage.
  4. **Workflow & AI Audit Log:** Trigger conditions, step states, external receipts, AI prompt/output/approval traces.
  5. **Failure Simulation Laboratory:** Trigger controlled fault scenarios (worker crash, duplicate storm, DB latency/disconnect, out-of-order batch, conflicting ID) and watch real-time invariant checks.
