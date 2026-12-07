# SPECIFICATION.md — System Specification & Correctness Contracts

## 1. Functional Requirements

### 1.1 Event Ingestion Gateway
- **Endpoint:** `POST /v1/events` (and batch `POST /v1/events:batch`)
- **Authentication:** Tenant-scoped API key (`Authorization: Bearer <key>`) bound to a single `tenant_id`.
- **Payload Fields:**
  - `idempotency_key` (required, string, max 256 bytes, scoped per `(tenant_id, source, idempotency_key)`)
  - `source` (required, e.g., `stripe`, `hubspot`, `salesforce`, `slack`, `sheets`, `analytics`)
  - `event_type` (required, e.g., `invoice.payment_failed`, `subscription.updated`)
  - `aggregate_type` (required, e.g., `customer`, `subscription`)
  - `aggregate_id` (required, tenant-external entity identifier)
  - `occurred_at` (required RFC3339 timestamp from source system)
  - `schema_version` (required integer >= 1)
  - `payload` (required JSON object)
- **Idempotency & Conflict Detection:**
  - Canonical SHA-256 hash (`payload_hash`) is computed over normalized `(source, event_type, aggregate_type, aggregate_id, occurred_at, schema_version, canonical_json(payload))`.
  - **New key:** Persist event, allocate next contiguous `agg_seq`, enqueue River job in one ACID transaction; return `202 Accepted` with `{event_id, agg_seq, ledger_seq, status: "accepted"}`.
  - **Duplicate key + identical `payload_hash`:** Return `200 OK` with the original receipt (`status: "duplicate_accepted"`), without creating a duplicate ledger row or duplicate initial job.
  - **Duplicate key + differing `payload_hash`:** Reject with `409 Conflict` (`status: "idempotency_conflict"`), recording an audit anomaly without mutating the original event.
- **Backpressure:**
  - Bounded DB connection pool + configurable in-flight semaphore + queue depth monitoring.
  - Under saturation, shed load promptly with `429 Too Many Requests` / `503 Service Unavailable` and `Retry-After` header rather than allowing unbounded goroutine or memory growth.

### 1.2 Immutable Event Ledger
- Append-only `events` table with no `UPDATE` or `DELETE` privileges granted to runtime application roles.
- Global monotonic `ledger_seq` (`BIGINT GENERATED ALWAYS AS IDENTITY`) and per-aggregate contiguous `agg_seq` (`BIGINT` allocated via row-locked `aggregate_heads` table).
- Out-of-order source timestamps (`occurred_at` earlier than prior events) are accepted into the ledger (`agg_seq` reflects authoritative ingestion order), while projection reducers reconcile domain state deterministically using `(occurred_at, agg_seq)` ordering or causal rules.

### 1.3 Transactional Scheduling & Distributed Execution
- Initial River job (`process_aggregate_event`) is inserted inside the exact same PostgreSQL transaction (`riverClient.InsertTx`) as the event and sequence bump.
- Workers acquire per-aggregate ordering or optimistic cursor checks so concurrent workers processing different tenants/aggregates scale horizontally while preserving deterministic per-aggregate projection progression.
- Automatic exponential-backoff retries on transient errors; poison/permanent errors route to dead-letter state with structured failure classification.

### 1.4 Projections, Time-Travel Replay & Intelligence
- **Isolated Generations:** Every projection row and health snapshot carries `generation_id`.
- Live traffic writes to the currently promoted `active_generation_id`.
- Replay creates a new `generation_id` (marked `building`), replays historical events from `events` up to a specified `up_to_ledger_seq` or timestamp, runs a chosen `reducer_version` and `scorer_version`, and **never** enqueues live external side-effect jobs (`replay_mode = true` enforced at job type and DB policy level).
- Engineers can inspect state at any historical `(agg_seq)` or timestamp, diff two generations (`gen_A` vs `gen_B`), and atomically promote a verified generation.
- **Explainable Health Scoring:** Every score `[0, 100]` emits a structured `score_explanation` containing weighted factors, raw feature values, threshold rules triggered, and contributing `event_id` + `agg_seq` references.

### 1.5 Durable Workflows & Controlled AI Execution
- Workflow rules evaluate projection transitions (e.g., `health_score < 40` + `payment_failed_count >= 2`).
- Workflow instances track durable step state in PostgreSQL with per-step idempotency keys (`workflow_id:step_name:attempt_epoch`).
- External connectors (`Slack`, `HubSpot`, etc.) implement circuit breakers, timeouts, and explicit at-least-once / external-idempotency headers where supported.
- **Controlled AI Agent Execution:** Any AI-assisted action (e.g., drafting a CSM escalation brief) runs inside strict schema validation, token/cost budget, read-only tool sandbox, and human-approval policy gates before external dispatch.

### 1.6 Multi-Tenant Isolation
- Every tenant-owned table has `tenant_id` in composite primary/unique keys (`PRIMARY KEY (tenant_id, ...)`).
- Application queries execute inside transactions with `SET LOCAL app.current_tenant_id = '<uuid>'`.
- PostgreSQL Row-Level Security (`ENABLE ROW LEVEL SECURITY` + `FORCE ROW LEVEL SECURITY`) enforces isolation under a restricted non-superuser role (`syncit_app`).

## 2. Non-Functional Requirements

- **Observability:** OpenTelemetry trace context (`traceparent`) propagated from HTTP ingress → stored on event metadata → restored in River worker → linked to projection & workflow records.
- **Runtime Profiling:** Authenticated/internal `/debug/pprof/` endpoints for CPU, heap, goroutine, and mutex profiling.
- **Portability:** Runs natively on Windows/Linux/macOS against PostgreSQL 16+ and in Docker Compose for reproducible multi-process + Toxiproxy testing.
