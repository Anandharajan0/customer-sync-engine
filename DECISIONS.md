# DECISIONS.md — Architecture Decision Records (ADRs)

Every significant technical choice is documented here with context, alternatives considered, rationale, and verification strategy.

---

## ADR-001: Modular Go Monolith with Split Process Binaries (`api`, `worker`, `migrate`)
- **Status:** Accepted (Phase 1)
- **What is being built:** A single Go module (`backend/`) compiling separate entrypoints for the HTTP gateway (`cmd/api`), River background workers (`cmd/worker`), and database migrations (`cmd/migrate`).
- **Why it is necessary:** Ingestion latency and worker throughput have different scaling and failure characteristics, yet both share domain types, canonical hashing, database schemas, and deterministic reducers.
- **Alternatives considered:**
  1. *Multi-repo microservices (Go ingestion + separate projection/workflow services over gRPC/Kafka):* Introduces network serialization overhead, distributed deployment complexity, and cross-repo schema drift.
  2. *Single combined binary doing HTTP + background jobs:* Couples API tail latency to heavy replay/worker CPU and memory spikes.
- **Why chosen approach is preferable:** Shared compile-time Go types guarantee reducer/ledger schema consistency while allowing `api` and `worker` to scale independently and isolate crashes.
- **Verification:** Separate `cmd/api` and `cmd/worker` builds, graceful shutdown tests, and multi-process integration tests sharing one PostgreSQL database.

---

## ADR-002: PostgreSQL + River Queue Transactional Outbox (vs. Kafka / RabbitMQ / Redis)
- **Status:** Accepted (Phase 1)
- **What is being built:** Event persistence, contiguous per-aggregate sequence allocation, and initial job scheduling inside a single PostgreSQL transaction using `pgx` and `riverqueue/river`.
- **Why it is necessary:** A customer intelligence ledger cannot tolerate dual-write divergence where an event is saved in the database but the queue message is lost (or vice versa).
- **Alternatives considered:**
  1. *PostgreSQL + Kafka with Debezium CDC:* Solves dual-write eventually, but adds Zookeeper/KRaft, Kafka brokers, Kafka Connect, and Debezium operational overhead unjustified at current scale.
  2. *PostgreSQL + Redis/BullMQ or Asynq:* Cannot participate in a single ACID PostgreSQL transaction; requires polling outbox tables or risks dual-write gaps.
- **Why chosen approach is preferable:** River runs natively inside PostgreSQL using `pgx` transactions (`InsertTx`), giving zero-gap atomic outbox guarantees, `SKIP LOCKED` worker concurrency, built-in retries, and `LISTEN/NOTIFY` low latency with only one stateful datastore to back up and secure.
- **Verification:** Fault-injection tests aborting mid-transaction and verifying zero orphaned jobs or unscheduled events against real PostgreSQL.

---

## ADR-003: Row-Locked `aggregate_heads` Table for Contiguous `agg_seq`
- **Status:** Accepted (Phase 1)
- **What is being built:** A dedicated `aggregate_heads(tenant_id, aggregate_type, aggregate_id, last_seq)` table updated atomically inside the ingestion transaction.
- **Why it is necessary:** PostgreSQL `IDENTITY` / `SERIAL` sequences are non-transactional and leave permanent gaps on transaction rollback or conflict, violating contiguous per-aggregate sequence invariants (`1..N`).
- **Alternatives considered:**
  1. *`SELECT COALESCE(MAX(agg_seq), 0) + 1 FROM events`:* Vulnerable to write skew and duplicate key errors under `READ COMMITTED` concurrency unless locking the entire table or using `SERIALIZABLE` retries everywhere.
  2. *Global `IDENTITY` only:* Fails to provide contiguous per-customer `1..N` sequences needed for deterministic gap detection during worker projection.
- **Why chosen approach is preferable:** `INSERT INTO aggregate_heads ... ON CONFLICT DO UPDATE SET last_seq = aggregate_heads.last_seq + 1 RETURNING last_seq` acquires a row-level lock solely on that single aggregate, serializing concurrent writes to the *same* customer while letting all other customers and tenants scale in parallel, and automatically rolling back increments if the transaction aborts.
- **Verification:** High-concurrency multi-goroutine ingestion test targeting shared and disjoint aggregates, asserting `{1..N}` contiguity with zero gaps.

---

## ADR-004: Native Local PostgreSQL 16 for Windows Dev + Docker Compose for Portable Chaos/CI
- **Status:** Accepted (Phase 1)
- **What is being built:** Native Windows PostgreSQL 16 installation for local development/testing alongside `docker-compose.yml` for Linux CI and Toxiproxy failure simulation.
- **Why it is necessary:** Host environment is Windows 11 with 7.34 GB total RAM and no WSL2 installed. Running Docker Desktop VM locally would consume scarce RAM and risk system instability.
- **Alternatives considered:**
  1. *Install WSL2 + Docker Desktop locally:* Heavy memory footprint (~2–4 GB overhead) on a 7.34 GB machine.
  2. *SQLite/in-memory mock for local tests:* Violates correctness requirements—SQLite lacks PostgreSQL `FOR UPDATE`, `FORCE ROW LEVEL SECURITY`, `JSONB`, and River Queue semantics.
- **Why chosen approach is preferable:** Official PostgreSQL 16 binaries run natively on Windows using minimal RAM while providing 100% real PostgreSQL semantics for River Queue, RLS, and transactional concurrency tests; Docker Compose remains first-class for Linux CI and Toxiproxy environments.
- **Verification:** Local integration test suite running against real PostgreSQL 16 + CI workflow running on GitHub Actions Linux runners.

---

## ADR-005: Deterministic Canonical JSON Hashing for Idempotency Conflict Detection
- **Status:** Accepted (Phase 2)
- **What is being built:** A canonical serializer (`internal/ingestion/canonical.go`) that hashes `(source, event_type, aggregate_type, aggregate_id, occurred_at.UTC().Format(time.RFC3339Nano), schema_version, canonical_json(payload))` with SHA-256 into `payload_hash`.
- **Why it is necessary:** Webhook senders or SDKs frequently re-serialize the same logical JSON object with different whitespace or map key ordering on retries. Raw byte hashing would falsely treat harmless key reordering as a `409 Conflict`, while skipping payload comparison altogether would silently drop conflicting mutations reusing an idempotency key.
- **Alternatives considered:**
  1. *Hash raw HTTP request body bytes:* Produces false `409` conflicts when JSON keys are reordered or pretty-printed on retry.
  2. *Ignore payload differences on duplicate `idempotency_key`:* Violates INV-2 by masking producer bugs or malicious/accidental key collisions.
- **Why chosen approach is preferable:** Recursive key-sorted canonical JSON encoding ensures semantically identical payloads produce the exact same SHA-256 digest while detecting any true value, timestamp, type, or schema mismatch deterministically.
- **Verification:** Unit tests for key-order invariance, numeric/nested object canonicalization, whitespace invariance, and conflict detection tests against PostgreSQL.

---

## ADR-006: Bounded Semaphore Backpressure & Ambiguous Commit Recovery
- **Status:** Accepted (Phase 2)
- **What is being built:** An in-flight concurrency gate (`SYNCIT_INGEST_MAX_INFLIGHT`) returning `429 Too Many Requests` / `503 Service Unavailable` with `Retry-After` on saturation, paired with idempotent conflict lookup (`ON CONFLICT DO NOTHING` + `SELECT` comparison) for safe client retry after ambiguous commits.
- **Why it is necessary:** Under traffic bursts or PostgreSQL slowdowns, unbounded goroutine spawning exhausts memory and connection pools, degrading tail latency for all tenants. Meanwhile, network drops right after `tx.Commit()` leave clients uncertain whether an event was persisted.
- **Alternatives considered:**
  1. *Wait indefinitely for a DB pool connection:* Causes request pileup, OOM crashes, and cascading timeouts.
  2. *Two-phase client confirmation:* Doubles round trips and complicates webhook integrations.
- **Why chosen approach is preferable:** Fast load shedding protects database stability, and deterministic idempotency lookup lets any client recover the exact `{event_id, agg_seq, ledger_seq}` receipt on retry after an ambiguous commit.
- **Verification:** Saturation tests asserting `429`/`503` under tight inflight limits, plus post-commit fault-hook tests verifying safe retry receipt recovery.

---

## ADR-007: Transactional Projection Cursors, Ordered Sequence Draining & Poison-Pill Isolation
- **Status:** Accepted (Phase 3)
- **What is being built:** Distributed River worker (`internal/worker`) processing `syncit.process_aggregate_event` inside a tenant-scoped PostgreSQL transaction with `FOR UPDATE` locking on `(tenant_id, generation_id, aggregate_type, aggregate_id)` in `customer_projections`, draining events strictly in `agg_seq` order (`WHERE agg_seq > last_applied_agg_seq ORDER BY agg_seq ASC`).
- **Why it is necessary:** Even though ingestion allocates strictly contiguous `agg_seq` values (`1, 2, 3...`), concurrent River workers may pick up `agg_seq=2` before `agg_seq=1` commits or executes. Applying `agg_seq=2` directly would corrupt projection state or violate monotonic sequence invariants. Additionally, worker crashes after committing projection state (before River marks the job complete) or malformed poison events must neither duplicate state nor block other aggregates.
- **Alternatives considered:**
  1. *Global single-threaded worker queue:* Sacrifices horizontal worker throughput across tenants and customers.
  2. *Per-aggregate River queue / external distributed lock (Redis):* Adds dynamic queue explosion or split-brain lock expiration risks between Redis and PostgreSQL.
- **Why chosen approach is preferable:** PostgreSQL row-level locking on `customer_projections` (plus `INSERT ... ON CONFLICT DO NOTHING` row initialization before `SELECT ... FOR UPDATE`) serializes execution strictly per aggregate inside the exact ACID transaction that updates `state` and `last_applied_agg_seq`. If `agg_seq <= last_applied_agg_seq`, the worker exits idempotently (handling post-commit crash redelivery); if intermediate sequences haven't committed yet or a gap is detected, it snoozes (`river.JobSnooze`) without burning retry attempts; permanent validation/reducer errors wrap `river.JobCancel` (dead-letter/discarded) while transient errors retry with exponential backoff.
- **Verification:** Real PostgreSQL + River Worker integration tests covering out-of-order job arrival, worker crash before commit, worker crash after commit before ack, panic recovery, and poison-pill isolation.

---

## ADR-008: Deterministic In-Process TCP Fault Proxy for Network Chaos Testing
- **Status:** Accepted (Phase 8)
- **What is being built:** A pure-Go TCP fault-injection proxy (`internal/testutil/chaos_proxy.go`) paired with PostgreSQL 16 + River integration tests (`internal/worker/chaos_integration_test.go`) supporting deterministic latency injection, mid-stream TCP `RST` (`SetLinger(0)`), and full connection blackouts between `pgxpool` and PostgreSQL.
- **Why it is necessary:** Process-level `FaultHooks` verify Go error handling, whereas real production database outages sever sockets mid-query/mid-commit or degrade wire latency. Requiring an external Toxiproxy Docker sidecar (`docker-compose.yml`) prevents chaos tests from running on machines without Docker (e.g., native Windows dev environments) or standard `go test -race ./...` CI runs.
- **Alternatives considered:**
  1. *Docker Toxiproxy only:* Requires a Docker daemon and sidecar orchestration, causing chaos tests to be skipped locally and omitted from standard `go test ./...`.
  2. *Interface/driver mocks:* Cannot exercise real `pgx/v5` TCP wire framing, pool reconnect behavior, or Postgres rollback of aborted sockets.
- **Why chosen approach is preferable:** Listening on an ephemeral localhost TCP port and forwarding real PostgreSQL wire bytes lets us test actual `pgxpool` + River resilience under real OS TCP resets and latency spikes directly inside `go test -race -count=1 ./...` both locally and in GitHub Actions CI.
- **Verification:** `TestNetworkChaosMidFlightResetAndLatency` and `TestWorkerRecoveryAfterDatabaseTCPBlackout` executed against PostgreSQL 16 with `-race`, verifying zero partial/leaked writes on aborted sockets, contiguous `agg_seq` under wire latency, and automatic River worker catch-up after DB disconnect/recovery.

---

## ADR-009: Lock-Free In-Process Prometheus Metrics & Full Control-Plane Mutations
- **Status:** Accepted (Phase 8)
- **What is being built:**
  1. A dependency-free Prometheus/OpenMetrics exposition registry (`internal/observability/metrics.go`) exposed at `GET /metrics` covering HTTP request latency histograms, ingestion outcome counters, River worker job counters, and live `pgxpool.Stat()` connection gauges.
  2. Tenant-scoped Control-Plane endpoints (`GET/POST /v1/control/rules`, `PATCH /v1/control/rules/{id}`, `GET /v1/control/generations`, `GET /v1/control/anomalies`) backed by PostgreSQL RLS (`db.WithTenantTx`).
- **Why it is necessary:** Production services require scrapeable latency/throughput/pool telemetry without external collector lock-in, and Control Center operators need full visibility into quarantined DLQ poison anomalies, historical replay generations, and automated workflow rules without resorting to manual SQL edits.
- **Alternatives considered:**
  1. *Adding heavy OpenTelemetry + Prometheus client dependency trees:* Increases build/vuln surface area across transitive Go dependencies for functionality easily expressed with atomic counters and fixed histogram buckets.
  2. *Read-only UI with CLI/SQL rule seeding:* Prevents live operational rule toggles and hides shadow generation history across browser reloads.
- **Why chosen approach is preferable:** Fixed-bucket atomic histograms add zero external module risk (`govulncheck` clean), `pgxpool.Stat()` renders real connection pressure on every scrape, and RLS-enforced control endpoints reuse the exact `workflow_rules`, `projection_generations`, and `event_dlq_anomalies` tables safely.
- **Verification:** `internal/observability/metrics_test.go` unit tests, real PostgreSQL integration tests in `internal/api/control_integration_test.go` (covering rule creation/validation/toggle, cross-tenant RLS isolation, generations list, DLQ anomalies, and `/metrics`), `go test -race -count=1 ./...`, and `npm run build`.




