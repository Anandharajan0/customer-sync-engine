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
