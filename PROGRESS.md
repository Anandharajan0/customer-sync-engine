# PROGRESS.md — Verified Engineering Progress

> [!IMPORTANT]
> Only accomplishments backed by committed source code and observed passing verification commands are marked `[x]`.

## Phase 1: Project Restoration & Engineering Foundations
- [x] Workspace inspection & recovery audit completed (`D:\Projects\syncit` was empty; no prior `.git` or recoverable local files found on disk).
- [x] Local git repository initialized on `main` with `.gitignore` excluding secrets, binaries, node_modules, and local DB files.
- [x] Core foundational documentation suite created (`README.md`, `AGENTS.md`, `SPECIFICATION.md`, `ARCHITECTURE.md`, `INVARIANTS.md`, `FAILURE_MODEL.md`, `BENCHMARKS.md`, `ROADMAP.md`, `PROJECT_CONTEXT.md`, `DECISIONS.md`, `PROGRESS.md`, `SESSION_REPORT.md`).
- [x] Core toolchain verified (`go 1.27.4`, `gh v2.106.1`, `PostgreSQL 16.16`, `gcc.exe` for `-race`) and local PostgreSQL 16 instance initialized on `127.0.0.1:55432`.
- [x] Baseline committed on `main` (`2e37050`) and development branch `feat/engineering-foundation` created (`gh` remote creation pending user authentication).
- [x] Go module (`backend/`), SQL + River migrations (`000001_foundation.sql`, `rivermigrate`), RLS enforcement under restricted role `syncit_app`, `events` immutability, and `cmd/api`, `cmd/worker`, `cmd/migrate` builds verified (`go vet ./...`, `go test -race -count=1 ./...`).

## Phase 2: Fault-Tolerant Event Ingestion
- [x] Canonical JSON serialization & SHA-256 `payload_hash` (`internal/ingestion/canonical.go`) verified with unit tests.
- [x] Tenant API key provisioning & SHA-256 bearer authentication (`internal/tenant/auth.go`).
- [x] Atomic PostgreSQL ingestion (`internal/ingestion/service.go`): row-locked `aggregate_heads` contiguous `agg_seq`, immutable `events` append, `riverClient.InsertTx` in a single ACID transaction, and concurrency-safe rollback on duplicate race.
- [x] Bounded semaphore backpressure (`429 Too Many Requests` + `Retry-After`) and HTTP gateway (`POST /v1/events`, `/healthz`, `/readyz`).
- [x] Real PostgreSQL `-race` acceptance tests passing (`TestConcurrentIngestionContiguousSequences`, `TestDuplicateStormAndConflictingIdentity`, `TestAtomicRollbackAndAmbiguousCommitRecovery`, `TestHTTPIngestionGatewayAuthConflictAndBackpressure`).

## Phase 3: Transactional Scheduling & Distributed Execution
- [ ] In progress (ADR-007 documented; implementing projection cursor workers, ordered draining, retry classification, and crash recovery tests).

## Phase 4: Customer Projections & Deterministic Replay
- [ ] Not started.

## Phase 5: External Integrations & Reconciliation
- [ ] Not started.

## Phase 6: Durable Workflows & Controlled AI Execution
- [ ] Not started.

## Phase 7: Frontend Control Center & Failure Simulation Laboratory
- [ ] Not started.

## Phase 8: Performance, Security & Reliability Engineering
- [ ] Not started.

## Phase 9: Technical Demonstration, Deployment Prep & Outreach
- [ ] Not started.
