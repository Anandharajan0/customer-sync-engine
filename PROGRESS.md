# PROGRESS.md — Verified Engineering Progress

> [!IMPORTANT]
> Only accomplishments backed by committed source code and observed passing verification commands are marked `[x]`.

## Phase 1: Project Restoration & Engineering Foundations *(PR #1)*
- [x] Local git repository initialized on `main` with `.gitignore` excluding secrets, binaries, `node_modules`, `*.tsbuildinfo`, and local DB data directories.
- [x] Core documentation suite created (`README.md`, `SPECIFICATION.md`, `ARCHITECTURE.md`, `INVARIANTS.md`, `FAILURE_MODEL.md`, `DECISIONS.md`, `BENCHMARKS.md`, `ROADMAP.md`, `PROJECT_CONTEXT.md`, `PROGRESS.md`).
- [x] Go module (`backend/`), SQL + River migrations (`000001_foundation.sql`, `rivermigrate`), restricted role `syncit_app` with `FORCE ROW LEVEL SECURITY`, `events` immutability (`UPDATE`/`DELETE` revoked), and `cmd/api`, `cmd/worker`, `cmd/migrate` binaries implemented.

## Phase 2: Fault-Tolerant Event Ingestion *(PR #1)*
- [x] Canonical JSON serialization & SHA-256 `payload_hash` (`internal/ingestion/canonical.go`) verified with unit tests.
- [x] Tenant API key provisioning & SHA-256 bearer authentication (`internal/tenant/auth.go`).
- [x] Atomic PostgreSQL ingestion (`internal/ingestion/service.go`): row-locked `aggregate_heads` contiguous `agg_seq`, immutable `events` append, `riverClient.InsertTx` in a single ACID transaction, and concurrency-safe rollback on duplicate race.
- [x] Bounded semaphore backpressure (`429 Too Many Requests` + `Retry-After`) and HTTP gateway (`POST /v1/events`, `/healthz`, `/readyz`).
- [x] Real PostgreSQL `-race` tests passing (`TestConcurrentIngestionContiguousSequences`, `TestDuplicateStormAndConflictingIdentity`, `TestAtomicRollbackAndAmbiguousCommitRecovery`, `TestHTTPIngestionGatewayAuthConflictAndBackpressure`).

## Phase 3 & Phase 4: Distributed Workers, Projections & Deterministic Replay *(PR #2)*
- [x] Ordered `ProcessAggregateEventWorker` locking `customer_projections` (`FOR UPDATE`), draining monotonic `agg_seq` ranges, snoozing out-of-order jobs (`river.JobSnooze`), and routing poison payloads into `event_dlq_anomalies` (`000002_projections_and_health.sql`).
- [x] Pure deterministic LWW reducer (`internal/projection/reducer.go`, per-attribute `(occurred_at, agg_seq)` watermarks) and deterministic `[0..100]` explainable health scorer `v1`/`v2` (`internal/intelligence/scorer.go`) with `evidence_event_ids`.
- [x] Isolated generational replay service (`internal/projection/replay.go`: `CreateGeneration`, `ExecuteReplay`, `CompareGenerations`, atomic `PromoteGeneration` on `'ready'` generations with zero live workflow side effects).

## Phase 5 & Phase 6: Webhooks, Durable Workflows & Controlled AI Execution *(PR #3, PR #4, PR #6)*
- [x] Webhook ingress endpoint (`POST /v1/webhooks/{source}`) with optional HMAC-SHA256 verification (`X-Syncit-Signature`) and canonical payload normalization across 6 connector source names (`internal/connectors/connectors.go`), plus dev mock outbound webhook receiver (`POST /v1/dev/mock-webhook`).
- [x] Outbound HTTP `Dispatcher` (`Idempotency-Key` header) behind consecutive-failure `CircuitBreaker`.
- [x] Declarative tenant workflow rules (`000003_workflows_and_ai.sql`: `workflow_rules`, `workflow_executions`, `workflow_steps`, `ai_agent_runs`) evaluated inside the worker projection transaction (`EvaluateAndTriggerTx`), with 30-second DB step leases (`leased_until`), `DispatchWorkflowStepWorker`, retry exhaustion, and epoch-bumped `ApproveAndRedrive`.
- [x] Guarded AI escalation brief framework (`internal/ai/agent.go`) enforcing token/cost budgets, JSON schema + citation grounding, and `pending_approval` gates (currently backed by deterministic offline `DeterministicBriefProvider`; remote LLM adapter pending).

## Phase 7: Control Center UI, Seeder CLI & Failure Lab *(PR #5, PR #6)*
- [x] Control Center HTTP endpoints (`/v1/control/{overview,events,customers,customers/{id}/timeline,replay,generations/{id}/promote,workflows,workflows/{id}/approve,lab/run}`), exact-origin CORS allowlist (`SYNCIT_CORS_ORIGINS`), and authenticated `/debug/pprof/*`.
- [x] React + TypeScript + Tailwind Control Center SPA (`frontend/`) with Overview & Queues, Customer 360 Time-Travel Scrubber + Shadow Replay Diff, Immutable Ledger viewer, Workflow Approve & Redrive, and Failure Simulation Lab.
- [x] Idempotent demo bootstrap CLI (`backend/cmd/seed/main.go`) creating `demo-tenant`, workflow rules, Bearer API keys, and optional sample lifecycle events (`--with-demo-events`).

## Phase 8 & Phase 9: Reliability, Benchmarks & Deployment Prep *(In Progress)*
- [x] CI workflow running `go vet ./...`, `go test -race ./...` against PostgreSQL 16, `govulncheck ./...`, and `frontend` `npm run build` (`.github/workflows/ci.yml`).
- [x] Local benchmark CLI (`backend/cmd/bench/main.go`) and initial verified Windows/PostgreSQL 16 runs recorded in `BENCHMARKS.md` (`3,020.96 events/sec`, `p99 = 18.67ms`, `0` gap violations over `5,000` concurrent events).
- [ ] End-to-end OpenTelemetry span/metric exporters (currently `slog` JSON logs + `trace_id` context propagation only) and live remote LLM `ModelProvider` integration.
- [ ] Toxiproxy chaos test suite execution, multi-node cluster benchmark runs, and backend container/deployment manifests.
