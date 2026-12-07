# ROADMAP.md — Phased Engineering Roadmap

Each phase is delivered via isolated feature branches and Pull Requests with verified tests before moving forward.

## Phase 1: Project Restoration & Engineering Foundations
- Inspect environment, confirm local recovery status, install core toolchain (Go, GitHub CLI, PostgreSQL).
- Establish `.gitignore`, foundational specs (`SPECIFICATION.md`, `ARCHITECTURE.md`, `INVARIANTS.md`, `FAILURE_MODEL.md`, `DECISIONS.md`, `ROADMAP.md`, `BENCHMARKS.md`, `PROJECT_CONTEXT.md`, `PROGRESS.md`, `SESSION_REPORT.md`).
- Initialize `main` baseline and `feat/engineering-foundation` branch; configure GitHub remote when authenticated.
- Scaffold Go module (`backend/go.mod`), `cmd/api`, `cmd/worker`, `cmd/migrate`, config, structured logging, health/readiness endpoints, and base PostgreSQL schema + River migrations.

## Phase 2: Fault-Tolerant Event Ingestion
- Canonical JSON hashing (`payload_hash`), tenant API key auth, and bounded backpressure middleware.
- Atomic PostgreSQL ingestion transaction: `aggregate_heads` contiguous `agg_seq` allocation + immutable `events` insert + `riverClient.InsertTx`.
- Duplicate idempotency return (`200`), conflicting payload rejection (`409`), receipt-after-commit enforcement.
- Real PostgreSQL concurrency storm tests, conflict tests, ambiguous commit recovery tests, and `go test -race`.

## Phase 3: Transactional Scheduling & Distributed Execution
- Distributed River worker binary (`cmd/worker`) with graceful shutdown and panic recovery.
- Transactional projection cursor locking (`FOR UPDATE`) and ordered sequence draining (`agg_seq` monotonic application).
- Retry classification (transient vs. permanent/poison pill), dead-letter visibility, and worker crash-before/after-commit integration tests.

## Phase 4: Customer Projections & Deterministic Replay
- Pure deterministic customer state reducer (`v1` & `v2`) and out-of-order `occurred_at` reconciliation rules.
- Versioned `projection_generations` (`building` -> `ready` -> `active` -> `archived`) with atomic conditional promotion.
- Isolated replay worker & API endpoints guaranteeing zero live external side effects.
- Explainable health scoring engine (`[0..100]`) with per-factor lineage & source `event_id` references.
- Reference-model equivalence tests, seeded model-based tests, and fuzz tests.

## Phase 5: External Integrations & Reconciliation
- Pluggable connector interfaces + realistic adapters/simulators for Stripe, HubSpot, Salesforce, Slack, Google Sheets, and Product Analytics.
- Webhook signature verification, normalizers, rate-limited polling reconciliation, and drift detection.

## Phase 6: Durable Workflows & Controlled AI Execution
- Declarative workflow rule engine triggered on deterministic state/score transitions.
- Durable `workflow_executions` and `workflow_steps` with per-step idempotency tokens, circuit breakers, and retry exhaustion recovery.
- Controlled AI agent execution sandbox: strict JSON schema outputs, read-only evidence tools, token/cost caps, and human-approval gates.

## Phase 7: Frontend Control Center & Failure Simulation Laboratory
- React + TypeScript + TailwindCSS + shadcn/ui Engineering Control Center.
- Live Event Ledger, Queue/Worker Inspector, Time-Travel Customer Debugger (generation diff & score lineage), Workflow Audit Log.
- Interactive Failure Simulation Laboratory (inject crashes, duplicate storms, out-of-order batches, Toxiproxy DB latency/outages) with real-time Invariant Auditor.

## Phase 8: Performance, Security & Reliability Engineering
- OpenTelemetry trace propagation end-to-end + `pprof` CPU/heap/mutex profiling & hot-path optimization.
- `k6` load testing, Toxiproxy chaos suite, TLA+ & TLC formal model verification of sequence allocation + transactional outbox + generation promotion.
- Multi-tenant PostgreSQL RLS adversarial suite, `govulncheck`, Trivy container/FS scans, and backup/restore verification.

## Phase 9: Technical Demonstration, Deployment Prep & Outreach
- Production Dockerfiles, AWS ECS/S3 IaC & deployment blueprint (pending explicit authorization).
- Reproducible demo scenarios, architecture walkthrough guide, and benchmark report.
