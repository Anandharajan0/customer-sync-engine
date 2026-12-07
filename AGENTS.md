# AGENTS.md — Engineering Operating Manual

This document defines the rules, conventions, and verification standards for human engineers and AI coding agents working on **Syncit** (`customer-sync-engine`).

## 1. Core Engineering Principles

1. **Correctness before velocity:** Never trade away transactional atomicity, tenant isolation, or deterministic replay for quick CRUD shortcuts.
2. **Evidence over claims:** Never mark a feature complete or record an achievement unless backed by actual committed code and reproducible test output executed after the final edit.
3. **Explain every major decision:** Before implementing a major component, document what is being built, why it is necessary, alternatives considered, why the chosen approach wins, and how correctness will be verified (in `DECISIONS.md` and PR descriptions).
4. **Preserve guarantees explicitly:** Clearly state the boundaries of every guarantee (e.g., at-least-once delivery with effectively-once DB effects vs. external API side-effect limits).

## 2. Repository & Branching Workflow

- **Authoritative Remote:** GitHub private repository `customer-sync-engine` (branch `main` is protected/baseline).
- **Never commit directly to feature-incomplete `main` once baseline is set:** Every milestone uses an isolated branch (`feat/...`, `fix/...`, `docs/...`) and a GitHub Pull Request (`gh pr create`).
- **Never auto-merge PRs** without explicit human approval.
- **Never force-push, rewrite shared history, backdate commits, or commit secrets.**
- **Draft PRs:** Use `--draft` when work is in progress or partial verification remains.

## 3. Code & Architecture Conventions

### Go Backend
- Modular layout under `backend/`:
  - `cmd/api` — HTTP ingestion & control center API server
  - `cmd/worker` — River distributed worker executable
  - `cmd/migrate` — Schema & River migration runner
  - `internal/config` — Typed configuration & validation
  - `internal/db` — PostgreSQL pool, transaction helpers, RLS context helpers
  - `internal/ingestion` — Event validation, canonical hashing, atomic ledger append + River enqueue
  - `internal/ledger` — Immutable event store & contiguous aggregate sequence allocator
  - `internal/jobs` — River job definitions, worker handlers, middleware, panic/crash recovery
  - `internal/projection` — Deterministic reducers, generational state tables, projection cursors
  - `internal/intelligence` — Explainable health scoring, risk signals, evidence lineage
  - `internal/workflow` — Durable multi-step orchestration & bounded AI agent execution
  - `internal/connectors` — Salesforce, HubSpot, Stripe, Slack, Sheets, Analytics adapters
  - `internal/tenant` — Tenant auth, API keys, RBAC, PostgreSQL RLS enforcement
  - `internal/observability` — OpenTelemetry tracing/metrics, structured logging, pprof
- Keep functions small, cohesive, and single-purpose.
- Wrap all errors with context (`fmt.Errorf("...: %w", err)`); distinguish permanent validation/conflict errors from transient retryable errors.
- Pass `context.Context` as the first argument to every I/O function.
- Never silently swallow errors or ignore `tx.Rollback`.

### Frontend (`frontend/`)
- React + TypeScript (strict mode), TailwindCSS, shadcn/ui components.
- Every UI view consuming backend data must surface lineage/audit metadata (event IDs, aggregate sequence, generation ID, trace ID).

## 4. Testing & Verification Standards

Every backend PR must pass:
1. `go vet ./...`
2. `go test -race ./...` (against real PostgreSQL for integration packages, never mocked SQL drivers for transactional/concurrency tests)
3. Specific failure-injection / concurrency / replay tests for the changed subsystem
4. `govulncheck ./...` (when Go modules are present and updated)

Tests must NOT weaken assertions or skip failures silently. If PostgreSQL is unavailable in a restricted environment, explicitly report integration tests as unrun rather than claiming full pass.

## 5. Security & Secrets Hygiene

- `.env`, private keys, credentials, database dumps, and local PG data directories are excluded in `.gitignore`.
- Tenant isolation must be verified across at least two independent tenants and restricted DB roles (non-superuser) so PostgreSQL Row-Level Security (RLS) is genuinely exercised.
