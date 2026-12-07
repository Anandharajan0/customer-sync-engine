# syncit

[![Syncit CI](https://github.com/Anandharajan0/customer-sync-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/Anandharajan0/customer-sync-engine/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)

Customer event ledger, deterministic state reconstruction, and durable workflow engine built in Go and Postgres.

Most customer-sync tools just wire webhook handlers directly into mutable database tables. When webhooks retry, show up out of order, or time out mid-flight, rows silently drift and nobody can explain why a health score dropped or why an alert fired.

Syncit treats customer state as a log problem: keep every incoming event immutable in Postgres, derive customer projections from that log, and tie every score and workflow back to the exact event IDs that caused it.

![Syncit Architecture](./docs/architecture.svg)

## What it does

- **Single-transaction ingestion (`POST /v1/events`)** — validates the event, computes a canonical SHA-256 payload hash, bumps a row-locked per-customer sequence (`aggregate_heads`), appends to `events`, and enqueues the River job in one Postgres transaction. Retries return the original receipt (`200`), conflicting payload reuse returns `409 Conflict`, and aborted commits leave zero partial state.
- **Tenant isolation in the database** — the runtime role (`syncit_app`) has `UPDATE` and `DELETE` revoked on `events`, with `FORCE ROW LEVEL SECURITY` scoping reads and writes to `app.current_tenant_id`.
- **Ordered workers & out-of-order convergence** — workers lock `customer_projections` per aggregate, drain missing `agg_seq` events in order, snooze (`river.JobSnooze`) if an earlier sequence hasn't landed yet, and route bad payloads to `event_dlq_anomalies`. Reducers track per-attribute `(occurred_at, agg_seq)` watermarks so late webhooks converge to the same state as ordered history.
- **Explainable scoring & isolated replay** — computes `0–100` customer health scores with factor breakdowns and `evidence_event_ids`. Replays rebuild into a separate `generation_id` with zero external side effects before atomic promotion.
- **Lease-guarded workflows** — outbound webhook/alert steps acquire a 30-second database lease before firing `POST` requests behind a circuit breaker, bump an epoch `Idempotency-Key` on re-drive, and enforce token/cost caps and citation grounding on AI-generated escalation briefs.

## Running locally

Start a local Postgres 16 instance (or set `SYNCIT_DATABASE_URL` and `SYNCIT_ADMIN_DATABASE_URL` to your own):

```powershell
.\scripts\pg-local.ps1 -Action start -Port 55432
```

Run migrations and the full `-race` test suite:

```powershell
cd backend
$env:SYNCIT_DATABASE_URL = "postgres://syncit_app:syncit_dev_pass@127.0.0.1:55432/syncit?sslmode=disable"
$env:SYNCIT_ADMIN_DATABASE_URL = "postgres://postgres:postgres@127.0.0.1:55432/syncit?sslmode=disable"

go run ./cmd/migrate
go test -race -count=1 ./...
```

Start the API and worker processes:

```powershell
go run ./cmd/api
go run ./cmd/worker
```

## Design docs

- [ARCHITECTURE.md](./ARCHITECTURE.md) — module layout and schema
- [INVARIANTS.md](./INVARIANTS.md) — transactional, sequence, and isolation guarantees + limits
- [FAILURE_MODEL.md](./FAILURE_MODEL.md) — crash, duplicate, and poison-event failure matrix
- [DECISIONS.md](./DECISIONS.md) — architecture decision records and tradeoffs
