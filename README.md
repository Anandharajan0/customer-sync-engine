# syncit

Customer event ledger, state reconstruction, and workflow engine built in Go and Postgres.

Most customer-sync pipelines are webhook handlers writing straight to mutable rows. When webhooks retry, arrive out of order, or fail mid-request, state silently drifts and there's no way to tell why a health score changed or why an alert fired.

Syncit keeps an append-only event log in Postgres and derives customer state and workflow triggers from that log.

## How it works

1. **Ingestion (`POST /v1/events`)** validates the payload, computes a canonical SHA-256 hash, increments a row-locked per-customer sequence (`aggregate_heads`), inserts the event, and enqueues a River job inside one Postgres transaction.
   - Same `idempotency_key` + same payload hash returns the original receipt (`200`).
   - Same `idempotency_key` + different payload hash fails with `409 Conflict`.
   - The runtime Postgres role (`syncit_app`) has `UPDATE` and `DELETE` revoked on `events`, with row-level security enforced per tenant.
2. **Workers & Projections** drain events per aggregate in `agg_seq` order (snoozing out-of-order jobs and isolating poison payloads into `event_dlq_anomalies`). Reducers track per-attribute `(occurred_at, agg_seq)` watermarks so late webhooks converge to the same state as ordered history.
3. **Health Scoring & Replay** compute `0-100` scores with factor breakdowns and source `event_id` lineage. Replays build in an isolated `generation_id` without external side effects before atomic promotion.
4. **Workflows & Connectors** handle outbound webhooks and alerts with dispatch leases, circuit breakers, retry exhaustion tracking, and schema/citation checks on AI-generated escalation briefs.

## Running locally

Start Postgres 16 (or point `SYNCIT_DATABASE_URL` and `SYNCIT_ADMIN_DATABASE_URL` at an existing instance):

```powershell
.\scripts\pg-local.ps1 -Action start -Port 55432
```

Run migrations and tests:

```powershell
cd backend
$env:SYNCIT_DATABASE_URL = "postgres://syncit_app:syncit_dev_pass@127.0.0.1:55432/syncit?sslmode=disable"
$env:SYNCIT_ADMIN_DATABASE_URL = "postgres://postgres:postgres@127.0.0.1:55432/syncit?sslmode=disable"

go run ./cmd/migrate
go test -race -count=1 ./...
```

Start the API and worker:

```powershell
go run ./cmd/api
go run ./cmd/worker
```

## Design docs

- [ARCHITECTURE.md](./ARCHITECTURE.md) — module layout and schema
- [INVARIANTS.md](./INVARIANTS.md) — transaction, sequence, and isolation guarantees + limits
- [FAILURE_MODEL.md](./FAILURE_MODEL.md) — crash, duplicate, and poison-event failure matrix
- [DECISIONS.md](./DECISIONS.md) — ADRs and tradeoffs
