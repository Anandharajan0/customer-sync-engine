# INVARIANTS.md — Formal System Invariants & Guarantee Limits

Every critical claim in Syncit maps to a named invariant, its enforcement mechanism, its verification test, and its explicit boundary.

## 1. Core Correctness Invariants

### INV-1: Atomic Event + Sequence + Job Persistence
- **Statement:** An event exists in `events` if and only if its `(tenant_id, aggregate_type, aggregate_id)` head in `aggregate_heads` advanced to `agg_seq` and its initial River job (`process_aggregate_event`) was committed in the same PostgreSQL transaction.
- **Enforcement:** Single `pgx.Tx` executing:
  1. `INSERT/UPDATE aggregate_heads`
  2. `INSERT INTO events`
  3. `riverClient.InsertTx(ctx, tx, ...)`
- **Verification:** Fault-injection tests aborting before commit, crashing mid-transaction, and killing DB connections mid-flight; post-failure query checks zero orphaned events, zero orphaned jobs, and zero sequence leaks.

### INV-2: Tenant-Scoped Event Idempotency & Conflict Rejection
- **Statement:** For any `(tenant_id, source, idempotency_key)`, at most one event row may ever exist in `events`. Reuse with an identical `payload_hash` returns the original receipt; reuse with a differing `payload_hash` is rejected with `409 Conflict` and never mutates the existing row.
- **Enforcement:** `UNIQUE (tenant_id, source, idempotency_key)` constraint + `ON CONFLICT DO NOTHING` / deterministic conflict inspection inside transaction.
- **Verification:** Concurrent duplicate delivery storm tests (N goroutines racing identical keys) and conflicting-payload tests.

### INV-3: Contiguous Per-Aggregate Sequence Allocation
- **Statement:** For any `(tenant_id, aggregate_type, aggregate_id)` with `N > 0` committed events, the set of `agg_seq` values in `events` is `{1, 2, ..., N}` with no gaps and no duplicates.
- **Enforcement:** `aggregate_heads` row-level lock (`INSERT ... ON CONFLICT DO UPDATE`) inside the ingestion transaction. Rolled-back transactions release the lock and roll back the increment.
- **Verification:** High-concurrency multi-goroutine ingestion on shared and disjoint aggregates + TLA+ model checking of sequence allocation under crash/retry.

### INV-4: Receipt After Commit Only
- **Statement:** An HTTP `202 Accepted` or `200 OK` receipt is transmitted only after `tx.Commit()` returns `nil`.
- **Enforcement:** Handler architecture commits `tx` before serializing the response body.
- **Limit:** If the process crashes or network drops *after* `tx.Commit()` and *before* the HTTP response reaches the caller (ambiguous commit), the caller must retry with the same `idempotency_key` to recover the receipt.

### INV-5: Monotonic Deterministic Projection Progression
- **Statement:** Within a `(tenant_id, generation_id, aggregate_type, aggregate_id)`, `customer_projections.last_applied_agg_seq` increases monotonically and applies each event `[1..K]` in exact `agg_seq` order via a pure deterministic reducer.
- **Enforcement:** Worker locks the projection row (`FOR UPDATE`) and drains missing events `WHERE agg_seq > last_applied_agg_seq ORDER BY agg_seq ASC` sequentially within the worker transaction.
- **Verification:** Out-of-order job execution tests, concurrent worker tests, and reference-model equivalence tests.

### INV-6: Replay Isolation (Zero External Side Effects)
- **Statement:** Replay jobs operate strictly on a non-active `generation_id` (`status = 'building'`) and are structurally incapable of invoking live external connectors or mutating the active generation's projections.
- **Enforcement:** Separate replay job kind / worker pool without connector clients, plus generation-scoped composite keys and promotion state machine (`building` -> `ready` -> `active`).
- **Verification:** Integration test running full replay with spy/sentinel external connectors asserting zero outbound calls.

### INV-7: Multi-Tenant Row Isolation
- **Statement:** No query executed on behalf of Tenant A under the restricted application role can read or mutate rows belonging to Tenant B.
- **Enforcement:** Composite `(tenant_id, ...)` keys, mandatory transaction-scoped `app.current_tenant_id`, and `FORCE ROW LEVEL SECURITY` on all tenant-scoped tables under non-superuser role `syncit_app`.
- **Verification:** Adversarial cross-tenant SQL & HTTP integration suite.

## 2. Explicit Guarantee Limits

| Capability | What Syncit Guarantees | What Syncit Does NOT Guarantee |
| :--- | :--- | :--- |
| **Database Effects** | Effectively-once committed DB state per logical event via idempotency + transactional cursors. | N/A (bounded by PostgreSQL ACID durability). |
| **External APIs (Slack, CRM)** | At-least-once delivery with idempotency tokens, timeouts, circuit breakers, and full attempt logging. | **Never promises exactly-once external API execution** when external APIs lack idempotency keys or fail ambiguously after receipt. |
| **Source Wall-Clock Order** | Preserves `occurred_at` and reconciles out-of-order arrivals deterministically in reducers. | Cannot prevent an external webhook from arriving late; historical snapshots reflect knowledge as of `agg_seq` or reconciled `occurred_at` depending on query mode. |
| **PostgreSQL Durability** | Relies on synchronous commit (`synchronous_commit = on`) on single primary or synchronous replica. | Asynchronous replication failover could lose unshipped WAL if configured asynchronously (documented in ops runbooks). |
