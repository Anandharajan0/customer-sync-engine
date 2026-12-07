# FAILURE_MODEL.md — Failure Taxonomy, Blast Radius & Recovery

Syncit is designed around explicit failure scenarios rather than happy-path assumptions.

## 1. Failure Matrix

| Failure Mode | Trigger / Scenario | Expected System Behavior | Verification Method |
| :--- | :--- | :--- | :--- |
| **F1: Duplicate Delivery Storm** | Webhook provider retries `POST /v1/events` 50x concurrently due to slow ACK. | Exactly 1 row in `events`, 1 `agg_seq`, 1 initial River job; 1st gets `202`, duplicates get `200` with identical receipt. | Concurrent goroutine storm test against real PostgreSQL. |
| **F2: Conflicting Idempotency Reuse** | Buggy producer reuses `idempotency_key` with modified payload. | Rejected with `409 Conflict`; original event untouched; anomaly logged. | API + DB integration test verifying immutability. |
| **F3: Ambiguous Commit** | Network drops or API crashes right after `tx.Commit()` before HTTP response is sent. | Event & job are safely persisted; client retry with same key receives `200` with original receipt. | Fault hook after `Commit()` + client retry test. |
| **F4: Mid-Transaction Abort / DB Disconnect** | Connection killed between `INSERT events` and `riverClient.InsertTx` or before `Commit()`. | PostgreSQL rolls back entire transaction; zero event, zero sequence bump, zero River job. | Toxiproxy/connection-kill test + invariant audit query. |
| **F5: Worker Crash Before Commit** | Worker killed (`SIGKILL` / panic) mid-reduction before committing projection update. | River visibility timeout / rescue reclaims job; next worker processes cleanly from unchanged `last_applied_agg_seq`. | Deterministic barrier crash test + panic recovery test. |
| **F6: Worker Crash After Commit (Before Ack)** | Worker commits projection & cursor, crashes before River marks job completed. | River re-delivers job; worker observes `agg_seq <= last_applied_agg_seq` and exits idempotently without double-applying. | Post-commit fault hook + duplicate execution check. |
| **F7: Out-of-Order Job Scheduling** | `agg_seq=2` worker runs before `agg_seq=1` worker completes. | `agg_seq=2` worker drains from `last_applied_agg_seq + 1` in sequence order or snoozes until predecessor commits; reducer never skips or reverses. | Barrier-forced reverse-order worker test. |
| **F8: Poison Pill Event** | Malformed or unprocessable event payload causes deterministic reducer error or panic. | Permanent errors / panics fail safely, increment attempt count, route to dead-letter (`discarded`), and alert without starving healthy aggregates. | Poison event test verifying isolation of healthy tenants/aggregates. |
| **F9: Database Outage / Saturation** | PostgreSQL unreachable or pool exhausted under spike. | Gateway sheds excess load (`429`/`503`), circuit opens gracefully, workers back off and resume cleanly when DB returns. | Toxiproxy latency/blackhole test + recovery assertion. |
| **F10: Failed / Concurrent Generation Promotion** | Replay crashes mid-build or two operators race to promote different generations. | Only `ready` generations can promote via conditional `UPDATE`; failed generations remain isolated and never become `active`. | Concurrent promotion race test + failed replay test. |
| **F11: Exhausted Retries (Workflows)** | Downstream Slack/HubSpot returns `500` past `MaxAttempts`. | Workflow step enters `exhausted` state; operator can inspect error, fix credentials/endpoint, and safely re-drive from durable state. | Mock HTTP 500 server + retry exhaustion & manual replay test. |
| **F12: Cross-Tenant Access Attempt** | Compromised query or API misuse tries reading Tenant B with Tenant A context. | PostgreSQL RLS + composite key filter return 0 rows / deny access. | Cross-tenant penetration integration test. |

## 2. Recovery Verification Protocol

Every failure simulation in the Failure Simulation Laboratory runs a post-recovery **Invariant Auditor** verifying:
1. No gaps in `agg_seq` for any aggregate (`COUNT(*) == MAX(agg_seq)` and `MIN(agg_seq) == 1`).
2. Every committed event has a matching projection application (when queue drained).
3. Every projection state matches `ReferenceReduce(events[1..last_applied_agg_seq])` byte-for-byte.
4. Zero cross-tenant leakage and zero unintended external side effects during replay.
