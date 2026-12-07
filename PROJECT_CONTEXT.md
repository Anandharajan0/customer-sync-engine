# PROJECT_CONTEXT.md — Mission, Domain & Business Context

## 1. Mission

Syncit (`customer-sync-engine`) is deterministic, replayable, fault-tolerant customer intelligence and workflow automation infrastructure.

The project is engineered to demonstrate senior distributed-systems rigor—prioritizing formal invariants, transactional correctness, observability, and reproducible failure recovery—built with the goal of impressing experienced infrastructure engineers (such as the founders and engineers of Assembly/Wavelength) and serving as the foundation for an independent B2B SaaS platform.

## 2. The Problem Domain

B2B customer success and revenue operations teams depend on timely, accurate customer state reconstructed from disparate systems:

- **CRM:** Salesforce, HubSpot (accounts, contacts, opportunities, renewals, owners)
- **Billing:** Stripe (subscriptions, invoices, payment failures, MRR/ARR changes)
- **Communication:** Slack (escalations, sentiment, channel activity, CSM alerts)
- **Spreadsheets & Ops:** Google Sheets (onboarding trackers, QBR checklists)
- **Product Analytics:** Usage telemetry (DAU/WAU, feature adoption, seat utilization)

### Why Naive Integration Pipelines Fail
1. **Duplicate webhooks & retries** cause double-counted revenue or duplicate Slack alerts.
2. **Out-of-order delivery** causes stale snapshots to overwrite newer state.
3. **Partial failures** (event saved, queue job lost, or vice versa) leave systems silently out of sync.
4. **Opaque scores & automations** cannot answer *"Why did this account drop to Red at 14:03 UTC, and why did it page the VP of CS?"*
5. **No safe replay** means bug fixes in scoring or reducer logic cannot be backtested without corrupting live state or re-triggering customer emails.

## 3. Target User Personas

1. **Distributed Systems / Platform Engineer (Engineering Control Center):** Inspects raw event ledger, worker queues, dead-lettered jobs, trace waterfalls, generation replays, and failure-simulation experiments.
2. **Customer Success Operations / RevOps Lead:** Reviews explainable customer health trajectories, evidence-backed churn/expansion risks, and audited workflow executions.

## 4. Domain Vocabulary

- **Tenant:** An isolated customer organization owning its own API keys, connectors, events, projections, and workflows.
- **Aggregate:** A logical customer entity scoped to a tenant, identified by `(tenant_id, aggregate_type, aggregate_id)` (e.g., `account:acct_123`).
- **Event:** An immutable, schema-versioned fact recorded for an aggregate with a tenant-scoped `idempotency_key` and canonical payload hash.
- **Aggregate Sequence (`agg_seq`):** A strictly contiguous, 1-based monotonic integer per `(tenant_id, aggregate_type, aggregate_id)`.
- **Generation (`generation_id`):** An isolated projection/scoring execution namespace (e.g., `gen_1` live, `gen_2` shadow replay) enabling zero-downtime deterministic rebuilds and A/B algorithm comparison.
- **Projection Cursor:** A transactionally updated checkpoint recording the last event/sequence applied to a projection within a generation.
- **Evidence Lineage:** The exact chain `(event_ids, agg_seqs, reducer_version, scorer_version, input_features)` proving how a health score or workflow trigger was computed.
