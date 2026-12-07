-- Phase 3 & 4 Schema: Explainable Health Snapshots & Dead-Letter Anomaly Tracking

CREATE TABLE IF NOT EXISTS customer_health_snapshots (
    tenant_id UUID NOT NULL,
    generation_id BIGINT NOT NULL,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    agg_seq BIGINT NOT NULL CHECK (agg_seq >= 1),
    occurred_at TIMESTAMPTZ NOT NULL,
    score INT NOT NULL CHECK (score >= 0 AND score <= 100),
    risk_tier TEXT NOT NULL CHECK (risk_tier IN ('healthy', 'watch', 'at_risk', 'critical')),
    reducer_version TEXT NOT NULL,
    scorer_version TEXT NOT NULL,
    explanation JSONB NOT NULL,
    evidence_event_ids UUID[] NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, generation_id, aggregate_type, aggregate_id, agg_seq),
    FOREIGN KEY (tenant_id, generation_id) REFERENCES projection_generations(tenant_id, generation_id)
);

CREATE INDEX IF NOT EXISTS idx_health_snapshots_lookup
    ON customer_health_snapshots (tenant_id, generation_id, aggregate_type, aggregate_id, agg_seq DESC);

CREATE TABLE IF NOT EXISTS event_dlq_anomalies (
    anomaly_id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(tenant_id),
    event_id UUID,
    river_job_id BIGINT,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    agg_seq BIGINT,
    failure_class TEXT NOT NULL CHECK (failure_class IN ('permanent', 'panic', 'exhausted', 'conflict')),
    error_message TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_dlq_anomalies_tenant ON event_dlq_anomalies (tenant_id, created_at DESC);

GRANT SELECT, INSERT, UPDATE ON customer_health_snapshots TO syncit_app;
GRANT SELECT, INSERT ON event_dlq_anomalies TO syncit_app;
GRANT UPDATE (active_generation_id) ON tenants TO syncit_app;

ALTER TABLE customer_health_snapshots ENABLE ROW LEVEL SECURITY;
ALTER TABLE customer_health_snapshots FORCE ROW LEVEL SECURITY;

ALTER TABLE event_dlq_anomalies ENABLE ROW LEVEL SECURITY;
ALTER TABLE event_dlq_anomalies FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_health_snapshots ON customer_health_snapshots;
CREATE POLICY tenant_isolation_health_snapshots ON customer_health_snapshots
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

DROP POLICY IF EXISTS tenant_isolation_dlq_anomalies ON event_dlq_anomalies;
CREATE POLICY tenant_isolation_dlq_anomalies ON event_dlq_anomalies
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);
