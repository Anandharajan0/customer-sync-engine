-- Syncit Foundation Schema (Phase 1)
-- Establishes restricted runtime role, tenant registry, immutable event ledger,
-- contiguous aggregate sequence allocator, generational projections, and RLS isolation.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'syncit_app') THEN
        CREATE ROLE syncit_app LOGIN PASSWORD 'syncit_dev_pass' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
    END IF;
END
$$;

CREATE TABLE IF NOT EXISTS tenants (
    tenant_id UUID PRIMARY KEY,
    slug TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended')),
    active_generation_id BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS tenant_api_keys (
    key_id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(tenant_id),
    key_prefix TEXT NOT NULL,
    key_hash BYTEA NOT NULL UNIQUE,
    label TEXT NOT NULL,
    revoked_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_tenant_api_keys_tenant ON tenant_api_keys (tenant_id) WHERE revoked_at IS NULL;

CREATE TABLE IF NOT EXISTS aggregate_heads (
    tenant_id UUID NOT NULL REFERENCES tenants(tenant_id),
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    last_seq BIGINT NOT NULL CHECK (last_seq >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, aggregate_type, aggregate_id)
);

CREATE TABLE IF NOT EXISTS events (
    ledger_seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    tenant_id UUID NOT NULL REFERENCES tenants(tenant_id),
    source TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    payload_hash BYTEA NOT NULL,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    agg_seq BIGINT NOT NULL CHECK (agg_seq >= 1),
    event_type TEXT NOT NULL,
    schema_version INT NOT NULL CHECK (schema_version >= 1),
    occurred_at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    trace_id TEXT NOT NULL DEFAULT '',
    payload JSONB NOT NULL,
    CONSTRAINT uq_events_tenant_source_idemp UNIQUE (tenant_id, source, idempotency_key),
    CONSTRAINT uq_events_tenant_agg_seq UNIQUE (tenant_id, aggregate_type, aggregate_id, agg_seq)
);

CREATE INDEX IF NOT EXISTS idx_events_tenant_ingested ON events (tenant_id, ingested_at DESC);
CREATE INDEX IF NOT EXISTS idx_events_tenant_agg_occurred ON events (tenant_id, aggregate_type, aggregate_id, occurred_at, agg_seq);

CREATE TABLE IF NOT EXISTS projection_generations (
    tenant_id UUID NOT NULL REFERENCES tenants(tenant_id),
    generation_id BIGINT NOT NULL CHECK (generation_id >= 1),
    status TEXT NOT NULL CHECK (status IN ('building', 'ready', 'active', 'failed', 'archived')),
    reducer_version TEXT NOT NULL,
    scorer_version TEXT NOT NULL,
    target_ledger_seq BIGINT,
    error_message TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    promoted_at TIMESTAMPTZ,
    PRIMARY KEY (tenant_id, generation_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_projection_generations_one_active
    ON projection_generations (tenant_id)
    WHERE status = 'active';

CREATE TABLE IF NOT EXISTS customer_projections (
    tenant_id UUID NOT NULL,
    generation_id BIGINT NOT NULL,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    last_applied_agg_seq BIGINT NOT NULL DEFAULT 0 CHECK (last_applied_agg_seq >= 0),
    reconciled_watermark_at TIMESTAMPTZ,
    state JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, generation_id, aggregate_type, aggregate_id),
    FOREIGN KEY (tenant_id, generation_id) REFERENCES projection_generations(tenant_id, generation_id)
);

-- Privilege hardening: syncit_app cannot mutate or delete immutable ledger events.
GRANT USAGE ON SCHEMA public TO syncit_app;
GRANT SELECT, INSERT ON tenants, tenant_api_keys TO syncit_app;
GRANT SELECT, INSERT, UPDATE ON aggregate_heads, projection_generations, customer_projections TO syncit_app;
GRANT SELECT, INSERT ON events TO syncit_app;
REVOKE UPDATE, DELETE ON events FROM syncit_app;

-- Row-Level Security enforcement for multi-tenant isolation.
ALTER TABLE aggregate_heads ENABLE ROW LEVEL SECURITY;
ALTER TABLE aggregate_heads FORCE ROW LEVEL SECURITY;

ALTER TABLE events ENABLE ROW LEVEL SECURITY;
ALTER TABLE events FORCE ROW LEVEL SECURITY;

ALTER TABLE projection_generations ENABLE ROW LEVEL SECURITY;
ALTER TABLE projection_generations FORCE ROW LEVEL SECURITY;

ALTER TABLE customer_projections ENABLE ROW LEVEL SECURITY;
ALTER TABLE customer_projections FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_aggregate_heads ON aggregate_heads;
CREATE POLICY tenant_isolation_aggregate_heads ON aggregate_heads
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

DROP POLICY IF EXISTS tenant_isolation_events ON events;
CREATE POLICY tenant_isolation_events ON events
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

DROP POLICY IF EXISTS tenant_isolation_projection_generations ON projection_generations;
CREATE POLICY tenant_isolation_projection_generations ON projection_generations
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

DROP POLICY IF EXISTS tenant_isolation_customer_projections ON customer_projections;
CREATE POLICY tenant_isolation_customer_projections ON customer_projections
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);
