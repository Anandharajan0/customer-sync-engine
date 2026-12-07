-- Phase 5 & 6 Schema: Durable Workflow Executions, Step Logs & Guarded AI Agent Runs

CREATE TABLE IF NOT EXISTS workflow_rules (
    rule_id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(tenant_id),
    name TEXT NOT NULL,
    condition_type TEXT NOT NULL CHECK (condition_type IN ('score_below', 'unresolved_payment_failure', 'risk_tier_critical')),
    threshold INT NOT NULL DEFAULT 50,
    action_kind TEXT NOT NULL CHECK (action_kind IN ('slack_alert', 'hubspot_task', 'ai_escalation_brief')),
    requires_approval BOOLEAN NOT NULL DEFAULT false,
    enabled BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS workflow_executions (
    execution_id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(tenant_id),
    rule_id UUID NOT NULL REFERENCES workflow_rules(rule_id),
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    trigger_agg_seq BIGINT NOT NULL,
    trigger_score INT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'awaiting_approval', 'running', 'completed', 'exhausted', 'rejected')),
    evidence_event_ids UUID[] NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_workflow_trigger UNIQUE (tenant_id, rule_id, aggregate_type, aggregate_id, trigger_agg_seq)
);

CREATE TABLE IF NOT EXISTS workflow_steps (
    step_id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(tenant_id),
    execution_id UUID NOT NULL REFERENCES workflow_executions(execution_id),
    step_name TEXT NOT NULL,
    epoch INT NOT NULL DEFAULT 1 CHECK (epoch >= 1),
    idempotency_token TEXT NOT NULL UNIQUE,
    attempt_count INT NOT NULL DEFAULT 0,
    max_attempts INT NOT NULL DEFAULT 3,
    status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'completed', 'failed', 'exhausted')),
    leased_until TIMESTAMPTZ,
    last_error TEXT NOT NULL DEFAULT '',
    external_receipt JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ai_agent_runs (
    run_id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL REFERENCES tenants(tenant_id),
    execution_id UUID NOT NULL REFERENCES workflow_executions(execution_id),
    aggregate_id TEXT NOT NULL,
    model_name TEXT NOT NULL,
    tokens_used INT NOT NULL CHECK (tokens_used >= 0),
    cost_micros BIGINT NOT NULL CHECK (cost_micros >= 0),
    structured_output JSONB NOT NULL,
    approval_status TEXT NOT NULL CHECK (approval_status IN ('pending_approval', 'approved', 'rejected', 'policy_blocked')),
    approved_by TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

GRANT SELECT, INSERT, UPDATE ON workflow_rules, workflow_executions, workflow_steps, ai_agent_runs TO syncit_app;

ALTER TABLE workflow_rules ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_rules FORCE ROW LEVEL SECURITY;
ALTER TABLE workflow_executions ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_executions FORCE ROW LEVEL SECURITY;
ALTER TABLE workflow_steps ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_steps FORCE ROW LEVEL SECURITY;
ALTER TABLE ai_agent_runs ENABLE ROW LEVEL SECURITY;
ALTER TABLE ai_agent_runs FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation_workflow_rules ON workflow_rules;
CREATE POLICY tenant_isolation_workflow_rules ON workflow_rules
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

DROP POLICY IF EXISTS tenant_isolation_workflow_executions ON workflow_executions;
CREATE POLICY tenant_isolation_workflow_executions ON workflow_executions
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

DROP POLICY IF EXISTS tenant_isolation_workflow_steps ON workflow_steps;
CREATE POLICY tenant_isolation_workflow_steps ON workflow_steps
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

DROP POLICY IF EXISTS tenant_isolation_ai_agent_runs ON ai_agent_runs;
CREATE POLICY tenant_isolation_ai_agent_runs ON ai_agent_runs
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);
