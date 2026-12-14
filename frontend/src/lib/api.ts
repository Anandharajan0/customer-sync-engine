export interface OverviewResponse {
  tenant_id: string;
  active_generation_id: number;
  total_events: number;
  total_customers: number;
  dlq_anomalies: number;
  queue_counts: Record<string, number>;
}

export interface LedgerEventRow {
  event_id: string;
  ledger_seq: number;
  agg_seq: number;
  source: string;
  idempotency_key: string;
  aggregate_type: string;
  aggregate_id: string;
  event_type: string;
  occurred_at: string;
  ingested_at: string;
  trace_id: string;
  payload: Record<string, unknown>;
}

export interface CustomerRow {
  aggregate_type: string;
  aggregate_id: string;
  generation_id: number;
  last_applied_agg_seq: number;
  state: Record<string, unknown>;
  score: number | null;
  risk_tier: "healthy" | "watch" | "at_risk" | "critical" | null;
}

export interface ScoreFactor {
  name: string;
  delta: number;
  observed_value: string;
  rule: string;
  evidence_event_ids?: string[];
}

export interface HealthSnapshot {
  agg_seq: number;
  occurred_at: string;
  score: number;
  risk_tier: string;
  reducer_version: string;
  scorer_version: string;
  explanation: {
    base_score: number;
    final_score: number;
    scorer_version: string;
    reducer_version: string;
    factors?: ScoreFactor[];
  };
  evidence_event_ids: string[];
}

export interface WorkflowRow {
  execution_id: string;
  aggregate_id: string;
  trigger_agg_seq: number;
  trigger_score: number;
  status: string;
  created_at: string;
  ai_output?: Record<string, unknown>;
}

export interface AnomalyRow {
  anomaly_id: string;
  event_id?: string;
  river_job_id?: number;
  aggregate_type: string;
  aggregate_id: string;
  agg_seq?: number;
  failure_class: string;
  error_message: string;
  created_at: string;
}

export interface GenerationRow {
  tenant_id: string;
  generation_id: number;
  status: string;
  reducer_version: string;
  scorer_version: string;
  target_ledger_seq: number;
  error_message?: string;
  created_at: string;
  promoted_at?: string;
}

export interface WorkflowRuleRow {
  rule_id: string;
  name: string;
  condition_type: "score_below" | "unresolved_payment_failure" | "risk_tier_critical";
  threshold: number;
  action_kind: "slack_alert" | "hubspot_task" | "ai_escalation_brief";
  requires_approval: boolean;
  enabled: boolean;
  created_at: string;
}

export interface LabRunResult {
  scenario: string;
  aggregate_id: string;
  accepted: number;
  duplicates_suppressed: number;
  conflicts_rejected: number;
  sequence_gap_invariant: boolean;
}

export interface ReplayResponse {
  generation: {
    generation_id: number;
    reducer_version: string;
    scorer_version: string;
    target_ledger_seq: number;
  };
  status: string;
  diff?: {
    aggregate_id: string;
    gen_a: number;
    gen_b: number;
    score_a: number;
    score_b: number;
    tier_a: string;
    tier_b: string;
  };
}

export class SyncitClient {
  constructor(private baseUrl: string, private apiKey: string) {}

  private async request<T>(path: string, init?: RequestInit): Promise<T> {
    const res = await fetch(`${this.baseUrl}${path}`, {
      ...init,
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${this.apiKey}`,
        ...(init?.headers ?? {}),
      },
    });
    if (!res.ok) {
      const txt = await res.text();
      throw new Error(`HTTP ${res.status}: ${txt}`);
    }
    return (await res.json()) as T;
  }

  getOverview(): Promise<OverviewResponse> {
    return this.request("/v1/control/overview");
  }

  getEvents(): Promise<{ events: LedgerEventRow[] }> {
    return this.request("/v1/control/events");
  }

  getAnomalies(): Promise<{ anomalies: AnomalyRow[] }> {
    return this.request("/v1/control/anomalies");
  }

  getCustomers(): Promise<{ customers: CustomerRow[] }> {
    return this.request("/v1/control/customers");
  }

  getTimeline(aggId: string): Promise<{ aggregate_id: string; snapshots: HealthSnapshot[] }> {
    return this.request(`/v1/control/customers/${encodeURIComponent(aggId)}/timeline`);
  }

  getGenerations(): Promise<{ generations: GenerationRow[] }> {
    return this.request("/v1/control/generations");
  }

  getRules(): Promise<{ rules: WorkflowRuleRow[] }> {
    return this.request("/v1/control/rules");
  }

  createRule(payload: {
    name: string;
    condition_type: string;
    threshold: number;
    action_kind: string;
    requires_approval: boolean;
  }): Promise<WorkflowRuleRow> {
    return this.request("/v1/control/rules", {
      method: "POST",
      body: JSON.stringify(payload),
    });
  }

  toggleRule(ruleId: string, enabled: boolean): Promise<{ rule_id: string; enabled: boolean }> {
    return this.request(`/v1/control/rules/${ruleId}`, {
      method: "PATCH",
      body: JSON.stringify({ enabled }),
    });
  }

  getWorkflows(): Promise<{ workflows: WorkflowRow[] }> {
    return this.request("/v1/control/workflows");
  }

  runReplay(payload: {
    reducer_version: string;
    scorer_version: string;
    target_ledger_seq: number;
    aggregate_id: string;
  }): Promise<ReplayResponse> {
    return this.request("/v1/control/replay", {
      method: "POST",
      body: JSON.stringify(payload),
    });
  }

  promoteGeneration(genId: number): Promise<{ status: string; active_generation_id: number }> {
    return this.request(`/v1/control/generations/${genId}/promote`, {
      method: "POST",
    });
  }

  approveWorkflow(executionId: string, approver = "control-center"): Promise<{ status: string; execution_id: string; approved_by: string; dispatched: boolean }> {
    return this.request(`/v1/control/workflows/${executionId}/approve`, {
      method: "POST",
      body: JSON.stringify({ approver }),
    });
  }

  runLabScenario(scenario: string): Promise<LabRunResult> {
    return this.request("/v1/control/lab/run", {
      method: "POST",
      body: JSON.stringify({ scenario }),
    });
  }
}
