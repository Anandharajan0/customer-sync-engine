import { useState } from "react";
import {
  Activity,
  AlertTriangle,
  Bot,
  Database,
  FlaskConical,
  History,
  Layers,
  RefreshCw,
  ShieldCheck,
} from "lucide-react";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import {
  type CustomerRow,
  type HealthSnapshot,
  type LabRunResult,
  type LedgerEventRow,
  type OverviewResponse,
  type ReplayResponse,
  SyncitClient,
  type WorkflowRow,
} from "@/lib/api";

type Tab = "overview" | "timetravel" | "ledger" | "workflows" | "lab";

const tierVariant = (tier: string): "success" | "warning" | "danger" | "default" => {
  if (tier === "healthy") return "success";
  if (tier === "watch") return "warning";
  if (tier === "at_risk" || tier === "critical") return "danger";
  return "default";
};

export function App() {
  const [baseUrl, setBaseUrl] = useState("http://127.0.0.1:8080");
  const [apiKey, setApiKey] = useState("");
  const [tab, setTab] = useState<Tab>("overview");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const [overview, setOverview] = useState<OverviewResponse | null>(null);
  const [events, setEvents] = useState<LedgerEventRow[]>([]);
  const [customers, setCustomers] = useState<CustomerRow[]>([]);
  const [workflows, setWorkflows] = useState<WorkflowRow[]>([]);

  const [selectedCustomer, setSelectedCustomer] = useState("");
  const [timeline, setTimeline] = useState<HealthSnapshot[]>([]);
  const [scrubIdx, setScrubIdx] = useState(0);
  const [replayResult, setReplayResult] = useState<ReplayResponse | null>(null);

  const [labLogs, setLabLogs] = useState<LabRunResult[]>([]);

  const client = new SyncitClient(baseUrl.replace(/\/$/, ""), apiKey);

  const syncAll = async () => {
    if (!apiKey.trim()) {
      setError("Enter a valid tenant Bearer API key to query the live Syncit gateway.");
      return;
    }
    setLoading(true);
    setError(null);
    try {
      const [ov, ev, cu, wf] = await Promise.all([
        client.getOverview(),
        client.getEvents(),
        client.getCustomers(),
        client.getWorkflows(),
      ]);
      setOverview(ov);
      setEvents(ev.events);
      setCustomers(cu.customers);
      setWorkflows(wf.workflows);
      if (!selectedCustomer && cu.customers.length > 0) {
        const firstId = cu.customers[0].aggregate_id;
        setSelectedCustomer(firstId);
        const tl = await client.getTimeline(firstId);
        setTimeline(tl.snapshots);
        setScrubIdx(Math.max(0, tl.snapshots.length - 1));
      }
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(false);
    }
  };

  const inspectCustomer = async (aggId: string) => {
    setSelectedCustomer(aggId);
    setReplayResult(null);
    try {
      const tl = await client.getTimeline(aggId);
      setTimeline(tl.snapshots);
      setScrubIdx(Math.max(0, tl.snapshots.length - 1));
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  const triggerShadowReplay = async () => {
    if (!selectedCustomer) return;
    setLoading(true);
    setError(null);
    try {
      const res = await client.runReplay({
        reducer_version: "v2",
        scorer_version: "v2",
        target_ledger_seq: 0,
        aggregate_id: selectedCustomer,
      });
      setReplayResult(res);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(false);
    }
  };

  const promoteReplay = async (genId: number) => {
    setLoading(true);
    try {
      await client.promoteGeneration(genId);
      await syncAll();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(false);
    }
  };

  const approveWorkflow = async (executionId: string) => {
    setLoading(true);
    setError(null);
    try {
      await client.approveWorkflow(executionId);
      await syncAll();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(false);
    }
  };

  const executeLab = async (scenario: string) => {
    setLoading(true);
    setError(null);
    try {
      const result = await client.runLabScenario(scenario);
      setLabLogs((prev) => [result, ...prev]);
      await syncAll();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(false);
    }
  };

  const activeSnap = timeline[scrubIdx] ?? null;

  return (
    <div className="min-h-screen bg-zinc-950 text-zinc-100">
      <header className="border-b border-zinc-800 bg-zinc-950/90 px-6 py-4">
        <div className="mx-auto flex max-w-7xl flex-wrap items-center justify-between gap-4">
          <div className="flex items-center gap-3">
            <div className="flex h-9 w-9 items-center justify-center rounded-lg bg-indigo-600/20 text-indigo-400 border border-indigo-500/30">
              <ShieldCheck className="h-5 w-5" />
            </div>
            <div>
              <h1 className="text-base font-semibold tracking-tight">Syncit Engineering Control Center</h1>
              <p className="text-xs text-zinc-400">
                Deterministic Event Ledger · River Queue · Time-Travel Replay · Failure Lab
              </p>
            </div>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <input
              value={baseUrl}
              onChange={(e) => setBaseUrl(e.target.value)}
              placeholder="API Base URL"
              className="w-48 rounded-lg border border-zinc-800 bg-zinc-900 px-3 py-1.5 text-xs text-zinc-200 focus:outline-none focus:border-indigo-500"
            />
            <input
              type="password"
              value={apiKey}
              onChange={(e) => setApiKey(e.target.value)}
              placeholder="Bearer syncit_live_..."
              className="w-56 rounded-lg border border-zinc-800 bg-zinc-900 px-3 py-1.5 text-xs text-zinc-200 focus:outline-none focus:border-indigo-500"
            />
            <Button onClick={syncAll} disabled={loading}>
              <RefreshCw className={`h-3.5 w-3.5 ${loading ? "animate-spin" : ""}`} />
              Connect & Refresh
            </Button>
          </div>
        </div>
      </header>

      <nav className="border-b border-zinc-800/80 bg-zinc-900/40 px-6">
        <div className="mx-auto flex max-w-7xl gap-2 py-2 overflow-x-auto">
          {[
            { id: "overview", label: "Overview & Queues", icon: Activity },
            { id: "timetravel", label: "Customer 360 & Time-Travel", icon: History },
            { id: "ledger", label: "Immutable Event Ledger", icon: Database },
            { id: "workflows", label: "Workflows & AI Guardrails", icon: Bot },
            { id: "lab", label: "Failure Simulation Lab", icon: FlaskConical },
          ].map(({ id, label, icon: Icon }) => (
            <button
              key={id}
              onClick={() => setTab(id as Tab)}
              className={`inline-flex items-center gap-2 rounded-lg px-3 py-1.5 text-xs font-medium transition-colors cursor-pointer ${
                tab === id
                  ? "bg-zinc-800 text-white border border-zinc-700"
                  : "text-zinc-400 hover:text-zinc-200 hover:bg-zinc-900"
              }`}
            >
              <Icon className="h-3.5 w-3.5" />
              {label}
            </button>
          ))}
        </div>
      </nav>

      <main className="mx-auto max-w-7xl p-6 space-y-6">
        {error && (
          <div className="flex items-center gap-2 rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-xs text-rose-200">
            <AlertTriangle className="h-4 w-4 shrink-0 text-rose-400" />
            <span>{error}</span>
          </div>
        )}

        {tab === "overview" && (
          <div className="space-y-6">
            <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
              <Card>
                <CardHeader>
                  <CardDescription>Immutable Ledger Events</CardDescription>
                  <CardTitle className="text-2xl font-mono">{overview?.total_events ?? "—"}</CardTitle>
                </CardHeader>
                <CardContent className="text-xs text-zinc-400">Append-only, tenant-RLS enforced</CardContent>
              </Card>
              <Card>
                <CardHeader>
                  <CardDescription>Active Projection Generation</CardDescription>
                  <CardTitle className="text-2xl font-mono">
                    {overview ? `gen_${overview.active_generation_id}` : "—"}
                  </CardTitle>
                </CardHeader>
                <CardContent className="text-xs text-zinc-400">Atomic promotion target</CardContent>
              </Card>
              <Card>
                <CardHeader>
                  <CardDescription>Projected Customers</CardDescription>
                  <CardTitle className="text-2xl font-mono">{overview?.total_customers ?? "—"}</CardTitle>
                </CardHeader>
                <CardContent className="text-xs text-zinc-400">Monotonic agg_seq cursors</CardContent>
              </Card>
              <Card>
                <CardHeader>
                  <CardDescription>DLQ / Poison Anomalies</CardDescription>
                  <CardTitle className="text-2xl font-mono">{overview?.dlq_anomalies ?? "—"}</CardTitle>
                </CardHeader>
                <CardContent className="text-xs text-zinc-400">Isolated from healthy aggregates</CardContent>
              </Card>
            </div>

            <Card>
              <CardHeader>
                <CardTitle className="flex items-center gap-2">
                  <Layers className="h-4 w-4 text-indigo-400" />
                  River Queue Job State Breakdown
                </CardTitle>
                <CardDescription>Transactional outbox jobs persisted atomically with ledger events</CardDescription>
              </CardHeader>
              <CardContent className="flex flex-wrap gap-3">
                {overview && Object.keys(overview.queue_counts).length > 0 ? (
                  Object.entries(overview.queue_counts).map(([state, count]) => (
                    <div
                      key={state}
                      className="flex items-center gap-2 rounded-lg border border-zinc-800 bg-zinc-950 px-3 py-2 text-xs"
                    >
                      <span className="text-zinc-400 uppercase">{state}</span>
                      <span className="font-mono font-semibold text-zinc-100">{count}</span>
                    </div>
                  ))
                ) : (
                  <p className="text-xs text-zinc-500">Connect with a tenant API key to inspect live River queue metrics.</p>
                )}
              </CardContent>
            </Card>
          </div>
        )}

        {tab === "timetravel" && (
          <div className="grid gap-6 lg:grid-cols-3">
            <Card>
              <CardHeader>
                <CardTitle>Projected Customers</CardTitle>
                <CardDescription>Select an aggregate to scrub historical health & lineage</CardDescription>
              </CardHeader>
              <CardContent className="space-y-2">
                {customers.length === 0 && (
                  <p className="text-xs text-zinc-500">No projected customers loaded yet.</p>
                )}
                {customers.map((c) => (
                  <button
                    key={c.aggregate_id}
                    onClick={() => inspectCustomer(c.aggregate_id)}
                    className={`w-full flex items-center justify-between rounded-lg border px-3 py-2 text-left text-xs cursor-pointer ${
                      selectedCustomer === c.aggregate_id
                        ? "border-indigo-500 bg-indigo-950/30"
                        : "border-zinc-800 bg-zinc-950 hover:bg-zinc-900"
                    }`}
                  >
                    <div>
                      <div className="font-mono font-medium">{c.aggregate_id}</div>
                      <div className="text-zinc-400">seq={c.last_applied_agg_seq} · gen={c.generation_id}</div>
                    </div>
                    {c.score !== null && c.risk_tier !== null ? (
                      <Badge variant={tierVariant(c.risk_tier)}>
                        {c.score} ({c.risk_tier})
                      </Badge>
                    ) : (
                      <Badge variant="outline">unscored</Badge>
                    )}
                  </button>
                ))}
              </CardContent>
            </Card>

            <Card className="lg:col-span-2">
              <CardHeader className="flex flex-row items-center justify-between gap-4">
                <div>
                  <CardTitle>Time-Travel Debugger & Algorithm Diff</CardTitle>
                  <CardDescription>
                    Scrub agg_seq snapshots and compare active v1 vs isolated shadow v2 replay
                  </CardDescription>
                </div>
                <Button onClick={triggerShadowReplay} disabled={!selectedCustomer || loading}>
                  Run Isolated v2 Replay
                </Button>
              </CardHeader>
              <CardContent className="space-y-4">
                {timeline.length > 0 ? (
                  <>
                    <div className="space-y-1">
                      <div className="flex justify-between text-xs text-zinc-400">
                        <span>Sequence Step: agg_seq={activeSnap?.agg_seq}</span>
                        <span>Occurred: {activeSnap?.occurred_at}</span>
                      </div>
                      <input
                        type="range"
                        min={0}
                        max={timeline.length - 1}
                        value={scrubIdx}
                        onChange={(e) => setScrubIdx(Number(e.target.value))}
                        className="w-full accent-indigo-500"
                      />
                    </div>

                    {activeSnap && (
                      <div className="rounded-lg border border-zinc-800 bg-zinc-950 p-4 space-y-3 text-xs">
                        <div className="flex items-center justify-between">
                          <span className="font-semibold">
                            Score: <span className="font-mono text-base">{activeSnap.score}</span>/100
                          </span>
                          <Badge variant={tierVariant(activeSnap.risk_tier)}>{activeSnap.risk_tier}</Badge>
                        </div>
                        <div className="space-y-1">
                          <div className="text-zinc-400 font-medium">Explainable Score Factors:</div>
                          {(activeSnap.explanation.factors ?? []).map((f, i) => (
                            <div key={i} className="flex justify-between rounded bg-zinc-900 px-2.5 py-1.5">
                              <span>
                                <span className="font-mono text-zinc-200">{f.name}</span> —{" "}
                                <span className="text-zinc-400">{f.rule}</span>
                              </span>
                              <span className={`font-mono ${f.delta < 0 ? "text-rose-400" : "text-emerald-400"}`}>
                                {f.delta > 0 ? `+${f.delta}` : f.delta}
                              </span>
                            </div>
                          ))}
                        </div>
                        <div className="text-zinc-400">
                          Evidence Event IDs:{" "}
                          <span className="font-mono text-zinc-300">
                            {(activeSnap.evidence_event_ids ?? []).join(", ")}
                          </span>
                        </div>
                      </div>
                    )}
                  </>
                ) : (
                  <p className="text-xs text-zinc-500">Select a customer aggregate to inspect its time-travel history.</p>
                )}

                {replayResult?.diff && (
                  <div className="rounded-lg border border-indigo-700/60 bg-indigo-950/30 p-4 space-y-2 text-xs">
                    <div className="flex items-center justify-between">
                      <span className="font-semibold text-indigo-200">
                        Shadow Replay Ready (gen_{replayResult.generation.generation_id})
                      </span>
                      <Button onClick={() => promoteReplay(replayResult.generation.generation_id)}>
                        Promote gen_{replayResult.generation.generation_id} to Active
                      </Button>
                    </div>
                    <div className="grid grid-cols-2 gap-3 pt-1">
                      <div className="rounded bg-zinc-950 p-2.5">
                        Active gen_{replayResult.diff.gen_a}:{" "}
                        <span className="font-mono font-bold">{replayResult.diff.score_a}</span> ({replayResult.diff.tier_a})
                      </div>
                      <div className="rounded bg-zinc-950 p-2.5">
                        Shadow gen_{replayResult.diff.gen_b}:{" "}
                        <span className="font-mono font-bold">{replayResult.diff.score_b}</span> ({replayResult.diff.tier_b})
                      </div>
                    </div>
                  </div>
                )}
              </CardContent>
            </Card>
          </div>
        )}

        {tab === "ledger" && (
          <Card>
            <CardHeader>
              <CardTitle>Immutable Event Ledger (Latest 50)</CardTitle>
              <CardDescription>Tenant-isolated append-only events with contiguous agg_seq & trace correlation</CardDescription>
            </CardHeader>
            <CardContent className="overflow-x-auto">
              <table className="w-full text-left text-xs">
                <thead className="border-b border-zinc-800 text-zinc-400">
                  <tr>
                    <th className="py-2 pr-3">Ledger</th>
                    <th className="py-2 pr-3">Aggregate</th>
                    <th className="py-2 pr-3">AggSeq</th>
                    <th className="py-2 pr-3">Source / Type</th>
                    <th className="py-2 pr-3">Idempotency Key</th>
                    <th className="py-2">Trace ID</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-zinc-800/60 font-mono">
                  {events.map((ev) => (
                    <tr key={ev.event_id} className="hover:bg-zinc-900/50">
                      <td className="py-2 pr-3">#{ev.ledger_seq}</td>
                      <td className="py-2 pr-3">{ev.aggregate_id}</td>
                      <td className="py-2 pr-3">{ev.agg_seq}</td>
                      <td className="py-2 pr-3">
                        <Badge variant="outline">{ev.source}</Badge> {ev.event_type}
                      </td>
                      <td className="py-2 pr-3 text-zinc-400">{ev.idempotency_key}</td>
                      <td className="py-2 text-zinc-500">{ev.trace_id}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </CardContent>
          </Card>
        )}

        {tab === "workflows" && (
          <Card>
            <CardHeader>
              <CardTitle>Durable Workflow Executions & Guarded AI Audits</CardTitle>
              <CardDescription>Idempotent external actions, retry exhaustion state, and human approval gates</CardDescription>
            </CardHeader>
            <CardContent className="space-y-3">
              {workflows.length === 0 ? (
                <p className="text-xs text-zinc-500">No workflow executions recorded for this tenant yet.</p>
              ) : (
                workflows.map((wf) => (
                  <div key={wf.execution_id} className="rounded-lg border border-zinc-800 bg-zinc-950 p-3 text-xs space-y-2">
                    <div className="flex items-center justify-between">
                      <span className="font-mono">
                        {wf.aggregate_id} @ seq={wf.trigger_agg_seq} (score={wf.trigger_score})
                      </span>
                      <div className="flex items-center gap-2">
                        {(wf.status === "awaiting_approval" || wf.status === "exhausted") && (
                          <Button className="h-7 px-2.5 text-xs" variant="outline" onClick={() => approveWorkflow(wf.execution_id)} disabled={loading}>
                            Approve &amp; Redrive
                          </Button>
                        )}
                        <Badge variant={wf.status === "completed" ? "success" : "warning"}>{wf.status}</Badge>
                      </div>
                    </div>
                    {wf.ai_output && Object.keys(wf.ai_output).length > 0 && (
                      <pre className="overflow-x-auto rounded bg-zinc-900 p-2 text-[11px] text-zinc-300">
                        {JSON.stringify(wf.ai_output, null, 2)}
                      </pre>
                    )}
                  </div>
                ))
              )}
            </CardContent>
          </Card>
        )}

        {tab === "lab" && (
          <div className="space-y-6">
            <Card>
              <CardHeader>
                <CardTitle>Failure Simulation Laboratory</CardTitle>
                <CardDescription>
                  Inject controlled chaos against live PostgreSQL + River and verify invariant auditor results
                </CardDescription>
              </CardHeader>
              <CardContent className="flex flex-wrap gap-3">
                <Button onClick={() => executeLab("duplicate_storm")} disabled={loading}>
                  Simulate 15x Concurrent Duplicate Storm
                </Button>
                <Button variant="secondary" onClick={() => executeLab("conflicting_id")} disabled={loading}>
                  Inject Conflicting Idempotency Reuse (409)
                </Button>
                <Button variant="secondary" onClick={() => executeLab("out_of_order_batch")} disabled={loading}>
                  Inject Out-of-Order Webhook Batch
                </Button>
                <Button variant="destructive" onClick={() => executeLab("poison_pill")} disabled={loading}>
                  Inject Poison Pill Event
                </Button>
              </CardContent>
            </Card>

            <Card>
              <CardHeader>
                <CardTitle>Post-Failure Invariant Auditor Results</CardTitle>
              </CardHeader>
              <CardContent className="space-y-2">
                {labLogs.length === 0 ? (
                  <p className="text-xs text-zinc-500">Run a failure scenario above to verify live invariants.</p>
                ) : (
                  labLogs.map((log, i) => (
                    <div
                      key={i}
                      className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-zinc-800 bg-zinc-950 p-3 text-xs font-mono"
                    >
                      <span>
                        [{log.scenario}] {log.aggregate_id} · accepted={log.accepted} · dup_suppressed=
                        {log.duplicates_suppressed} · conflicts_409={log.conflicts_rejected}
                      </span>
                      <Badge variant={log.sequence_gap_invariant ? "success" : "danger"}>
                        {log.sequence_gap_invariant ? "INV-3 CONTIGUOUS: PASS" : "GAP DETECTED"}
                      </Badge>
                    </div>
                  ))
                )}
              </CardContent>
            </Card>
          </div>
        )}
      </main>
    </div>
  );
}

export default App;
