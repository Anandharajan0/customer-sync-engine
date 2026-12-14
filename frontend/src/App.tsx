import { useEffect, useMemo, useState } from "react";
import {
  Activity,
  AlertTriangle,
  ArrowRight,
  Bot,
  Check,
  Clock,
  Copy,
  Database,
  FlaskConical,
  History,
  KeyRound,
  Moon,
  RefreshCw,
  Search,
  Sun,
  Terminal,
} from "lucide-react";

import { ScoreTrajectoryChart } from "@/components/ScoreTrajectoryChart";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import {
  type AnomalyRow,
  type CustomerRow,
  type GenerationRow,
  type HealthSnapshot,
  type LabRunResult,
  type LedgerEventRow,
  type OverviewResponse,
  type ReplayResponse,
  SyncitClient,
  type WorkflowRow,
  type WorkflowRuleRow,
} from "@/lib/api";

type Tab = "overview" | "timetravel" | "ledger" | "workflows" | "lab";
type Theme = "light" | "dark";

const TAB_META: Record<Tab, { title: string; subtitle: string }> = {
  overview: {
    title: "Overview & Queues",
    subtitle: "Ledger totals, active projection generation, and River job distribution",
  },
  timetravel: {
    title: "Customer 360 & Time-Travel",
    subtitle: "Scrub historical agg_seq snapshots, inspect factor lineage, and diff v2 shadow replays",
  },
  ledger: {
    title: "Immutable Event Ledger",
    subtitle: "Append-only events scoped by PostgreSQL RLS with contiguous per-customer agg_seq",
  },
  workflows: {
    title: "Workflows & AI Audits",
    subtitle: "Lease-guarded outbound dispatch, bounded escalation briefs, and approval gates",
  },
  lab: {
    title: "Failure Simulation Lab",
    subtitle: "Inject duplicate storms, 409 conflicts, out-of-order batches, and poison pills",
  },
};

const tierVariant = (tier: string): "success" | "warning" | "danger" | "default" => {
  if (tier === "healthy") return "success";
  if (tier === "watch") return "warning";
  if (tier === "at_risk" || tier === "critical") return "danger";
  return "default";
};

const workflowStatusVariant = (status: string): "success" | "warning" | "danger" | "info" | "default" => {
  if (status === "completed") return "success";
  if (status === "awaiting_approval") return "warning";
  if (status === "exhausted" || status === "rejected") return "danger";
  if (status === "pending" || status === "running") return "info";
  return "default";
};

const scoreBarColor = (score: number): string => {
  if (score >= 80) return "bg-emerald-600 dark:bg-emerald-500";
  if (score >= 60) return "bg-amber-500 dark:bg-amber-400";
  return "bg-rose-600 dark:bg-rose-500";
};

const strProp = (obj: Record<string, unknown>, key: string): string | null => {
  const v = obj[key];
  return typeof v === "string" && v.length > 0 ? v : null;
};

const numProp = (obj: Record<string, unknown>, key: string): number | null => {
  const v = obj[key];
  return typeof v === "number" ? v : null;
};

const formatMRR = (cents: number | null): string => {
  if (cents === null) return "—";
  return `$${(cents / 100).toLocaleString("en-US", { maximumFractionDigits: 0 })}/mo`;
};

const formatTime = (iso: string): string => {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toISOString().replace("T", " ").slice(0, 19) + " UTC";
};

export function App() {
  const [theme, setTheme] = useState<Theme>(() => {
    const saved = typeof window !== "undefined" ? window.localStorage.getItem("syncit-theme") : null;
    return saved === "dark" ? "dark" : "light";
  });

  useEffect(() => {
    document.documentElement.classList.toggle("dark", theme === "dark");
    window.localStorage.setItem("syncit-theme", theme);
  }, [theme]);

  const [baseUrl, setBaseUrl] = useState("http://127.0.0.1:8080");
  const [apiKey, setApiKey] = useState("");
  const [tab, setTab] = useState<Tab>("overview");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [lastSyncedAt, setLastSyncedAt] = useState<string | null>(null);
  const [copiedKey, setCopiedKey] = useState<string | null>(null);

  const [overview, setOverview] = useState<OverviewResponse | null>(null);
  const [events, setEvents] = useState<LedgerEventRow[]>([]);
  const [anomalies, setAnomalies] = useState<AnomalyRow[]>([]);
  const [customers, setCustomers] = useState<CustomerRow[]>([]);
  const [generations, setGenerations] = useState<GenerationRow[]>([]);
  const [rules, setRules] = useState<WorkflowRuleRow[]>([]);
  const [workflows, setWorkflows] = useState<WorkflowRow[]>([]);

  const [selectedCustomer, setSelectedCustomer] = useState("");
  const [timeline, setTimeline] = useState<HealthSnapshot[]>([]);
  const [scrubIdx, setScrubIdx] = useState(0);
  const [replayResult, setReplayResult] = useState<ReplayResponse | null>(null);

  const [ledgerView, setLedgerView] = useState<"events" | "anomalies">("events");
  const [ledgerFilter, setLedgerFilter] = useState("");
  const [selectedEvent, setSelectedEvent] = useState<LedgerEventRow | null>(null);
  const [labLogs, setLabLogs] = useState<LabRunResult[]>([]);

  const [newRuleName, setNewRuleName] = useState("");
  const [newRuleCond, setNewRuleCond] = useState<"score_below" | "unresolved_payment_failure" | "risk_tier_critical">("score_below");
  const [newRuleThreshold, setNewRuleThreshold] = useState(50);
  const [newRuleAction, setNewRuleAction] = useState<"slack_alert" | "hubspot_task" | "ai_escalation_brief">("slack_alert");
  const [newRuleApproval, setNewRuleApproval] = useState(false);

  const client = useMemo(() => new SyncitClient(baseUrl.replace(/\/$/, ""), apiKey), [baseUrl, apiKey]);

  const copyText = (id: string, value: string) => {
    void navigator.clipboard?.writeText(value);
    setCopiedKey(id);
    window.setTimeout(() => setCopiedKey((curr) => (curr === id ? null : curr)), 1400);
  };

  const syncAll = async () => {
    if (!apiKey.trim()) {
      setError("Paste a tenant Bearer API key (`syncit_live_...` from cmd/seed) in the sidebar to connect.");
      return;
    }
    setLoading(true);
    setError(null);
    try {
      const [ov, ev, an, cu, gen, rl, wf] = await Promise.all([
        client.getOverview(),
        client.getEvents(),
        client.getAnomalies(),
        client.getCustomers(),
        client.getGenerations(),
        client.getRules(),
        client.getWorkflows(),
      ]);
      setOverview(ov);
      setEvents(ev.events);
      setAnomalies(an.anomalies);
      setCustomers(cu.customers);
      setGenerations(gen.generations);
      setRules(rl.rules);
      setWorkflows(wf.workflows);
      setLastSyncedAt(new Date().toLocaleTimeString());

      const targetCust =
        cu.customers.find((c) => c.aggregate_id === selectedCustomer)?.aggregate_id ??
        cu.customers[0]?.aggregate_id ??
        "";
      if (targetCust) {
        setSelectedCustomer(targetCust);
        const tl = await client.getTimeline(targetCust);
        setTimeline(tl.snapshots);
        setScrubIdx(Math.max(0, tl.snapshots.length - 1));
      } else {
        setTimeline([]);
        setScrubIdx(0);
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
    setError(null);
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
      await syncAll();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(false);
    }
  };

  const addRule = async () => {
    if (!newRuleName.trim()) {
      setError("Rule name is required.");
      return;
    }
    setLoading(true);
    setError(null);
    try {
      await client.createRule({
        name: newRuleName.trim(),
        condition_type: newRuleCond,
        threshold: newRuleThreshold,
        action_kind: newRuleAction,
        requires_approval: newRuleApproval,
      });
      setNewRuleName("");
      await syncAll();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(false);
    }
  };

  const toggleRuleStatus = async (ruleId: string, nextEnabled: boolean) => {
    setLoading(true);
    setError(null);
    try {
      await client.toggleRule(ruleId, nextEnabled);
      await syncAll();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(false);
    }
  };

  const promoteReplay = async (genId: number) => {
    setLoading(true);
    setError(null);
    try {
      await client.promoteGeneration(genId);
      setReplayResult(null);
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

  const activeCustomerRow = customers.find((c) => c.aggregate_id === selectedCustomer) ?? null;
  const activeSnap = timeline[scrubIdx] ?? null;
  const pendingApprovalCount = workflows.filter((w) => w.status === "awaiting_approval").length;

  const filteredEvents = useMemo(() => {
    const q = ledgerFilter.trim().toLowerCase();
    if (!q) return events;
    return events.filter(
      (ev) =>
        ev.aggregate_id.toLowerCase().includes(q) ||
        ev.event_type.toLowerCase().includes(q) ||
        ev.source.toLowerCase().includes(q) ||
        ev.idempotency_key.toLowerCase().includes(q) ||
        ev.trace_id.toLowerCase().includes(q)
    );
  }, [events, ledgerFilter]);

  const totalQueueJobs = overview
    ? Object.values(overview.queue_counts).reduce((sum, count) => sum + count, 0)
    : 0;

  return (
    <div className="min-h-screen flex flex-col lg:flex-row bg-[var(--bg-canvas)] text-[var(--text-primary)]">
      {/* Left Engineering Sidebar */}
      <aside className="w-full lg:w-64 shrink-0 border-b lg:border-b-0 lg:border-r border-[var(--border-subtle)] bg-[var(--bg-surface)] flex flex-col justify-between">
        <div>
          {/* Wordmark & Connection Status */}
          <div className="px-4 py-4 border-b border-[var(--border-subtle)] flex items-center justify-between">
            <div className="flex items-center gap-2.5">
              <div className="h-6 w-6 rounded border border-[var(--border-strong)] bg-[var(--btn-primary-bg)] text-[var(--btn-primary-fg)] flex items-center justify-center font-mono text-xs font-bold">
                S
              </div>
              <div>
                <div className="text-sm font-semibold tracking-tight leading-none">Syncit</div>
                <div className="text-[10px] font-mono text-[var(--text-muted)] mt-0.5">control-plane</div>
              </div>
            </div>
            {overview ? (
              <span className="inline-flex items-center gap-1.5 font-mono text-[10px] font-medium text-emerald-700 dark:text-emerald-400">
                <span className="h-1.5 w-1.5 rounded-full bg-emerald-500" />
                gen_{overview.active_generation_id}
              </span>
            ) : (
              <span className="inline-flex items-center gap-1.5 font-mono text-[10px] text-[var(--text-muted)]">
                <span className="h-1.5 w-1.5 rounded-full bg-zinc-400 dark:bg-zinc-600" />
                standby
              </span>
            )}
          </div>

          {/* Gateway Connection Form */}
          <form
            className="p-4 border-b border-[var(--border-subtle)] space-y-2"
            onSubmit={(e) => {
              e.preventDefault();
              void syncAll();
            }}
          >
            <div className="text-[10px] font-semibold uppercase tracking-wider text-[var(--text-muted)]">
              Gateway Target
            </div>
            <input
              value={baseUrl}
              onChange={(e) => setBaseUrl(e.target.value)}
              placeholder="http://127.0.0.1:8080"
              aria-label="API Base URL"
              className="w-full rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] px-2.5 py-1.5 font-mono text-[11px] text-[var(--text-primary)] placeholder:text-[var(--text-muted)] focus:outline-none focus:border-[var(--accent)]"
            />
            <div className="relative">
              <KeyRound className="pointer-events-none absolute left-2.5 top-2 h-3 w-3 text-[var(--text-muted)]" />
              <input
                type="password"
                value={apiKey}
                onChange={(e) => setApiKey(e.target.value)}
                placeholder="syncit_live_..."
                aria-label="Tenant Bearer API Key"
                className="w-full rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] pl-7 pr-2.5 py-1.5 font-mono text-[11px] text-[var(--text-primary)] placeholder:text-[var(--text-muted)] focus:outline-none focus:border-[var(--accent)]"
              />
            </div>
            <Button type="submit" disabled={loading} className="w-full">
              <RefreshCw className={`h-3 w-3 ${loading ? "animate-spin" : ""}`} />
              {overview ? "Sync State" : "Connect Gateway"}
            </Button>
          </form>

          {/* Navigation */}
          <nav className="p-3 space-y-4">
            <div>
              <div className="px-2 pb-1.5 text-[10px] font-semibold uppercase tracking-wider text-[var(--text-muted)]">
                Data Plane
              </div>
              <div className="space-y-0.5">
                {[
                  { id: "overview" as const, label: "Overview & Queues", icon: Activity },
                  {
                    id: "timetravel" as const,
                    label: "Customer 360",
                    icon: History,
                    count: customers.length,
                  },
                  {
                    id: "ledger" as const,
                    label: "Event Ledger",
                    icon: Database,
                    count: events.length,
                  },
                ].map(({ id, label, icon: Icon, count }) => (
                  <button
                    key={id}
                    onClick={() => setTab(id)}
                    className={`w-full flex items-center justify-between rounded-md px-2.5 py-1.5 text-xs font-medium transition-colors cursor-pointer ${
                      tab === id
                        ? "bg-[var(--bg-subtle)] text-[var(--text-primary)]"
                        : "text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
                    }`}
                  >
                    <span className="flex items-center gap-2">
                      <Icon className="h-3.5 w-3.5" />
                      {label}
                    </span>
                    {typeof count === "number" && overview && (
                      <span className="font-mono text-[10px] text-[var(--text-muted)]">{count}</span>
                    )}
                  </button>
                ))}
              </div>
            </div>

            <div>
              <div className="px-2 pb-1.5 text-[10px] font-semibold uppercase tracking-wider text-[var(--text-muted)]">
                Operations
              </div>
              <div className="space-y-0.5">
                <button
                  onClick={() => setTab("workflows")}
                  className={`w-full flex items-center justify-between rounded-md px-2.5 py-1.5 text-xs font-medium transition-colors cursor-pointer ${
                    tab === "workflows"
                      ? "bg-[var(--bg-subtle)] text-[var(--text-primary)]"
                      : "text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
                  }`}
                >
                  <span className="flex items-center gap-2">
                    <Bot className="h-3.5 w-3.5" />
                    Workflows &amp; AI
                  </span>
                  <span className="flex items-center gap-1">
                    {pendingApprovalCount > 0 && (
                      <span className="rounded bg-amber-500/20 px-1.5 py-0.2 font-mono text-[10px] text-amber-700 dark:text-amber-300">
                        {pendingApprovalCount}
                      </span>
                    )}
                    {overview && (
                      <span className="font-mono text-[10px] text-[var(--text-muted)]">{workflows.length}</span>
                    )}
                  </span>
                </button>

                <button
                  onClick={() => setTab("lab")}
                  className={`w-full flex items-center justify-between rounded-md px-2.5 py-1.5 text-xs font-medium transition-colors cursor-pointer ${
                    tab === "lab"
                      ? "bg-[var(--bg-subtle)] text-[var(--text-primary)]"
                      : "text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
                  }`}
                >
                  <span className="flex items-center gap-2">
                    <FlaskConical className="h-3.5 w-3.5" />
                    Failure Lab
                  </span>
                  {labLogs.length > 0 && (
                    <span className="font-mono text-[10px] text-[var(--text-muted)]">{labLogs.length}</span>
                  )}
                </button>
              </div>
            </div>
          </nav>
        </div>

        {/* Sidebar Footer: Theme Switch & Tenant Info */}
        <div className="p-3 border-t border-[var(--border-subtle)] flex items-center justify-between gap-2">
          <button
            type="button"
            onClick={() => setTheme((prev) => (prev === "light" ? "dark" : "light"))}
            className="inline-flex items-center gap-1.5 rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] px-2.5 py-1 text-[11px] font-medium text-[var(--text-secondary)] hover:text-[var(--text-primary)] hover:bg-[var(--bg-hover)] transition-colors cursor-pointer"
          >
            {theme === "light" ? (
              <>
                <Moon className="h-3 w-3" />
                Dark
              </>
            ) : (
              <>
                <Sun className="h-3 w-3" />
                Light
              </>
            )}
          </button>
          <span className="font-mono text-[10px] text-[var(--text-muted)] truncate">
            {overview ? `tenant:${overview.tenant_id.slice(0, 8)}` : "PostgreSQL 16"}
          </span>
        </div>
      </aside>

      {/* Main Workspace */}
      <div className="flex-1 min-w-0 flex flex-col">
        {/* Top Utility Strip (Sticky across all tabs) */}
        <header className="sticky top-0 z-10 border-b border-[var(--border-subtle)] bg-[var(--bg-surface)]/95 backdrop-blur-sm px-6 py-3.5 flex flex-wrap items-center justify-between gap-4">
          <div>
            <h1 className="text-base font-semibold tracking-tight">{TAB_META[tab].title}</h1>
            <p className="text-xs text-[var(--text-muted)]">{TAB_META[tab].subtitle}</p>
          </div>
          <div className="flex flex-wrap items-center gap-2.5">
            {lastSyncedAt && (
              <span className="hidden sm:inline-flex items-center gap-1 font-mono text-[11px] text-[var(--text-muted)]">
                <Clock className="h-3 w-3" />
                {lastSyncedAt}
              </span>
            )}
            <div
              role="group"
              aria-label="Theme appearance"
              className="inline-flex items-center rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] p-0.5 text-[11px]"
            >
              <button
                type="button"
                onClick={() => setTheme("light")}
                className={`inline-flex items-center gap-1 rounded px-2 py-1 font-medium cursor-pointer transition-colors ${
                  theme === "light"
                    ? "bg-[var(--bg-surface)] text-[var(--text-primary)] shadow-sm"
                    : "text-[var(--text-muted)] hover:text-[var(--text-primary)]"
                }`}
              >
                <Sun className="h-3 w-3" />
                Light
              </button>
              <button
                type="button"
                onClick={() => setTheme("dark")}
                className={`inline-flex items-center gap-1 rounded px-2 py-1 font-medium cursor-pointer transition-colors ${
                  theme === "dark"
                    ? "bg-[var(--bg-surface)] text-[var(--text-primary)] shadow-sm"
                    : "text-[var(--text-muted)] hover:text-[var(--text-primary)]"
                }`}
              >
                <Moon className="h-3 w-3" />
                Dark
              </button>
            </div>
            {tab === "timetravel" && (
              <Button onClick={triggerShadowReplay} disabled={!selectedCustomer || loading}>
                Run Isolated v2 Replay
              </Button>
            )}
            <Button variant="outline" onClick={() => void syncAll()} disabled={loading}>
              <RefreshCw className={`h-3.5 w-3.5 ${loading ? "animate-spin" : ""}`} />
              Refresh
            </Button>
          </div>
        </header>

        <main className="p-6 space-y-5 max-w-6xl w-full">
          {error && (
            <div className="flex items-center justify-between gap-3 rounded-lg border border-rose-300 bg-rose-50 px-4 py-2.5 text-xs text-rose-900 dark:border-rose-800/70 dark:bg-rose-950/60 dark:text-rose-200">
              <div className="flex items-center gap-2">
                <AlertTriangle className="h-4 w-4 shrink-0 text-rose-600 dark:text-rose-400" />
                <span>{error}</span>
              </div>
              <button
                onClick={() => setError(null)}
                className="text-[11px] underline underline-offset-2 cursor-pointer"
              >
                Dismiss
              </button>
            </div>
          )}

          {/* Disconnected Setup Spec Sheet */}
          {!overview && (
            <div className="rounded-lg border border-[var(--border-subtle)] bg-[var(--bg-surface)] overflow-hidden">
              <div className="grid md:grid-cols-5 divide-y md:divide-y-0 md:divide-x divide-[var(--border-subtle)]">
                <div className="md:col-span-3 p-5 space-y-3">
                  <div className="inline-flex items-center gap-1.5 font-mono text-[11px] text-[var(--accent-text)] bg-[var(--accent-soft)] border border-[var(--accent-border)] rounded px-2 py-0.5">
                    <Terminal className="h-3 w-3" />
                    LOCAL CONTROL PLANE SETUP
                  </div>
                  <h2 className="text-sm font-semibold">
                    Connect a tenant Bearer key to inspect live projections, replays, and workflows
                  </h2>
                  <p className="text-xs text-[var(--text-secondary)] leading-relaxed">
                    Every incoming event commits to an immutable PostgreSQL ledger with contiguous{" "}
                    <code className="px-1 py-0.5 rounded bg-[var(--bg-subtle)] text-[var(--text-primary)]">agg_seq</code>{" "}
                    allocation and atomic River queueing under <code className="px-1 py-0.5 rounded bg-[var(--bg-subtle)]">syncit_app</code> RLS.
                  </p>
                  <div className="grid grid-cols-2 gap-2 pt-1 text-[11px] font-mono text-[var(--text-secondary)]">
                    <div className="rounded border border-[var(--border-subtle)] bg-[var(--bg-canvas)] px-2.5 py-1.5">
                      POST /v1/events
                    </div>
                    <div className="rounded border border-[var(--border-subtle)] bg-[var(--bg-canvas)] px-2.5 py-1.5">
                      POST /v1/webhooks/&#123;source&#125;
                    </div>
                    <div className="rounded border border-[var(--border-subtle)] bg-[var(--bg-canvas)] px-2.5 py-1.5">
                      POST /v1/control/replay
                    </div>
                    <div className="rounded border border-[var(--border-subtle)] bg-[var(--bg-canvas)] px-2.5 py-1.5">
                      POST /v1/control/workflows/&#123;id&#125;/approve
                    </div>
                  </div>
                </div>

                <div className="md:col-span-2 p-5 bg-[var(--bg-canvas)] space-y-3">
                  <div className="flex items-center justify-between">
                    <span className="text-[11px] font-semibold uppercase tracking-wider text-[var(--text-muted)]">
                      Seed Demo Tenant
                    </span>
                    <button
                      type="button"
                      onClick={() => copyText("seed", "go run ./cmd/migrate\ngo run ./cmd/seed --with-demo-events")}
                      className="inline-flex items-center gap-1 text-[11px] text-[var(--text-secondary)] hover:text-[var(--text-primary)] cursor-pointer"
                    >
                      {copiedKey === "seed" ? <Check className="h-3 w-3 text-emerald-600" /> : <Copy className="h-3 w-3" />}
                      {copiedKey === "seed" ? "Copied" : "Copy"}
                    </button>
                  </div>
                  <pre className="rounded-md border border-[var(--border-subtle)] bg-[var(--bg-surface)] p-3 text-[11px] leading-relaxed overflow-x-auto">
{`cd backend
go run ./cmd/migrate
go run ./cmd/seed --with-demo-events
go run ./cmd/api`}
                  </pre>
                  <p className="text-[11px] text-[var(--text-muted)]">
                    Paste the printed <code className="text-[var(--text-primary)]">syncit_live_...</code> token into the sidebar and click{" "}
                    <span className="font-medium text-[var(--text-primary)]">Connect Gateway</span>.
                  </p>
                </div>
              </div>
            </div>
          )}

          {tab === "overview" && (
            <div className="space-y-5">
              {/* Unified 4-column Ledger Strip */}
              <div className="rounded-lg border border-[var(--border-subtle)] bg-[var(--bg-surface)] grid sm:grid-cols-2 lg:grid-cols-4 divide-y sm:divide-y-0 sm:divide-x divide-[var(--border-subtle)]">
                <div className="p-4 space-y-1">
                  <div className="text-[11px] font-medium text-[var(--text-muted)]">Immutable Ledger Events</div>
                  <div className="text-2xl font-mono font-semibold tracking-tight">
                    {overview?.total_events ?? "—"}
                  </div>
                  <div className="text-[11px] text-[var(--text-muted)]">Append-only under RLS</div>
                </div>
                <div className="p-4 space-y-1">
                  <div className="text-[11px] font-medium text-[var(--text-muted)]">Active Generation</div>
                  <div className="text-2xl font-mono font-semibold tracking-tight">
                    {overview ? `gen_${overview.active_generation_id}` : "—"}
                  </div>
                  <div className="text-[11px] text-[var(--text-muted)]">Atomic shadow promotion</div>
                </div>
                <div className="p-4 space-y-1">
                  <div className="text-[11px] font-medium text-[var(--text-muted)]">Projected Customers</div>
                  <div className="text-2xl font-mono font-semibold tracking-tight">
                    {overview?.total_customers ?? "—"}
                  </div>
                  <div className="text-[11px] text-[var(--text-muted)]">Contiguous agg_seq cursors</div>
                </div>
                <div className="p-4 space-y-1">
                  <div className="text-[11px] font-medium text-[var(--text-muted)]">DLQ / Poison Anomalies</div>
                  <div className="text-2xl font-mono font-semibold tracking-tight">
                    {overview?.dlq_anomalies ?? "—"}
                  </div>
                  <div className="text-[11px] text-[var(--text-muted)]">Isolated from healthy aggregates</div>
                </div>
              </div>

              <div className="grid gap-5 lg:grid-cols-3">
                <Card className="lg:col-span-2">
                  <CardHeader>
                    <CardTitle>River Queue Distribution</CardTitle>
                    <CardDescription>
                      Background jobs persisted inside the same PostgreSQL ACID transaction as ledger appends
                    </CardDescription>
                  </CardHeader>
                  <CardContent className="space-y-4">
                    {overview && totalQueueJobs > 0 ? (
                      <>
                        <div className="flex h-2 w-full overflow-hidden rounded-full bg-[var(--bg-subtle)]">
                          {Object.entries(overview.queue_counts).map(([state, count]) => {
                            const pct = Math.max(2, Math.round((count / totalQueueJobs) * 100));
                            const color =
                              state === "completed"
                                ? "bg-emerald-600 dark:bg-emerald-500"
                                : state === "discarded"
                                ? "bg-rose-600 dark:bg-rose-500"
                                : state === "retryable"
                                ? "bg-amber-500 dark:bg-amber-400"
                                : "bg-[var(--accent)]";
                            return (
                              <div key={state} style={{ width: `${pct}%` }} className={color} title={`${state}: ${count}`} />
                            );
                          })}
                        </div>
                        <div className="grid gap-2 sm:grid-cols-3">
                          {Object.entries(overview.queue_counts).map(([state, count]) => (
                            <div
                              key={state}
                              className="flex items-center justify-between rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] px-3 py-2 text-xs"
                            >
                              <span className="uppercase tracking-wider text-[10px] font-medium text-[var(--text-muted)]">
                                {state}
                              </span>
                              <span className="font-mono font-semibold">{count}</span>
                            </div>
                          ))}
                        </div>
                      </>
                    ) : (
                      <p className="text-xs text-[var(--text-muted)]">
                        {overview ? "No River jobs recorded yet." : "Connect a tenant API key to inspect River queue counts."}
                      </p>
                    )}
                  </CardContent>
                </Card>

                <Card>
                  <CardHeader>
                    <CardTitle>Quick Inspection</CardTitle>
                    <CardDescription>Jump directly to diagnostic views</CardDescription>
                  </CardHeader>
                  <CardContent className="space-y-2">
                    <button
                      onClick={() => setTab("timetravel")}
                      className="w-full flex items-center justify-between rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] px-3 py-2 text-left text-xs hover:bg-[var(--bg-hover)] transition-colors cursor-pointer"
                    >
                      <div>
                        <div className="font-medium">Time-Travel &amp; Replay</div>
                        <div className="text-[11px] text-[var(--text-muted)]">Scrub agg_seq &amp; diff v1 vs v2</div>
                      </div>
                      <ArrowRight className="h-3.5 w-3.5 text-[var(--text-muted)]" />
                    </button>

                    <button
                      onClick={() => setTab("workflows")}
                      className="w-full flex items-center justify-between rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] px-3 py-2 text-left text-xs hover:bg-[var(--bg-hover)] transition-colors cursor-pointer"
                    >
                      <div>
                        <div className="font-medium flex items-center gap-2">
                          Workflow Approvals
                          {pendingApprovalCount > 0 && <Badge variant="warning">{pendingApprovalCount}</Badge>}
                        </div>
                        <div className="text-[11px] text-[var(--text-muted)]">Approve &amp; redrive paused steps</div>
                      </div>
                      <ArrowRight className="h-3.5 w-3.5 text-[var(--text-muted)]" />
                    </button>

                    <button
                      onClick={() => setTab("lab")}
                      className="w-full flex items-center justify-between rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] px-3 py-2 text-left text-xs hover:bg-[var(--bg-hover)] transition-colors cursor-pointer"
                    >
                      <div>
                        <div className="font-medium">Failure Simulation Lab</div>
                        <div className="text-[11px] text-[var(--text-muted)]">Test concurrency &amp; INV-3 invariants</div>
                      </div>
                      <ArrowRight className="h-3.5 w-3.5 text-[var(--text-muted)]" />
                    </button>
                  </CardContent>
                </Card>
              </div>
            </div>
          )}

          {tab === "timetravel" && (
            <div className="grid gap-5 lg:grid-cols-12">
              <Card className="lg:col-span-4">
                <CardHeader>
                  <CardTitle>Projected Customers</CardTitle>
                  <CardDescription>Select an aggregate to inspect timeline &amp; replay</CardDescription>
                </CardHeader>
                <CardContent className="space-y-2">
                  {customers.length === 0 && (
                    <p className="text-xs text-[var(--text-muted)]">No projected customers loaded yet.</p>
                  )}
                  {customers.map((c) => {
                    const accountName = strProp(c.state, "account_name");
                    const planTier = strProp(c.state, "plan_tier");
                    const mrrCents = numProp(c.state, "mrr_cents");
                    const active = selectedCustomer === c.aggregate_id;
                    return (
                      <button
                        key={c.aggregate_id}
                        onClick={() => inspectCustomer(c.aggregate_id)}
                        className={`w-full flex items-start justify-between gap-2 rounded-md border p-3 text-left text-xs transition-colors cursor-pointer ${
                          active
                            ? "border-[var(--accent)] bg-[var(--accent-soft)]"
                            : "border-[var(--border-subtle)] bg-[var(--bg-canvas)] hover:bg-[var(--bg-hover)]"
                        }`}
                      >
                        <div className="min-w-0 space-y-0.5">
                          <div className="font-medium truncate">{accountName ?? c.aggregate_id}</div>
                          <div className="font-mono text-[11px] text-[var(--text-secondary)] truncate">
                            {c.aggregate_id}
                          </div>
                          <div className="font-mono text-[10px] text-[var(--text-muted)]">
                            seq={c.last_applied_agg_seq} · gen_{c.generation_id}
                            {planTier ? ` · ${planTier}` : ""}
                            {mrrCents !== null ? ` · ${formatMRR(mrrCents)}` : ""}
                          </div>
                        </div>
                        {c.score !== null && c.risk_tier !== null ? (
                          <Badge variant={tierVariant(c.risk_tier)} className="shrink-0 font-mono">
                            {c.score} · {c.risk_tier}
                          </Badge>
                        ) : (
                          <Badge variant="outline" className="shrink-0">
                            unscored
                          </Badge>
                        )}
                      </button>
                    );
                  })}
                </CardContent>
              </Card>

              <Card className="lg:col-span-8">
                <CardHeader>
                  <CardTitle>
                    {activeCustomerRow
                      ? strProp(activeCustomerRow.state, "account_name") ?? activeCustomerRow.aggregate_id
                      : "Snapshot Debugger"}
                  </CardTitle>
                  <CardDescription>
                    Deterministic state checkpoints, factor breakdowns, and side-by-side shadow replay diff
                  </CardDescription>
                </CardHeader>
                <CardContent className="space-y-4">
                  {activeCustomerRow && (
                    <div className="rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] grid grid-cols-2 sm:grid-cols-4 divide-y sm:divide-y-0 sm:divide-x divide-[var(--border-subtle)]">
                      <div className="p-2.5">
                        <div className="text-[10px] uppercase text-[var(--text-muted)]">MRR</div>
                        <div className="font-mono text-xs font-semibold">
                          {formatMRR(numProp(activeCustomerRow.state, "mrr_cents"))}
                        </div>
                      </div>
                      <div className="p-2.5">
                        <div className="text-[10px] uppercase text-[var(--text-muted)]">Active / Seats</div>
                        <div className="font-mono text-xs font-semibold">
                          {numProp(activeCustomerRow.state, "active_users_30d") ?? "—"} /{" "}
                          {numProp(activeCustomerRow.state, "seat_count") ?? "—"}
                        </div>
                      </div>
                      <div className="p-2.5">
                        <div className="text-[10px] uppercase text-[var(--text-muted)]">Payment Status</div>
                        <div className="font-mono text-xs font-semibold">
                          {strProp(activeCustomerRow.state, "last_payment_status") ?? "—"}
                        </div>
                      </div>
                      <div className="p-2.5">
                        <div className="text-[10px] uppercase text-[var(--text-muted)]">Escalations</div>
                        <div className="font-mono text-xs font-semibold">
                          {numProp(activeCustomerRow.state, "open_escalations") ?? 0}
                        </div>
                      </div>
                    </div>
                  )}

                  {timeline.length > 0 ? (
                    <>
                      <ScoreTrajectoryChart snapshots={timeline} activeIdx={scrubIdx} onSelect={setScrubIdx} />

                      <div className="rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] p-3.5 space-y-2.5">
                        <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
                          <div className="flex items-center gap-1.5 flex-wrap">
                            {timeline.map((snap, idx) => (
                              <button
                                key={snap.agg_seq}
                                onClick={() => setScrubIdx(idx)}
                                className={`rounded border px-2 py-0.5 font-mono text-[11px] cursor-pointer transition-colors ${
                                  idx === scrubIdx
                                    ? "border-[var(--accent)] bg-[var(--accent-soft)] text-[var(--accent-text)] font-semibold"
                                    : "border-[var(--border-subtle)] bg-[var(--bg-surface)] text-[var(--text-secondary)] hover:bg-[var(--bg-hover)]"
                                }`}
                              >
                                seq #{snap.agg_seq}
                              </button>
                            ))}
                          </div>
                          <span className="font-mono text-[11px] text-[var(--text-muted)]">
                            {activeSnap ? formatTime(activeSnap.occurred_at) : ""}
                          </span>
                        </div>
                        <input
                          type="range"
                          min={0}
                          max={timeline.length - 1}
                          value={scrubIdx}
                          onChange={(e) => setScrubIdx(Number(e.target.value))}
                          className="w-full accent-[var(--accent)] cursor-pointer"
                        />
                      </div>

                      {activeSnap && (
                        <div className="rounded-md border border-[var(--border-subtle)] p-4 space-y-4 text-xs">
                          <div className="space-y-2">
                            <div className="flex flex-wrap items-center justify-between gap-2">
                              <div className="flex items-center gap-2.5">
                                <span className="font-mono text-xl font-bold">
                                  {activeSnap.score}
                                  <span className="text-xs font-normal text-[var(--text-muted)]">/100</span>
                                </span>
                                <Badge variant={tierVariant(activeSnap.risk_tier)}>{activeSnap.risk_tier}</Badge>
                              </div>
                              <div className="flex items-center gap-1.5 font-mono">
                                <Badge variant="outline">reducer:{activeSnap.reducer_version}</Badge>
                                <Badge variant="outline">scorer:{activeSnap.scorer_version}</Badge>
                              </div>
                            </div>
                            <div className="h-1.5 w-full overflow-hidden rounded-full bg-[var(--bg-subtle)]">
                              <div
                                className={`h-full transition-all duration-200 ${scoreBarColor(activeSnap.score)}`}
                                style={{ width: `${activeSnap.score}%` }}
                              />
                            </div>
                          </div>

                          <div className="overflow-x-auto rounded-md border border-[var(--border-subtle)]">
                            <table className="w-full text-left text-xs">
                              <thead className="border-b border-[var(--border-subtle)] bg-[var(--bg-canvas)] text-[10px] uppercase tracking-wider text-[var(--text-muted)]">
                                <tr>
                                  <th className="py-2 px-3">Factor</th>
                                  <th className="py-2 px-3">Rule</th>
                                  <th className="py-2 px-3">Observed</th>
                                  <th className="py-2 px-3 text-right">Delta</th>
                                </tr>
                              </thead>
                              <tbody className="divide-y divide-[var(--border-subtle)]">
                                {(activeSnap.explanation.factors ?? []).length === 0 ? (
                                  <tr>
                                    <td colSpan={4} className="py-3 px-3 text-[var(--text-muted)]">
                                      Baseline healthy score (100/100) — no deductions recorded.
                                    </td>
                                  </tr>
                                ) : (
                                  (activeSnap.explanation.factors ?? []).map((f, i) => (
                                    <tr key={i}>
                                      <td className="py-2 px-3 font-mono font-medium">{f.name}</td>
                                      <td className="py-2 px-3 text-[var(--text-secondary)]">{f.rule}</td>
                                      <td className="py-2 px-3 font-mono text-[var(--text-secondary)]">
                                        {f.observed_value || "—"}
                                      </td>
                                      <td
                                        className={`py-2 px-3 text-right font-mono font-semibold ${
                                          f.delta < 0
                                            ? "text-rose-600 dark:text-rose-400"
                                            : "text-emerald-600 dark:text-emerald-400"
                                        }`}
                                      >
                                        {f.delta > 0 ? `+${f.delta}` : f.delta}
                                      </td>
                                    </tr>
                                  ))
                                )}
                              </tbody>
                            </table>
                          </div>

                          <div className="space-y-1">
                            <div className="text-[11px] text-[var(--text-muted)]">Evidence Event IDs</div>
                            <div className="flex flex-wrap gap-1.5">
                              {(activeSnap.evidence_event_ids ?? []).map((id) => (
                                <span
                                  key={id}
                                  className="rounded border border-[var(--border-subtle)] bg-[var(--bg-canvas)] px-2 py-0.5 font-mono text-[10px] text-[var(--text-secondary)]"
                                >
                                  {id}
                                </span>
                              ))}
                            </div>
                          </div>
                        </div>
                      )}
                    </>
                  ) : (
                    <p className="text-xs text-[var(--text-muted)]">
                      Select a customer aggregate to inspect its time-travel history.
                    </p>
                  )}

                  {replayResult?.diff && (
                    <div className="rounded-md border border-[var(--accent-border)] bg-[var(--accent-soft)] p-4 space-y-3 text-xs">
                      <div className="flex flex-wrap items-center justify-between gap-3">
                        <div className="flex items-center gap-2">
                          <span className="font-semibold text-[var(--accent-text)]">
                            Shadow Replay Ready (gen_{replayResult.generation.generation_id})
                          </span>
                          <Badge variant="outline" className="font-mono">
                            delta{" "}
                            {replayResult.diff.score_b - replayResult.diff.score_a > 0
                              ? `+${replayResult.diff.score_b - replayResult.diff.score_a}`
                              : replayResult.diff.score_b - replayResult.diff.score_a}{" "}
                            pts
                          </Badge>
                        </div>
                        <Button onClick={() => promoteReplay(replayResult.generation.generation_id)}>
                          Promote gen_{replayResult.generation.generation_id} to Active
                        </Button>
                      </div>
                      <div className="grid grid-cols-2 gap-3">
                        <div className="rounded-md border border-[var(--border-subtle)] bg-[var(--bg-surface)] p-3 space-y-1">
                          <div className="text-[11px] text-[var(--text-muted)]">Active gen_{replayResult.diff.gen_a}</div>
                          <div className="flex items-center gap-2">
                            <span className="font-mono text-base font-bold">{replayResult.diff.score_a}</span>
                            <Badge variant={tierVariant(replayResult.diff.tier_a)}>{replayResult.diff.tier_a}</Badge>
                          </div>
                        </div>
                        <div className="rounded-md border border-[var(--accent-border)] bg-[var(--bg-surface)] p-3 space-y-1">
                          <div className="text-[11px] text-[var(--accent-text)]">
                            Shadow gen_{replayResult.diff.gen_b} (v2)
                          </div>
                          <div className="flex items-center gap-2">
                            <span className="font-mono text-base font-bold">{replayResult.diff.score_b}</span>
                            <Badge variant={tierVariant(replayResult.diff.tier_b)}>{replayResult.diff.tier_b}</Badge>
                          </div>
                        </div>
                      </div>
                    </div>
                  )}
                </CardContent>
              </Card>

              <Card className="lg:col-span-12">
                <CardHeader>
                  <CardTitle>Projection Generations Registry</CardTitle>
                  <CardDescription>
                    Isolated v1/v2 state builds supporting side-by-side comparison and atomic zero-downtime promotion
                  </CardDescription>
                </CardHeader>
                <CardContent className="overflow-x-auto p-0">
                  <table className="w-full text-left text-xs">
                    <thead className="border-y border-[var(--border-subtle)] bg-[var(--bg-canvas)] text-[10px] uppercase tracking-wider text-[var(--text-muted)]">
                      <tr>
                        <th className="py-2 px-4">Generation</th>
                        <th className="py-2 px-3">Status</th>
                        <th className="py-2 px-3">Reducer / Scorer</th>
                        <th className="py-2 px-3">Target Ledger Seq</th>
                        <th className="py-2 px-3">Created</th>
                        <th className="py-2 px-4 text-right">Action</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-[var(--border-subtle)] font-mono">
                      {generations.length === 0 ? (
                        <tr>
                          <td colSpan={6} className="py-6 text-center font-sans text-xs text-[var(--text-muted)]">
                            No generations loaded.
                          </td>
                        </tr>
                      ) : (
                        generations.map((g) => (
                          <tr key={g.generation_id} className="hover:bg-[var(--bg-hover)]">
                            <td className="py-2.5 px-4 font-semibold">gen_{g.generation_id}</td>
                            <td className="py-2.5 px-3">
                              <Badge
                                variant={
                                  g.status === "active"
                                    ? "success"
                                    : g.status === "ready"
                                    ? "info"
                                    : g.status === "failed"
                                    ? "danger"
                                    : "outline"
                                }
                              >
                                {g.status}
                              </Badge>
                            </td>
                            <td className="py-2.5 px-3">
                              {g.reducer_version} / {g.scorer_version}
                            </td>
                            <td className="py-2.5 px-3">{g.target_ledger_seq || "live"}</td>
                            <td className="py-2.5 px-3 text-[var(--text-muted)]">{formatTime(g.created_at)}</td>
                            <td className="py-2.5 px-4 text-right">
                              {g.status === "ready" ? (
                                <Button onClick={() => promoteReplay(g.generation_id)} disabled={loading}>
                                  Promote to Active
                                </Button>
                              ) : (
                                <span className="text-[11px] text-[var(--text-muted)]">—</span>
                              )}
                            </td>
                          </tr>
                        ))
                      )}
                    </tbody>
                  </table>
                </CardContent>
              </Card>
            </div>
          )}

          {tab === "ledger" && (
            <div className="space-y-4">
              <div className="flex flex-wrap items-center justify-between gap-3">
                <div className="inline-flex rounded-md border border-[var(--border-subtle)] bg-[var(--bg-surface)] p-0.5 text-xs">
                  <button
                    onClick={() => setLedgerView("events")}
                    className={`rounded px-3 py-1 font-medium cursor-pointer transition-colors ${
                      ledgerView === "events"
                        ? "bg-[var(--bg-subtle)] text-[var(--text-primary)]"
                        : "text-[var(--text-secondary)]"
                    }`}
                  >
                    Event Log ({events.length})
                  </button>
                  <button
                    onClick={() => setLedgerView("anomalies")}
                    className={`rounded px-3 py-1 font-medium cursor-pointer transition-colors ${
                      ledgerView === "anomalies"
                        ? "bg-[var(--bg-subtle)] text-[var(--text-primary)]"
                        : "text-[var(--text-secondary)]"
                    }`}
                  >
                    DLQ Anomalies ({anomalies.length})
                  </button>
                </div>

                {ledgerView === "events" && (
                  <div className="relative w-full sm:w-72">
                    <Search className="pointer-events-none absolute left-2.5 top-2 h-3.5 w-3.5 text-[var(--text-muted)]" />
                    <input
                      value={ledgerFilter}
                      onChange={(e) => setLedgerFilter(e.target.value)}
                      placeholder="Filter aggregate, type, trace..."
                      className="w-full rounded-md border border-[var(--border-subtle)] bg-[var(--bg-surface)] pl-8 pr-3 py-1.5 text-xs text-[var(--text-primary)] placeholder:text-[var(--text-muted)] focus:outline-none focus:border-[var(--accent)]"
                    />
                  </div>
                )}
              </div>

              {ledgerView === "events" ? (
                <Card>
                  <CardHeader>
                    <CardTitle>Event Log (Latest 50)</CardTitle>
                    <CardDescription>Click any row to inspect canonical JSON payload and event metadata</CardDescription>
                  </CardHeader>
                  <CardContent className="overflow-x-auto p-0">
                  <table className="w-full text-left text-xs">
                    <thead className="border-y border-[var(--border-subtle)] bg-[var(--bg-canvas)] text-[10px] uppercase tracking-wider text-[var(--text-muted)]">
                      <tr>
                        <th className="py-2.5 px-4">Ledger</th>
                        <th className="py-2.5 px-3">Aggregate</th>
                        <th className="py-2.5 px-3">AggSeq</th>
                        <th className="py-2.5 px-3">Source / Type</th>
                        <th className="py-2.5 px-3">Idempotency Key</th>
                        <th className="py-2.5 px-3">Trace ID</th>
                        <th className="py-2.5 px-4">Occurred</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-[var(--border-subtle)] font-mono">
                      {filteredEvents.length === 0 ? (
                        <tr>
                          <td colSpan={7} className="py-8 text-center font-sans text-xs text-[var(--text-muted)]">
                            {events.length === 0 ? "No ledger events loaded." : "No events match your filter."}
                          </td>
                        </tr>
                      ) : (
                        filteredEvents.map((ev) => (
                          <tr
                            key={ev.event_id}
                            onClick={() => setSelectedEvent(ev)}
                            className={`cursor-pointer transition-colors ${
                              selectedEvent?.event_id === ev.event_id
                                ? "bg-[var(--accent-soft)]"
                                : "hover:bg-[var(--bg-hover)]"
                            }`}
                          >
                            <td className="py-2.5 px-4">#{ev.ledger_seq}</td>
                            <td className="py-2.5 px-3 font-medium">{ev.aggregate_id}</td>
                            <td className="py-2.5 px-3">{ev.agg_seq}</td>
                            <td className="py-2.5 px-3">
                              <Badge variant="outline">{ev.source}</Badge>{" "}
                              <span className="font-sans">{ev.event_type}</span>
                            </td>
                            <td className="py-2.5 px-3 text-[var(--text-secondary)]">{ev.idempotency_key}</td>
                            <td className="py-2.5 px-3 text-[var(--text-muted)]">{ev.trace_id || "—"}</td>
                            <td className="py-2.5 px-4 text-[var(--text-muted)]">{formatTime(ev.occurred_at)}</td>
                          </tr>
                        ))
                      )}
                    </tbody>
                  </table>
                  </CardContent>
                </Card>
              ) : (
                <Card>
                  <CardHeader>
                    <CardTitle>Quarantined Poison &amp; DLQ Anomalies</CardTitle>
                    <CardDescription>
                      Permanent failures isolated in event_dlq_anomalies without blocking other customer aggregates
                    </CardDescription>
                  </CardHeader>
                  <CardContent className="overflow-x-auto p-0">
                    <table className="w-full text-left text-xs">
                      <thead className="border-y border-[var(--border-subtle)] bg-[var(--bg-canvas)] text-[10px] uppercase tracking-wider text-[var(--text-muted)]">
                        <tr>
                          <th className="py-2.5 px-4">Class</th>
                          <th className="py-2.5 px-3">Aggregate</th>
                          <th className="py-2.5 px-3">AggSeq</th>
                          <th className="py-2.5 px-3">Error</th>
                          <th className="py-2.5 px-3">Event ID</th>
                          <th className="py-2.5 px-4">Recorded</th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-[var(--border-subtle)] font-mono">
                        {anomalies.length === 0 ? (
                          <tr>
                            <td colSpan={6} className="py-8 text-center font-sans text-xs text-[var(--text-muted)]">
                              No DLQ anomalies recorded for this tenant.
                            </td>
                          </tr>
                        ) : (
                          anomalies.map((a) => (
                            <tr key={a.anomaly_id} className="hover:bg-[var(--bg-hover)]">
                              <td className="py-2.5 px-4">
                                <Badge variant="danger">{a.failure_class}</Badge>
                              </td>
                              <td className="py-2.5 px-3">{a.aggregate_id}</td>
                              <td className="py-2.5 px-3">{a.agg_seq ?? "—"}</td>
                              <td className="py-2.5 px-3 font-sans text-[var(--text-secondary)]">{a.error_message}</td>
                              <td className="py-2.5 px-3 text-[var(--text-muted)]">{a.event_id ?? "—"}</td>
                              <td className="py-2.5 px-4 text-[var(--text-muted)]">{formatTime(a.created_at)}</td>
                            </tr>
                          ))
                        )}
                      </tbody>
                    </table>
                  </CardContent>
                </Card>
              )}

              {ledgerView === "events" && selectedEvent && (
                <Card>
                  <CardHeader className="flex flex-row items-center justify-between pb-2">
                    <div>
                      <CardTitle className="font-mono text-xs">
                        Event #{selectedEvent.ledger_seq} · {selectedEvent.event_id}
                      </CardTitle>
                      <CardDescription>Canonical JSON payload persisted in events ledger</CardDescription>
                    </div>
                    <div className="flex items-center gap-2">
                      <Button
                        variant="outline"
                        onClick={() => copyText("ev", JSON.stringify(selectedEvent.payload, null, 2))}
                      >
                        {copiedKey === "ev" ? <Check className="h-3 w-3 text-emerald-600" /> : <Copy className="h-3 w-3" />}
                        {copiedKey === "ev" ? "Copied" : "Copy JSON"}
                      </Button>
                      <Button variant="outline" onClick={() => setSelectedEvent(null)}>
                        Close
                      </Button>
                    </div>
                  </CardHeader>
                  <CardContent>
                    <pre className="overflow-x-auto rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] p-3 text-[11px]">
                      {JSON.stringify(selectedEvent.payload, null, 2)}
                    </pre>
                  </CardContent>
                </Card>
              )}
            </div>
          )}

          {tab === "workflows" && (
            <div className="space-y-5">
              <Card>
                <CardHeader>
                  <CardTitle>Rule Policy Engine</CardTitle>
                  <CardDescription>
                    Declarative workflow triggers evaluated transactionally on every customer health update
                  </CardDescription>
                </CardHeader>
                <CardContent className="space-y-4">
                  <form
                    className="grid gap-2.5 sm:grid-cols-6 items-end rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] p-3"
                    onSubmit={(e) => {
                      e.preventDefault();
                      void addRule();
                    }}
                  >
                    <div className="sm:col-span-2 space-y-1">
                      <label className="text-[10px] font-medium uppercase text-[var(--text-muted)]">Rule Name</label>
                      <input
                        value={newRuleName}
                        onChange={(e) => setNewRuleName(e.target.value)}
                        placeholder="e.g. Enterprise Churn Risk"
                        className="w-full rounded-md border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2.5 py-1.5 text-xs focus:outline-none focus:border-[var(--accent)]"
                      />
                    </div>
                    <div className="space-y-1">
                      <label className="text-[10px] font-medium uppercase text-[var(--text-muted)]">Condition</label>
                      <select
                        value={newRuleCond}
                        onChange={(e) =>
                          setNewRuleCond(
                            e.target.value as "score_below" | "unresolved_payment_failure" | "risk_tier_critical"
                          )
                        }
                        className="w-full rounded-md border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2 py-1.5 text-xs focus:outline-none"
                      >
                        <option value="score_below">score_below</option>
                        <option value="unresolved_payment_failure">unresolved_payment_failure</option>
                        <option value="risk_tier_critical">risk_tier_critical</option>
                      </select>
                    </div>
                    <div className="space-y-1">
                      <label className="text-[10px] font-medium uppercase text-[var(--text-muted)]">Threshold</label>
                      <input
                        type="number"
                        value={newRuleThreshold}
                        onChange={(e) => setNewRuleThreshold(Number(e.target.value))}
                        disabled={newRuleCond !== "score_below"}
                        className="w-full rounded-md border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2.5 py-1.5 font-mono text-xs disabled:opacity-45"
                      />
                    </div>
                    <div className="space-y-1">
                      <label className="text-[10px] font-medium uppercase text-[var(--text-muted)]">Action</label>
                      <select
                        value={newRuleAction}
                        onChange={(e) =>
                          setNewRuleAction(e.target.value as "slack_alert" | "hubspot_task" | "ai_escalation_brief")
                        }
                        className="w-full rounded-md border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2 py-1.5 text-xs focus:outline-none"
                      >
                        <option value="slack_alert">slack_alert</option>
                        <option value="hubspot_task">hubspot_task</option>
                        <option value="ai_escalation_brief">ai_escalation_brief</option>
                      </select>
                    </div>
                    <div className="flex items-center justify-between gap-2">
                      <label className="inline-flex items-center gap-1.5 text-[11px] text-[var(--text-secondary)] cursor-pointer">
                        <input
                          type="checkbox"
                          checked={newRuleApproval}
                          onChange={(e) => setNewRuleApproval(e.target.checked)}
                          className="accent-[var(--accent)]"
                        />
                        Approval
                      </label>
                      <Button type="submit" disabled={loading}>
                        Create
                      </Button>
                    </div>
                  </form>

                  <div className="overflow-x-auto rounded-md border border-[var(--border-subtle)]">
                    <table className="w-full text-left text-xs">
                      <thead className="border-b border-[var(--border-subtle)] bg-[var(--bg-canvas)] text-[10px] uppercase tracking-wider text-[var(--text-muted)]">
                        <tr>
                          <th className="py-2 px-3">Rule</th>
                          <th className="py-2 px-3">Condition</th>
                          <th className="py-2 px-3">Action</th>
                          <th className="py-2 px-3">Gate</th>
                          <th className="py-2 px-3 text-right">State</th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-[var(--border-subtle)]">
                        {rules.length === 0 ? (
                          <tr>
                            <td colSpan={5} className="py-5 px-3 text-center text-[var(--text-muted)]">
                              No workflow rules configured yet.
                            </td>
                          </tr>
                        ) : (
                          rules.map((r) => (
                            <tr key={r.rule_id} className="hover:bg-[var(--bg-hover)]">
                              <td className="py-2.5 px-3 font-medium">{r.name}</td>
                              <td className="py-2.5 px-3 font-mono text-[11px]">
                                {r.condition_type}
                                {r.condition_type === "score_below" ? ` < ${r.threshold}` : ""}
                              </td>
                              <td className="py-2.5 px-3 font-mono text-[11px]">{r.action_kind}</td>
                              <td className="py-2.5 px-3">
                                <Badge variant={r.requires_approval ? "warning" : "outline"}>
                                  {r.requires_approval ? "human approval" : "auto-dispatch"}
                                </Badge>
                              </td>
                              <td className="py-2.5 px-3 text-right">
                                <Button
                                  variant="outline"
                                  onClick={() => toggleRuleStatus(r.rule_id, !r.enabled)}
                                  disabled={loading}
                                >
                                  {r.enabled ? "Enabled (Disable)" : "Disabled (Enable)"}
                                </Button>
                              </td>
                            </tr>
                          ))
                        )}
                      </tbody>
                    </table>
                  </div>
                </CardContent>
              </Card>

              <Card>
              <CardHeader>
                <CardTitle>Workflow Executions &amp; Approval Queue</CardTitle>
                <CardDescription>
                  Executions triggered inside projection transactions with human-approval gating and step epoch redrive
                </CardDescription>
              </CardHeader>
              <CardContent className="space-y-3">
                {workflows.length === 0 ? (
                  <p className="text-xs text-[var(--text-muted)]">No workflow executions recorded for this tenant yet.</p>
                ) : (
                  workflows.map((wf) => {
                    const ai = wf.ai_output ?? {};
                    const aiSummary = strProp(ai, "summary");
                    const aiAction = strProp(ai, "recommended_action");
                    const aiCites = Array.isArray(ai.evidence_citations) ? ai.evidence_citations : [];
                    return (
                      <div
                        key={wf.execution_id}
                        className="rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] p-4 text-xs space-y-3"
                      >
                        <div className="flex flex-wrap items-center justify-between gap-2">
                          <div className="space-y-0.5">
                            <div className="font-mono font-semibold">
                              {wf.aggregate_id} · seq={wf.trigger_agg_seq} · trigger_score={wf.trigger_score}
                            </div>
                            <div className="font-mono text-[11px] text-[var(--text-muted)]">
                              exec={wf.execution_id} · {formatTime(wf.created_at)}
                            </div>
                          </div>
                          <div className="flex items-center gap-2">
                            {(wf.status === "awaiting_approval" || wf.status === "exhausted") && (
                              <Button onClick={() => approveWorkflow(wf.execution_id)} disabled={loading}>
                                Approve &amp; Redrive
                              </Button>
                            )}
                            <Badge variant={workflowStatusVariant(wf.status)}>{wf.status}</Badge>
                          </div>
                        </div>

                        {aiSummary ? (
                          <div className="rounded-md border border-[var(--border-subtle)] bg-[var(--bg-surface)] p-3 space-y-1.5">
                            <div className="text-[11px] font-semibold uppercase tracking-wider text-[var(--text-muted)]">
                              Guarded AI Escalation Brief
                            </div>
                            <p className="text-[var(--text-primary)]">{aiSummary}</p>
                            {aiAction && (
                              <p className="text-[var(--text-secondary)]">
                                <span className="font-medium text-[var(--text-primary)]">Recommended action:</span>{" "}
                                {aiAction}
                              </p>
                            )}
                            {aiCites.length > 0 && (
                              <div className="text-[11px] font-mono text-[var(--text-muted)]">
                                Citations: {aiCites.join(", ")}
                              </div>
                            )}
                          </div>
                        ) : (
                          Object.keys(ai).length > 0 && (
                            <pre className="overflow-x-auto rounded-md border border-[var(--border-subtle)] bg-[var(--bg-surface)] p-2.5 text-[11px]">
                              {JSON.stringify(ai, null, 2)}
                            </pre>
                          )
                        )}
                      </div>
                    );
                  })
                )}
              </CardContent>
            </Card>
            </div>
          )}

          {tab === "lab" && (
            <div className="grid gap-5 lg:grid-cols-12">
              <Card className="lg:col-span-6">
                <CardHeader>
                  <CardTitle>Chaos Scenarios</CardTitle>
                  <CardDescription>Trigger controlled database &amp; ingestion faults against the live gateway</CardDescription>
                </CardHeader>
                <CardContent className="space-y-2.5">
                  <div className="flex items-center justify-between gap-3 rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] p-3">
                    <div>
                      <div className="text-xs font-medium">15x Concurrent Duplicate Storm</div>
                      <div className="text-[11px] text-[var(--text-muted)]">Asserts 1 accepted, 14 suppressed, 0 gaps</div>
                    </div>
                    <Button onClick={() => executeLab("duplicate_storm")} disabled={loading}>
                      Run
                    </Button>
                  </div>

                  <div className="flex items-center justify-between gap-3 rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] p-3">
                    <div>
                      <div className="text-xs font-medium">Conflicting Idempotency Reuse (409)</div>
                      <div className="text-[11px] text-[var(--text-muted)]">Asserts SHA-256 hash mismatch rejection</div>
                    </div>
                    <Button variant="secondary" onClick={() => executeLab("conflicting_id")} disabled={loading}>
                      Run
                    </Button>
                  </div>

                  <div className="flex items-center justify-between gap-3 rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] p-3">
                    <div>
                      <div className="text-xs font-medium">Out-of-Order Webhook Batch</div>
                      <div className="text-[11px] text-[var(--text-muted)]">Reconciles t+5m before t via LWW watermarks</div>
                    </div>
                    <Button variant="secondary" onClick={() => executeLab("out_of_order_batch")} disabled={loading}>
                      Run
                    </Button>
                  </div>

                  <div className="flex items-center justify-between gap-3 rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] p-3">
                    <div>
                      <div className="text-xs font-medium">Poison Pill Payload</div>
                      <div className="text-[11px] text-[var(--text-muted)]">Quarantines permanent failures into DLQ</div>
                    </div>
                    <Button variant="destructive" onClick={() => executeLab("poison_pill")} disabled={loading}>
                      Run
                    </Button>
                  </div>
                </CardContent>
              </Card>

              <Card className="lg:col-span-6">
                <CardHeader>
                  <CardTitle>Post-Failure Invariant Auditor</CardTitle>
                  <CardDescription>Live SQL gap-check results returned after each injection</CardDescription>
                </CardHeader>
                <CardContent className="space-y-2">
                  {labLogs.length === 0 ? (
                    <p className="text-xs text-[var(--text-muted)]">Run a failure scenario to inspect SQL audit output.</p>
                  ) : (
                    labLogs.map((log, i) => (
                      <div
                        key={i}
                        className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] p-3 text-xs font-mono"
                      >
                        <div className="space-y-0.5">
                          <div className="font-semibold">
                            {log.scenario} · {log.aggregate_id}
                          </div>
                          <div className="text-[11px] text-[var(--text-muted)]">
                            accepted={log.accepted} · dup_suppressed={log.duplicates_suppressed} · conflicts_409=
                            {log.conflicts_rejected}
                          </div>
                        </div>
                        <Badge variant={log.sequence_gap_invariant ? "success" : "danger"}>
                          {log.sequence_gap_invariant ? "INV-3 PASS" : "GAP DETECTED"}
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
    </div>
  );
}

export default App;
