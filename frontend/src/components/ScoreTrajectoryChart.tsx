import { type HealthSnapshot } from "@/lib/api";

interface Props {
  snapshots: HealthSnapshot[];
  activeIdx: number;
  onSelect: (idx: number) => void;
}

const WIDTH = 620;
const HEIGHT = 165;
const PAD_LEFT = 32;
const PAD_RIGHT = 18;
const PAD_TOP = 16;
const PAD_BOTTOM = 26;

export function ScoreTrajectoryChart({ snapshots, activeIdx, onSelect }: Props) {
  if (snapshots.length === 0) return null;

  const plotW = WIDTH - PAD_LEFT - PAD_RIGHT;
  const plotH = HEIGHT - PAD_TOP - PAD_BOTTOM;

  const xFor = (idx: number): number => {
    if (snapshots.length === 1) return PAD_LEFT + plotW / 2;
    return PAD_LEFT + (idx / (snapshots.length - 1)) * plotW;
  };

  const yFor = (score: number): number => {
    const clamped = Math.max(0, Math.min(100, score));
    return PAD_TOP + ((100 - clamped) / 100) * plotH;
  };

  const points = snapshots.map((s, idx) => ({
    idx,
    x: xFor(idx),
    y: yFor(s.score),
    snap: s,
  }));

  const linePath = points.map((p, i) => `${i === 0 ? "M" : "L"} ${p.x.toFixed(1)} ${p.y.toFixed(1)}`).join(" ");
  const areaPath =
    points.length > 1
      ? `${linePath} L ${points[points.length - 1].x.toFixed(1)} ${(PAD_TOP + plotH).toFixed(1)} L ${points[0].x.toFixed(1)} ${(PAD_TOP + plotH).toFixed(1)} Z`
      : "";

  const dotColor = (score: number): string => {
    if (score >= 80) return "#059669";
    if (score >= 60) return "#d97706";
    return "#dc2626";
  };

  return (
    <div className="rounded-md border border-[var(--border-subtle)] bg-[var(--bg-canvas)] p-3">
      <div className="flex items-center justify-between text-[11px] mb-1">
        <span className="font-medium text-[var(--text-secondary)]">Health Score Trajectory Across agg_seq</span>
        <span className="font-mono text-[var(--text-muted)]">
          seq #{snapshots[activeIdx]?.agg_seq} · {snapshots[activeIdx]?.score}/100
        </span>
      </div>
      <svg viewBox={`0 0 ${WIDTH} ${HEIGHT}`} className="w-full h-36 overflow-visible select-none">
        {[100, 80, 60, 40, 0].map((tick) => {
          const y = yFor(tick);
          const isThreshold = tick === 80 || tick === 60 || tick === 40;
          return (
            <g key={tick}>
              <line
                x1={PAD_LEFT}
                y1={y}
                x2={WIDTH - PAD_RIGHT}
                y2={y}
                stroke="var(--border-subtle)"
                strokeDasharray={isThreshold ? "3 3" : undefined}
                strokeWidth={1}
              />
              <text
                x={PAD_LEFT - 6}
                y={y + 3}
                textAnchor="end"
                fontSize={9}
                fill="var(--text-muted)"
                fontFamily="ui-monospace, monospace"
              >
                {tick}
              </text>
            </g>
          );
        })}

        {areaPath && <path d={areaPath} fill="var(--accent-soft)" opacity={0.75} />}
        {points.length > 1 && (
          <path d={linePath} fill="none" stroke="var(--accent)" strokeWidth={2} strokeLinejoin="round" />
        )}

        {points.map((p) => {
          const isActive = p.idx === activeIdx;
          const color = dotColor(p.snap.score);
          return (
            <g
              key={p.snap.agg_seq}
              onClick={() => onSelect(p.idx)}
              className="cursor-pointer"
            >
              {isActive && <circle cx={p.x} cy={p.y} r={9} fill={color} opacity={0.18} />}
              <circle
                cx={p.x}
                cy={p.y}
                r={isActive ? 5 : 3.5}
                fill={color}
                stroke="var(--bg-surface)"
                strokeWidth={1.75}
              />
              <text
                x={p.x}
                y={HEIGHT - 6}
                textAnchor="middle"
                fontSize={9}
                fontWeight={isActive ? 700 : 400}
                fill={isActive ? "var(--text-primary)" : "var(--text-muted)"}
                fontFamily="ui-monospace, monospace"
              >
                #{p.snap.agg_seq}
              </text>
            </g>
          );
        })}
      </svg>
    </div>
  );
}
