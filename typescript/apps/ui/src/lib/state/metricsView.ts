import type { MetricsAgent, MetricsDurationBin, MetricsModel, MetricsTokenCounts, MetricsTool } from "$lib/api/types";

/* What the metrics panes draw, worked out from the report: scales, labels, series and their
   colours. Pure, so the panes stay drawing and this stays tested. */

/** One thing a chart draws, in a colour that follows it whatever else is shown. */
export interface Series {
  key: string;
  label: string;
  color: string;
}

/** The console's categorical hues for named things (models), validated as a set on the dark
    surface, in this order. A sixth and later fold into OTHER. */
export const SERIES_COLORS = ["var(--series-1)", "var(--series-2)", "var(--series-3)", "var(--series-4)", "var(--series-5)"];
export const OTHER: Series = { key: "other", label: "Other models", color: "var(--text-4)" };

/** The smallest of 1, 2, 2.5 and 5 times a power of ten that is at least `value`: an axis top. */
export function niceCeiling(value: number): number {
  if (!(value > 0)) return 1;
  const power = 10 ** Math.floor(Math.log10(value));
  for (const step of [1, 2, 2.5, 5, 10]) {
    if (step * power >= value * (1 - 1e-9)) return step * power;
  }
  return 10 * power;
}

export const tokenTotal = (t: MetricsTokenCounts): number => t.uncached + t.cached + t.output + t.reasoning;

/** The share of input read from the prompt cache; null with no input. */
export function cacheShare(t: MetricsTokenCounts): number | null {
  const input = t.uncached + t.cached;
  return input > 0 ? t.cached / input : null;
}

/** `part` of `whole`, or null when there is no whole to take it of. */
export const share = (part: number, whole: number): number | null => (whole > 0 ? part / whole : null);

const compactFormat = new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 });
/** 1.2k, 3.4M: a figure read at a glance. Exact under a thousand. */
export const compact = (value: number): string => (Math.abs(value) < 1000 ? Math.round(value).toLocaleString("en-US") : compactFormat.format(value));

/** Dollars at the precision the amount needs: cents above a dollar, three places under it. */
export function dollars(value: number | null): string {
  if (value === null) return "—";
  if (value === 0) return "$0";
  if (value >= 1000) return `$${compactFormat.format(value)}`;
  const places = value >= 1 ? 2 : value >= 0.01 ? 3 : 4;
  return `$${value.toFixed(places)}`;
}

export const percent = (value: number | null): string => (value === null ? "—" : value > 0 && value < 0.01 ? "<1%" : `${Math.round(value * 100)}%`);

/** A duration in seconds, at the resolution it needs: 850ms, 2.4s, 18s, 3m 20s, 1h 05m. */
export function seconds(value: number): string {
  if (value < 1) return `${Math.max(1, Math.round(value * 1000))}ms`;
  if (value < 10) return `${value.toFixed(1)}s`;
  const whole = Math.round(value);
  if (whole < 60) return `${whole}s`;
  const minutes = Math.floor(whole / 60);
  if (minutes < 60) return `${minutes}m ${String(whole % 60).padStart(2, "0")}s`;
  return `${Math.floor(minutes / 60)}h ${String(minutes % 60).padStart(2, "0")}m`;
}

const HOUR = 3_600;
const DAY = 86_400;

/** A bucket's start as the axis names it: its hour, its weekday and hour, or its date. */
export function bucketLabel(start: number, bucketSeconds: number, timeZone?: string): string {
  const date = new Date(start * 1000);
  if (bucketSeconds < HOUR) return date.toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit", timeZone });
  if (bucketSeconds < HOUR * 6) return date.toLocaleTimeString("en-US", { hour: "numeric", timeZone });
  if (bucketSeconds < DAY) return date.toLocaleString("en-US", { weekday: "short", hour: "numeric", timeZone });
  return date.toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone });
}

/** A bucket's span, for its tip: "Dec 3, 2 PM – 3 PM" or "Dec 3". */
export function bucketSpan(start: number, bucketSeconds: number, timeZone?: string): string {
  const from = new Date(start * 1000);
  const day = from.toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone });
  if (bucketSeconds >= DAY) {
    if (bucketSeconds === DAY) return day;
    const to = new Date((start + bucketSeconds - 1) * 1000);
    return `${day} – ${to.toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone })}`;
  }
  const time = (d: Date) => d.toLocaleTimeString("en-US", { hour: "numeric", minute: bucketSeconds < HOUR ? "2-digit" : undefined, timeZone });
  return `${day}, ${time(from)} – ${time(new Date((start + bucketSeconds) * 1000))}`;
}

/** Which of `count` columns get an axis label: about `most` of them, evenly, the last always. */
export function labelledColumns(count: number, most = 6): Set<number> {
  if (count <= 0) return new Set();
  const step = Math.max(1, Math.ceil(count / most));
  const shown = new Set<number>();
  for (let i = count - 1; i >= 0; i -= step) shown.add(i);
  return shown;
}

/** A histogram bin's range: "≤ 1s", "1s – 2.5s", "> 15m". */
export function binLabel(bins: readonly MetricsDurationBin[], index: number): string {
  const upper = bins[index]?.upper_seconds ?? null;
  const lower = index > 0 ? bins[index - 1]?.upper_seconds ?? null : null;
  if (upper === null) return lower === null ? "all" : `> ${seconds(lower)}`;
  if (lower === null) return `≤ ${seconds(upper)}`;
  return `${seconds(lower)} – ${seconds(upper)}`;
}

/** Named things drawn in their own colour, the five weighing most, the rest as `other`. The
    colours go by name among those five, not by rank, so a thing keeps its colour while another
    overtakes it. */
function namedSeries(
  items: readonly { name: string | null; weight: number }[],
  unnamed: string,
  other: Series
): { byName: Map<string | null, Series>; series: Series[] } {
  const ranked = [...items].sort((a, b) => b.weight - a.weight);
  const named = ranked.slice(0, SERIES_COLORS.length).sort((a, b) => (a.name ?? "\uffff").localeCompare(b.name ?? "\uffff"));
  const byName = new Map<string | null, Series>();
  const series = named.map((item, i) => {
    const entry = { key: item.name ?? "(unnamed)", label: item.name ?? unnamed, color: SERIES_COLORS[i] };
    byName.set(item.name, entry);
    return entry;
  });
  for (const item of ranked.slice(SERIES_COLORS.length)) byName.set(item.name, other);
  if (ranked.length > SERIES_COLORS.length) series.push(other);
  return { byName, series };
}

/** The models drawn in their own colour, the five with the most tokens; the rest as OTHER. */
export function modelSeries(models: readonly MetricsModel[]): { byModel: Map<string | null, Series>; series: Series[] } {
  const { byName, series } = namedSeries(
    models.map((m) => ({ name: m.model, weight: tokenTotal(m.tokens) + m.calls / 1e6 })),
    "Unnamed model",
    OTHER
  );
  return { byModel: byName, series };
}

/** The agent types drawn in their own colour, the five with the most turns; the rest as one. */
export function agentSeries(agents: readonly MetricsAgent[]): { byAgent: Map<string | null, Series>; series: Series[] } {
  const { byName, series } = namedSeries(
    agents.map((a) => ({ name: a.agent_type, weight: a.turns })),
    "Unnamed agent",
    { key: "other", label: "Other agents", color: "var(--text-4)" }
  );
  return { byAgent: byName, series };
}

/** A tool's calls by how they ended. `didNotRun` were denied, or are still waiting or running. */
export function toolOutcomes(tool: MetricsTool): { ok: number; errors: number; cancelled: number; didNotRun: number } {
  return {
    ok: tool.ok,
    errors: tool.errors,
    cancelled: tool.cancelled,
    didNotRun: Math.max(0, tool.calls - tool.ok - tool.errors - tool.cancelled)
  };
}

/** Where `value` sits on a log scale from `min` to `max`, from 0 to 1, so a 50ms lookup and a
    40s test run read on one axis. */
export function logPosition(value: number, min: number, max: number): number {
  const lo = Math.log10(Math.max(min, 1e-3));
  const hi = Math.log10(Math.max(max, min * 10));
  return Math.min(1, Math.max(0, (Math.log10(Math.max(value, 1e-3)) - lo) / (hi - lo)));
}

/** A log axis's bounds around every value: down to a power of ten below the least, up to one
    above the most. */
export function logBounds(values: readonly number[]): { min: number; max: number } {
  const positive = values.filter((v) => v > 0);
  if (positive.length === 0) return { min: 0.1, max: 10 };
  const min = 10 ** Math.floor(Math.log10(Math.min(...positive)));
  const max = 10 ** Math.ceil(Math.log10(Math.max(...positive)));
  return { min, max: max > min ? max : min * 10 };
}

/** The powers of ten from `min` to `max`, for a log axis's ticks. */
export function logTicks(min: number, max: number): number[] {
  const ticks: number[] = [];
  for (let e = Math.round(Math.log10(min)); 10 ** e <= max * (1 + 1e-9); e++) ticks.push(10 ** e);
  return ticks;
}

/** How a call or a request ended, in the status hues, which mean the same on every pane. */
export const OUTCOME_COLORS = {
  ok: "color-mix(in srgb, var(--success) 70%, var(--surface-1))",
  error: "var(--error)",
  cancelled: "var(--text-4)",
  didNotRun: "color-mix(in srgb, var(--warning) 70%, var(--surface-1))",
  waiting: "var(--live)"
} as const;
