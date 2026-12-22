import type { AgentApi } from "$lib/api/client";
import type { MetricsReport, MetricsWindow } from "$lib/api/types";

/* The metrics place's report, which its panes share: one window for all of them, so picking a
   window in one pane redraws every pane. Nothing is kept on the server between loads; a load
   reads the event sink again. */

export const METRICS_WINDOWS: { id: MetricsWindow; label: string }[] = [
  { id: "1h", label: "1h" },
  { id: "24h", label: "24h" },
  { id: "7d", label: "7 days" },
  { id: "30d", label: "30 days" }
];

/** How the charts over time draw: a line a series, or stacked bars; the models section shows its
    breakdown by model with bars instead of its lines over time. */
export type ChartStyle = "bars" | "lines";

export const CHART_STYLES: { id: ChartStyle; label: string }[] = [
  { id: "lines", label: "Lines" },
  { id: "bars", label: "Bars" }
];

class Metrics {
  window = $state<MetricsWindow>("7d");
  chartStyle = $state<ChartStyle>("lines");
  /** The key of the column under the pointer, which every chart that has it marks: the charts
      over time share their buckets, so one moment lines up across all of them. */
  hovered = $state<string | null>(null);
  report = $state.raw<MetricsReport | null>(null);
  loading = $state(false);
  /** Why the last load failed, when the server could not be asked; the report's own status says
      why a lake could not be read. */
  error = $state<string | null>(null);
  /** When the report on screen was read, in milliseconds since the epoch. */
  loadedAt = $state<number | null>(null);
  #load = 0;

  /** Load the report once, for the first pane that opens. */
  ensure(api: AgentApi): void {
    if (this.report === null && !this.loading) void this.load(api);
  }

  setWindow(api: AgentApi, window: MetricsWindow): void {
    if (window === this.window && this.report !== null) return;
    this.window = window;
    void this.load(api);
  }

  /** Read the report for the current window; a load started later wins over this one. */
  async load(api: AgentApi): Promise<void> {
    const load = ++this.#load;
    const window = this.window;
    this.loading = true;
    try {
      const report = await api.metrics(window);
      if (load !== this.#load) return;
      this.report = report;
      this.error = null;
      this.loadedAt = Date.now();
    } catch (error) {
      if (load !== this.#load) return;
      this.error = error instanceof Error ? error.message : String(error);
    } finally {
      if (load === this.#load) this.loading = false;
    }
  }
}

export const metrics = new Metrics();
