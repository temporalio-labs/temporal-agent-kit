<script lang="ts" module>
  import type { MetricsReady } from "$lib/api/types";
  import type { Metric } from "$lib/components/primitives/metrics";
  import { agentSeries, bucketLabel, bucketSpan, cacheShare, compact, dollars, modelSeries, percent, seconds, share, tokenTotal, type Series } from "$lib/state/metricsView";
  import { TOKEN_SERIES, TOOL_SERIES } from "./chartSeries";
  import type { ChartColumn } from "./ColumnChart.svelte";

  const COST: Series[] = [{ key: "cost", label: "cost", color: "var(--series-1)" }];
  const TURNS: Series[] = [{ key: "turns", label: "turns", color: "var(--accent)" }];

  /** The window's headline figures, each with what it counts. */
  export function headline(report: MetricsReady): Metric[] {
    const t = report.totals;
    const tokens = tokenTotal(t.tokens);
    const unpriced = report.models.filter((m) => m.cost_usd === null && m.calls > 0).length;
    return [
      { label: "Sessions", value: compact(t.sessions), tone: "strong", note: "Sessions that did anything in the window, whenever they started" },
      {
        label: "Turns",
        value: compact(t.turns),
        note: `${t.subagent_turns.toLocaleString()} subagent turns besides${t.running_turns ? `; ${t.running_turns} still running` : ""}`
      },
      { label: "Model calls", value: compact(t.model_calls), note: t.unreported_calls ? `${t.unreported_calls} reported no token usage` : undefined },
      { label: "Tokens", value: compact(tokens), note: `${percent(cacheShare(t.tokens))} of input read from the prompt cache` },
      {
        label: "Cost",
        value: dollars(t.cost_usd),
        tone: "cost",
        note:
          report.pricing === null
            ? "Install temporal-agent-kit[experiments] on the agents' workers to price usage"
            : `Priced with ${report.pricing}${unpriced ? `; ${unpriced} model${unpriced === 1 ? "" : "s"} could not be priced` : ""}`
      },
      {
        label: "Tool errors",
        value: percent(share(t.tool_errors, t.tool_calls)),
        note: `${t.tool_errors.toLocaleString()} of ${t.tool_calls.toLocaleString()} tool calls failed`
      },
      { label: "Turn time", value: t.turn_duration ? seconds(t.turn_duration.p50) : "—", note: t.turn_duration ? `Median; p95 ${seconds(t.turn_duration.p95)}` : undefined }
    ];
  }

  /** Each model's tokens and cost over time, one series a model in its own colour; models past the
      fifth add up under Other. */
  export function modelColumns(report: MetricsReady, timeZone?: string) {
    const { byModel, series } = modelSeries(report.models);
    const index = new Map(series.map((s, k) => [s.key, k]));
    const columns = (value: (m: MetricsReady["activity"][number]["models"][number]) => number, format: (v: number) => string): ChartColumn[] =>
      report.activity.map((b) => {
        const parts = series.map(() => 0);
        for (const m of b.models) parts[index.get(byModel.get(m.model)?.key ?? "other") ?? 0] += value(m);
        return {
          key: String(b.start),
          label: bucketLabel(b.start, report.bucket_seconds, timeZone),
          tip: [bucketSpan(b.start, report.bucket_seconds, timeZone), ...series.flatMap((s, k) => (parts[k] > 0 ? [`${s.label}: ${format(parts[k])}`] : []))].join("\n"),
          parts
        };
      });
    return { series, tokens: columns((m) => m.tokens, compact), cost: columns((m) => m.cost_usd ?? 0, dollars) };
  }

  /** Each agent type's median turn time over time, from the message that opened a turn to its
      end; a bucket an agent ran no turn in has no value for it. */
  export function turnTimeColumns(report: MetricsReady, timeZone?: string) {
    const { byAgent, series } = agentSeries(report.agents);
    const index = new Map(series.map((s, k) => [s.key, k]));
    const columns: ChartColumn[] = report.activity.map((b) => {
      const parts: (number | null)[] = series.map(() => null);
      const lines: string[] = [];
      for (const d of b.turn_durations) {
        const k = index.get(byAgent.get(d.agent_type)?.key ?? "other") ?? 0;
        /* Agents folded into one series show the slowest median among them. */
        parts[k] = Math.max(parts[k] ?? 0, d.duration.p50);
        lines.push(`${d.agent_type}: median ${seconds(d.duration.p50)}, p95 ${seconds(d.duration.p95)} (${d.turns} turns)`);
      }
      return {
        key: String(b.start),
        label: bucketLabel(b.start, report.bucket_seconds, timeZone),
        tip: [bucketSpan(b.start, report.bucket_seconds, timeZone), ...(lines.length ? lines.sort() : ["no turns ended"])].join("\n"),
        parts
      };
    });
    return { series, columns };
  }

  /** The four series over time, one column per bucket. */
  export function activityColumns(report: MetricsReady, timeZone?: string) {
    const columns = (parts: (b: MetricsReady["activity"][number]) => number[], lines: (b: MetricsReady["activity"][number]) => string[]): ChartColumn[] =>
      report.activity.map((b) => ({
        key: String(b.start),
        label: bucketLabel(b.start, report.bucket_seconds, timeZone),
        tip: [bucketSpan(b.start, report.bucket_seconds, timeZone), ...lines(b)].join("\n"),
        parts: parts(b)
      }));
    return {
      tokens: columns(
        (b) => [b.tokens.uncached, b.tokens.cached, b.tokens.output, b.tokens.reasoning],
        (b) => [`${compact(tokenTotal(b.tokens))} tokens`, `${compact(b.tokens.uncached + b.tokens.cached)} input, ${percent(cacheShare(b.tokens))} cached`, `${compact(b.tokens.output + b.tokens.reasoning)} output`]
      ),
      cost: columns(
        (b) => [b.cost_usd ?? 0],
        (b) => [dollars(b.cost_usd), `${b.model_calls.toLocaleString()} model calls`]
      ),
      turns: columns(
        (b) => [b.turns],
        (b) => [`${b.turns.toLocaleString()} turns`, `${b.sessions.toLocaleString()} new sessions`]
      ),
      tools: columns(
        (b) => [b.tool_calls - b.tool_errors, b.tool_errors],
        (b) => [`${b.tool_calls.toLocaleString()} tool calls`, `${b.tool_errors.toLocaleString()} failed (${percent(share(b.tool_errors, b.tool_calls))})`]
      )
    };
  }
</script>

<script lang="ts">
  import type { AgentApi } from "$lib/api/client";
  import MetricStrip from "$lib/components/primitives/MetricStrip.svelte";
  import { metrics } from "$lib/state/metrics.svelte";
  import ColumnChart from "./ColumnChart.svelte";
  import MetricsFrame from "./MetricsFrame.svelte";
  import ModelsBreakdown from "./ModelsBreakdown.svelte";

  /** The window at a glance: its headline figures, then tokens, cost, turns and tool calls over time,
      and where the models' tokens and cost went: as lines over time, or with bars, as each
      model's breakdown. */
  let { api }: { api?: AgentApi } = $props();
</script>

<MetricsFrame {api} chartStyles>
  {#snippet reading()}
    <div class="room">
      <div class="charts">
        {#each ["Tokens", "Cost", "Turns", "Tool calls"] as title (title)}
          <ColumnChart {title} columns={[]} series={[]} format={compact} />
        {/each}
        <div class="wide"><ColumnChart title="Turn time by agent type" columns={[]} series={[]} format={seconds} /></div>
      </div>
    </div>
  {/snippet}
  {#snippet children(report: MetricsReady)}
    {@const series = activityColumns(report)}
    {@const t = report.totals}
    {@const turnTime = turnTimeColumns(report)}
    <MetricStrip metrics={headline(report)} />
    <div class="room">
      <div class="charts">
        <ColumnChart title="Tokens" figure={compact(tokenTotal(t.tokens))} columns={series.tokens} series={TOKEN_SERIES} format={compact} style={metrics.chartStyle} />
        <ColumnChart title="Cost" figure={dollars(t.cost_usd)} columns={series.cost} series={COST} format={(v) => dollars(v)} style={metrics.chartStyle} />
        <ColumnChart title="Turns" figure={t.turns.toLocaleString()} columns={series.turns} series={TURNS} format={compact} style={metrics.chartStyle} />
        <ColumnChart title="Tool calls" figure={t.tool_calls.toLocaleString()} columns={series.tools} series={TOOL_SERIES} format={compact} style={metrics.chartStyle} />
        <div class="wide">
          <ColumnChart
            title="Turn time by agent type"
            figure={t.turn_duration ? `median ${seconds(t.turn_duration.p50)}` : undefined}
            columns={turnTime.columns}
            series={turnTime.series}
            format={seconds}
            style={metrics.chartStyle}
            grouped
          />
        </div>
      </div>
    </div>
    <section class="models" aria-label="Models">
      <h3>Models</h3>
      {#if metrics.chartStyle === "lines"}
        {@const byModel = modelColumns(report)}
        <div class="room">
          <div class="charts">
            <ColumnChart title="Tokens by model" columns={byModel.tokens} series={byModel.series} format={compact} style="lines" />
            <ColumnChart title="Cost by model" columns={byModel.cost} series={byModel.series} format={(v) => dollars(v)} style="lines" />
          </div>
        </div>
      {:else}
        <ModelsBreakdown {report} />
      {/if}
    </section>
  {/snippet}
</MetricsFrame>

<style>
  .models {
    display: grid;
    gap: var(--gutter);
    padding-top: var(--gutter);
    border-top: 1px solid var(--border);
  }

  h3 {
    margin: 0;
    color: var(--text-2);
    font-size: var(--font-md);
    font-weight: 500;
  }

  /* One chart a row, or two once each has room for its columns. */
  .room {
    container: metrics-charts / inline-size;
  }

  .charts {
    display: grid;
    grid-template-columns: minmax(0, 1fr);
    gap: calc(var(--gutter) * 2) var(--gutter);
  }

  .wide {
    grid-column: 1 / -1;
  }

  @container metrics-charts (width >= 720px) {
    .charts {
      grid-template-columns: repeat(2, minmax(0, 1fr));
    }
  }
</style>
