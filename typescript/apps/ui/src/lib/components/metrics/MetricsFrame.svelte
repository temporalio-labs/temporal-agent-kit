<script lang="ts">
  import type { AgentApi } from "$lib/api/client";
  import type { MetricsReady } from "$lib/api/types";
  import Chip from "$lib/components/primitives/Chip.svelte";
  import EmptyState from "$lib/components/primitives/EmptyState.svelte";
  import IconButton from "$lib/components/primitives/IconButton.svelte";
  import { CHART_STYLES, METRICS_WINDOWS, metrics } from "$lib/state/metrics.svelte";
  import { ChartColumn, RefreshCw } from "@lucide/svelte";
  import { onMount, type Snippet } from "svelte";

  /**
   * What every metrics pane stands in: the window the report covers, which every pane shares,
   * and a reload; then the pane's own drawing once the report is ready, or why there is none.
   */
  interface Props {
    api?: AgentApi;
    /** Offers bars or lines for the pane's charts over time; every pane that does shares the pick. */
    chartStyles?: boolean;
    children: Snippet<[MetricsReady]>;
    /** The pane's charts before the first report arrives; otherwise a line says it is being read. */
    reading?: Snippet;
  }

  let { api, chartStyles = false, children, reading }: Props = $props();

  onMount(() => {
    if (api) metrics.ensure(api);
  });

  const report = $derived(metrics.report);
  const CONFIG = '[metrics]\ntask_queue = "my-agent"';
  const SEED = "bazel run //python/tests/web:seed_metrics_lake -- /tmp/agent-kit-demo-lake\nAGENT_KIT_EVENTS_DIR=/tmp/agent-kit-demo-lake just worker";
</script>

<div class="frame">
  <div class="toolbar">
    <div class="windows" role="group" aria-label="Window">
      {#each METRICS_WINDOWS as option (option.id)}
        <Chip
          fill="quiet"
          size="xs"
          active={metrics.window === option.id}
          aria-pressed={metrics.window === option.id}
          onclick={() => api && metrics.setWindow(api, option.id)}
        >
          {option.label}
        </Chip>
      {/each}
    </div>
    {#if chartStyles}
      <div class="windows" role="group" aria-label="Chart style">
        {#each CHART_STYLES as option (option.id)}
          <Chip
            fill="quiet"
            size="xs"
            active={metrics.chartStyle === option.id}
            aria-pressed={metrics.chartStyle === option.id}
            onclick={() => (metrics.chartStyle = option.id)}
          >
            {option.label}
          </Chip>
        {/each}
      </div>
    {/if}
    <span class="status mono" role="status">
      {metrics.loading ? "Reading…" : report?.status === "ready" ? `${report.totals.sessions.toLocaleString()} sessions` : ""}
    </span>
    <IconButton label="Read the metrics again" disabled={!api || metrics.loading} onclick={() => api && void metrics.load(api)}>
      <RefreshCw size={13} aria-hidden="true" />
    </IconButton>
  </div>

  <div class="scroll" class:stale={metrics.loading && report !== null} aria-busy={metrics.loading}>
    {#if report === null}
      {#if metrics.error}
        <EmptyState title="Metrics could not be read" icon={ChartColumn}>
          <p class="why">{metrics.error}</p>
        </EmptyState>
      {:else if reading && metrics.loading}
        {@render reading()}
      {:else}
        <EmptyState title="Reading the metrics…" icon={ChartColumn} />
      {/if}
    {:else if report.status === "no_worker"}
      <EmptyState title="No worker is reading metrics" icon={ChartColumn}>
        <p>
          The registry says to read them on task queue <span class="mono">{report.task_queue}</span>, and no worker
          there answered. Start one, then read the metrics again.
        </p>
      </EmptyState>
    {:else if report.status === "not_configured"}
      <EmptyState title="No metrics task queue is set" icon={ChartColumn} code={CONFIG} language="toml">
        <p>
          Name the task queue whose workers read the metrics in your <span class="mono">agents.toml</span>, then start
          the server with it. An agent's own queue will do.
        </p>
      </EmptyState>
    {:else if report.status === "no_events"}
      <EmptyState title="No events exported yet" icon={ChartColumn} code={SEED} language="sh">
        <p>
          Agent workers export each session's events to <span class="mono">{report.source}</span> as its turns end.
          Run an agent to fill it, or seed a month of made-up sessions and point a worker at them.
        </p>
      </EmptyState>
    {:else if report.status === "unsupported"}
      <EmptyState title="This event sink has no metrics" icon={ChartColumn}>
        <p>
          The agents' workers export to <span class="mono">{report.source}</span>, which doesn't implement
          <span class="mono">read_metrics</span>.
        </p>
      </EmptyState>
    {:else if report.status === "schema_mismatch"}
      <p class="callout-warning">
        The events at <span class="mono">{report.source}</span> were written in another sink schema version
        (<span class="mono">{report.stored_version.slice(0, 12)}</span>, this worker reads
        <span class="mono">{report.worker_version.slice(0, 12)}</span>), so they are not read. They are brought up to date
        the next time a worker of this version exports.
      </p>
    {:else if report.status === "unreadable"}
      <p class="callout-warning">
        The metrics could not be read from <span class="mono">{report.source}</span>: <span class="mono">{report.error}</span>
      </p>
    {:else}
      {#if metrics.error}<p class="callout-warning">Reading the metrics again failed, so this is the last report read: {metrics.error}</p>{/if}
      {@render children(report)}
    {/if}
  </div>
</div>

<style>
  .frame {
    display: flex;
    flex-direction: column;
    height: 100%;
    min-height: 0;
  }

  .toolbar {
    display: flex;
    flex: none;
    align-items: center;
    gap: var(--gap-md);
    padding: var(--gap-sm) var(--pane-inset);
    border-bottom: 1px solid var(--border);
  }

  .windows {
    display: flex;
    gap: var(--gap-2xs);
  }

  .status {
    flex: 1;
    min-width: 0;
    overflow: hidden;
    color: var(--text-4);
    font-size: var(--font-sm);
    text-align: end;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .scroll {
    display: grid;
    flex: 1;
    align-content: start;
    gap: var(--gutter);
    min-height: 0;
    overflow-y: auto;
    padding: var(--pane-inset);
    padding-inline-end: calc(var(--pane-inset) - var(--scrollbar-size));
    scrollbar-gutter: stable;
  }

  /* The last report, while the next one is read: its figures may be another window's. */
  .scroll > :global(*) {
    transition: opacity var(--duration-fast) var(--ease-out);
  }

  .scroll.stale > :global(*) {
    opacity: 0.6;
    transition-delay: var(--duration-fast);
  }

  @media (prefers-reduced-motion: reduce) {
    .scroll > :global(*) {
      transition: none;
    }
  }

  .why {
    font-family: var(--font-mono);
    font-size: var(--font-sm);
  }
</style>
