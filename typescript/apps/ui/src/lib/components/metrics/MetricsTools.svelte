<script lang="ts">
  import type { AgentApi } from "$lib/api/client";
  import type { MetricsReady, MetricsTool } from "$lib/api/types";
  import { compact, logBounds, OUTCOME_COLORS, percent, seconds, share, toolOutcomes } from "$lib/state/metricsView";
  import MetricsFrame from "./MetricsFrame.svelte";
  import RangeMark from "./RangeMark.svelte";
  import StackBar, { type BarPart } from "./StackBar.svelte";

  /**
   * What the agents' tools did: the approvals they waited for, then each tool's calls by how they
   * ended on one scale, how long they took on one log axis, and the error it raised most.
   */
  let { api }: { api?: AgentApi } = $props();

  const OUTCOMES = [
    { key: "ok", label: "finished", color: OUTCOME_COLORS.ok },
    { key: "errors", label: "failed", color: OUTCOME_COLORS.error },
    { key: "cancelled", label: "cancelled", color: OUTCOME_COLORS.cancelled },
    { key: "didNotRun", label: "didn't run (denied or waiting)", color: OUTCOME_COLORS.didNotRun }
  ] as const;

  function outcomeParts(tool: MetricsTool): BarPart[] {
    const counts = toolOutcomes(tool);
    return OUTCOMES.map((o) => ({ key: o.key, label: o.label, value: counts[o.key], color: o.color }));
  }
</script>

<MetricsFrame {api}>
  {#snippet children(report: MetricsReady)}
    {@const approvals = report.totals.approvals}
    {@const most = Math.max(0, ...report.tools.map((t) => t.calls))}
    {@const bounds = logBounds(report.tools.flatMap((t) => (t.latency ? [t.latency.p50, t.latency.max] : [])))}
    {#if approvals.requested > 0}
      <section class="block" aria-label="Approvals">
        <div class="head">
          <h3>Approvals</h3>
          <span class="figure mono">{approvals.requested.toLocaleString()} asked · {percent(share(approvals.denied, approvals.requested))} denied</span>
        </div>
        <StackBar
          label="Approval decisions"
          max={approvals.requested}
          format={(v) => `${v.toLocaleString()} (${percent(share(v, approvals.requested))})`}
          parts={[
            { key: "approved", label: "approved", value: approvals.approved, color: OUTCOME_COLORS.ok },
            { key: "denied", label: "denied", value: approvals.denied, color: OUTCOME_COLORS.error },
            { key: "cancelled", label: "cancelled", value: approvals.cancelled, color: OUTCOME_COLORS.cancelled },
            { key: "waiting", label: "waiting now", value: approvals.waiting, color: OUTCOME_COLORS.waiting }
          ]}
        />
        <p class="meta mono">
          {#if approvals.wait}A decision took {seconds(approvals.wait.p50)} at the median, {seconds(approvals.wait.p95)} at p95{:else}No decision made yet{/if}{approvals.waiting
            ? ` · ${approvals.waiting} waiting now`
            : ""}
        </p>
      </section>
    {/if}
    {#if report.tools.length === 0}
      <p class="meta">No tool calls started in this window.</p>
    {:else}
      <ul class="tools">
        {#each report.tools as tool (tool.tool_name)}
          <li class="block">
            <div class="head">
              <span class="name mono" title={tool.tool_name}>{tool.tool_name}</span>
              <span class="figure mono">{compact(tool.calls)} · <span class:bad={tool.errors > 0}>{percent(share(tool.errors, tool.calls))} failed</span></span>
            </div>
            <div class="line">
              <span class="key">Calls</span>
              <StackBar label={`${tool.tool_name}: ${tool.calls.toLocaleString()} calls`} max={most} format={(v) => v.toLocaleString()} parts={outcomeParts(tool)} />
            </div>
            <div class="line">
              <span class="key">Time</span>
              <RangeMark latency={tool.latency} min={bounds.min} max={bounds.max} color="var(--tool)" label={`${tool.tool_name} run time`} />
              <span class="value mono">{tool.latency ? `${seconds(tool.latency.p50)} · p95 ${seconds(tool.latency.p95)}` : "—"}</span>
            </div>
            {#if tool.top_error}<p class="error mono" title={tool.top_error}>{tool.top_error}</p>{/if}
          </li>
        {/each}
      </ul>
      <p class="meta legend">
        {#each OUTCOMES as o (o.key)}<span><span class="swatch" style:background={o.color} aria-hidden="true"></span>{o.label}</span>{/each}
        <span>Time: ■ median, ― to p95, | slowest, on a log scale from {seconds(bounds.min)} to {seconds(bounds.max)}</span>
      </p>
    {/if}
  {/snippet}
</MetricsFrame>

<style>
  h3 {
    margin: 0;
    color: var(--text-2);
    font-size: var(--font-md);
    font-weight: 500;
  }

  .tools {
    display: grid;
    margin: 0;
    padding: 0;
    list-style: none;
  }

  .block {
    display: grid;
    gap: var(--gap-xs);
    padding-bottom: var(--gutter);
  }

  .tools .block {
    padding-top: var(--gutter);
    border-top: 1px solid var(--border);
  }

  .head {
    display: flex;
    align-items: baseline;
    gap: var(--gap-sm);
  }

  .name {
    min-width: 0;
    overflow: hidden;
    color: var(--text-1);
    font-size: var(--font-md);
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .figure {
    margin-left: auto;
    color: var(--text-2);
    font-size: var(--font-sm);
    font-variant-numeric: tabular-nums;
    white-space: nowrap;
  }

  .bad {
    color: var(--error);
  }

  .line {
    display: grid;
    grid-template-columns: 5ch minmax(0, 1fr) minmax(16ch, auto);
    align-items: center;
    gap: var(--gap-md);
  }

  .line > :global(.track) {
    grid-column: 2 / -1;
  }

  .key {
    color: var(--text-4);
    font-size: var(--font-sm);
  }

  .value {
    color: var(--text-2);
    font-size: var(--font-sm);
    font-variant-numeric: tabular-nums;
    text-align: end;
    white-space: nowrap;
  }

  .error {
    margin: 0;
    overflow: hidden;
    color: var(--error);
    font-size: var(--font-sm);
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .meta {
    margin: 0;
    color: var(--text-4);
    font-size: var(--font-sm);
  }

  .legend {
    display: flex;
    flex-wrap: wrap;
    gap: var(--gap-2xs) var(--gap-md);
  }

  .legend > span {
    display: inline-flex;
    align-items: center;
    gap: var(--gap-xs);
  }

  .swatch {
    display: inline-block;
    width: 8px;
    height: 8px;
  }
</style>
