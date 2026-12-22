<script lang="ts">
  import type { AgentApi } from "$lib/api/client";
  import type { MetricsReady } from "$lib/api/types";
  import { binLabel, compact, dollars, percent, seconds, share } from "$lib/state/metricsView";
  import { ArrowRight } from "@lucide/svelte";
  import ColumnChart from "./ColumnChart.svelte";
  import MetricsFrame from "./MetricsFrame.svelte";
  import StackBar from "./StackBar.svelte";

  /**
   * How the window's sessions went: how long their turns took, each agent type's share of the
   * work, and the sessions worth opening, the costliest and the slowest. A subagent's work counts
   * toward the session and the turn that asked for it.
   */
  let { api, onOpenSession }: { api?: AgentApi; onOpenSession?: (workflowId: string) => void } = $props();

  const TURNS = [{ key: "turns", label: "turns", color: "var(--accent)" }];
  const when = (ts: number) => new Date(ts * 1000).toLocaleString("en-US", { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" });
</script>

<MetricsFrame {api}>
  {#snippet children(report: MetricsReady)}
    {@const bins = report.turn_durations}
    {@const finished = bins.reduce((sum, b) => sum + b.turns, 0)}
    {@const t = report.totals}
    {@const mostTokens = Math.max(0, ...report.agents.map((a) => a.tokens), ...report.top_sessions.map((s) => s.tokens))}
    {@const slowest = report.slowest_turns[0]?.duration_seconds ?? 0}

    <ColumnChart
      title="Turn time"
      figure={t.turn_duration ? `median ${seconds(t.turn_duration.p50)} · p95 ${seconds(t.turn_duration.p95)}` : undefined}
      columns={bins.map((b, i) => ({
        key: String(b.upper_seconds),
        label: binLabel(bins, i),
        tip: `${binLabel(bins, i)}\n${b.turns.toLocaleString()} turns (${percent(share(b.turns, finished))})`,
        parts: [b.turns]
      }))}
      series={TURNS}
      format={compact}
      labelAll
    />

    <section aria-label="Agent types">
      <h3>Agent types</h3>
      <ul class="rows">
        {#each report.agents as a (a.agent_type)}
          <li class="row">
            <div class="head">
              <span class="name">{a.agent_type}</span>
              <span class="figure mono">
                {a.sessions ? `${a.sessions.toLocaleString()} sessions` : `${a.subagent_runs.toLocaleString()} runs as a subagent`} · {a.turns.toLocaleString()} turns{a.turn_duration
                  ? ` · ${seconds(a.turn_duration.p50)} median`
                  : ""}
              </span>
            </div>
            <StackBar
              label={`${a.agent_type}: ${compact(a.tokens)} tokens`}
              max={mostTokens}
              format={compact}
              parts={[{ key: "tokens", label: "tokens", value: a.tokens, color: "var(--model)" }]}
            />
            <p class="meta mono">
              {compact(a.tokens)} tokens · {a.model_calls.toLocaleString()} model calls · {a.tool_calls.toLocaleString()} tool calls{a.message_errors
                ? ` · ${percent(share(a.message_errors, a.messages))} of messages failed`
                : ""}
            </p>
          </li>
        {/each}
      </ul>
    </section>

    {#if report.top_sessions.length > 0}
      <section aria-label="Sessions that used the most tokens">
        <h3>Most tokens</h3>
        <ul class="rows">
          {#each report.top_sessions as s (s.workflow_id)}
            <li>
              <button type="button" class="row open" disabled={!onOpenSession} onclick={() => onOpenSession?.(s.workflow_id)}>
                <span class="head">
                  <span class="name mono" title={s.workflow_id}>{s.workflow_id}</span>
                  <span class="figure mono">{compact(s.tokens)} · {dollars(s.cost_usd)}</span>
                  <ArrowRight size={12} aria-hidden="true" />
                </span>
                <StackBar still label={`${s.workflow_id}: ${compact(s.tokens)} tokens`} max={mostTokens} format={compact} parts={[{ key: "tokens", label: "tokens", value: s.tokens, color: "var(--model)" }]} />
                <span class="meta mono">
                  {s.agent_type} · {when(s.started_at)} · {s.turns} turns{s.subagents ? ` · ${s.subagents} subagents` : ""} · {s.tool_calls} tool calls{s.tool_errors
                    ? `, ${s.tool_errors} failed`
                    : ""}
                </span>
              </button>
            </li>
          {/each}
        </ul>
      </section>
    {/if}

    {#if report.slowest_turns.length > 0}
      <section aria-label="Slowest turns">
        <h3>Slowest turns</h3>
        <ul class="rows">
          {#each report.slowest_turns as turn (`${turn.workflow_id}:${turn.turn_number}`)}
            <li>
              <button type="button" class="row open" disabled={!onOpenSession} onclick={() => onOpenSession?.(turn.workflow_id)}>
                <span class="head">
                  <span class="name mono" title={turn.workflow_id}>{turn.workflow_id} · turn {turn.turn_number}</span>
                  <span class="figure mono">{seconds(turn.duration_seconds)}</span>
                  <ArrowRight size={12} aria-hidden="true" />
                </span>
                <StackBar
                  still
                  label={`Turn ${turn.turn_number} of ${turn.workflow_id}: ${seconds(turn.duration_seconds)}`}
                  max={slowest}
                  format={seconds}
                  parts={[{ key: "time", label: "took", value: turn.duration_seconds, color: "var(--accent)" }]}
                />
                <span class="meta mono">
                  {turn.agent_type} · {when(turn.started_at)} · {turn.model_calls} model calls · {turn.tool_calls} tool calls{turn.subagent_turns
                    ? ` · ${turn.subagent_turns} subagent turns`
                    : ""}
                </span>
              </button>
            </li>
          {/each}
        </ul>
      </section>
    {/if}
  {/snippet}
</MetricsFrame>

<style>
  section {
    display: grid;
    gap: var(--gap-xs);
  }

  h3 {
    margin: 0;
    padding-top: var(--gap-md);
    color: var(--text-2);
    font-size: var(--font-md);
    font-weight: 500;
  }

  .rows {
    display: grid;
    margin: 0;
    padding: 0;
    list-style: none;
  }

  .row {
    display: grid;
    gap: var(--gap-2xs);
    width: 100%;
    padding: var(--gap-md) 0;
    border-top: 1px solid var(--border);
  }

  /* A row that opens its session: the whole row is the button, tinted under the pointer. */
  .open {
    padding-inline: var(--gap-xs);
    border-inline: 0;
    border-bottom: 0;
    background: transparent;
    color: inherit;
    font: inherit;
    text-align: start;
    cursor: pointer;
  }

  .open:disabled {
    cursor: default;
  }

  .open:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: -2px;
  }

  @media (hover: hover) and (pointer: fine) {
    .open:not(:disabled):hover {
      background: var(--selected-bg);
    }
  }

  .head {
    display: flex;
    align-items: baseline;
    gap: var(--gap-sm);
    min-width: 0;
  }

  .head :global(svg) {
    flex: none;
    color: var(--text-4);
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

  .meta {
    display: block;
    margin: 0;
    overflow: hidden;
    color: var(--text-4);
    font-size: var(--font-sm);
    text-overflow: ellipsis;
    white-space: nowrap;
  }
</style>
