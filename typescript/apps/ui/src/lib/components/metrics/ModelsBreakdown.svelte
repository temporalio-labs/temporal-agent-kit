<script lang="ts">
  import type { MetricsReady } from "$lib/api/types";
  import { cacheShare, compact, dollars, logBounds, modelSeries, percent, seconds, share, tokenTotal } from "$lib/state/metricsView";
  import { TOKEN_SERIES } from "./chartSeries";
  import RangeMark from "./RangeMark.svelte";
  import StackBar from "./StackBar.svelte";

  /**
   * Where the window's money and tokens went, model by model: each one's share of the cost, then
   * its tokens by kind on one scale, how much of its input the prompt cache served, and how long
   * its calls took on one log axis.
   */
  let { report }: { report: MetricsReady } = $props();

  const colors = $derived(modelSeries(report.models));
  const priced = $derived(report.models.filter((m) => m.cost_usd !== null));
  const total = $derived(priced.reduce((sum, m) => sum + (m.cost_usd ?? 0), 0));
  const most = $derived(Math.max(0, ...report.models.map((m) => tokenTotal(m.tokens))));
  const bounds = $derived(logBounds(report.models.flatMap((m) => (m.latency ? [m.latency.p50, m.latency.max] : []))));

  const visible = (model: string | null) => (model ?? "Unnamed model").replaceAll("\n", "↵");
</script>

<div class="breakdown">
  {#if report.models.length === 0}
    <p class="quiet">No model calls started in this window.</p>
  {:else}
    {#if total > 0}
      <section class="share" aria-label="Cost by model">
        <div class="share-head">
          <h3>Cost</h3>
          <span class="mono figure">{dollars(total)}</span>
        </div>
        <StackBar
          label="Cost by model"
          max={total}
          format={(v) => `${dollars(v)} (${percent(share(v, total))})`}
          parts={priced.map((m) => ({ key: m.model ?? "(unnamed)", label: visible(m.model), value: m.cost_usd ?? 0, color: colors.byModel.get(m.model)?.color ?? "var(--text-4)" }))}
        />
      </section>
    {/if}
    <ul class="models">
      {#each report.models as m (m.model ?? "(unnamed)")}
        {@const color = colors.byModel.get(m.model)?.color ?? "var(--text-4)"}
        <li class="model">
          <div class="head">
            <span class="swatch" style:background={color} aria-hidden="true"></span>
            <span class="name mono" title={visible(m.model)}>{visible(m.model)}</span>
            <span class="cost mono">{dollars(m.cost_usd)}</span>
          </div>
          <div class="line">
            <span class="key">Tokens</span>
            <StackBar
              label={`${visible(m.model)}: ${compact(tokenTotal(m.tokens))} tokens`}
              max={most}
              format={compact}
              parts={TOKEN_SERIES.map((s) => ({ key: s.key, label: s.label, value: m.tokens[s.key as keyof typeof m.tokens], color: s.color }))}
            />
            <span class="value mono">{compact(tokenTotal(m.tokens))} · {percent(cacheShare(m.tokens))} cached</span>
          </div>
          <div class="line">
            <span class="key">Latency</span>
            <RangeMark latency={m.latency} min={bounds.min} max={bounds.max} {color} label={`${visible(m.model)} call time`} />
            <span class="value mono">{m.latency ? `${seconds(m.latency.p50)} · p95 ${seconds(m.latency.p95)}` : "—"}</span>
          </div>
          <p class="meta mono">
            {m.calls.toLocaleString()} calls{m.unreported_calls ? ` · ${m.unreported_calls} reported no usage` : ""}{m.price_error ? ` · not priced: ${m.price_error}` : ""}
          </p>
        </li>
      {/each}
    </ul>
    <p class="quiet legend">
      {#each TOKEN_SERIES as s (s.key)}<span><span class="swatch" style:background={s.color} aria-hidden="true"></span>{s.label}</span>{/each}
      <span>Latency: ■ median, ― to p95, | slowest, on a log scale from {seconds(bounds.min)} to {seconds(bounds.max)}</span>
    </p>
  {/if}
</div>

<style>
  .breakdown {
    display: grid;
    gap: var(--gutter);
  }

  h3 {
    margin: 0;
    color: var(--text-2);
    font-size: var(--font-md);
    font-weight: 500;
  }

  .share {
    display: grid;
    gap: var(--gap-sm);
  }

  .share-head,
  .head {
    display: flex;
    align-items: baseline;
    gap: var(--gap-sm);
  }

  .figure,
  .cost {
    margin-left: auto;
    color: var(--text-1);
    font-size: var(--font-lg);
    font-variant-numeric: tabular-nums;
  }

  .models {
    display: grid;
    margin: 0;
    padding: 0;
    list-style: none;
  }

  .model {
    display: grid;
    gap: var(--gap-xs);
    padding: var(--gutter) 0;
    border-top: 1px solid var(--border);
  }

  .swatch {
    display: inline-block;
    flex: none;
    width: 8px;
    height: 8px;
  }

  .name {
    min-width: 0;
    overflow: hidden;
    color: var(--text-1);
    font-size: var(--font-md);
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  /* A key, the mark on the list's shared scale, and its figures. */
  .line {
    display: grid;
    grid-template-columns: 7ch minmax(0, 1fr) minmax(16ch, auto);
    align-items: center;
    gap: var(--gap-md);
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

  .meta,
  .quiet {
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
</style>
