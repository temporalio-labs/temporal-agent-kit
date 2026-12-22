<script lang="ts">
  import type { MetricsPercentiles } from "$lib/api/types";
  import { logPosition, seconds } from "$lib/state/metricsView";

  /**
   * How long something took, on the log axis its list shares: a line from the median to p95, a
   * mark at the median, and a tick at the slowest. Focusable, and its tip reads all three.
   */
  interface Props {
    latency: MetricsPercentiles | null;
    min: number;
    max: number;
    color?: string;
    label: string;
  }

  let { latency, min, max, color = "var(--text-2)", label }: Props = $props();

  const at = (value: number) => `${logPosition(value, min, max) * 100}%`;
  const tip = $derived(
    latency ? `${label}\nmedian ${seconds(latency.p50)}\np95 ${seconds(latency.p95)}\nslowest ${seconds(latency.max)}` : `${label}\nno finished calls`
  );
</script>

<!-- svelte-ignore a11y_no_noninteractive_tabindex -->
<div class="range" role="img" tabindex="0" data-tip={tip} data-tip-align="start" aria-label={tip} style:--hue={color}>
  {#if latency}
    <span class="spread" style:left={at(latency.p50)} style:right={`calc(100% - ${at(latency.p95)})`}></span>
    <span class="slowest" style:left={at(latency.max)}></span>
    <span class="median" style:left={at(latency.p50)}></span>
  {/if}
</div>

<style>
  .range {
    position: relative;
    min-width: 0;
    height: 14px;
    outline: none;
    background: linear-gradient(var(--border), var(--border)) center / 100% 1px no-repeat;
  }

  .spread {
    position: absolute;
    top: 6px;
    height: 2px;
    min-width: 2px;
    background: var(--hue);
  }

  .median {
    position: absolute;
    top: 3px;
    width: 8px;
    height: 8px;
    margin-left: -4px;
    background: var(--hue);
    box-shadow: 0 0 0 2px var(--surface-1);
  }

  .slowest {
    position: absolute;
    top: 3px;
    width: 1px;
    height: 8px;
    background: var(--text-4);
  }

  .range:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 1px;
  }
</style>
