<script lang="ts" module>
  import type { Series } from "$lib/state/metricsView";

  /** One column: its parts in the order of the chart's series, bottom up. A null part has no value
      there (an agent with no turns in the bucket): no bar, and a break in its line. */
  export interface ChartColumn {
    key: string;
    /** Under the column when the axis names it; the table view's row header always. */
    label: string;
    /** What hovering or focusing the column says, one fact a line. */
    tip: string;
    parts: (number | null)[];
  }

  export type { Series };
</script>

<script lang="ts">
  import { metrics } from "$lib/state/metrics.svelte";
  import { labelledColumns, niceCeiling } from "$lib/state/metricsView";

  /**
   * Values on one axis from zero, over time or in bins: as stacked columns, or as one line a
   * series, not stacked. Each column is a pointer target the height of the plot, whose tip reads
   * its figures; the figures are also a table for assistive tech. Two or more series get a legend.
   * The column under the pointer is marked on every chart that has it, and while the metrics are
   * being read the plot says so, over the last report's columns or, with none yet, on its own.
   */
  interface Props {
    title: string;
    /** The headline figure beside the title: the window's total, say. */
    figure?: string;
    columns: ChartColumn[];
    series: Series[];
    format: (value: number) => string;
    /** About how many columns the axis names. */
    axisLabels?: number;
    /** Names every column instead, for a histogram's few bins. */
    labelAll?: boolean;
    style?: "bars" | "lines";
    /** Bars side by side instead of stacked, for values that don't add up, such as medians. */
    grouped?: boolean;
  }

  let { title, figure, columns, series, format, axisLabels = 6, labelAll = false, style = "bars", grouped = false }: Props = $props();

  const totals = $derived(columns.map((column) => column.parts.reduce<number>((sum, part) => sum + (part ?? 0), 0)));
  /* Lines and grouped bars are not stacked, so their axis tops at the largest single value. */
  const top = $derived(
    niceCeiling(Math.max(0, ...(style === "lines" || grouped ? columns.flatMap((column) => column.parts.map((part) => part ?? 0)) : totals)))
  );
  const y = (value: number) => 100 - (value / top) * 100;
  /* Each series' runs of points in a box a column wide per column and 100 high, centred on its
     column, broken where it has no value; a point alone between breaks gets a dot. */
  const lines = $derived(
    style === "lines"
      ? series.map((item, k) => {
          const runs: { i: number; value: number }[][] = [[]];
          columns.forEach((column, i) => {
            const value = column.parts[k];
            if (value === null || value === undefined) runs.push([]);
            else runs.at(-1)!.push({ i, value });
          });
          const kept = runs.filter((run) => run.length > 0);
          return {
            item,
            runs: kept.filter((run) => run.length > 1).map((run) => run.map((p) => `${p.i + 0.5},${y(p.value)}`).join(" ")),
            dots: kept.filter((run) => run.length === 1).map(([p]) => p)
          };
        })
      : []
  );
  const named = $derived(labelAll ? new Set(columns.map((_, i) => i)) : labelledColumns(columns.length, axisLabels));
</script>

<figure class="chart" style:--columns={Math.max(1, columns.length)} aria-busy={metrics.loading}>
  <figcaption>
    <span class="title">{title}</span>
    {#if figure}<span class="figure mono">{figure}</span>{/if}
  </figcaption>
  {#if series.length > 1}
    <ul class="legend" aria-hidden="true">
      {#each series as item (item.key)}
        <li><span class="swatch" style:background={item.color}></span>{item.label}</li>
      {/each}
    </ul>
  {/if}
  <div class="plot" aria-hidden="true">
    <div class="ticks mono">
      {#if columns.length > 0}
        <span>{format(top)}</span>
        <span>{format(top / 2)}</span>
        <span>0</span>
      {/if}
    </div>
    <div class="bars" onpointerleave={() => (metrics.hovered = null)}>
      {#each columns as column, i (column.key)}
        <!-- A pointer's readout; the table below is the figures for assistive tech and keys. -->
        <div
          class="column"
          class:marked={metrics.hovered === column.key}
          data-tip={column.tip}
          onpointerenter={(event) => {
            if (event.pointerType !== "touch") metrics.hovered = column.key;
          }}
        >
          {#if style === "bars" && grouped}
            <div class="group">
              {#each series as item, k (item.key)}
                <span class="side" style:height={`${((column.parts[k] ?? 0) / top) * 100}%`} style:background={item.color}></span>
              {/each}
            </div>
          {:else if style === "bars" && totals[i] > 0}
            <div class="stack" style:height={`${(totals[i] / top) * 100}%`}>
              {#each series as item, k (item.key)}
                {#if (column.parts[k] ?? 0) > 0}
                  <span class="part" style:flex-grow={column.parts[k]} style:background={item.color}></span>
                {/if}
              {/each}
            </div>
          {/if}
          {#each lines as line (line.item.key)}
            {#each line.dots.filter((p) => p.i === i) as dot (dot.i)}
              <span class="dot" style:bottom={`${100 - y(dot.value)}%`} style:background={line.item.color}></span>
            {/each}
          {/each}
        </div>
      {/each}
      {#if lines.length > 0}
        <svg class="lines" viewBox={`0 0 ${columns.length} 100`} preserveAspectRatio="none">
          {#each lines as line (line.item.key)}
            {#each line.runs as points, r (r)}
              <polyline {points} stroke={line.item.color} />
            {/each}
          {/each}
        </svg>
      {/if}
      {#if metrics.loading}
        <div class="reading"><span>Reading…</span></div>
      {/if}
    </div>
    <div class="axis mono">
      {#each columns as column, i (column.key)}
        <span class="axis-label">{named.has(i) ? column.label : ""}</span>
      {/each}
    </div>
  </div>
  <table class="visually-hidden">
    <caption>{title}{figure ? `: ${figure}` : ""}</caption>
    <thead>
      <tr>
        <th scope="col">When</th>
        {#each series as item (item.key)}<th scope="col">{item.label}</th>{/each}
      </tr>
    </thead>
    <tbody>
      {#each columns as column (column.key)}
        <tr>
          <th scope="row">{column.label}</th>
          {#each series as item, k (item.key)}<td>{column.parts[k] === null ? "—" : format(column.parts[k] ?? 0)}</td>{/each}
        </tr>
      {/each}
    </tbody>
  </table>
</figure>

<style>
  .chart {
    display: grid;
    gap: var(--gap-sm);
    min-width: 0;
    margin: 0;
  }

  figcaption {
    display: flex;
    align-items: baseline;
    justify-content: space-between;
    gap: var(--gap-md);
  }

  .title {
    color: var(--text-2);
    font-size: var(--font-md);
    font-weight: 500;
  }

  .figure {
    color: var(--text-1);
    font-size: var(--font-lg);
    font-variant-numeric: tabular-nums;
  }

  .legend {
    display: flex;
    flex-wrap: wrap;
    gap: var(--gap-2xs) var(--gap-md);
    margin: 0;
    padding: 0;
    list-style: none;
    color: var(--text-3);
    font-size: var(--font-sm);
  }

  .legend li {
    display: inline-flex;
    align-items: center;
    gap: var(--gap-xs);
  }

  .swatch {
    width: 8px;
    height: 8px;
  }

  /* The ticks' column, then the bars; the axis labels sit under the bars only. */
  .plot {
    display: grid;
    grid-template-columns: auto minmax(0, 1fr);
    grid-template-rows: 112px auto;
    column-gap: var(--gap-sm);
  }

  .ticks {
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    align-items: flex-end;
    color: var(--text-4);
    font-size: var(--font-2xs);
    line-height: 1;
    transform: translateY(-0.5ex);
  }

  /* Gridlines at the top, the middle and zero: recessive, under the bars. */
  .bars {
    position: relative;
    display: grid;
    grid-template-columns: repeat(var(--columns), minmax(0, 1fr));
    gap: 2px;
    align-items: end;
    background:
      linear-gradient(var(--border), var(--border)) top / 100% 1px no-repeat,
      linear-gradient(var(--border), var(--border)) center / 100% 1px no-repeat,
      linear-gradient(var(--border-strong), var(--border-strong)) bottom / 100% 1px no-repeat;
  }

  /* Over the columns, letting the pointer through to them so their tips still show. */
  .lines {
    position: absolute;
    inset: 0;
    width: 100%;
    height: 100%;
    overflow: visible;
    pointer-events: none;
  }

  .lines polyline {
    fill: none;
    stroke-width: 2;
    stroke-linejoin: round;
    vector-effect: non-scaling-stroke;
  }

  .column {
    position: relative;
    display: flex;
    align-items: flex-end;
    height: 100%;
    min-width: 0;
    outline: none;
  }

  .stack {
    display: flex;
    flex-direction: column-reverse;
    gap: 1px;
    width: 100%;
    max-width: 28px;
    min-height: 2px;
    margin: 0 auto;
  }

  /* Bars side by side in their column, each its own height. */
  .group {
    display: flex;
    align-items: flex-end;
    gap: 1px;
    width: 100%;
    max-width: 28px;
    height: 100%;
    margin: 0 auto;
  }

  .side {
    flex: 1;
    min-width: 1px;
  }

  /* A value alone between breaks, which no line reaches: 8px, ringed in the surface. */
  .dot {
    position: absolute;
    left: 50%;
    width: 8px;
    height: 8px;
    margin: 0 0 -4px -4px;
    box-shadow: 0 0 0 2px var(--surface-1);
    pointer-events: none;
  }

  .part {
    flex-basis: 0;
    min-height: 1px;
  }

  .column.marked {
    background: var(--selected-bg);
  }

  /* A band sweeping across the plot. It waits a moment, so a quick read doesn't flash. */
  .reading {
    position: absolute;
    inset: 0;
    display: grid;
    place-items: center;
    overflow: hidden;
    color: var(--text-1);
    font-size: var(--font-sm);
    pointer-events: none;
    animation: reading-in var(--duration-fast) var(--ease-out) var(--duration-fast) backwards;
  }

  .reading::before {
    content: "";
    position: absolute;
    inset: 0;
    background: linear-gradient(90deg, transparent, var(--selected-bg), transparent);
    animation: reading-sweep var(--duration-shimmer) var(--ease-in-out) infinite;
  }

  .reading span {
    position: relative;
    padding: var(--gap-2xs) var(--gap-sm);
    background: var(--surface-1);
  }

  @keyframes reading-in {
    from {
      opacity: 0;
    }
  }

  @keyframes reading-sweep {
    from {
      transform: translateX(-100%);
    }
    to {
      transform: translateX(100%);
    }
  }

  @media (prefers-reduced-motion: reduce) {
    .reading,
    .reading::before {
      animation: none;
    }
  }

  .axis {
    grid-column: 2;
    display: grid;
    grid-template-columns: repeat(var(--columns), minmax(0, 1fr));
    gap: 2px;
    padding-top: var(--gap-xs);
    color: var(--text-4);
    font-size: var(--font-2xs);
  }

  /* A label centred on its column, free to run over its neighbours, which have none. */
  .axis-label {
    display: flex;
    justify-content: center;
    white-space: nowrap;
    overflow: visible;
  }
</style>
