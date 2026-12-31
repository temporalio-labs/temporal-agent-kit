<script lang="ts">
  import type { ScheduleSummary } from "$lib/api/types";
  import { strip, type MarkKind } from "$lib/state/scheduleView";

  /** One schedule's runs either side of now: what ran, as long as it took, and what is due. */
  let { schedule, now, half, width }: { schedule: ScheduleSummary; now: number; half: number; width: number } = $props();

  const HEIGHT = 42;
  /* Each kind's top and height. */
  const BOXES: Record<MarkKind, [number, number]> = {
    run: [14, 14],
    "run-band": [14, 14],
    failed: [14, 14],
    open: [14, 14],
    stuck: [14, 14],
    due: [18, 6],
    "due-wide": [17.5, 7],
    "due-band": [18, 6]
  };
  const uid = $props.id();
  const marks = $derived(strip(schedule, now, half, width));
  /* One path a kind, so a row of a hundred runs is a few elements. */
  const paths = $derived(
    (Object.keys(BOXES) as MarkKind[]).flatMap((kind) => {
      const [top, height] = BOXES[kind];
      const d = marks.filter((mark) => mark.kind === kind).map(({ x, width: w }) => `M${x.toFixed(1)} ${top}h${w.toFixed(1)}v${height}h${(-w).toFixed(1)}z`);
      return d.length ? [{ kind, d: d.join("") }] : [];
    })
  );
</script>

<svg class="strip" {width} height={HEIGHT} aria-hidden="true">
  <defs>
    <pattern id={`${uid}-run`} width="4" height="4" patternUnits="userSpaceOnUse"><rect width="2" height="4" fill="var(--text-3)" /></pattern>
    <pattern id={`${uid}-due`} width="4" height="4" patternUnits="userSpaceOnUse"><rect width="1" height="4" fill="var(--text-4)" /></pattern>
    <pattern id={`${uid}-stuck`} width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)"><rect width="2" height="6" fill="var(--live)" opacity="0.62" /></pattern>
  </defs>
  {#each paths as { kind, d } (kind)}
    <path class={kind} {d} fill={kind === "run-band" ? `url(#${uid}-run)` : kind === "due-band" ? `url(#${uid}-due)` : kind === "stuck" ? `url(#${uid}-stuck)` : undefined} />
  {/each}
  <path class="now" d={`M${(width / 2).toFixed(1)} 0v${HEIGHT}`} />
</svg>

<style>
  .strip {
    display: block;
    overflow: hidden;
  }

  .run,
  .due {
    fill: var(--text-3);
  }

  .failed {
    fill: var(--error);
  }

  .open {
    fill: var(--accent);
  }

  .stuck {
    stroke: var(--live);
    stroke-width: 1;
  }

  .due-wide {
    fill: none;
    stroke: var(--text-3);
    stroke-width: 1;
  }

  .now {
    stroke: color-mix(in srgb, var(--text-1) 55%, transparent);
  }
</style>
