<script lang="ts" module>
  import type { ScheduleStatus } from "$lib/api/types";
  import type { RunLook } from "$lib/state/scheduleView";

  export type ScheduleGlyphKind = ScheduleStatus["kind"] | RunLook;
</script>

<script lang="ts">
  import StateGlyph from "$lib/components/primitives/StateGlyph.svelte";
  import type { StatusKind } from "$lib/components/primitives/StatusChip.svelte";
  import { CirclePause, Clock } from "@lucide/svelte";

  /** A schedule's status, or one run's, in `color`. Only something running moves. */
  let { kind, color, size = 13 }: { kind: ScheduleGlyphKind; color: string; size?: number } = $props();

  const RINGS: Partial<Record<ScheduleGlyphKind, StatusKind>> = {
    running: "thinking",
    skipping: "stuck",
    stuck: "stuck",
    failed: "error",
    finished: "complete",
    stopped: "rejected",
    ended: "expired"
  };
  const ring = $derived(RINGS[kind]);
</script>

<span class="schedule-glyph" style:--status-color={`var(${color})`} style:color={`var(${color})`}>
  {#if ring}<StateGlyph kind={ring} running={kind === "running"} {size} />
  {:else if kind === "paused"}<CirclePause {size} aria-hidden="true" />
  {:else}<Clock {size} aria-hidden="true" />{/if}
</span>

<style>
  .schedule-glyph {
    display: inline-flex;
    flex: none;
  }
</style>
