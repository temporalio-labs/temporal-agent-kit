<script lang="ts">
  import type { BoardTaskState } from "$lib/state/boardFold";
  import StateGlyph from "$lib/components/primitives/StateGlyph.svelte";
  import { TASK_LOOKS } from "$lib/state/boardView";

  /** A task's state as the console's own state glyph, in the state's colour. */
  let { state, size = 13 }: { state: BoardTaskState; size?: number } = $props();

  const look = $derived(TASK_LOOKS[state]);
</script>

<!-- Blocked is a sign, not work under way, which is what a running glyph would draw it as. -->
<span class="task-glyph" style:--status-color={`var(${look.color})`}><StateGlyph kind={look.glyph} running={state !== "blocked"} {size} /></span>

<style>
  .task-glyph {
    display: inline-flex;
    flex: none;
  }
</style>
