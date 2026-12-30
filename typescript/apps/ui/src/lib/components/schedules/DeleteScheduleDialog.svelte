<script lang="ts">
  import type { ScheduleDetail } from "$lib/api/types";
  import Chip from "$lib/components/primitives/Chip.svelte";
  import { schedules } from "$lib/state/schedules.svelte";

  /** Asks before deleting the open schedule, and offers to pause it instead. */
  let { schedule }: { schedule: ScheduleDetail } = $props();

  const id = $props.id();
  let dialogElement = $state<HTMLDialogElement | null>(null);
  const deleting = $derived(schedules.acting === "delete");
  const open = $derived(schedule.recent_runs.some((run) => run.closed_at === null));
  const pausable = $derived(schedule.status.kind !== "paused" && schedule.status.kind !== "ended");

  /* Cancel takes focus first: the safe answer is the one Enter gives. */
  $effect(() => {
    dialogElement?.showModal();
    dialogElement?.querySelector<HTMLElement>(".keep")?.focus();
  });
</script>

<dialog
  bind:this={dialogElement}
  class="delete-dialog"
  aria-labelledby={`${id}-title`}
  aria-describedby={`${id}-body`}
  onkeydown={(event) => event.stopPropagation()}
  onclose={() => (schedules.confirmingDelete = false)}
  oncancel={(event) => { if (deleting) event.preventDefault(); }}
>
  <h2 id={`${id}-title`}>Delete this schedule?</h2>
  <p class="name">{schedule.schedule_id}</p>
  <p id={`${id}-body`}>It stops starting runs, leaves this list and can’t be restored. Its past sessions stay in the sessions list.</p>
  {#if open}<p class="callout-warning">A run is still open. Deleting the schedule won’t stop it, so close its session if you want it to end.</p>{/if}
  {#if schedules.actionError}<p class="failure" role="alert">{schedules.actionError}</p>{/if}
  <div class="actions">
    {#if pausable}
      <Chip fill="quiet" class="instead" disabled={deleting} onclick={() => { dialogElement?.close(); schedules.pauseNote = ""; }}>Pause instead</Chip>
    {/if}
    <Chip fill="quiet" class="keep" disabled={deleting} onclick={() => dialogElement?.close()}>Cancel</Chip>
    <Chip fill="solid" tone="error" disabled={deleting} onclick={() => void schedules.remove()}>{deleting ? "Deleting…" : "Delete schedule"}</Chip>
  </div>
</dialog>

<style>
  .delete-dialog {
    width: min(440px, calc(100% - var(--gutter) * 4));
    padding: var(--gutter);
    border: 1px solid color-mix(in srgb, var(--error) 45%, var(--border-strong));
    border-radius: 0;
    background: var(--surface-2);
    color: var(--text-1);
    box-shadow: var(--shadow-modal);
  }

  .delete-dialog[open] {
    display: grid;
    gap: var(--gap-md);
  }

  .delete-dialog::backdrop {
    background: var(--overlay-scrim);
  }

  h2,
  p {
    margin: 0;
  }

  h2 {
    font-size: var(--font-lg);
    font-weight: 650;
  }

  p {
    color: var(--text-2);
    font-size: var(--font-md);
    line-height: 1.5;
    overflow-wrap: anywhere;
  }

  .name {
    color: var(--text-1);
    font-weight: 600;
  }

  .failure {
    color: var(--error);
  }

  .actions {
    display: flex;
    flex-wrap: wrap;
    gap: var(--gap-sm);
    justify-content: flex-end;
    padding-top: var(--gap-xs);
  }

  .actions > :global(.instead) {
    margin-inline-end: auto;
  }
</style>
