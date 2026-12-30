<script lang="ts">
  /* Every schedule that starts a registered agent, the next to run first, each with its runs drawn
     either side of now. */
  import type { AgentDescriptor, ScheduleSummary } from "$lib/api/types";
  import Chip from "$lib/components/primitives/Chip.svelte";
  import EmptyState from "$lib/components/primitives/EmptyState.svelte";
  import WindowedRows from "$lib/components/primitives/WindowedRows.svelte";
  import { schedulable } from "$lib/state/scheduleForm";
  import { schedules } from "$lib/state/schedules.svelte";
  import { away, axis, cadence, FILTERS, stamp, STATUS_LOOKS, STRIP_WINDOWS } from "$lib/state/scheduleView";
  import { CalendarClock } from "@lucide/svelte";
  import ScheduleGlyph from "./ScheduleGlyph.svelte";
  import ScheduleStrip from "./ScheduleStrip.svelte";

  let { agents }: { agents: AgentDescriptor[] } = $props();

  const half = $derived(STRIP_WINDOWS.find(({ id }) => id === schedules.window)!.seconds);
  let scroller = $state<HTMLElement | null>(null);
  /* The timeline column's width, which every row's marks are placed across. */
  let stripWidth = $state(480);
  /* Narrower than this, only the ends and now are labelled. */
  const ROOMY = 340;
</script>

<div class="schedules">
  <div class="toolbar">
    <div class="group" role="group" aria-label="Show">
      {#each FILTERS as filter (filter.id)}
        <Chip fill="quiet" size="xs" active={schedules.filter === filter.id} aria-pressed={schedules.filter === filter.id} onclick={() => (schedules.filter = filter.id)}>
          {filter.label}
          <span class="count">{schedules.rows.filter(({ status }) => filter.keeps(status.kind)).length.toLocaleString()}</span>
        </Chip>
      {/each}
    </div>
    <div class="group windows" role="group" aria-label="Timeline">
      {#each STRIP_WINDOWS as window (window.id)}
        <Chip fill="quiet" size="xs" active={schedules.window === window.id} aria-pressed={schedules.window === window.id} onclick={() => (schedules.window = window.id)}>{window.label}</Chip>
      {/each}
    </div>
  </div>

  {#if schedules.listError}<p class="callout-warning notice" role="alert">{schedules.listError}</p>{/if}
  {#if schedules.list?.truncated}
    <p class="callout-warning notice">This namespace has more schedules than the console reads, so some may be missing here.</p>
  {/if}
  {#if schedules.list?.runs_since}
    <p class="callout-warning notice">There are too many runs to draw them all. The timelines go back to {stamp(schedules.list.runs_since, schedules.now)}.</p>
  {/if}

  {#if schedules.shown.length}
    <div class="scroll" bind:this={scroller}>
      <div class="table" role="table" aria-label="Schedules" aria-rowcount={schedules.shown.length + 1}>
        <div class="row head" role="row">
          <span class="kicker" role="columnheader">Schedule</span>
          <span class="kicker" role="columnheader">Runs</span>
          <span class="axis" role="columnheader" aria-label="Timeline" bind:clientWidth={stripWidth}>
            {#each axis(schedules.now, half).filter(({ left }) => stripWidth >= ROOMY || left % 50 === 0) as mark (mark.left)}
              <span class={["tick mono", mark.left === 50 && "now", mark.left === 0 && "first", mark.left === 100 && "last"]} style:left={`${mark.left}%`} aria-hidden="true">{mark.text}</span>
            {/each}
          </span>
          <span class="kicker end" role="columnheader">Next</span>
          <span class="kicker" role="columnheader">Status</span>
        </div>
        <WindowedRows items={schedules.shown} getKey={(schedule) => schedule.schedule_id} {scroller} start={0} estimateSize={43}>
          {#snippet children(schedule, index)}{@render row(schedule, index)}{/snippet}
        </WindowedRows>
      </div>
    </div>
  {:else if schedules.rows.length}
    <EmptyState title="No schedules match" icon={CalendarClock} />
  {:else if schedules.list}
    <EmptyState title="No schedules yet" icon={CalendarClock}>
      <p>A schedule starts an agent with the same first message each time.</p>
      {#if schedulable(agents).length}<Chip fill="quiet" onclick={() => (schedules.form = { editing: null })}>New schedule</Chip>{/if}
    </EmptyState>
  {:else if !schedules.listError}
    <EmptyState title="Loading schedules…" icon={CalendarClock} />
  {/if}
</div>

{#snippet row(schedule: ScheduleSummary, index: number)}
  {@const look = STATUS_LOOKS[schedule.status.kind]}
  {@const still = schedule.status.kind === "paused" || schedule.status.kind === "ended"}
  <div class={["row", schedules.selected === schedule.schedule_id && "selected", still && "still"]} role="row" aria-rowindex={index + 2}>
    <span role="rowheader" class="cell">
      <button type="button" class="open" aria-current={schedules.selected === schedule.schedule_id ? "true" : undefined} onclick={() => schedules.open(schedule.schedule_id)}>
        <span class="name fade-end" title={schedule.schedule_id}>{schedule.schedule_id}</span>
        <span class="agent fade-end">{schedule.agent_label}</span>
      </button>
    </span>
    <span role="cell" class="cell cadence fade-end">{cadence(schedule.timing, schedule.time_zone)}</span>
    <span role="cell" class="cell" aria-label={`${schedule.past.runs.length} runs in the last week`}>
      <ScheduleStrip {schedule} now={schedules.now} {half} width={stripWidth} />
    </span>
    <span role="cell" class="cell mono end next">{schedule.next_run_at === null ? "–" : away(schedule.next_run_at, schedules.now)}</span>
    <span role="cell" class="cell status" style:color={`var(${look.color})`}><ScheduleGlyph kind={schedule.status.kind} color={look.color} /><span class="fade-end">{look.word}</span></span>
  </div>
{/snippet}

<style>
  .schedules {
    display: flex;
    flex-direction: column;
    height: 100%;
    min-height: 0;
  }

  .toolbar {
    flex: none;
    display: flex;
    flex-wrap: wrap;
    gap: var(--gap-xs) var(--gap-lg);
    padding: var(--gap-sm) var(--gutter);
    border-bottom: 1px solid var(--border);
  }

  .group {
    display: flex;
    flex-wrap: wrap;
    gap: var(--gap-2xs);
  }

  .windows {
    margin-inline-start: auto;
  }

  .count {
    margin-inline-start: var(--gap-xs);
    letter-spacing: normal;
    font-variant-numeric: tabular-nums;
  }

  .notice {
    flex: none;
    margin: var(--gap-md) var(--gutter) 0;
    overflow-wrap: anywhere;
  }

  .scroll {
    position: relative;
    flex: 1;
    min-height: 0;
    overflow: auto;
  }

  .table {
    min-width: 700px;
  }

  .row {
    position: relative;
    display: grid;
    grid-template-columns: minmax(0, 19fr) minmax(0, 18fr) minmax(0, 41fr) minmax(0, 9fr) minmax(0, 13fr);
    column-gap: var(--gap-lg);
    align-items: center;
    height: 43px;
    padding: 0 var(--gutter);
    border-bottom: 1px solid var(--border);
    font-size: var(--font-md);
  }

  .row.head {
    position: sticky;
    z-index: 2;
    top: 0;
    height: 28px;
    background: var(--surface-1);
  }

  .row.selected {
    background: var(--selected-bg);
  }

  .cell {
    min-width: 0;
    color: var(--text-2);
  }

  /* The whole row opens its schedule: the button is its name, and covers the rest. */
  .open {
    display: grid;
    gap: 1px;
    width: 100%;
    padding: 0;
    border: 0;
    background: transparent;
    color: inherit;
    font: inherit;
    text-align: start;
    cursor: pointer;
  }

  .open::after {
    content: "";
    position: absolute;
    z-index: 1;
    inset: 0;
  }

  .open:focus-visible {
    outline: none;
  }

  .open:focus-visible::after {
    outline: 2px solid var(--focus-ring);
    outline-offset: -2px;
  }

  .name {
    color: var(--text-1);
    font-size: var(--font-lg);
  }

  .agent {
    color: var(--text-3);
    font-size: var(--font-sm);
  }

  .still .name,
  .still .cadence,
  .still .next {
    color: var(--text-3);
  }

  .end {
    text-align: end;
  }

  .mono {
    font-family: var(--font-mono);
    font-size: var(--font-sm);
    font-variant-numeric: tabular-nums;
  }

  .status {
    display: flex;
    align-items: center;
    gap: var(--gap-sm);
  }

  .axis {
    position: relative;
    height: 14px;
  }

  .tick {
    position: absolute;
    top: 0;
    color: var(--text-3);
    font-size: var(--font-xs);
    line-height: 14px;
    white-space: nowrap;
    transform: translateX(-50%);
  }

  .tick.first {
    transform: none;
  }

  .tick.last {
    transform: translateX(-100%);
  }

  .tick.now {
    color: var(--text-1);
  }

  @media (hover: hover) and (pointer: fine) {
    .row:not(.head, .selected):hover {
      background: var(--control-hover);
    }
  }
</style>
