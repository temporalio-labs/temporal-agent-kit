<script lang="ts">
  /* The open schedule: what it does next, what can be done to it, what each run is sent, its
     settings, and its latest runs. */
  import type { AgentDescriptor } from "$lib/api/types";
  import Chip from "$lib/components/primitives/Chip.svelte";
  import EmptyState from "$lib/components/primitives/EmptyState.svelte";
  import { initFields } from "$lib/state/experimentForm";
  import { messageFields } from "$lib/state/scheduleForm";
  import { schedules } from "$lib/state/schedules.svelte";
  import { cadence, day, endLine, idleWords, nextLine, overlapName, RUN_LOOKS, runLook, sentValues, stamp, STATUS_LOOKS, took, type SentValue } from "$lib/state/scheduleView";
  import { ArrowRight, CalendarClock } from "@lucide/svelte";
  import DeleteScheduleDialog from "./DeleteScheduleDialog.svelte";
  import ScheduleGlyph from "./ScheduleGlyph.svelte";

  let { agents, onOpenSession }: { agents: AgentDescriptor[]; onOpenSession: (sessionId: string) => void } = $props();

  const schedule = $derived(schedules.detail);
  const now = $derived(schedules.now);
  const agent = $derived(agents.find(({ key }) => key === schedule?.agent));
  /* The form is drawn from the agent's schema. */
  const editable = $derived(schedule?.start.kind === "readable" && (agent?.handlers?.length ?? 0) > 0);
  const busy = $derived(schedules.acting !== null);
  /* Unless runs may overlap, one started now would be skipped or queued, or end the open one. */
  const held = $derived((schedule?.status.kind === "running" || schedule?.status.kind === "skipping") && schedule.overlap !== "allow_all");
</script>

{#if schedule}
  {@const look = STATUS_LOOKS[schedule.status.kind]}
  {@const ending = endLine(schedule, now)}
  <div class="detail">
    <div class="part">
      <div class="acts">
        <p class="state kicker" style:color={`var(${look.color})`}><ScheduleGlyph kind={schedule.status.kind} color={look.color} />{look.word}</p>
        <Chip fill="quiet" size="xs" disabled={busy || held} data-tip={held ? "A run is open" : undefined} onclick={() => void schedules.runNow()}>{schedules.acting === "run" ? "Starting…" : "Run now"}</Chip>
        {#if schedule.status.kind === "paused"}
          <Chip fill="quiet" size="xs" disabled={busy} onclick={() => void schedules.resume()}>Resume</Chip>
        {:else}
          <Chip fill="quiet" size="xs" disabled={busy} aria-expanded={schedules.pauseNote !== null} onclick={() => (schedules.pauseNote ??= "")}>Pause</Chip>
        {/if}
        <Chip fill="quiet" size="xs" disabled={busy || !editable} data-tip={editable ? undefined : "The agent has no schema to draw the form from"} onclick={() => (schedules.form = { editing: schedule })}>Edit</Chip>
      </div>
      <div>
        <h3 class="cadence">{cadence(schedule.timing, schedule.time_zone)}</h3>
        <p class="line">{nextLine(schedule, now)}</p>
        {#if ending}<p class="line">{ending}</p>{/if}
      </div>
      {#if schedules.actionError}<p class="callout-warning" role="alert">{schedules.actionError}</p>{/if}
      {#if schedules.detailError}<p class="callout-warning" role="alert">{schedules.detailError}</p>{/if}
      {#if schedules.pauseNote !== null && schedule.status.kind !== "paused"}
        <form class="why" onsubmit={(event) => { event.preventDefault(); void schedules.pause(schedules.pauseNote ?? ""); }}>
          <!-- svelte-ignore a11y_autofocus -->
          <input class="form-control" aria-label="Why it is paused, optional" placeholder="Why? (optional)" bind:value={schedules.pauseNote} disabled={busy} autocomplete="off" autofocus onkeydown={(event) => { if (event.key === "Escape") { event.stopPropagation(); schedules.pauseNote = null; } }} />
          <Chip type="submit" fill="solid" tone="accent" disabled={busy}>Pause</Chip>
          <Chip fill="quiet" disabled={busy} onclick={() => (schedules.pauseNote = null)}>Cancel</Chip>
        </form>
      {/if}
      {#if schedule.status.kind === "paused" && schedule.status.note}
        <div class="sent">
          <h3 class="kicker">Note</h3>
          <p class="said">{schedule.status.note}</p>
        </div>
      {:else if schedule.status.kind === "ended" && schedule.removed_at !== null}
        <p class="said">Temporal will remove this schedule around {day(schedule.removed_at, now)}. To keep it, pause it or change when it ends.</p>
      {:else if schedule.status.kind === "skipping"}
        {@const { open_run: open, missed } = schedule.status}
        <div class="callout-warning stuck" role="status">
          <p>
            The {stamp(open.due_at, now)} run is still open, so {missed === 1 ? "the run" : `the ${missed.toLocaleString()} runs`} since {missed === 1 ? "was" : "were"} skipped.
            Close it and the schedule starts again{schedule.next_run_at === null ? "" : ` at ${stamp(schedule.next_run_at, now)}`}. An idle timeout would close later runs automatically, but not this one.
          </p>
          <div class="chips">
            <Chip fill="quiet" size="xs" onclick={() => onOpenSession(open.session_id)}>Open session</Chip>
            <Chip fill="quiet" size="xs" disabled={busy} onclick={() => void schedules.closeRun(open.session_id)}>{schedules.acting === "close" ? "Closing…" : "Close session"}</Chip>
            {#if editable}<Chip fill="quiet" size="xs" disabled={busy} onclick={() => (schedules.form = { editing: schedule })}>Set idle timeout</Chip>{/if}
          </div>
        </div>
      {/if}
    </div>

    <div class="part">
      {#if schedule.start.kind === "readable"}
        {@const { init_data: init, first_message: first } = schedule.start}
        {#if init}
          <div class="sent">
            <h3 class="kicker">Init data</h3>
            <dl>{@render values(sentValues(initFields(agent), init))}</dl>
          </div>
        {/if}
        <div class="sent">
          <h3 class="kicker">First message</h3>
          {#if first}
            <dl>
              <div class="wide"><dt class="kicker">Handler</dt><dd class="mono">{first.handler}</dd></div>
              {@render values(sentValues(messageFields(agent, first.handler), first.payload))}
            </dl>
          {:else}
            <p class="said">None, so each run waits for someone to write to it.</p>
          {/if}
        </div>
      {:else}
        <p class="said">This schedule was created elsewhere, and what it sends the agent can’t be shown.</p>
      {/if}
      <dl class="meta">
        <div><dt class="kicker">Agent</dt><dd>{schedule.agent_label}</dd></div>
        <div><dt class="kicker">Task queue</dt><dd class="mono">{schedule.task_queue}</dd></div>
        <div><dt class="kicker">If still running</dt><dd>{overlapName(schedule.overlap)}</dd></div>
        {#if schedule.start.kind === "readable"}<div><dt class="kicker">Closes when idle</dt><dd>{idleWords(schedule.start.close_after_idle_seconds)}</dd></div>{/if}
        <div><dt class="kicker">Created</dt><dd>{stamp(schedule.created_at, now)}</dd></div>
        <div><dt class="kicker">Last changed</dt><dd>{schedule.changed_at === null ? "Never" : stamp(schedule.changed_at, now)}</dd></div>
        <div><dt class="kicker">Time zone</dt><dd>{schedule.time_zone.replaceAll("_", " ")}</dd></div>
      </dl>
    </div>

    <div class="part">
      <h3 class="kicker">Recent runs</h3>
      {#if schedule.recent_runs.length}
        <ul class="runs">
          {#each schedule.recent_runs as run (run.session_id)}
            {@const kind = runLook(run, schedule.status)}
            <li>
              <button type="button" title={run.session_id} onclick={() => onOpenSession(run.session_id)}>
                <ScheduleGlyph {kind} color={RUN_LOOKS[kind].color} />
                <span class="mono when">{stamp(run.due_at, now)}</span>
                <span style:color={`var(${RUN_LOOKS[kind].color})`}>{RUN_LOOKS[kind].word}</span>
                <span class="mono">{took(run, now)}</span>
                <ArrowRight size={12} aria-hidden="true" />
              </button>
            </li>
          {/each}
        </ul>
      {:else}
        <p class="line quiet">None yet, or none that Temporal still keeps.</p>
      {/if}
    </div>
  </div>
  {#if schedules.confirmingDelete}<DeleteScheduleDialog {schedule} />{/if}
{:else if schedules.gone}
  <EmptyState title="This schedule is gone" icon={CalendarClock}>
    <p>It was deleted, or Temporal removed it after it ended.</p>
  </EmptyState>
{:else if schedules.detailError}
  <EmptyState title="This schedule could not be read" icon={CalendarClock}><p class="why-not">{schedules.detailError}</p></EmptyState>
{:else if schedules.selected}
  <EmptyState title="Loading the schedule…" icon={CalendarClock} />
{:else}
  <EmptyState title="No schedule open" icon={CalendarClock}>
    <p>Pick one to see what it sends its agent and how its runs went.</p>
  </EmptyState>
{/if}

{#snippet values(sent: SentValue[])}
  {#each sent as { label, value, wide } (label)}
    <div class={[wide && "wide"]}><dt class="kicker">{label}</dt><dd dir="auto">{value}</dd></div>
  {/each}
{/snippet}

<style>
  .detail {
    height: 100%;
    overflow-y: auto;
    scrollbar-gutter: stable;
  }

  .part {
    display: grid;
    grid-template-columns: minmax(0, 1fr);
    gap: 10px;
    padding: var(--gutter);
    border-bottom: 1px solid var(--border);
  }

  .part:last-child {
    border-bottom: 0;
  }

  h3,
  p,
  dl,
  dd,
  ul {
    margin: 0;
  }

  .acts {
    display: flex;
    flex-wrap: wrap;
    gap: var(--gap-xs);
    align-items: center;
  }

  .state {
    display: flex;
    flex: 1;
    gap: var(--gap-sm);
    align-items: center;
    white-space: nowrap;
  }

  .cadence {
    font-size: var(--font-2xl);
    font-weight: 600;
    line-height: 1.35;
    overflow-wrap: anywhere;
  }

  .line {
    margin-top: 3px;
    color: var(--text-2);
    font-size: var(--font-lg);
    line-height: 1.5;
  }

  .quiet {
    margin-top: 0;
    color: var(--text-3);
    font-size: var(--font-md);
  }

  .why {
    display: flex;
    gap: var(--gap-xs);
    align-items: center;
  }

  .stuck,
  .sent {
    display: grid;
    grid-template-columns: minmax(0, 1fr);
    gap: var(--gap-xs);
  }

  .stuck {
    gap: var(--gap-md);
    font-size: var(--font-md);
  }

  .chips {
    display: flex;
    flex-wrap: wrap;
    gap: var(--gap-xs);
  }

  .said {
    padding: var(--gap-md) 10px;
    background: var(--surface-0);
    color: var(--text-2);
    font-size: var(--font-lg);
    line-height: 1.5;
    overflow-wrap: anywhere;
    white-space: pre-wrap;
  }

  dl {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: var(--gap-md) var(--gap-lg);
  }

  .sent dl {
    padding: var(--gap-md) 10px 10px;
    background: var(--surface-0);
  }

  dl > div {
    display: grid;
    grid-template-columns: minmax(0, 1fr);
    gap: var(--gap-2xs);
    align-content: start;
  }

  dl > .wide {
    grid-column: 1 / -1;
  }

  dd {
    color: var(--text-2);
    font-size: var(--font-md);
    line-height: 1.5;
    overflow-wrap: anywhere;
    white-space: pre-wrap;
  }

  .sent dd {
    color: var(--text-1);
  }

  .mono {
    font-family: var(--font-mono);
    font-size: var(--font-sm);
    font-variant-numeric: tabular-nums;
  }

  .runs {
    display: grid;
    margin-inline: calc(-1 * var(--gap-xs));
    padding: 0;
    list-style: none;
  }

  .runs button {
    display: grid;
    grid-template-columns: 13px minmax(0, 150px) minmax(0, 1fr) auto 12px;
    gap: var(--gap-md);
    align-items: center;
    width: 100%;
    min-height: 26px;
    padding: 0 var(--gap-xs);
    border: 0;
    background: transparent;
    color: var(--text-3);
    font: inherit;
    font-size: var(--font-md);
    text-align: start;
    cursor: pointer;
  }

  .runs button:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: -2px;
  }

  .when {
    overflow: hidden;
    color: var(--text-2);
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .why-not {
    overflow-wrap: anywhere;
  }

  @media (hover: hover) and (pointer: fine) {
    .runs button:hover {
      background: var(--control-hover);
    }
  }
</style>
