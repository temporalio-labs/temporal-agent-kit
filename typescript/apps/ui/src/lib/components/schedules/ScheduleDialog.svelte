<script lang="ts">
  /* Write a schedule: the agent, what each run is sent, when it runs and until when, and what
     happens to a run that stays open. The init data and message fields come from the schemas the
     agent registered. Editing changes only the runs after it. */
  import type { AgentDescriptor, ScheduleDetail, ScheduleOverlap, SchedulePreview, SchedulePreviewRequest } from "$lib/api/types";
  import SchemaForm from "$lib/components/chat/SchemaForm.svelte";
  import { markdownToText } from "$lib/components/chat/MarkdownMessage.svelte";
  import { focusFirstProblem } from "$lib/components/chat/schemaForm";
  import Chip from "$lib/components/primitives/Chip.svelte";
  import Select from "$lib/components/primitives/Select.svelte";
  import { initFields } from "$lib/state/experimentForm";
  import { createRequest, draftOf, editRequest, messageFields, newDraft, previewRequest, schedulable, UNITS, withAgent, withHandler, type ScheduleDraft, type TimingKind } from "$lib/state/scheduleForm";
  import { schedules } from "$lib/state/schedules.svelte";
  import { cadence, day, DAY_NAMES, durationWords, localZone, OVERLAPS, rate, stamp, WEEK, zoneName } from "$lib/state/scheduleView";
  import { X } from "@lucide/svelte";
  import { untrack } from "svelte";

  interface Props {
    agents: AgentDescriptor[];
    /** The schedule to change, or null for a new one. */
    editing: ScheduleDetail | null;
    /** When the draft would run. */
    preview: (request: SchedulePreviewRequest) => Promise<SchedulePreview>;
    onClose: () => void;
  }

  let { agents, editing, preview, onClose }: Props = $props();

  const uid = $props.id();
  const now = Date.now() / 1000;
  const here = localZone();
  let dialogElement = $state<HTMLDialogElement | null>(null);
  let formElement = $state<HTMLFormElement | null>(null);
  let busy = $state(false);
  let failure = $state<string | null>(null);
  /* Problems show once a save has been tried, and then keep up with the form. */
  let tried = $state(false);

  /* A retired agent's own schedule can still be changed. */
  const offered = $derived(agents.filter((a) => schedulable([a]).length > 0 || (a.key === editing?.agent && a.handlers?.length)));
  const was = untrack(() => (editing ? draftOf(editing, agents.find((a) => a.key === editing.agent), here, now) : null));
  let draft = $state<ScheduleDraft>(untrack(() => structuredClone(was) ?? newDraft(offered[0], here, now)));
  const agent = $derived(offered.find((a) => a.key === draft.agent));
  const checked = $derived(was ? editRequest(draft, was, agent) : createRequest(draft, agent));
  const problems = $derived("problems" in checked ? checked.problems : null);

  const TIMINGS: { id: TimingKind; label: string }[] = [
    { id: "interval", label: "Interval" },
    { id: "days", label: "Days and time" },
    { id: "cron", label: "Cron" }
  ];
  const timings = $derived(was?.timing === "kept" ? [...TIMINGS, { id: "kept" as const, label: "Keep as it is" }] : TIMINGS);
  const units = $derived(was?.unit === "1" ? [{ value: "1", label: "seconds" }, ...UNITS] : UNITS);
  const zones = $derived([...new Set([here, draft.zone, "UTC", ...Intl.supportedValuesOf("timeZone")])].map((zone) => ({ value: zone, label: zone.replaceAll("_", " ") })));
  /* The two rarer settings show only on a schedule that has one. */
  const overlaps = $derived(OVERLAPS.filter(({ id }, i) => i < 4 || id === was?.overlap));
  const IDLES = ["300", "600", "3600"];
  const idles = $derived([
    { value: "default", label: "Agent’s default" },
    ...[...new Set([...IDLES, ...(was && !["default", "0"].includes(was.idle) ? [was.idle] : [])])].map((seconds) => ({ value: seconds, label: durationWords(Number(seconds)) })),
    { value: "0", label: "Never" }
  ]);
  const handlers = $derived([
    ...(was && !was.handler ? [{ value: "", label: "No message" }] : []),
    ...(agent?.handlers ?? []).map(({ name }) => name)
  ]);
  const handlerNote = $derived(markdownToText(agent?.handlers?.find(({ name }) => name === draft.handler)?.description.trim().split("\n\n")[0] ?? ""));

  /* The next runs come from the server, which works them out as the list's are. */
  let next = $state.raw<{ preview: SchedulePreview } | { error: string } | null>(null);
  const asked = $derived(JSON.stringify(previewRequest(draft)));
  $effect(() => {
    const request = JSON.parse(asked) as SchedulePreviewRequest | null;
    if (!request) {
      next = null;
      return;
    }
    let stale = false;
    const wait = setTimeout(async () => {
      try {
        const answer = await preview(request);
        if (!stale) next = { preview: answer };
      } catch (error) {
        if (!stale) next = { error: error instanceof Error ? error.message : String(error) };
      }
    }, 150);
    return () => {
      stale = true;
      clearTimeout(wait);
    };
  });
  const runs = $derived(next && "preview" in next ? next.preview : null);
  const summary = $derived.by(() => {
    const request = previewRequest(draft);
    if (draft.timing === "kept") return editing ? cadence(editing.timing, editing.time_zone) : "";
    if (!request) return "Set when it runs";
    const until = request.ends.kind === "date" ? `, until ${day(Date.parse(`${request.ends.last_day}T12:00:00Z`) / 1000, now, "UTC")}` : request.ends.kind === "runs" ? `, ${request.ends.runs.toLocaleString()} ${editing ? "left" : "in total"}` : "";
    return `${cadence(request.timing, request.time_zone)}${runs ? ` · ${rate(runs.runs_a_week)}` : ""}${until}`;
  });
  /* A new schedule that would never run can't be meant. */
  const pointless = $derived(!editing && runs !== null && runs.next_runs.length === 0);

  $effect(() => {
    dialogElement?.showModal();
  });

  function toggleDay(d: number): void {
    draft.days = draft.days.includes(d) ? draft.days.filter((other) => other !== d) : [...draft.days, d];
  }

  async function save(): Promise<void> {
    tried = true;
    if (busy || pointless) return;
    if (!("request" in checked)) return void focusFirstProblem(formElement);
    busy = true;
    failure = null;
    try {
      const { request } = checked;
      if ("schedule_id" in request) await schedules.create(request);
      else await schedules.edit(editing!.schedule_id, request);
      dialogElement?.close();
    } catch (error) {
      failure = error instanceof Error ? error.message : "Could not save the schedule.";
    } finally {
      busy = false;
    }
  }

  function close(): void {
    if (!busy) dialogElement?.close();
  }
</script>

<dialog
  bind:this={dialogElement}
  class="sheet"
  aria-labelledby={`${uid}-title`}
  aria-describedby={`${uid}-subtitle`}
  onkeydown={(event) => event.stopPropagation()}
  onclose={onClose}
  oncancel={(event) => { if (busy) event.preventDefault(); }}
>
  <form bind:this={formElement} novalidate onsubmit={(event) => { event.preventDefault(); void save(); }}>
    <header class="surface-head">
      <div class="head-name">
        <h2 class="head-title" id={`${uid}-title`}>{editing ? "Edit schedule" : "New schedule"}</h2>
        <p class="head-subtitle" id={`${uid}-subtitle`}>{editing ? "Changes apply from the next run. An open run keeps its old settings." : "Start an agent with the same first message each time."}</p>
      </div>
      <button type="button" class="head-button" aria-label="Close" data-tip="Close" data-tip-below data-tip-align="end" disabled={busy} onclick={close}>
        <X size={14} aria-hidden="true" />
      </button>
    </header>

    <div class="body">
      {#if !offered.length}
        <p class="quiet">No registered agent declares its handlers: register one with its schema document to schedule it.</p>
      {/if}
      <section class="part" aria-labelledby={`${uid}-what`}>
        <h3 class="kicker" id={`${uid}-what`}>What to start</h3>
        <div class="row">
          <label class="labelled">
            <span class="kicker">Agent</span>
            <Select value={draft.agent} options={offered.map((a) => ({ value: a.key, label: a.label || a.key }))} placeholder="Pick an agent" disabled={busy} onchange={(key) => (draft = withAgent(draft, offered.find((a) => a.key === key)))} />
          </label>
          <label class="labelled">
            <span class="kicker">Schedule ID</span>
            <input class="form-control mono" bind:value={draft.id} disabled={busy || editing !== null} aria-invalid={tried && !draft.id.trim() ? "true" : undefined} maxlength="200" placeholder="stuck-tasks" autocomplete="off" spellcheck="false" />
          </label>
        </div>
      </section>

      {#if agent?.init_data}
        <section class="part" aria-labelledby={`${uid}-init`}>
          <h3 class="kicker" id={`${uid}-init`}>Init data</h3>
          {#if !agent.init_data.required}
            <label class="check"><input type="checkbox" bind:checked={draft.sendInit} disabled={busy} /><span>Start each run with init data</span></label>
          {/if}
          {#if draft.sendInit}
            <div class="fields"><SchemaForm fields={initFields(agent)} bind:values={draft.init} disabled={busy} idPrefix={`${uid}-init`} errors={tried ? (problems?.init ?? {}) : {}} /></div>
          {/if}
        </section>
      {/if}

      <section class="part" aria-labelledby={`${uid}-message`}>
        <h3 class="kicker" id={`${uid}-message`}>First message</h3>
        <div class="row">
          <label class="labelled handler">
            <span class="kicker">Handler</span>
            <Select value={draft.handler} options={handlers} disabled={busy} onchange={(name) => (draft = withHandler(draft, agent, name))} />
          </label>
          <p class="quiet note">{handlerNote}</p>
        </div>
        {#if draft.handler}
          <div class="fields"><SchemaForm fields={messageFields(agent, draft.handler)} bind:values={draft.message} disabled={busy} idPrefix={`${uid}-message`} errors={tried ? (problems?.message ?? {}) : {}} /></div>
        {/if}
      </section>

      <section class="part" aria-labelledby={`${uid}-when`}>
        <h3 class="kicker" id={`${uid}-when`}>When</h3>
        <div class="when">
          <div class="set">
            <div class="chips" role="group" aria-label="How it repeats">
              {#each timings as { id, label } (id)}
                <Chip fill="quiet" size="xs" active={draft.timing === id} aria-pressed={draft.timing === id} disabled={busy} onclick={() => (draft.timing = id)}>{label}</Chip>
              {/each}
            </div>
            {#if draft.timing === "interval"}
              <div class="row">
                <label class="labelled short"><span class="kicker">Every</span><input class="form-control" type="number" min="1" step="1" value={draft.every} oninput={(event) => (draft.every = event.currentTarget.value)} disabled={busy} /></label>
                <label class="labelled medium"><span class="kicker">Unit</span><Select bind:value={draft.unit} options={units} disabled={busy} /></label>
              </div>
            {:else if draft.timing === "days"}
              <div class="chips" role="group" aria-label="Days">
                {#each WEEK as d (d)}
                  <Chip class="day" fill="quiet" active={draft.days.includes(d)} aria-pressed={draft.days.includes(d)} aria-label={DAY_NAMES[d]} disabled={busy} onclick={() => toggleDay(d)}>{DAY_NAMES[d][0]}</Chip>
                {/each}
              </div>
              <div class="row">
                <label class="labelled medium"><span class="kicker">Time</span><input class="form-control" type="time" bind:value={draft.time} disabled={busy} /></label>
                {@render zoneField()}
              </div>
            {:else if draft.timing === "cron"}
              <div class="row">
                <label class="labelled"><span class="kicker">Cron expression</span><input class="form-control mono" bind:value={draft.cron} disabled={busy} autocomplete="off" spellcheck="false" /></label>
                {@render zoneField()}
              </div>
              <p class="quiet">Minute, hour, day of month, month, day of week. A day has to match both of its fields.</p>
            {:else}
              <p class="quiet">This timing was set elsewhere and can’t be shown in the form. Pick another to replace it.</p>
            {/if}
            <div class="row">
              <label class="labelled ends">
                <span class="kicker">Ends</span>
                <Select value={draft.ends} options={[{ value: "never", label: "Never" }, { value: "date", label: "On a date" }, { value: "runs", label: "After a number of runs" }]} disabled={busy} onchange={(ends) => (draft.ends = ends as ScheduleDraft["ends"])} />
              </label>
              {#if draft.ends === "date"}
                <label class="labelled medium"><span class="kicker">Last day</span><input class="form-control" type="date" bind:value={draft.lastDay} disabled={busy} /></label>
              {:else if draft.ends === "runs"}
                <label class="labelled short"><span class="kicker">{editing ? "Runs left" : "Runs"}</span><input class="form-control" type="number" min="1" step="1" value={draft.runs} oninput={(event) => (draft.runs = event.currentTarget.value)} disabled={busy} /></label>
              {/if}
            </div>
            {#if draft.ends !== "never"}
              <p class="quiet">{draft.ends === "runs" ? "Skipped runs don’t count. " : ""}Temporal removes a schedule about a week after it ends.</p>
            {/if}
          </div>
          <div class="next" aria-live="polite">
            <span class="kicker">Next runs{draft.zone === here || draft.timing === "interval" ? "" : `, ${zoneName(here)} time`}</span>
            {#if draft.timing === "kept" && editing}
              <ol class="mono">{#each editing.next_runs.slice(0, 5) as t (t)}<li>{stamp(t, now)}</li>{/each}</ol>
            {:else if next && "error" in next}
              <p class="wrong">{next.error}</p>
            {:else if runs}
              <ol class="mono">
                {#each runs.next_runs as t (t)}<li>{stamp(t, now)}</li>{/each}
                {#if !runs.next_runs.length}<li>{draft.ends === "never" ? "None in the next year" : "None before it ends"}</li>
                {:else if runs.complete}<li>Then it ends</li>{/if}
              </ol>
            {/if}
          </div>
        </div>
      </section>

      <section class="part" aria-labelledby={`${uid}-open`}>
        <h3 class="kicker" id={`${uid}-open`}>If the last run is still open</h3>
        <div class="choices" role="radiogroup" aria-labelledby={`${uid}-open`}>
          {#each overlaps as { id, name, note } (id)}
            <label class="choice"><input type="radio" name={`${uid}-overlap`} value={id} checked={draft.overlap === id} disabled={busy} onchange={() => (draft.overlap = id as ScheduleOverlap)} /><span>{name}<small>{note}</small></span></label>
          {/each}
        </div>
        <label class="labelled idle"><span class="kicker">Close when idle for</span><Select bind:value={draft.idle} options={idles} disabled={busy} /></label>
        {#if draft.idle === "0" && draft.overlap === "skip"}
          <p class="callout-warning">The first run would stay open until someone closes it, and every run after it would be skipped.</p>
        {:else if draft.idle === "default"}
          <p class="quiet">If the agent’s code sets no default, each run stays open until someone closes it.</p>
        {/if}
      </section>
    </div>

    <footer class="foot">
      {#if tried && problems}
        <ul class="wrong" role="alert">{#each problems.messages as message (message)}<li>{message}</li>{/each}</ul>
      {/if}
      {#if failure}<p class="wrong" role="alert">{failure}</p>{/if}
      <div class="actions">
        <p class="summary" aria-live="polite">{summary}</p>
        <Chip fill="quiet" disabled={busy} onclick={close}>Cancel</Chip>
        <Chip type="submit" fill="solid" tone="accent" disabled={busy || !offered.length || pointless}>{busy ? "Saving…" : editing ? "Save changes" : "Create schedule"}</Chip>
      </div>
    </footer>
  </form>
</dialog>

{#snippet zoneField()}
  <label class="labelled"><span class="kicker">Time zone</span><Select bind:value={draft.zone} options={zones} disabled={busy} /></label>
{/snippet}

<style>
  .sheet {
    width: min(720px, calc(100% - var(--gutter) * 2));
    max-height: min(92dvh, 860px);
    padding: 0;
    border: 1px solid var(--border-strong);
    border-radius: 0;
    background: var(--surface-1);
    color: var(--text-1);
    box-shadow: var(--shadow-modal);
    overflow: hidden;
  }

  .sheet[open] {
    display: flex;
    flex-direction: column;
  }

  .sheet::backdrop {
    background: var(--overlay-scrim);
  }

  form {
    display: flex;
    flex: 0 1 auto;
    flex-direction: column;
    min-width: 0;
    min-height: 0;
  }

  h2,
  h3,
  p,
  ul,
  ol {
    margin: 0;
  }

  .body {
    display: grid;
    flex: 0 1 auto;
    grid-template-columns: minmax(0, 1fr);
    align-content: start;
    gap: 22px;
    min-height: 0;
    overflow: auto;
    padding: var(--gutter);
  }

  .part,
  .set {
    display: grid;
    grid-template-columns: minmax(0, 1fr);
    align-content: start;
    gap: var(--gap-md);
  }

  .row,
  .chips {
    display: flex;
    flex-wrap: wrap;
    gap: var(--gap-md);
    align-items: flex-end;
  }

  .chips {
    gap: var(--gap-2xs);
  }

  .chips > :global(.day) {
    justify-content: center;
    width: var(--control-height);
    padding: 0;
    letter-spacing: normal;
  }

  .labelled {
    display: grid;
    flex: 1 1 150px;
    grid-template-columns: minmax(0, 1fr);
    gap: var(--gap-xs);
    min-width: 0;
  }

  .labelled.short {
    flex: 0 1 100px;
  }

  .labelled.medium {
    flex: 0 1 140px;
  }

  .labelled.ends {
    flex: 0 1 200px;
  }

  .labelled.handler {
    flex: 0 1 226px;
  }

  .labelled.idle {
    width: 200px;
  }

  .note {
    flex: 1 1 260px;
    align-self: center;
    padding-top: 15px;
    overflow-wrap: anywhere;
  }

  .fields > :global(.schema-field:last-child) {
    margin-bottom: 0;
  }

  .check {
    display: flex;
    gap: var(--gap-sm);
    align-items: center;
    color: var(--text-2);
    font-size: var(--font-md);
    cursor: pointer;
  }

  .mono {
    font-family: var(--font-mono);
    font-size: var(--font-sm);
  }

  .quiet {
    color: var(--text-3);
    font-size: var(--font-sm);
    line-height: 1.6;
  }

  .when {
    display: grid;
    grid-template-columns: minmax(0, 1fr) 208px;
    gap: var(--gap-md) 20px;
  }

  .next {
    display: grid;
    align-content: start;
    gap: var(--gap-sm);
    padding: var(--gap-md) 10px;
    background: var(--surface-0);
  }

  .next ol {
    display: grid;
    gap: 3px;
    padding: 0;
    color: var(--text-2);
    list-style: none;
  }

  .choices {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: var(--gap-2xs);
  }

  .choice {
    display: flex;
    gap: var(--gap-md);
    align-items: flex-start;
    padding: var(--gap-sm) var(--gap-md);
    border: 1px solid transparent;
    font-size: var(--font-md);
    cursor: pointer;
  }

  .choice:has(:checked) {
    border-color: color-mix(in srgb, var(--accent) 45%, var(--border));
    background: var(--selected-bg);
  }

  .choice:has(:focus-visible) {
    outline: 2px solid var(--focus-ring);
    outline-offset: -2px;
  }

  .choice input:focus-visible {
    outline: none;
  }

  .choice input,
  .check input {
    flex: none;
    margin: 1px 0 0;
    accent-color: var(--accent);
  }

  .choice small {
    display: block;
    color: var(--text-3);
    font-size: var(--font-sm);
    line-height: 1.45;
  }

  .foot {
    display: grid;
    flex: none;
    gap: var(--gap-sm);
    padding: var(--gutter-tight) var(--gutter);
    border-top: 1px solid var(--border);
    background: var(--surface-head);
  }

  .wrong {
    padding: 0;
    color: var(--error);
    font-size: var(--font-sm);
    line-height: 1.5;
    list-style: none;
    overflow-wrap: anywhere;
  }

  .actions {
    display: flex;
    flex-wrap: wrap;
    gap: var(--gap-sm);
    align-items: center;
  }

  .summary {
    flex: 1 1 240px;
    min-width: 0;
    font-size: var(--font-md);
    font-weight: 600;
    overflow-wrap: anywhere;
  }

  @media (max-width: 640px) {
    .when,
    .choices {
      grid-template-columns: minmax(0, 1fr);
    }
  }
</style>
