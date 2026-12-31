<script lang="ts">
  import { markdownToText } from "$lib/components/chat/MarkdownMessage.svelte";
  import Chip from "$lib/components/primitives/Chip.svelte";
  import EmptyState from "$lib/components/primitives/EmptyState.svelte";
  import IconButton from "$lib/components/primitives/IconButton.svelte";
  import Select from "$lib/components/primitives/Select.svelte";
  import type { BoardTask } from "$lib/state/boardFold";
  import { boards, REFRESH_CHOICES } from "$lib/state/boards.svelte";
  import { boardLabels, cardNote, lanesOf, TASK_LOOKS } from "$lib/state/boardView";
  import { formatTimestamp } from "$lib/state/replayLog";
  import { MessageSquare, RefreshCw, SquareKanban } from "@lucide/svelte";
  import TaskGlyph from "./TaskGlyph.svelte";

  /**
   * The open board: its tasks as cards, in a lane for each stage from waiting to finished. A card
   * says what its task waits for, how long it has been up for grabs, who has it and for how long, or
   * who finished it, and how many comments it has. Picking one opens it in the Task pane.
   */
  const CONFIG = '[boards]\ntask_queue = "my-agent"';
  const STORE = "AgentKitPlugin(boards=SqliteBoardStore.local())";
  /* A lane draws this many cards until asked for the rest. */
  const LANE_CARDS = 50;

  const board = $derived(boards.board);
  const labels = $derived(board ? boardLabels(board.tasks) : []);
  /* A label no task has any more narrows nothing. */
  const label = $derived(boards.label !== null && labels.includes(boards.label) ? boards.label : null);
  const lanes = $derived(board ? lanesOf(board.tasks, label) : []);
  const byId = $derived(new Map(board?.tasks.map((task) => [task.task_id, task])));
  /* Why there is no board to draw: the open one's answer, or with none open the list's. */
  const missing = $derived(boards.unavailable ?? boards.list);
  const error = $derived(boards.boardError ?? boards.listError);

  const clock = (ts: string) => formatTimestamp(Date.parse(ts) / 1000);
  /* When the board on screen was read, or the point of its history it is at. */
  const status = $derived.by(() => {
    if (!board) return "";
    if (!boards.following) return `At ${clock(board.as_of)}`;
    if (boards.boardError) return "Not updating";
    return `${board.open ? "Read" : "Closed, read"} at ${clock(board.as_of)}`;
  });

  let expanded = $state<Record<string, boolean>>({});
  const laneKey = (lane: string) => `${boards.selected} ${lane}`;
</script>

<div class="pane">
  <div class="toolbar">
    {#if labels.length > 0}
      <Select
        class="label-filter"
        aria-label="Label"
        options={[{ value: "", label: "All labels" }, ...labels]}
        value={label ?? ""}
        onchange={(value) => (boards.label = value || null)}
      />
    {/if}
    <span class="status mono" role="status" aria-live={boards.following ? undefined : "off"}>{status}</span>
    <Select
      class="refresh-every"
      aria-label="Refresh"
      title="How often to read the board. Each read runs an Activity on your workers."
      options={REFRESH_CHOICES.map(({ seconds, label }) => ({ value: String(seconds), label }))}
      value={String(boards.refreshEvery)}
      onchange={(value) => boards.setRefreshEvery(Number(value))}
    />
    <IconButton label="Read the board again" disabled={boards.reading || boards.listing} onclick={() => void boards.refresh()}>
      <RefreshCw size={13} aria-hidden="true" />
    </IconButton>
  </div>

  {#if board}
    <div class="board">
      {#if boards.boardError}<p class="callout-warning stale">The board could not be read again, so this is how it last was: {boards.boardError}</p>{/if}
      {#if board.tasks.length === 0}
        <EmptyState title={boards.following ? "No tasks on this board" : "No tasks yet"} icon={SquareKanban}>
          <p>{boards.following ? "Its agents haven't added any yet." : "Its agents hadn't added any at this point."}</p>
        </EmptyState>
      {:else}
        <div class="lanes">
          {#each lanes as lane (lane.id)}
            {@const drawn = expanded[laneKey(lane.id)] ? lane.tasks : lane.tasks.slice(0, LANE_CARDS)}
            <section class="lane" aria-label={lane.label}>
              <h3 class="kicker lane-head">{lane.label}<span class="lane-count">{lane.tasks.length.toLocaleString()}</span></h3>
              <ul class="cards">
                {#each drawn as task (task.task_id)}
                  <li>{@render card(task)}</li>
                {/each}
                {#if drawn.length < lane.tasks.length}
                  <li><Chip fill="quiet" size="xs" label={`Show ${(lane.tasks.length - drawn.length).toLocaleString()} more`} onclick={() => (expanded[laneKey(lane.id)] = true)} /></li>
                {/if}
              </ul>
            </section>
          {/each}
        </div>
      {/if}
    </div>
  {:else if missing?.status === "not_configured"}
    <EmptyState title="No boards task queue is set" icon={SquareKanban} code={CONFIG} language="toml">
      <p>
        Name the task queue whose workers have the board store in your <span class="mono">agents.toml</span>, then start
        the server with it. The agents' own queue will do.
      </p>
    </EmptyState>
  {:else if missing?.status === "no_worker"}
    <EmptyState title="No worker is reading boards" icon={SquareKanban}>
      <p>
        The registry says to read them on task queue <span class="mono">{missing.task_queue}</span>, and no worker there
        answered. Read the board again once one is running.
      </p>
    </EmptyState>
  {:else if missing?.status === "no_store"}
    <EmptyState title="That worker has no board store" icon={SquareKanban} code={STORE} language="python">
      <p>
        The registry says to read boards on task queue <span class="mono">{missing.task_queue}</span>. Give the workers
        there the store the agents use.
      </p>
    </EmptyState>
  {:else if missing?.status === "not_found"}
    <EmptyState title="There is no such board" icon={SquareKanban}>
      <p>No board in this store is called <span class="mono">{missing.board_id}</span>.</p>
    </EmptyState>
  {:else if missing?.status === "unreadable" || error}
    <p class="callout-warning unread">The boards could not be read: <span class="mono">{missing?.status === "unreadable" ? missing.error : error}</span></p>
  {:else if missing?.status === "ready" && boards.selected === null}
    <EmptyState title="No boards yet" icon={SquareKanban}>
      <p>
        A board is where agents share tasks and discuss them. An agent starts one when it calls
        <span class="mono">agent.join_board(...)</span>.
      </p>
    </EmptyState>
  {:else}
    <EmptyState title="Reading the board…" icon={SquareKanban} />
  {/if}
</div>

{#snippet card(task: BoardTask)}
  {@const note = cardNote(task, byId, board!.as_of)}
  {@const open = boards.task === task.task_id}
  <button type="button" class={["card", open && "open"]} aria-pressed={open} style:--task-color={`var(${TASK_LOOKS[task.state].color})`} onclick={() => boards.openTask(task.task_id)}>
    <span class="card-head">
      <TaskGlyph state={task.state} />
      <span class="visually-hidden">{TASK_LOOKS[task.state].label}</span>
      <span class="mono id">{task.task_id}</span>
      {#if task.comments > 0}
        <span class="comments"><MessageSquare size={11} aria-hidden="true" />{task.comments.toLocaleString()}<span class="visually-hidden">{task.comments === 1 ? " comment" : " comments"}</span></span>
      {/if}
    </span>
    <span class="card-title" dir="auto">{markdownToText(task.title)}</span>
    <span class="card-note">
      <span class={["note", note.tone]} title={note.text}>{note.text}</span>
      {#if note.figure}<span class="figure">{note.figure}</span>{/if}
    </span>
  </button>
{/snippet}

<style>
  .pane {
    display: flex;
    flex-direction: column;
    height: 100%;
    min-height: 0;
  }

  .board {
    display: flex;
    flex: 1;
    flex-direction: column;
    min-height: 0;
  }

  .toolbar {
    display: flex;
    flex: none;
    align-items: center;
    gap: var(--gap-md);
    min-height: calc(var(--control-height-xs) + 2 * var(--gap-sm) + 1px);
    padding: var(--gap-sm) var(--pane-inset);
    border-bottom: 1px solid var(--border);
  }

  .toolbar :global(.label-filter) {
    max-width: 260px;
  }

  .status {
    flex: 1;
    color: var(--text-4);
    font-size: var(--font-sm);
    text-align: end;
    white-space: nowrap;
  }

  .stale,
  .unread {
    flex: none;
    margin: var(--pane-inset);
    overflow-wrap: anywhere;
  }

  /* Four even lanes that scroll sideways together once a card would get too narrow to read. */
  .lanes {
    display: grid;
    flex: 1;
    grid-template-columns: repeat(4, minmax(168px, 1fr));
    grid-template-rows: minmax(0, 1fr);
    min-height: 0;
    overflow-x: auto;
  }

  .lane {
    display: flex;
    flex-direction: column;
    min-width: 0;
    min-height: 0;
  }

  .lane + .lane {
    border-inline-start: 1px solid var(--border);
  }

  .lane-head {
    display: flex;
    flex: none;
    gap: var(--gap-md);
    margin: 0;
    padding: var(--gutter) var(--gutter) var(--gap-md);
  }

  .lane-count {
    color: var(--text-2);
    letter-spacing: 0;
  }

  .cards {
    display: grid;
    flex: 1;
    align-content: start;
    gap: var(--gap-md);
    min-height: 0;
    margin: 0;
    overflow-y: auto;
    padding: 0 var(--pane-inset) var(--gutter);
    padding-inline-end: calc(var(--pane-inset) - var(--scrollbar-size));
    list-style: none;
    scrollbar-gutter: stable;
  }

  .cards > li {
    min-width: 0;
  }

  .card {
    display: grid;
    gap: var(--gap-sm);
    width: 100%;
    padding: var(--gap-md) 10px 10px;
    border: 1px solid var(--border);
    background: transparent;
    color: inherit;
    font: inherit;
    text-align: start;
    cursor: pointer;
  }

  .card.open {
    background: var(--selected-bg);
  }

  .card:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: -2px;
  }

  @media (hover: hover) and (pointer: fine) {
    .card:hover {
      background: var(--selected-bg);
    }
  }

  .card-head {
    display: flex;
    align-items: center;
    gap: var(--gap-sm);
    min-width: 0;
  }

  .id {
    min-width: 0;
    overflow: hidden;
    color: var(--text-3);
    font-size: var(--font-sm);
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .comments {
    display: inline-flex;
    flex: none;
    align-items: center;
    gap: 3px;
    margin-inline-start: auto;
    color: var(--text-3);
    font-size: var(--font-sm);
    font-variant-numeric: tabular-nums;
  }

  .card-title {
    display: -webkit-box;
    overflow: hidden;
    color: var(--text-1);
    font-size: var(--font-lg);
    line-height: 1.38;
    line-clamp: 4;
    overflow-wrap: anywhere;
    text-wrap: pretty;
    -webkit-box-orient: vertical;
    -webkit-line-clamp: 4;
  }

  .card-note {
    display: flex;
    align-items: baseline;
    gap: var(--gap-md);
    min-width: 0;
    color: var(--text-3);
    font-size: var(--font-sm);
  }

  .note {
    flex: 1;
    min-width: 0;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .note.state {
    color: var(--task-color);
  }

  .note.id {
    font-family: var(--font-mono);
  }

  .figure {
    flex: none;
    font-variant-numeric: tabular-nums;
  }
</style>
