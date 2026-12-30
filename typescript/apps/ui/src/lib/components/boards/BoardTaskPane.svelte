<script lang="ts">
  import MarkdownMessage, { markdownToText } from "$lib/components/chat/MarkdownMessage.svelte";
  import EmptyState from "$lib/components/primitives/EmptyState.svelte";
  import type { BoardTask } from "$lib/state/boardFold";
  import { boards } from "$lib/state/boards.svelte";
  import { activityOf, agentLine, labelsOf, neighboursOf, TASK_LOOKS, unclaimedLine } from "$lib/state/boardView";
  import { Dot, MessageSquare, SquareKanban, UserRound } from "@lucide/svelte";
  import TaskGlyph from "./TaskGlyph.svelte";

  /**
   * The task picked on the board: what it asks for, the tasks it needs and those that need it,
   * who has it, and its comments among everything else that happened to it.
   */
  const board = $derived(boards.board);
  const task = $derived(board?.tasks.find((other) => other.task_id === boards.task));
  const near = $derived(board && task ? neighboursOf(task, board.tasks) : { needs: [], neededBy: [] });
  /* The most entries drawn. */
  const LATEST = 200;
  const activity = $derived(task ? activityOf(boards.seen, task.task_id) : []);
  const entries = $derived(activity.slice(-LATEST));
  /* At an earlier point of the board, a task added since isn't there yet. */
  const later = $derived(boards.log?.events.some(({ body }) => body.type === "task_created" && body.task_id === boards.task) ?? false);

  /* The dependency map's rows: a node's height and the gap under it, in px. */
  const NODE = 24;
  const ROW = 30;
  const EDGE_WIDTH = 26;
  const rows = $derived(Math.max(near.needs.length, near.neededBy.length, 1));
  const height = $derived(rows * ROW - (ROW - NODE));
  const middle = (index: number, count: number) => ((rows - count) * ROW) / 2 + index * ROW + NODE / 2;

  const clock = (ts: string) => new Date(ts).toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit" });
  const moment = (ts: string) => new Date(ts).toLocaleString("en-US", { dateStyle: "medium", timeStyle: "medium" });
</script>

{#if board && task}
  {@const look = TASK_LOOKS[task.state]}
  {@const agent = agentLine(task, board.as_of)}
  <div class="task">
    <div class="about">
      <p class="state kicker" style:color={`var(${look.color})`}><TaskGlyph state={task.state} />{look.label}</p>
      <div>
        <h3 class="title" dir="auto">{markdownToText(task.title)}</h3>
        {#if task.description}<div class="description"><MarkdownMessage text={task.description} compact /></div>{/if}
      </div>
      {#if near.needs.length + near.neededBy.length > 0}
        <div class="near" role="group" aria-label="Tasks it needs, and tasks that need it">
          {#if near.needs.length > 0}
            {@render nodes(near.needs, "Needs")}
            {@render edges(near.needs.map((other, i) => ({ id: other.task_id, from: middle(i, near.needs.length), to: middle(0, 1), state: other.state })))}
          {/if}
          <div class="nodes"><span class="node me mono" style:--task-color={`var(${look.color})`}><TaskGlyph state={task.state} size={11} /><span class="cut">{task.task_id}</span></span></div>
          {#if near.neededBy.length > 0}
            {@render edges(near.neededBy.map((other, i) => ({ id: other.task_id, from: middle(0, 1), to: middle(i, near.neededBy.length), state: task.state })))}
            {@render nodes(near.neededBy, "Needed by")}
          {/if}
        </div>
      {/if}
      <dl class="meta">
        <div><dt class="kicker">{agent.label}</dt><dd>{agent.text}</dd></div>
        <div><dt class="kicker">Ready, unclaimed</dt><dd>{unclaimedLine(task, board.as_of)}</dd></div>
        {#if task.waiting.length > 0}
          <div><dt class="kicker">Waiting on it</dt><dd>{task.waiting.join(", ")}</dd></div>
        {/if}
        {#if labelsOf(task).length > 0}
          <div><dt class="kicker">Labels</dt><dd>{labelsOf(task).join(", ")}</dd></div>
        {/if}
      </dl>
    </div>
    {#if entries.length < activity.length}<p class="quiet">Only the latest events are shown.</p>{/if}
    <ol class="activity" aria-label="Activity">
      {#each entries as entry (entry.seq)}
        <li class="entry">
          <span class="mark" aria-hidden="true">
            {#if entry.mark === "comment"}<MessageSquare size={13} />{:else if entry.mark === "assigned"}<UserRound size={13} />{:else if entry.mark === "change"}<Dot size={13} />{:else}<TaskGlyph state={entry.mark} />{/if}
          </span>
          <span class="who"><strong class="mono">{entry.who}</strong> {entry.line}</span>
          <time class="when" datetime={entry.ts} title={moment(entry.ts)}>{clock(entry.ts)}</time>
          {#if entry.body}<div class="words"><MarkdownMessage text={entry.body} compact /></div>{/if}
        </li>
      {/each}
    </ol>
  </div>
{:else if board && later}
  <EmptyState title="Not created yet" icon={SquareKanban}>
    <p>No agent had added <span class="mono">{boards.task}</span> at this point.</p>
  </EmptyState>
{:else if board && boards.task !== null}
  <EmptyState title="Not on this board" icon={SquareKanban}>
    <p>There is no task <span class="mono">{boards.task}</span> here.</p>
  </EmptyState>
{:else}
  <EmptyState title="No task picked" icon={SquareKanban}>
    <p>Pick a card to see what it needs and what happened to it.</p>
  </EmptyState>
{/if}

{#snippet nodes(tasks: BoardTask[], label: string)}
  <ul class="nodes" aria-label={label}>
    {#each tasks as other (other.task_id)}
      <li>
        <button type="button" class="node mono" title={markdownToText(other.title)} style:--task-color={`var(${TASK_LOOKS[other.state].color})`} onclick={() => boards.openTask(other.task_id)}>
          <TaskGlyph state={other.state} size={11} /><span class="cut">{other.task_id}</span>
        </button>
      </li>
    {/each}
  </ul>
{/snippet}

{#snippet edges(lines: { id: string; from: number; to: number; state: BoardTask["state"] }[])}
  <svg class="edges" width={EDGE_WIDTH} {height} aria-hidden="true">
    {#each lines as line (line.id)}
      <path class={[line.state === "done" && "met", (line.state === "failed" || line.state === "canceled") && "broken"]} d={`M0 ${line.from}C14 ${line.from} 12 ${line.to} ${EDGE_WIDTH} ${line.to}`} />
    {/each}
  </svg>
{/snippet}

<style>
  .task {
    height: 100%;
    overflow-y: auto;
    scrollbar-gutter: stable;
  }

  .about {
    display: grid;
    gap: 10px;
    padding: 10px var(--gutter) var(--gutter);
    border-bottom: 1px solid var(--border);
  }

  .state {
    display: flex;
    align-items: center;
    gap: var(--gap-sm);
    margin: 0;
  }

  .title {
    margin: 0;
    font-size: var(--font-2xl);
    font-weight: 600;
    line-height: 1.35;
    overflow-wrap: anywhere;
  }

  .description {
    margin-top: var(--gap-xs);
    color: var(--text-2);
    font-size: var(--font-lg);
  }

  .near {
    display: flex;
    align-items: center;
    min-width: 0;
  }

  .nodes {
    display: grid;
    flex: 0 1 104px;
    gap: 6px;
    min-width: 0;
    margin: 0;
    padding: 0;
    list-style: none;
  }

  .node {
    display: flex;
    align-items: center;
    gap: 5px;
    width: 100%;
    height: 24px;
    padding: 0 7px;
    border: 1px solid color-mix(in srgb, var(--task-color) 34%, var(--border));
    background: color-mix(in srgb, var(--task-color) 12%, var(--surface-2));
    color: var(--text-1);
    font-size: var(--font-sm);
  }

  .node.me {
    border-color: var(--accent);
  }

  button.node {
    cursor: pointer;
  }

  button.node:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 1px;
  }

  @media (hover: hover) and (pointer: fine) {
    button.node:hover {
      border-color: var(--task-color);
    }
  }

  .cut {
    min-width: 0;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  /* A need still open is dashed; one that is done recedes, and one that failed is red. */
  .edges {
    flex: none;
    fill: none;
    stroke: var(--text-2);
    stroke-width: 1.5;
    stroke-dasharray: 3 3;
  }

  .edges .met {
    stroke: var(--text-4);
    stroke-dasharray: none;
  }

  .edges .broken {
    stroke: var(--error);
    stroke-dasharray: none;
  }

  .meta {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: var(--gap-md) var(--gutter);
    margin: 0;
  }

  .meta > div {
    display: grid;
    gap: var(--gap-2xs);
    min-width: 0;
  }

  .meta dd {
    margin: 0;
    color: var(--text-2);
    font-size: var(--font-md);
    overflow-wrap: anywhere;
  }

  .quiet {
    margin: 0;
    padding: var(--gutter) var(--gutter) 0;
    color: var(--text-3);
    font-size: var(--font-md);
  }

  .activity {
    display: grid;
    gap: 10px;
    margin: 0;
    padding: var(--gutter);
    list-style: none;
  }

  .entry {
    display: grid;
    grid-template-columns: 15px minmax(0, 1fr) auto;
    align-items: center;
    gap: var(--gap-2xs) var(--gap-md);
    color: var(--text-3);
    font-size: var(--font-md);
  }

  .mark {
    display: inline-flex;
  }

  .who {
    min-width: 0;
    overflow-wrap: anywhere;
  }

  .who strong {
    color: var(--text-2);
    font-size: var(--font-sm);
    font-weight: 600;
  }

  .when {
    font-size: var(--font-sm);
    font-variant-numeric: tabular-nums;
    white-space: nowrap;
  }

  .words {
    grid-column: 2 / -1;
    min-width: 0;
    color: var(--text-2);
    font-size: var(--font-lg);
  }
</style>
