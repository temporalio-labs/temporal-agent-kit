<script lang="ts">
  import EmptyState from "$lib/components/primitives/EmptyState.svelte";
  import StateGlyph from "$lib/components/primitives/StateGlyph.svelte";
  import { boards } from "$lib/state/boards.svelte";
  import { agentRows, type AgentRow } from "$lib/state/boardView";
  import { ArrowRight, Users } from "@lucide/svelte";

  /** The agents on the open board, and what each has, or is waiting or watching for. One opens its session. */
  let { onOpenSession }: { onOpenSession?: (workflowId: string) => void } = $props();

  const rows = $derived(boards.board ? agentRows(boards.board) : []);
  const GLYPHS = { working: "thinking", waiting: "toolwait", watching: "idle", neither: "unknown" } as const satisfies Record<AgentRow["doing"], string>;
</script>

{#if rows.length > 0}
  <ul class="agents">
    {#each rows as row (row.identity)}
      <li>
        <button type="button" class="agent" title={`${row.agentType} · ${row.sessionId}`} disabled={!onOpenSession} onclick={() => onOpenSession?.(row.sessionId)}>
          <span class={["glyph", row.doing]}><StateGlyph kind={GLYPHS[row.doing]} running size={13} /></span>
          <span class="mono name">{row.identity}</span>
          <span class="since">{row.since}</span>
          <ArrowRight size={12} aria-hidden="true" />
          <span class="line" title={row.line}>{row.line}</span>
        </button>
      </li>
    {/each}
  </ul>
{:else}
  <EmptyState title={boards.following ? "No agents on this board" : "No agents yet"} icon={Users} />
{/if}

<style>
  .agents {
    height: 100%;
    margin: 0;
    overflow-y: auto;
    padding: var(--gap-xs) var(--pane-inset) var(--pane-inset);
    padding-inline-end: calc(var(--pane-inset) - var(--scrollbar-size));
    list-style: none;
    scrollbar-gutter: stable;
  }

  .agent {
    display: grid;
    grid-template-columns: 15px minmax(0, 1fr) auto auto;
    align-items: center;
    gap: 1px var(--gap-md);
    width: 100%;
    padding: var(--gap-sm) var(--gap-xs);
    border: 0;
    background: transparent;
    color: var(--text-3);
    font: inherit;
    font-size: var(--font-md);
    text-align: start;
    cursor: pointer;
  }

  .agent:disabled {
    cursor: default;
  }

  .agent:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: -2px;
  }

  @media (hover: hover) and (pointer: fine) {
    .agent:not(:disabled):hover {
      background: var(--selected-bg);
    }
  }

  .glyph {
    --status-color: var(--text-3);
    display: inline-flex;
  }

  .glyph.working {
    --status-color: var(--accent-soft);
  }

  .name,
  .line {
    min-width: 0;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .name {
    color: var(--text-1);
    font-size: var(--font-sm);
  }

  .since {
    font-size: var(--font-sm);
    font-variant-numeric: tabular-nums;
  }

  .line {
    grid-column: 2 / -1;
  }
</style>
