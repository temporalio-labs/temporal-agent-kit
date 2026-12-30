<script lang="ts" module>
  import { keptColumns } from "$lib/state/keptColumns";

  /* Kept across reloads, as the eval runs list keeps its columns. */
  const BOARD_COLUMNS = keptColumns("temporal-agent-ui.boards-columns");
</script>

<script lang="ts">
  /* Every board in the store, on the console's DataTable, the way the eval runs list lists runs. */
  import type { BoardListItem } from "$lib/api/types";
  import Chip from "$lib/components/primitives/Chip.svelte";
  import DataTable, { type DataColumn } from "$lib/components/primitives/DataTable.svelte";
  import EmptyState from "$lib/components/primitives/EmptyState.svelte";
  import { boards } from "$lib/state/boards.svelte";
  import { sessionAge } from "$lib/state/sessionHistory";
  import { RefreshCw, SquareKanban } from "@lucide/svelte";

  const listed = $derived(boards.list?.status === "ready" ? boards.list.boards : []);

  const COLUMNS: DataColumn<BoardListItem>[] = [
    { id: "board", header: "Board", value: (board) => board.board_id, cell: boardCell, rowHeader: true },
    { id: "open", header: "Open", value: (board) => (board.open ? board.open_tasks : -1), cell: openCell, align: "end", size: 48, tip: "Tasks that haven't ended" },
    { id: "last", header: "Last", value: (board) => Date.parse(board.last_activity_at), cell: lastCell, align: "end", size: 40, tip: "When something last happened on it" }
  ];
</script>

<div class="boards">
  <header class="surface-head">
    <h2 class="head-name"><span class="kicker head-kind">Boards</span><span class="count">{listed.length.toLocaleString()}{boards.canListMore ? "+" : ""}</span></h2>
    <button
      type="button"
      class="head-button"
      aria-label="Refresh boards"
      data-tip="Refresh boards"
      data-tip-below
      data-tip-align="end"
      disabled={boards.listing}
      onclick={() => void boards.loadList()}
    ><RefreshCw size={13} aria-hidden="true" /></button>
  </header>
  <div class="body">
    {#if boards.listError}<p class="callout-warning error" role="alert">{boards.listError}</p>{/if}
    {#if listed.length > 0}
      <DataTable
        label="Boards"
        rows={listed}
        columns={COLUMNS}
        rowKey={(board) => board.board_id}
        rowProps={(board) => ({ title: board.board_id })}
        selected={boards.selected}
        onRowClick={(board) => boards.open(board.board_id)}
        columnOrder={BOARD_COLUMNS.order}
        columnSizing={BOARD_COLUMNS.sizing}
        fit
      />
      {#if boards.canListMore}
        <div class="more"><Chip fill="quiet" size="xs" label="Show more" disabled={boards.listing} onclick={() => boards.listMore()} /></div>
      {/if}
    {:else if boards.list?.status === "ready"}
      <EmptyState title="No boards yet" icon={SquareKanban}>
        <p>An agent starts one when it joins it.</p>
      </EmptyState>
    {:else if boards.list}
      <EmptyState title="No boards to list" icon={SquareKanban} />
    {:else if !boards.listError}
      <EmptyState title="Loading boards…" />
    {/if}
  </div>
</div>

{#snippet boardCell(board: BoardListItem)}
  <span class={["name fade-end", !board.open && "closed"]}>{board.board_id}</span>
{/snippet}

{#snippet openCell(board: BoardListItem)}
  {#if board.open}<span class="figure">{board.open_tasks.toLocaleString()}</span>{:else}<span class="figure closed">closed</span>{/if}
{/snippet}

{#snippet lastCell(board: BoardListItem)}
  {@const age = sessionAge(Date.parse(board.last_activity_at) / 1000, Date.now())}
  <span class="figure" title={age.long}>{age.short}</span>
{/snippet}

<style>
  .boards {
    display: flex;
    flex-direction: column;
    height: 100%;
    min-height: 0;
  }

  .body {
    display: flex;
    flex: 1;
    flex-direction: column;
    min-height: 0;
    overflow: auto;
  }

  .count {
    color: var(--text-3);
    font-size: var(--font-lg);
    font-variant-numeric: tabular-nums;
  }

  .error {
    margin: var(--gap-md) var(--gutter);
    overflow-wrap: anywhere;
  }

  .more {
    padding: var(--gap-md) var(--gutter);
  }

  .name {
    display: block;
    color: var(--text-1);
  }

  .figure {
    color: var(--text-2);
    font-family: var(--font-mono);
    font-size: var(--font-sm);
    font-variant-numeric: tabular-nums;
  }

  .closed {
    color: var(--text-3);
  }
</style>
