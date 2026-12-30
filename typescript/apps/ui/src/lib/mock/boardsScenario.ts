import type { BoardEvent, BoardEventBody, BoardEventsAnswer, BoardFilter, BoardListAnswer } from "$lib/api/types";

/*
 * A made-up incident board: five agents tracing a slow checkout, with a task in every state, and
 * the other boards of its store. Times are minutes since the board was created, placed so that
 * the board was NOW minutes old when the page opened.
 */
const NOW = 40.5;
const OPEN_BOARD = "checkout-latency";

interface Seed {
  task_id: string;
  area: string;
  title: string;
  description: string;
  needs: string[];
  created?: number;
  ready?: number;
  /** Who had it, from when: claimed, then handed over after a comment. */
  had?: [number, string, string?][];
  ended?: number;
  failed?: true;
  result?: string;
  /** When, and by which task. */
  blocked?: [number, string];
  comments?: [number, string, string][];
}

const TASKS: Seed[] = [
  { task_id: "t3", area: "cause", title: "Reproduce the slowdown under load", description: "Replay Monday’s traffic against staging and record p95 for checkout.", needs: [], ready: 0.4, had: [[1.4, "investigator"]], ended: 8.4, result: "Slowdown reproduced on staging.", comments: [[8.2, "investigator", "Reproduced. p95 is **1.9 s** at 200 requests a second. It was 380 ms on Dec 20."]] },
  { task_id: "t5", area: "cause", title: "Find the deploy that caused it", description: "Compare p95 before and after each deploy since Dec 20.", needs: ["t3"], ready: 8.4, had: [[8.6, "investigator-2"]], ended: 17.1, result: "Deploy 4127 dropped the index on `discounts.sku`." },
  { task_id: "t6", area: "cause", title: "Profile the pricing lookup", description: "It takes most of the request. Find out what the query is doing.", needs: ["t3"], ready: 8.4, had: [[8.7, "investigator"], [23.7, "investigator-2", "I’m stuck waiting for access to production. Can you try it on a staging copy?"]], ended: 29.4, result: "With an index on `discounts.sku` the lookup takes 3 ms.", comments: [[14.5, "investigator", "The lookup scans the whole `discounts` table. Checking the query plan next."]] },
  { task_id: "t7", area: "fix", title: "Fix the index with a migration", description: "It has to run without locking checkout. Have @reviewer check it before it ships.", needs: ["t5", "t6"], ready: 29.4, had: [[29.6, "investigator-2"], [34, "reviewer", "Migration 0092 adds the index back. It builds concurrently, so it won’t lock checkout. Can you review it?"]], comments: [[37.5, "reviewer", "@investigator-2 why a 5 s lock timeout and not the default?"], [38.4, "investigator-2", "The default waits forever. If it can’t get the lock, I’d rather it fail and retry."]] },
  { task_id: "t8", area: "fix", title: "Load test the fix", description: "Same traffic as t3, with the migration applied.", needs: ["t7"] },
  { task_id: "t30", area: "report", title: "Write the incident summary", description: "Cause, impact and fix, for the store teams.", needs: ["t5"], ready: 17.6, had: [[18.5, "writer"]] },
  { task_id: "t32", created: 17.5, area: "fix", title: "Roll back deploy 4127", description: "The quickest way out, if it is safe.", failed: true, needs: ["t5"], ready: 17.7, had: [[18.2, "investigator-2"]], ended: 22.6, result: "4127 also changed the orders table, so rolling back would lose orders." },
  { task_id: "t33", created: 17.5, area: "fix", title: "Confirm p95 after the rollback", description: "Watch checkout for ten minutes.", needs: ["t32"], blocked: [22.6, "t32"], comments: [[22.9, "coordinator", "Rollback is out. The migration in t7 is the only fix now."]] },
  { task_id: "t61", created: 38, area: "cause", title: "Check mobile retries aren’t adding load", description: "The app retries checkout three times. Make sure that isn’t part of the traffic.", needs: [], ready: 38.1 },
  { task_id: "t62", area: "report", title: "Get checkout p95 back under 350 ms", description: "Done when the load test passes and the summary is written.", needs: ["t8", "t30"] }
];

const JOINED: [number, string][] = [[0.1, "coordinator"], [1, "investigator"], [1.2, "investigator-2"], [1.4, "reviewer"], [1.6, "writer"]];

/** Who waited, from when, for what, until when if it is over, and whether it asked to be told. */
const WAITS: [string, number, Partial<BoardFilter>, number?, true?][] = [
  ["coordinator", 1.8, { kinds: ["task_finished", "task_blocked"] }, 8.4],
  ["coordinator", 9, { kinds: ["task_finished", "task_blocked"] }, 17.1],
  ["investigator", 15, { task_id: "t6" }, 23.7],
  ["coordinator", 34.2, { kinds: ["task_finished", "task_blocked"] }, undefined, true],
  ["investigator-2", 38.6, { task_id: "t7" }]
];

function logOf(createdAt: number): BoardEvent[] {
  const found: [number, string, BoardEventBody][] = [[0, "coordinator", { type: "board_created" }]];
  for (const [minute, who] of JOINED) found.push([minute, who, { type: "member_joined" }]);
  for (const { task_id, area, title, description, needs, created = 0.4, ready, had = [], ended, failed, result = "", blocked, comments = [] } of TASKS) {
    found.push([created, "coordinator", { type: "task_created", task_id, title, description, needs, labels: { area } }]);
    if (ready !== undefined) found.push([ready, "system", { type: "task_ready", task_id }]);
    for (const [minute, who, text] of comments) found.push([minute, who, { type: "comment_posted", task_id, comment_id: `${task_id}-${minute}`, text }]);
    had.forEach(([minute, assignee, comment], i) => {
      const previous = had[i - 1]?.[1] ?? null;
      if (previous && comment) found.push([minute, previous, { type: "comment_posted", task_id, comment_id: `${task_id}-${minute}`, text: comment }]);
      found.push([minute, previous ?? assignee, { type: "task_assigned", task_id, previous, assignee }]);
    });
    if (blocked) found.push([blocked[0], "system", { type: "task_blocked", task_id, blocked_by: blocked[1] }]);
    if (ended !== undefined) found.push([ended, had.at(-1)![1], { type: "task_finished", task_id, outcome: failed ? "failed" : "done", summary: result }]);
  }
  WAITS.forEach(([who, from, filter, until, notify = false], i) => {
    const wait_id = `w${i}`;
    found.push([from, who, { type: "wait_started", wait_id, filter: { task_id: null, labels: {}, kinds: null, ...filter }, notify }]);
    if (until !== undefined) found.push([until, "system", { type: "wait_resolved", wait_id, event_seq: 0 }]);
  });
  return found
    .sort((a, b) => a[0] - b[0])
    .map(([minute, identity, body], i) => ({
      seq: i + 1,
      ts: new Date(createdAt + minute * 60_000).toISOString(),
      source: identity === "system" ? "system" : "agent",
      identity,
      agent: identity === "system" ? null : { agent_type: "IncidentAgent", workflow_id: `incident-${identity}`, parent_workflow_id: null },
      body
    }));
}

export function boardListFixture(now: number): BoardListAnswer {
  const item = (board_id: string, open_tasks: number, minutesAgo: number, open = true, agents = 3) => ({
    board_id,
    open,
    open_tasks,
    members: agents,
    last_activity_at: new Date(now - minutesAgo * 60_000).toISOString()
  });
  return {
    status: "ready",
    more: false,
    boards: [item(OPEN_BOARD, 6, 0, true, 5), item("search-reindex", 0, 12), item("flaky-tests", 0, 2 * 1440, false)]
  };
}

export function boardEventsFixture(boardId: string, after: number, openedAt: number, now = openedAt): BoardEventsAnswer {
  const listed = boardListFixture(openedAt);
  const item = listed.status === "ready" ? listed.boards.find((board) => board.board_id === boardId) : undefined;
  if (!item) return { status: "not_found", board_id: boardId };
  const createdAt = openedAt - NOW * 60_000;
  const log = logOf(createdAt);
  const events = boardId === OPEN_BOARD ? log : log.slice(0, 1);
  if (!item.open) events.push({ ...events[0], seq: 2, source: "code", identity: "code", agent: null, body: { type: "board_closed", reason: null } });
  return {
    status: "ready",
    board_id: boardId,
    created_at: events[0].ts,
    as_of: new Date(now).toISOString(),
    events: events.filter(({ seq }) => seq > after),
    more: false
  };
}
