// ABOUTME: Renders the boards place on a made-up incident board: its tasks as cards in four lanes,
// the picked task with its neighbours and activity, the agents and what they hold or wait for, and
// the list of boards. The board pane says why when there is no board to draw.

import assert from "node:assert/strict";
import { render } from "svelte/server";
import { beforeEach, describe, it } from "vitest";

import { boardEventsFixture, boardListFixture } from "$lib/mock/boardsScenario.ts";
import { boards } from "$lib/state/boards.svelte.ts";
import BoardAgentsPane from "./BoardAgentsPane.svelte";
import BoardPane from "./BoardPane.svelte";
import BoardTaskPane from "./BoardTaskPane.svelte";
import BoardsPane from "./BoardsPane.svelte";

const NOW = Date.UTC(2026, 11, 29, 14);
const html = (component, props = {}) => render(component, { props }).body;
const text = (body) => body.replace(/<!--[\s\S]*?-->/g, "").replace(/<[^>]+>/g, " ").replace(/\s+/g, " ");
const lane = (body, name) => body.match(new RegExp(`<section class="lane[^"]*" aria-label="${name}">[\\s\\S]*?</section>`))?.[0] ?? "";
const cards = (body) => body.match(/<button type="button" class="card[ "]/g)?.length ?? 0;

function show(task = null, board = "checkout-latency") {
  boards.list = boardListFixture(NOW);
  boards.selected = board;
  boards.task = task;
  boards.log = boardEventsFixture(board, 0, NOW);
  boards.following = true;
}

/** Replace each task's creation. */
function editTasks(edit) {
  boards.log = { ...boards.log, events: boards.log.events.flatMap((event) => (event.body.type === "task_created" ? edit(event.body).map((body) => ({ ...event, body })) : [event])) };
}

beforeEach(() => {
  Object.assign(boards, { list: null, log: null, unavailable: null, following: true, viewIndex: 0, selected: null, task: null, label: null, listError: null, boardError: null });
});

describe("the board pane", () => {
  it("draws each task as a card in its state's lane, with what it waits for or who has it", () => {
    show("t7");
    const body = html(BoardPane);
    assert.deepEqual(["Waiting", "Ready", "In progress", "Finished"].map((name) => cards(lane(body, name))), [3, 1, 2, 4]);
    assert.match(text(lane(body, "Waiting")), /Blocked t33 .*t32 failed/);
    const blocked = lane(body, "Waiting").match(/<button(?:(?!<\/button>)[\s\S])*?>t33<[\s\S]*?<\/button>/)?.[0];
    assert.match(blocked, /lucide-triangle-alert/, "a warning sign, not a spinner");
    assert.doesNotMatch(blocked, /ring-glyph/);
    assert.match(text(lane(body, "Waiting")), /t8 Load test the fix Needs t7/);
    assert.match(text(lane(body, "Ready")), /t61 Check mobile .* Ready for 2m/);
    assert.match(text(lane(body, "In progress")), /t7 3 comments Fix the index with a migration reviewer 6m/);
    assert.match(text(lane(body, "Finished")), /^[^t]*t6 2 comments .*investigator-2 20m/, "the latest finished first, with all the time it took");
    assert.match(body, /class="card[^"]*open[^"]*" aria-pressed="true"[\s\S]*?t7/);
    assert.match(body, /role="status">Read at \d/);
    assert.match(body, /aria-label="Read the board again"/);
  });

  it("narrows to a label, and offers none on a board without any", () => {
    show();
    boards.label = "area=report";
    const body = html(BoardPane);
    assert.equal(cards(body), 2);
    assert.match(body, /aria-label="Label"/);
    editTasks((body) => [{ ...body, labels: {} }]);
    const none = html(BoardPane);
    assert.doesNotMatch(none, /aria-label="Label"/);
    assert.equal(cards(none), 10, "a label that is gone hides nothing");
  });

  it("draws a long lane in part, and offers the rest", () => {
    show();
    const ids = (task_id) => (task_id === "t61" ? Array.from({ length: 73 }, (_, i) => `r${i}`) : [task_id]);
    boards.log = { ...boards.log, events: boards.log.events.flatMap((event) => ids(event.body.task_id).map((task_id) => ({ ...event, body: { ...event.body, task_id } }))) };
    const body = lane(html(BoardPane), "Ready");
    assert.equal(cards(body), 50);
    assert.match(body, /Show 23 more/);
  });

  it("keeps the last board on screen when it can't be read again, and says so", () => {
    show();
    boards.boardError = "server down";
    const body = html(BoardPane);
    assert.equal(cards(body), 10);
    assert.match(body, /server down/);
    assert.match(body, /Not updating/);
  });

  it("says why there is no board to draw", () => {
    const says = (answer, pattern) => {
      boards.list = answer;
      assert.match(text(html(BoardPane)), pattern);
    };
    says({ status: "not_configured" }, /No boards task queue is set .*\[boards\]/);
    says({ status: "no_worker", task_queue: "agents" }, /No worker is reading boards .*agents/);
    says({ status: "no_store", task_queue: "agents" }, /no board store .*AgentKitPlugin/);
    says({ status: "unreadable", error: "disk full" }, /disk full/);
    says({ status: "ready", boards: [], more: false }, /No boards yet/);
    boards.selected = "gone";
    boards.unavailable = { status: "not_found", board_id: "gone" };
    assert.match(text(html(BoardPane)), /There is no such board .*gone/);
  });
});

describe("the task pane", () => {
  it("shows what the task asks for, its neighbours, who is involved and its comments", () => {
    show("t7");
    const body = html(BoardTaskPane);
    assert.match(text(body), /In progress Fix the index with a migration It has to run without locking checkout/);
    assert.match(body, /aria-label="Needs">[\s\S]*?t5[\s\S]*?t6[\s\S]*?aria-label="Needed by">[\s\S]*?t8/);
    assert.match(text(body), /Assignee reviewer, for 6m/);
    assert.match(text(body), /Waiting on it investigator-2/);
    assert.match(text(body), /Can you review it\? .*investigator-2 assigned it to reviewer/, "what was said before handing it over");
    assert.match(text(body), /why a 5 s lock timeout/);
    const activity = body.slice(body.indexOf('aria-label="Activity"'));
    assert.doesNotMatch(activity, /ring-thinking/, "what is over doesn't spin");
  });

  it("says when no task is picked, or the linked one isn't on the board", () => {
    show();
    assert.match(html(BoardTaskPane), /No task picked/);
    show("t99");
    assert.match(html(BoardTaskPane), /Not on this board/);
  });
});

describe("the agents pane", () => {
  it("says what each agent has or waits for, and when it last heard from the rest", () => {
    show();
    const body = text(html(BoardAgentsPane, { onOpenSession() {} }));
    assert.match(body, /coordinator 6m .*Watching for a task to finish or a task to be blocked/);
    assert.match(body, /investigator-2 1m .*Waiting for anything on t7/);
    assert.match(body, /investigator 16m ago .*Last wrote to the board/);
    assert.match(body, /reviewer 6m .*Has t7/);
  });
});

describe("an earlier point of the board", () => {
  const goTo = (minute) => {
    boards.viewIndex = boards.log.events.filter((event) => Date.parse(event.ts) <= NOW + (minute - 40.5) * 60_000).length;
    boards.following = false;
  };

  it("draws every pane as things stood then", () => {
    show("t3");
    goTo(5);
    const body = html(BoardPane);
    assert.deepEqual(["Waiting", "Ready", "In progress", "Finished"].map((name) => cards(lane(body, name))), [6, 0, 1, 0]);
    assert.match(text(lane(body, "In progress")), /t3 Reproduce the slowdown .*investigator/);
    assert.match(body, /role="status"[^>]*>At \d/);
    assert.match(text(html(BoardTaskPane)), /In progress Reproduce .*Assignee investigator, for/);
    assert.doesNotMatch(html(BoardTaskPane), /Reproduced\. p95/, "what came later isn't shown");
    assert.match(text(html(BoardAgentsPane)), /coordinator .*Waiting for a task to finish .*investigator .*Has t3/);
  });

  it("says when there is nothing yet, or the open task came later", () => {
    show("t61");
    goTo(5);
    assert.match(html(BoardTaskPane), /Not created yet/);
    goTo(-1);
    assert.match(html(BoardPane), /No tasks yet/);
    assert.match(html(BoardAgentsPane), /No agents yet/);
  });
});

describe("the boards list", () => {
  it("lists every board with its open tasks, and says which are closed", () => {
    show();
    const body = html(BoardsPane);
    for (const name of ["checkout-latency", "search-reindex", "flaky-tests"]) assert.match(body, new RegExp(name));
    assert.match(body, />closed</);
  });
});
