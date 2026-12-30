// ABOUTME: How a board reads: tasks by lane, what a card says for each state, a task's neighbours,
// a line for each thing that happened to it, and what each agent is doing.

import assert from "node:assert/strict";
import { describe, it } from "vitest";

import { activityOf, agentLine, agentRows, boardLabels, cardNote, filterText, lanesOf, neighboursOf, replayCues, replayEvents, replayStops, span, unclaimedLine } from "./boardView.ts";

const at = (minute) => new Date(Date.UTC(2026, 11, 29, 13, 0) + minute * 60_000).toISOString();
const task = (task_id, state, { times, ...more } = {}) => ({
  task_id,
  state,
  title: task_id,
  description: "",
  assignee: null,
  waiting: [],
  comments: 0,
  needs: [],
  labels: {},
  blocked_by: null,
  result: null,
  ...more,
  times: { ready_at: null, taken_at: null, assigned_at: null, ended_at: null, finished_by: null, ...times }
});
const noteOf = (one, others = []) => cardNote(one, new Map([one, ...others].map((t) => [t.task_id, t])), at(60));

describe("a length of time", () => {
  it("reads in its two largest units, and never as negative", () => {
    const from0 = (minutes) => span(at(0), at(minutes));
    assert.deepEqual([-5, 0.5, 12.9, 60, 185, 1440, 3120].map(from0), ["<1m", "<1m", "12m", "1h", "3h 5m", "1d", "2d 4h"]);
  });
});

describe("the lanes", () => {
  it("put blocked with waiting, and every ending in Finished, the latest first", () => {
    const ended = (minute) => ({ times: { ended_at: at(minute) } });
    const tasks = [task("a", "done", ended(1)), task("b", "blocked"), task("c", "canceled", ended(9)), task("d", "waiting"), task("e", "failed", ended(5)), task("f", "in_progress"), task("g", "ready")];
    const ids = Object.fromEntries(lanesOf(tasks).map((lane) => [lane.id, lane.tasks.map((t) => t.task_id)]));
    assert.deepEqual(ids, { waiting: ["b", "d"], ready: ["g"], in_progress: ["f"], finished: ["c", "e", "a"] });
  });

  it("narrow to one label, of those the board's tasks have", () => {
    const tasks = [task("a", "ready", { labels: { area: "docs", size: "s" } }), task("b", "ready", { labels: { area: "api" } }), task("c", "ready")];
    assert.deepEqual(boardLabels(tasks), ["area=api", "area=docs", "size=s"]);
    assert.deepEqual(lanesOf(tasks, "area=docs").flatMap((lane) => lane.tasks.map((t) => t.task_id)), ["a"]);
  });
});

describe("a card's note", () => {
  it("names only the needs still open", () => {
    const waiting = task("t3", "waiting", { needs: ["t1", "t2"] });
    assert.equal(noteOf(waiting, [task("t1", "done"), task("t2", "in_progress")]).text, "Needs t2");
  });

  it("says how a need that blocks it ended", () => {
    const blocked = task("t2", "blocked", { needs: ["t1"], blocked_by: "t1" });
    assert.equal(noteOf(blocked, [task("t1", "failed")]).text, "t1 failed");
    assert.equal(noteOf(blocked, [task("t1", "canceled")]).text, "t1 was canceled");
  });

  it("says who has it and for how long, since it last changed hands", () => {
    const note = noteOf(task("t", "in_progress", { assignee: "ana", times: { taken_at: at(10), assigned_at: at(50) } }));
    assert.deepEqual(note, { text: "ana", tone: "id", figure: "10m" });
  });

  it("says who finished it, whoever had it, and how long it took in all; and why it was canceled", () => {
    const done = noteOf(task("t", "done", { times: { taken_at: at(10), assigned_at: at(20), ended_at: at(32), finished_by: "ben" } }));
    assert.deepEqual([done.text, done.figure], ["ben", "22m"]);
    assert.equal(noteOf(task("t", "canceled", { result: "Shipped" })).text, "Canceled: Shipped");
  });
});

describe("a task's details", () => {
  it("says who has it, or finished it", () => {
    const line = (...args) => Object.values(agentLine(task("t", ...args), at(60))).join(": ");
    assert.equal(line("in_progress", { assignee: "ana", times: { assigned_at: at(52) } }), "Assignee: ana, for 8m");
    assert.equal(line("done", { times: { taken_at: at(10), ended_at: at(32), finished_by: "ben" } }), "Finished by: ben, after 22m");
    assert.equal(line("done", { times: { ended_at: at(32), finished_by: "ben" } }), "Finished by: ben", "finished without being taken");
    assert.equal(line("ready"), "Assignee: Nobody");
  });

  it("measures the latest time it was up for grabs", () => {
    const line = (state, times) => unclaimedLine(task("t", state, { times }), at(60));
    assert.equal(line("waiting"), "Not ready yet");
    assert.equal(line("in_progress", { ready_at: at(10), taken_at: at(13), assigned_at: at(40) }), "3m", "a handover isn't a wait");
    assert.equal(line("ready", { ready_at: at(50) }), "10m");
    assert.equal(line("in_progress", { taken_at: at(5), assigned_at: at(5) }), "Claimed when created");
    assert.equal(line("canceled", { ended_at: at(20) }), "Never ready");
  });

  it("finds the tasks on either side of it", () => {
    const tasks = [task("a", "done"), task("b", "ready", { needs: ["a"] }), task("c", "waiting", { needs: ["b", "a"] })];
    const { needs, neededBy } = neighboursOf(tasks[1], tasks);
    assert.deepEqual([needs.map((t) => t.task_id), neededBy.map((t) => t.task_id)], [["a"], ["c"]]);
  });
});

const event = (seq, identity, body, source = "agent") => ({ seq, ts: at(seq), source, identity, body: { task_id: "t", ...body } });

describe("a task's activity", () => {
  it("tells claiming, handing over, taking over and putting back apart", () => {
    const move = (seq, who, previous, assignee) => event(seq, who, { type: "task_assigned", previous, assignee });
    const entries = activityOf([
      event(1, "ana", { type: "task_ready" }),
      move(2, "ana", null, "ana"),
      move(3, "ana", "ana", "ben"),
      move(4, "cy", "ben", "cy"),
      move(5, "cy", "cy", null),
      event(6, "cy", { type: "comment_posted", task_id: "other", text: "Not here" })
    ], "t");
    assert.deepEqual(entries.map((e) => `${e.who} ${e.line}`), ["ana claimed it", "ana assigned it to ben", "cy took it over from ben", "cy put it back for anyone to claim"]);
  });

  it("says when the change was the developer's code, not an agent", () => {
    const [entry] = activityOf([event(1, "code", { type: "task_canceled", reason: "Shipped" }, "code")], "t");
    assert.deepEqual([entry.who, entry.line, entry.body, entry.mark], ["your code", "canceled it", "Shipped", "canceled"]);
  });
});

describe("the board's log on the replay bar", () => {
  const log = [
    event(1, "ana", { type: "task_created", title: "Find it" }),
    event(2, "system", { type: "task_ready" }, "system"),
    { ...event(3, "ana", {}), body: { type: "wait_started", wait_id: "w", filter: { task_id: "t", labels: {}, kinds: null } } },
    event(4, "ben", { type: "task_assigned", previous: null, assignee: "ben" }),
    event(5, "ben", { type: "comment_posted", text: "Looking" }),
    event(6, "ben", { type: "task_finished", outcome: "failed", summary: "No access" }),
    { ...event(7, "system", {}, "system"), body: { type: "wait_resolved", wait_id: "w", event_seq: 6 } },
    event(8, "system", { type: "task_blocked", task_id: "t2", blocked_by: "t" }, "system")
  ];
  const events = replayEvents(log);

  it("says what each event was, and who did it, whoever recorded it", () => {
    assert.deepEqual(events.map((e) => e.label), ["ana created t", "t is ready", "ana is waiting for anything on t", "ben claimed t", "ben commented on t", "ben marked t failed", "ana got what it was waiting for", "t2 is blocked: t didn’t finish"]);
    assert.deepEqual([events[4].body, events[5].body], ["Looking", "No access"]);
    assert.equal(events[0].timestamp, Date.parse(at(1)) / 1000, "in seconds, as a run's are");
  });

  it("marks where a task failed or was blocked, and stops where one changed state or ended", () => {
    assert.deepEqual(replayCues(events).map((cue) => cue.index), [6, 8]);
    assert.deepEqual(replayStops(log), { moves: [1, 2, 4, 6, 8], endings: [6] });
  });
});

describe("the agents", () => {
  const filter = { task_id: null, labels: {}, kinds: null };
  const member = { identity: "ana", agent_type: "A", workflow_id: "w", parent_workflow_id: null, last_seen: at(50), wait: null };

  it("says what a wait is for", () => {
    assert.equal(filterText(filter), "a comment");
    assert.equal(filterText({ ...filter, task_id: "t4" }), "anything on t4");
    assert.equal(filterText({ ...filter, task_id: "t4", kinds: ["comment", "task_finished"] }), "a comment on t4 or t4 to finish");
    assert.equal(filterText({ ...filter, kinds: ["task_ready"], labels: { area: "docs" } }), "a ready task, labeled area=docs");
    assert.equal(filterText({ ...filter, kinds: ["comment", "task_finished", "board_closed"] }), "a comment, a task to finish or the board to close");
  });

  it("opens a subagent's parent, which has the session", () => {
    const [row] = agentRows({ as_of: at(60), tasks: [], members: [{ ...member, workflow_id: "child", parent_workflow_id: "parent" }] });
    assert.deepEqual([row.sessionId, row.doing, row.since], ["parent", "neither", "10m ago"]);
  });

  it("says which tasks it has, and that it is waiting while it has one", () => {
    const tasks = [task("t", "in_progress", { assignee: "ana", times: { assigned_at: at(40) } })];
    const row = (wait) => agentRows({ as_of: at(60), tasks, members: [{ ...member, wait }] })[0];
    assert.deepEqual([row(null).line, row(null).since], ["Has t", "20m"]);
    const waiting = row({ filter: { ...filter, task_id: "t" }, since: at(55) });
    assert.deepEqual([waiting.doing, waiting.line, waiting.since], ["waiting", "Has t, waiting for anything on t", "5m"]);
    const watching = row({ filter: { ...filter, task_id: "t" }, since: at(55), notify: true });
    assert.deepEqual([watching.doing, watching.line, watching.since], ["working", "Has t, watching for anything on t", "20m"], "asking to be told doesn't stop it");
  });
});
