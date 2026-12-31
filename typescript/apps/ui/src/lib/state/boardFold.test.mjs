// ABOUTME: The console works a board out from its log by the store's own rules: after every event of
// conformance/boards/fold.jsonl it has the board Python's fold has. When tasks were ready, taken
// and finished is the console's own to work out, and is checked here.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { describe, it } from "vitest";

import { boardAfter } from "./boardFold.ts";

const golden = readFileSync("../../../conformance/boards/fold.jsonl", "utf8").trim().split("\n").map((line) => JSON.parse(line));
const log = golden.map(({ event }) => event);
const at = (seq) => log[seq - 1].ts;
const after = (seq) => boardAfter(log.slice(0, seq), at(seq));

describe("a board worked out from its log", () => {
  it("is the board Python has after every event", () => {
    assert.ok(golden.length > 0);
    for (const { event, board: python } of golden) {
      const board = after(event.seq);
      const where = `after event ${event.seq}, ${event.body.type}`;
      assert.equal(board.open, python.open, where);
      assert.deepEqual(board.tasks.map(({ times: _times, waiting: _waiting, ...task }) => task), python.tasks, where);
      assert.deepEqual(board.members.map(({ last_seen: _seen, wait: _wait, ...member }) => member), python.members, where);
      for (const { identity, wait } of board.members) {
        const mine = python.waits.filter((other) => other.identity === identity);
        const first = mine.find((other) => !other.notify) ?? mine[0];
        assert.deepEqual(wait, first ? { filter: first.filter, since: first.started_at, notify: first.notify } : null, where);
      }
      for (const { task_id, waiting } of board.tasks) {
        assert.deepEqual(waiting, [...new Set(python.waits.filter((wait) => wait.filter.task_id === task_id).map((wait) => wait.identity))], where);
      }
    }
  });

  it("times a task from when it was last ready, through whoever has had it, to whoever finished it", () => {
    const times = (seq) => after(seq).tasks[0].times;
    assert.deepEqual(times(13), { ready_at: at(5), taken_at: at(9), assigned_at: at(13), ended_at: null, finished_by: null }, "handed over");
    assert.deepEqual(times(15), { ready_at: at(15), taken_at: null, assigned_at: null, ended_at: null, finished_by: null }, "put back, as if nobody had taken it");
    assert.deepEqual(times(18), { ready_at: at(15), taken_at: at(17), assigned_at: at(17), ended_at: at(18), finished_by: "ben" });
  });

  it("knows when each agent last wrote or began to wait", () => {
    assert.deepEqual(after(12).members.map((member) => member.last_seen), [at(11), at(12)]);
  });

  it("leaves the log as it was", () => {
    const before = JSON.stringify(log);
    after(log.length);
    assert.equal(JSON.stringify(log), before);
  });
});
