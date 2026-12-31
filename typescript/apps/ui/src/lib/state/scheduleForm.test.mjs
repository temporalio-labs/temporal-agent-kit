// ABOUTME: The schedule form's draft: what it starts as, what it sends, and what an edit leaves alone.

import assert from "node:assert/strict";
import { describe, it } from "vitest";

import { createRequest, draftOf, editRequest, newDraft, previewRequest, schedulable, withAgent, withHandler } from "./scheduleForm.ts";

const NOW = Date.UTC(2026, 11, 30, 21) / 1000;
const LA = "America/Los_Angeles";
const object = (properties, required = []) => ({ type: "object", properties, required });
const coordinator = {
  key: "coordinator",
  init_data: { required: true, schema: object({ board_id: { type: "string", title: "Board ID" } }, ["board_id"]) },
  handlers: [
    { name: "ask", input: object({ text: { type: "string" } }, ["text"]) },
    { name: "sweep", input: object({ hours: { type: "integer", default: 24 }, blocked: { type: "boolean", default: true }, note: { type: "string", default: "x" }, extra: { title: "Extra" } }, ["hours"]) }
  ]
};
const triager = { key: "triager", init_data: { required: false, schema: object({ team: { type: "string" } }) }, handlers: [{ name: "ask", input: object({ text: { type: "string" } }, ["text"]) }] };

const filled = () => ({ ...newDraft(coordinator, LA, NOW), id: " stuck-tasks ", init: { board_id: "release-train" }, message: { text: "Look" } });
const detail = (over = {}) => ({
  schedule_id: "kept",
  agent: "coordinator",
  timing: { kind: "interval", every_seconds: 5400, offset_seconds: 600 },
  time_zone: LA,
  overlap: "skip",
  runs_left: null,
  ends_at: null,
  start: { kind: "readable", init_data: { board_id: "b" }, first_message: { handler: "sweep", payload: { hours: 6 } }, close_after_idle_seconds: 90 },
  ...over
});

describe("a new schedule", () => {
  it("sends what the form says", () => {
    assert.deepEqual(createRequest(filled(), coordinator).request, {
      schedule_id: "stuck-tasks",
      agent: "coordinator",
      init_data: { board_id: "release-train" },
      first_message: { handler: "ask", payload: { text: "Look" } },
      overlap: "skip",
      close_after_idle_seconds: 300,
      timing: { kind: "days", days: [1, 2, 3, 4, 5], time: "09:00" },
      time_zone: LA,
      ends: { kind: "never" }
    });
    const other = { ...filled(), idle: "default", timing: "interval", every: "3", unit: "3600", ends: "runs", runs: "4" };
    const { request } = createRequest(other, coordinator);
    assert.equal(request.close_after_idle_seconds, null);
    assert.deepEqual([request.timing, request.ends], [{ kind: "interval", every_seconds: 10800, offset_seconds: 0 }, { kind: "runs", runs: 4 }]);
  });

  it("marks the fields its schemas require, and says what else is missing", () => {
    const { problems } = createRequest({ ...newDraft(coordinator, LA, NOW), days: [], ends: "runs", runs: "0" }, coordinator);
    assert.deepEqual(Object.keys(problems.init), ["board_id"]);
    assert.deepEqual(Object.keys(problems.message), ["text"]);
    assert.deepEqual(problems.messages, ["Name the schedule", "Pick at least one day", "Set a number of runs, at least 1", "Fix the 2 marked fields"]);
  });

  it("sends optional init data only when asked to", () => {
    const draft = { ...newDraft(triager, LA, NOW), id: "t", message: { text: "x" }, init: { team: "ops" } };
    assert.equal(createRequest(draft, triager).request.init_data, null);
    assert.deepEqual(createRequest({ ...draft, sendInit: true }, triager).request.init_data, { team: "ops" });
  });

  it("starts the message over for another handler or agent, and keeps when it runs", () => {
    const swept = withHandler({ ...filled(), time: "17:45" }, coordinator, "sweep");
    assert.deepEqual([swept.handler, swept.message.hours, swept.init.board_id, swept.time], ["sweep", 24, "release-train", "17:45"]);
    const moved = withAgent(swept, triager);
    assert.deepEqual([moved.agent, moved.handler, moved.sendInit, moved.time], ["triager", "ask", false, "17:45"]);
  });

  it("asks for a preview only once it says a time", () => {
    assert.deepEqual(previewRequest(filled()).timing, { kind: "days", days: [1, 2, 3, 4, 5], time: "09:00" });
    assert.equal(previewRequest({ ...filled(), timing: "interval", every: "" }), null);
    assert.equal(previewRequest({ ...filled(), timing: "cron", cron: " " }), null);
  });

  it("offers only agents it can draw a form for", () => {
    assert.deepEqual(schedulable([coordinator, { ...triager, retired: true }, { key: "bare", handlers: null }]).map((a) => a.key), ["coordinator"]);
  });
});

describe("editing a schedule", () => {
  it("changes nothing when nothing was changed", () => {
    const was = draftOf(detail(), coordinator, LA, NOW);
    assert.deepEqual([was.every, was.unit, was.idle, was.message.note, was.message.blocked], ["90", "60", "90", "", true], "a value left out reads as left out");
    const { request } = editRequest(was, was, coordinator);
    assert.deepEqual([request.when, request.ends], [null, null]);
    assert.deepEqual(request.first_message, { handler: "sweep", payload: { hours: 6, blocked: true } });
    assert.equal(request.close_after_idle_seconds, 90);
  });

  it("sends a new timing with the offset it had, and an end only when that changed", () => {
    const was = draftOf(detail({ runs_left: 3 }), coordinator, LA, NOW);
    assert.deepEqual([was.ends, was.runs], ["runs", "3"]);
    assert.deepEqual(editRequest({ ...was, every: "120" }, was, coordinator).request.when, { timing: { kind: "interval", every_seconds: 7200, offset_seconds: 600 }, time_zone: LA });
    assert.equal(editRequest({ ...was, every: "120" }, was, coordinator).request.ends, null, "runs may have started since");
    assert.deepEqual(editRequest({ ...was, runs: "9" }, was, coordinator).request.ends, { kind: "runs", runs: 9 });
    assert.deepEqual(editRequest({ ...was, ends: "never" }, was, coordinator).request.ends, { kind: "never" });
  });

  it("keeps a timing the form can't show until another is picked", () => {
    const was = draftOf(detail({ timing: { kind: "other" } }), coordinator, LA, NOW);
    assert.equal(was.timing, "kept");
    assert.equal(editRequest(was, was, coordinator).request.when, null);
    assert.equal(editRequest({ ...was, timing: "days" }, was, coordinator).request.when.timing.kind, "days");
  });

  it("can be saved after its runs are used up", () => {
    const was = draftOf(detail({ runs_left: 0 }), coordinator, LA, NOW);
    assert.equal(editRequest(was, was, coordinator).request.ends, null);
  });

  it("reads its last day in its own time zone", () => {
    const ends_at = Date.UTC(2027, 0, 16, 4, 59, 59) / 1000;
    assert.equal(draftOf(detail({ ends_at, time_zone: "America/New_York" }), coordinator, "Asia/Tokyo", NOW).lastDay, "2027-01-15");
  });

  it("shows a value of any shape as JSON, and sends the same one back", () => {
    const start = { ...detail().start, first_message: { handler: "sweep", payload: { hours: 1, blocked: false, extra: { a: [1] } } } };
    const was = draftOf(detail({ start }), coordinator, LA, NOW);
    assert.deepEqual(editRequest(was, was, coordinator).request.first_message.payload, start.first_message.payload);
  });

  it("leaves a schedule with no first message without one", () => {
    const was = draftOf(detail({ start: { ...detail().start, first_message: null } }), coordinator, LA, NOW);
    assert.equal(editRequest(was, was, coordinator).request.first_message, null);
  });
});
