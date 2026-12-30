// ABOUTME: The schedules place's store: the list and the open schedule, what a change shows before
// Temporal's list catches up, and that a slow read never undoes one.

import assert from "node:assert/strict";
import { afterEach, beforeEach, describe, it, vi } from "vitest";

import { MockSchedules } from "$lib/mock/schedulesScenario.ts";
import { schedules } from "./schedules.svelte.ts";

const NOW = Date.UTC(2026, 11, 30, 21, 8);
const seconds = () => Date.now() / 1000;
let fixture;
let stop;
let api;
const settle = () => vi.advanceTimersByTimeAsync(0);
const row = (id) => schedules.rows.find((schedule) => schedule.schedule_id === id);

beforeEach(async () => {
  vi.useFakeTimers({ now: NOW });
  fixture = new MockSchedules(() => [{ key: "a", label: "Agent A", task_queue: "q", handlers: [] }], NOW / 1000);
  api = {
    listSchedules: vi.fn(async () => fixture.list(seconds())),
    getSchedule: vi.fn(async (id) => fixture.get(id, seconds())),
    pauseSchedule: async (id, note) => fixture.pause(id, note, seconds()),
    resumeSchedule: async (id) => fixture.resume(id, seconds()),
    runScheduleNow: async (id) => fixture.run(id, seconds()),
    createSchedule: async (request) => fixture.create(request, seconds()),
    deleteSchedule: async (id) => fixture.delete(id),
    closeSession: async (id) => fixture.close(id, seconds())
  };
  Object.assign(schedules, { list: null, detail: null, selected: null, gone: false, filter: "all", actionError: null, listError: null, pauseNote: null });
  stop = schedules.watch(api);
  await settle();
});

afterEach(() => {
  stop();
  vi.useRealTimers();
});

describe("the schedules store", () => {
  it("opens the next to run, and reads both again while it is on screen", async () => {
    assert.equal(schedules.selected, schedules.rows[0].schedule_id);
    assert.equal(schedules.detail.schedule_id, schedules.selected);
    await vi.advanceTimersByTimeAsync(15_000);
    assert.equal(api.listSchedules.mock.calls.length, 2);
    stop();
    await vi.advanceTimersByTimeAsync(60_000);
    assert.equal(api.listSchedules.mock.calls.length, 2, "nothing is read once it is left");
  });

  it("filters by what needs a look", () => {
    schedules.filter = "look";
    assert.deepEqual(schedules.shown.map((s) => s.schedule_id).sort(), ["dependency-bumps", "release-blockers"]);
  });

  it("shows a pause in the list while Temporal's list still trails it", async () => {
    const before = fixture.list(seconds());
    schedules.open("docs-links");
    await settle();
    assert.equal(await schedules.pause("  Moving house. "), true);
    assert.deepEqual(schedules.detail.status, { kind: "paused", note: "Moving house." });
    api.listSchedules.mockImplementation(async () => before);
    schedules.open("support-inbox");
    await schedules.loadList();
    assert.equal(row("docs-links").status.kind, "paused");
    api.listSchedules.mockImplementation(async () => fixture.list(seconds()));
    await vi.advanceTimersByTimeAsync(15_000);
    assert.equal(row("docs-links").status.kind, "paused", "and once it has caught up");
  });

  it("does not let a read begun before a change undo it", async () => {
    schedules.open("docs-links");
    await settle();
    let answer;
    const stale = fixture.get("docs-links", seconds());
    api.getSchedule.mockImplementationOnce(() => new Promise((resolve) => (answer = () => resolve(stale))));
    const reading = schedules.loadDetail();
    await schedules.pause("");
    answer();
    await reading;
    assert.equal(schedules.detail.status.kind, "paused");
  });

  it("takes a deleted schedule out at once and opens another", async () => {
    schedules.open("docs-links");
    await settle();
    const before = fixture.list(seconds());
    api.listSchedules.mockImplementation(async () => before);
    assert.equal(await schedules.remove(), true);
    await schedules.loadList();
    assert.equal(row("docs-links"), undefined);
    assert.ok(schedules.selected && schedules.selected !== "docs-links");
  });

  it("opens a created schedule, whatever filter was on", async () => {
    schedules.filter = "paused";
    await schedules.create({ schedule_id: "new-one", agent: "a", init_data: null, first_message: null, overlap: "skip", close_after_idle_seconds: 300, timing: { kind: "interval", every_seconds: 60, offset_seconds: 0 }, time_zone: "UTC", ends: { kind: "never" } });
    assert.equal(schedules.selected, "new-one");
    assert.ok(schedules.shown.some((s) => s.schedule_id === "new-one"));
  });

  it("closes a stuck run without changing the schedule, then shows it moving again", async () => {
    schedules.open("release-blockers");
    await settle();
    assert.equal(schedules.detail.status.kind, "skipping");
    await schedules.closeRun(schedules.detail.status.open_run.session_id);
    await vi.advanceTimersByTimeAsync(1_500);
    assert.equal(schedules.detail.status.kind, "scheduled");
  });

  it("says why a change failed, and that a schedule is gone", async () => {
    schedules.open("docs-links");
    await settle();
    api.resumeSchedule = async () => {
      throw new Error("Temporal is away");
    };
    assert.equal(await schedules.resume(), false);
    assert.equal(schedules.actionError, "Temporal is away");
    assert.equal(schedules.acting, null);
    fixture.delete("docs-links");
    await schedules.loadDetail();
    assert.equal(schedules.gone, true);
  });
});
