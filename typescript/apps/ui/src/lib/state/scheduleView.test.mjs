// ABOUTME: What the schedules place says about a schedule, and where it draws a row's runs: cadences
// in words, sentences about what is next and when it ends, and the timeline's marks and bands.

import assert from "node:assert/strict";
import { describeSchema } from "@temporalio/agent-kit-client";
import { describe, it } from "vitest";

import { away, axis, byNextRun, cadence, endLine, idleWords, knownZone, nextLine, rate, runLook, sentValues, stamp, strip, took } from "./scheduleView.ts";

const NOW = Date.UTC(2026, 11, 30, 21, 8) / 1000;
const LA = "America/Los_Angeles";
const HOUR = 3600;
const DAY = 24 * HOUR;

const run = (due_at, closed_at, outcome = closed_at === null ? "open" : "finished") => ({ session_id: `run-${due_at}`, due_at, closed_at, outcome });
const schedule = (over = {}) => ({
  schedule_id: "s",
  timing: { kind: "interval", every_seconds: HOUR, offset_seconds: 0 },
  time_zone: LA,
  status: { kind: "scheduled" },
  next_run_at: NOW + 7 * 60,
  past: { runs: [], since: null },
  upcoming: { times: [], until: null },
  ends_at: null,
  runs_left: null,
  last_run_at: null,
  recent_runs: [],
  ...over
});

describe("a schedule in words", () => {
  it("says how often it runs", () => {
    const every = (every_seconds) => cadence({ kind: "interval", every_seconds, offset_seconds: 0 }, LA, LA);
    assert.deepEqual([900, HOUR, 2 * HOUR, DAY, 90].map(every), ["Every 15 minutes", "Every hour", "Every 2 hours", "Every day", "Every 90 seconds"]);
    const days = (list, time = "09:10") => cadence({ kind: "days", days: list, time }, LA, LA);
    assert.equal(days([1, 2, 3, 4, 5]), "Weekdays at 9:10 AM");
    assert.equal(days([0, 1, 2, 3, 4, 5, 6], "00:05"), "Daily at 12:05 AM");
    assert.equal(days([3], "12:00"), "Wednesdays at 12:00 PM");
    assert.equal(days([0, 1, 4]), "Mon, Thu, Sun at 9:10 AM");
  });

  it("names the time zone when it isn't the reader's", () => {
    assert.equal(cadence({ kind: "days", days: [1], time: "09:00" }, "America/New_York", LA), "Mondays at 9:00 AM New York");
    assert.equal(cadence({ kind: "interval", every_seconds: 60, offset_seconds: 0 }, "America/New_York", LA), "Every minute", "an interval has none");
  });

  it("falls back to UTC for a time zone the browser doesn't know", () => {
    assert.equal(knownZone("Etc/Unknown"), "UTC");
    assert.equal(knownZone(LA), LA);
    assert.equal(stamp(NOW, NOW, "Mars/Olympus"), "9:08 PM");
  });

  it("gives today's times alone, and other days' with their date", () => {
    assert.equal(stamp(NOW, NOW, LA), "1:08 PM");
    assert.equal(stamp(NOW + DAY, NOW, LA), "Thu Dec 31, 1:08 PM");
    assert.equal(stamp(NOW + 2 * DAY, NOW, LA), "Fri Jan 1, 2027, 1:08 PM");
    assert.deepEqual([20, 7 * 60, 125 * 60, 11 * HOUR + 60, 3 * DAY].map((s) => away(NOW + s, NOW)), ["now", "7m", "2h 5m", "11h", "3d"]);
  });

  it("says what is next, and what stands in the way", () => {
    assert.equal(nextLine(schedule(), NOW, LA), "Next run at 1:15 PM, in 7m");
    assert.equal(nextLine(schedule({ status: { kind: "skipping", open_run: run(NOW - DAY, null), missed: 3 } }), NOW, LA), "Next try at 1:15 PM");
    assert.equal(nextLine(schedule({ status: { kind: "paused", note: null }, next_run_at: null }), NOW, LA), "Paused. No runs will start until you resume it.");
    assert.equal(nextLine(schedule({ status: { kind: "ended" }, next_run_at: null, recent_runs: [run(NOW - HOUR, NOW)] }), NOW, LA), "No more runs. The last one was 12:08 PM.");
  });

  it("says when it will run out", () => {
    assert.equal(endLine(schedule(), NOW, LA), null);
    assert.equal(endLine(schedule({ runs_left: 6, last_run_at: NOW + DAY }), NOW, LA), "Ends after 6 more runs, around Thu Dec 31");
    assert.equal(endLine(schedule({ runs_left: 1 }), NOW, LA), "Ends after 1 more run");
    /* 11:59 PM in New York is still that day there, though it is 4:59 AM in London. */
    assert.equal(endLine(schedule({ time_zone: "America/New_York", ends_at: Date.UTC(2027, 0, 16, 4, 59, 59) / 1000 }), NOW, "Europe/London"), "Ends Fri Jan 15, 2027");
  });

  it("reads back what a run is sent by its schema's titles, then anything else by its key", () => {
    const fields = describeSchema({ type: "object", properties: { stale_after_hours: { type: "integer", title: "Stale after" }, include_blocked: { type: "boolean", title: "Include blocked" }, then: { type: "string", title: "Then" } } });
    assert.deepEqual(
      sentValues(fields, { stale_after_hours: 24, include_blocked: false, board_id: "release-train" }).map(({ label, value }) => [label, value]),
      [["Stale after", "24"], ["Include blocked", "No"], ["Then", "Not set"], ["Board Id", "release-train"]]
    );
  });

  it("says the small things plainly", () => {
    assert.deepEqual([null, 0, 300, HOUR, 90].map(idleWords), ["Agent’s default", "Never", "After 5 minutes", "After 1 hour", "After 90 seconds"]);
    assert.deepEqual([1, 5, 7, 168].map(rate), ["1 run a week", "5 runs a week", "1 run a day", "24 runs a day"]);
    assert.deepEqual([124, HOUR + 720, 2 * DAY + HOUR].map((s) => took(run(NOW - s, NOW), NOW)), ["2m 04s", "1h 12m", "2d 1h"]);
  });

  it("marks only the run that holds up the rest as still open", () => {
    const open = run(NOW - HOUR, null);
    assert.equal(runLook(open, { kind: "running" }), "running");
    assert.equal(runLook(open, { kind: "skipping", open_run: open, missed: 1 }), "stuck");
    assert.equal(runLook(run(NOW - 9, NOW, "failed"), { kind: "scheduled" }), "failed");
  });

  it("lists the next to run first, and those that won't last", () => {
    const rows = [schedule({ schedule_id: "z", next_run_at: null }), schedule({ schedule_id: "b", next_run_at: 5 }), schedule({ schedule_id: "a", next_run_at: 9 })];
    assert.deepEqual(rows.sort(byNextRun).map((row) => row.schedule_id), ["b", "a", "z"]);
  });
});

describe("a row's timeline", () => {
  const WIDTH = 480;
  const kinds = (marks) => marks.map((mark) => mark.kind);

  it("draws each run as long as it took, left of now, and each time due right of it", () => {
    const marks = strip(schedule({ past: { runs: [run(NOW - 6 * HOUR, NOW - 4 * HOUR), run(NOW - 12 * HOUR, NOW - 12 * HOUR + 60, "failed")], since: NOW - 12 * HOUR }, upcoming: { times: [NOW + 6 * HOUR, NOW + 12 * HOUR], until: NOW + 12 * HOUR } }), NOW, DAY, WIDTH);
    assert.deepEqual(marks, [
      { kind: "run", x: 180, width: 20 },
      { kind: "failed", x: 120, width: 4 },
      { kind: "due-wide", x: 298, width: 5 },
      { kind: "due-wide", x: 358, width: 5 }
    ]);
  });

  it("stretches an open run to now, from the edge when it began before the window", () => {
    const open = run(NOW - 3 * DAY, null);
    assert.deepEqual(strip(schedule({ status: { kind: "skipping", open_run: open, missed: 9 }, past: { runs: [open], since: open.due_at } }), NOW, DAY, WIDTH), [{ kind: "stuck", x: 0, width: 240 }]);
    const fresh = run(NOW - 60, null);
    assert.deepEqual(kinds(strip(schedule({ past: { runs: [fresh], since: fresh.due_at } }), NOW, DAY, WIDTH)), ["open"]);
  });

  it("draws runs too close to tell apart as one band, with failures still on it", () => {
    const runs = Array.from({ length: 90 }, (_, i) => run(NOW - (i + 1) * 900, NOW - (i + 1) * 900 + 60, i === 40 ? "failed" : "finished"));
    const times = Array.from({ length: 90 }, (_, i) => NOW + (i + 1) * 900);
    const marks = strip(schedule({ past: { runs, since: runs.at(-1).due_at }, upcoming: { times, until: times.at(-1) } }), NOW, DAY, WIDTH);
    assert.deepEqual(kinds(marks), ["run-band", "failed", "due-band"]);
    assert.equal(marks[0].x, 15, "from the oldest");
  });

  it("bands runs that go on past the ones listed, all the way to the last", () => {
    const runs = Array.from({ length: 100 }, (_, i) => run(NOW - (i + 1) * 60, NOW - (i + 1) * 60 + 5));
    const times = Array.from({ length: 100 }, (_, i) => NOW + (i + 1) * 60);
    const marks = strip(schedule({ past: { runs, since: NOW - 7 * DAY }, upcoming: { times, until: NOW + 12 * HOUR } }), NOW, DAY, WIDTH);
    assert.equal(marks[0].x, 0);
    assert.ok(Math.abs(marks[1].x + marks[1].width - 360) < 1, "and stops where the schedule does");
  });

  it("keeps every mark inside the row", () => {
    for (const mark of strip(schedule({ past: { runs: [run(NOW - 1, NOW)], since: NOW - 1 }, upcoming: { times: [NOW + DAY], until: NOW + DAY } }), NOW, DAY, WIDTH)) {
      assert.ok(mark.x >= 0 && mark.x + mark.width <= WIDTH, JSON.stringify(mark));
    }
  });

  it("labels a day by its hours and a week by its days", () => {
    assert.deepEqual(axis(NOW, DAY, LA).map(({ text }) => text), ["Tue 1 PM", "1 AM", "Now", "1 AM", "Thu 1 PM"]);
    assert.equal(axis(NOW, 7 * DAY, LA)[0].text, "Wed Dec 23");
  });
});
