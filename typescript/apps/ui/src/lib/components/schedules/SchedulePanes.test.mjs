// ABOUTME: Renders the schedules place on made-up schedules in every state: the list with its
// timelines, the open schedule, and the form a new or existing one is written in.

import assert from "node:assert/strict";
import { render } from "svelte/server";
import { beforeEach, describe, it } from "vitest";

import { MockSchedules } from "$lib/mock/schedulesScenario.ts";
import { schedules } from "$lib/state/schedules.svelte.ts";
import ScheduleDialog from "./ScheduleDialog.svelte";
import SchedulePane from "./SchedulePane.svelte";
import SchedulesPane from "./SchedulesPane.svelte";

const NOW = Date.UTC(2026, 11, 30, 21, 8) / 1000;
const object = (properties, required = []) => ({ type: "object", properties, required });
const agents = [
  {
    key: "coordinator",
    label: "Board coordinator",
    task_queue: "agents",
    init_data: { required: true, schema: object({ board_id: { type: "string", title: "Board ID" } }, ["board_id"]) },
    handlers: [
      { name: "ask", description: "Send a `message` in plain text.", input: object({ text: { type: "string", title: "Text" } }, ["text"]) },
      { name: "sweep", description: "", input: object({ hours: { type: "integer", title: "Stale after hours" } }) }
    ]
  }
];
const text = (body) => body.replace(/<!--.*?-->/g, "").replace(/<style[\s\S]*?<\/style>/g, "").replace(/<[^>]+>/g, " ").replace(/\s+/g, " ");
const html = (component, props) => render(component, { props: { agents, onOpenSession() {}, ...props } }).body;
const pane = () => text(html(SchedulePane));
const form = (editing = null) => html(ScheduleDialog, { editing, preview: async () => ({}), onClose() {} });
let fixture;
const open = (id) => {
  schedules.selected = id;
  schedules.detail = fixture.get(id, NOW);
};

beforeEach(() => {
  fixture = new MockSchedules(() => agents, NOW);
  Object.assign(schedules, { list: fixture.list(NOW), now: NOW, detail: null, selected: null, gone: false, filter: "all", window: "day", listError: null, detailError: null, actionError: null, pauseNote: null, confirmingDelete: false });
});

describe("the schedules list", () => {
  it("gives each schedule its agent, cadence, timeline and status, the next to run first", () => {
    const body = html(SchedulesPane);
    const words = text(body);
    assert.match(words, /All 11 .*Needs a look 2 .*Paused 1 Ended 1/);
    assert.match(words, /board-coordinator Board coordinator Every 15 minutes 7m Scheduled/);
    assert.match(words, /release-blockers .*Every hour .*Skipping/);
    assert.ok(body.match(/<svg class="strip/g).length >= 11);
    assert.match(body, /class="run-band/, "a run every 15 minutes is a band");
    assert.match(body, /class="stuck/);
    assert.match(words, /Now/);
  });

  it("narrows to a status, and says when none match", () => {
    schedules.filter = "paused";
    assert.match(text(html(SchedulesPane)), /stale-issues .* – Paused/);
    schedules.list = { ...schedules.list, schedules: schedules.list.schedules.filter((s) => s.status.kind !== "paused") };
    assert.match(text(html(SchedulesPane)), /No schedules match/);
  });

  it("says when some schedules or runs are missing from it", () => {
    schedules.list = { ...schedules.list, truncated: true, runs_since: NOW - 3600 };
    assert.match(text(html(SchedulesPane)), /some may be missing here\. .*too many runs to draw them all/);
  });

  it("says there are none yet", () => {
    schedules.list = { ...schedules.list, schedules: [] };
    assert.match(text(html(SchedulesPane)), /No schedules yet .*New schedule/);
  });
});

describe("the open schedule", () => {
  it("shows init data apart from the first message, then its settings and runs", () => {
    open("board-coordinator");
    const words = pane();
    assert.match(words, /Every 15 minutes Next run at .*, in 7m/);
    assert.match(words, /Init data Board ID release-train .*First message Handler ask Text Find tasks nobody has touched/);
    for (const [label, value] of [["Agent", "Board coordinator"], ["Task queue", "agents"], ["If still running", "Skip the new run"], ["Closes when idle", "After 5 minutes"]]) assert.ok(words.includes(`${label} ${value}`), label);
    assert.match(words, /Created .* Last changed .* Time zone .* Recent runs .*Finished/);
  });

  it("explains a run that holds up the rest, and keeps closing it apart from the idle timeout", () => {
    open("release-blockers");
    assert.match(pane(), /run is still open, so the \d+ runs since were skipped\. .*Open session Close session Set idle timeout .*Still open/);
  });

  it("says when it runs out, and when Temporal removes one that has", () => {
    open("flaky-tests");
    assert.match(pane(), /Ends after 6 more runs, around/);
    open("launch-week");
    assert.match(pane(), /Ended .*No more runs\. The last one was .*Temporal will remove this schedule around .*To keep it, pause it or change when it ends/);
  });

  it("shows a paused schedule's note, and only then", () => {
    open("stale-issues");
    assert.match(pane(), /Resume .*Paused\. No runs will start until you resume it\. Note Off until the new issue labels/);
    schedules.detail = fixture.resume("stale-issues", NOW);
    assert.doesNotMatch(pane(), /Note Off until/);
  });

  it("asks before deleting, and offers a pause instead", () => {
    open("docs-links");
    schedules.confirmingDelete = true;
    assert.match(pane(), /Delete this schedule\? docs-links .*past sessions stay in the sessions list\. Pause instead Cancel Delete schedule/);
    open("stale-issues");
    assert.doesNotMatch(pane(), /Pause instead/);
  });

  it("can't be edited when its agent has no schema or its start can't be read", () => {
    open("docs-links");
    const edit = (body) => body.match(/<button[^>]*>(?:<!--.*?-->|\s|<span[^>]*>)*Edit/)[0];
    assert.doesNotMatch(edit(html(SchedulePane)), /disabled/);
    assert.match(edit(html(SchedulePane, { agents: [{ ...agents[0], handlers: null }] })), /disabled/);
    schedules.detail = { ...schedules.detail, start: { kind: "unreadable" } };
    assert.match(edit(html(SchedulePane)), /disabled/);
    assert.match(pane(), /what it sends the agent can’t be shown/);
  });

  it("draws what an agent or person wrote as text", () => {
    open("docs-links");
    schedules.detail = { ...schedules.detail, start: { ...schedules.detail.start, first_message: { handler: "ask", payload: { text: "<img src=x onerror=alert(1)>" } } } };
    assert.doesNotMatch(html(SchedulePane), /<img/);
  });

  it("says when it is gone", () => {
    schedules.selected = "docs-links";
    schedules.gone = true;
    assert.match(pane(), /This schedule is gone/);
  });
});

describe("the schedule form", () => {
  it("draws the agent's own init data and handler fields", () => {
    const words = text(form());
    assert.match(words, /New schedule .*What to start .*Init data Board ID .*First message Handler .*Send a message in plain text\. Text .*When .*Ends .*Next runs .*If the last run is still open .*Close when idle for .*Create schedule/);
    assert.doesNotMatch(words, /Start them all afterwards/, "a rare setting is offered only where it is set");
  });

  it("opens on the schedule being edited, whose ID can't change", () => {
    open("flaky-tests");
    const body = form(schedules.detail);
    assert.match(text(body), /Edit schedule .*Runs left .*Save changes/);
    assert.match(body, /<input[^>]*value="flaky-tests"[^>]*disabled/);
  });

  it("warns that a run nothing closes would hold up every later one", () => {
    open("flaky-tests");
    const start = (close_after_idle_seconds) => ({ ...schedules.detail, start: { ...schedules.detail.start, close_after_idle_seconds } });
    assert.match(text(form(start(0))), /every run after it would be skipped/);
    assert.match(text(form(start(null))), /If the agent’s code sets no default/);
  });

  it("says why there is nothing to schedule", () => {
    assert.match(text(html(ScheduleDialog, { agents: [], editing: null, preview: async () => ({}), onClose() {} })), /No registered agent declares its handlers/);
  });
});
