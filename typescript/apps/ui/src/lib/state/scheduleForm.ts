// The schedule form as the console asks for it: an agent, the init data and first message its
// schemas describe, and when it runs, checked and turned into the requests `/api/schedules` takes.
// Pure, so it can be tested without a DOM.

import type { AgentDescriptor, CreateScheduleRequest, EditScheduleRequest, FormTiming, JsonRecord, ScheduleDetail, ScheduledStart, ScheduleEnds, ScheduleOverlap, SchedulePreviewRequest } from "$lib/api/types";
import { buildPayload, emptyValues, validate, type SchemaField } from "@temporalio/agent-kit-client";
import { handlerFields, initFields } from "./experimentForm";
import { knownZone } from "./scheduleView";

/** `kept` leaves a timing the form can't show as it is. */
export type TimingKind = FormTiming["kind"] | "kept";

export interface ScheduleDraft {
  agent: string;
  id: string;
  /** Send init data. Always when the agent requires it. */
  sendInit: boolean;
  init: Record<string, unknown>;
  /** Empty when a run starts with no message. */
  handler: string;
  message: Record<string, unknown>;
  timing: TimingKind;
  every: string;
  /** The unit `every` counts, in seconds. */
  unit: string;
  offset: number;
  days: number[];
  time: string;
  cron: string;
  zone: string;
  ends: ScheduleEnds["kind"];
  lastDay: string;
  runs: string;
  overlap: ScheduleOverlap;
  /** Seconds, or "default" for the agent's own. */
  idle: string;
}

export const UNITS = [
  { value: "60", label: "minutes" },
  { value: "3600", label: "hours" },
  { value: "86400", label: "days" }
];

/** Agents a schedule can be written for: ones whose handlers are known, so there is a form to draw. */
export const schedulable = (agents: readonly AgentDescriptor[]) => agents.filter((agent) => !agent.retired && (agent.handlers?.length ?? 0) > 0);

const handlerNamed = (agent: AgentDescriptor | undefined, name: string) => agent?.handlers?.find((handler) => handler.name === name);
export const messageFields = (agent: AgentDescriptor | undefined, handler: string) => handlerFields(handlerNamed(agent, handler));

/** The day `t` falls on in `zone`, as a date input holds it. */
export function dateIn(t: number, zone: string): string {
  const parts = new Intl.DateTimeFormat("en-US", { timeZone: knownZone(zone), year: "numeric", month: "2-digit", day: "2-digit" }).formatToParts(t * 1000);
  const part = (type: string) => parts.find((p) => p.type === type)!.value;
  return `${part("year").padStart(4, "0")}-${part("month")}-${part("day")}`;
}

export function newDraft(agent: AgentDescriptor | undefined, zone: string, now: number): ScheduleDraft {
  return {
    ...startOf(agent),
    id: "",
    timing: "days",
    every: "2",
    unit: "3600",
    offset: 0,
    days: [1, 2, 3, 4, 5],
    time: "09:00",
    cron: "0 9 * * 1-5",
    zone,
    ends: "never",
    lastDay: dateIn(now + 14 * 86400, zone),
    runs: "10",
    overlap: "skip",
    idle: "300"
  };
}

/** What the draft starts, blank for `agent`. */
function startOf(agent: AgentDescriptor | undefined): Pick<ScheduleDraft, "agent" | "sendInit" | "init" | "handler" | "message"> {
  const handler = agent?.handlers?.[0]?.name ?? "";
  return {
    agent: agent?.key ?? "",
    sendInit: agent?.init_data?.required === true,
    init: emptyValues(initFields(agent)),
    handler,
    message: emptyValues(messageFields(agent, handler))
  };
}

export const withAgent = (draft: ScheduleDraft, agent: AgentDescriptor | undefined): ScheduleDraft => ({ ...draft, ...startOf(agent) });
export const withHandler = (draft: ScheduleDraft, agent: AgentDescriptor | undefined, handler: string): ScheduleDraft => ({
  ...draft,
  handler,
  message: emptyValues(messageFields(agent, handler))
});

/** A payload as the form holds it, which `buildPayload` turns back into the same one. */
export function formValues(fields: readonly SchemaField[], payload: JsonRecord): Record<string, unknown> {
  return Object.fromEntries(fields.map((field) => [field.name, field.name in payload ? formValue(field, payload[field.name]) : blankOf(field)]));
}

/* Left out of the payload, so shown as left out: only a checkbox can't be, and takes its default. */
function blankOf(field: SchemaField): unknown {
  if (field.kind === "boolean") return field.default === true;
  if (field.kind === "object") return formValues(field.fields ?? [], {});
  return field.kind === "array" ? [] : "";
}

function formValue(field: SchemaField, value: unknown): unknown {
  if (value === null || value === undefined) return blankOf(field);
  if (field.kind === "json") return JSON.stringify(value, null, 2);
  if (field.kind === "object") return formValues(field.fields ?? [], value as JsonRecord);
  if (field.kind === "array") {
    const { item } = field;
    return Array.isArray(value) ? value.map((entry) => (item ? formValue(item, entry) : entry)) : [];
  }
  return field.kind === "boolean" ? value === true : value;
}

export function draftOf(schedule: ScheduleDetail, agent: AgentDescriptor | undefined, zone: string, now: number): ScheduleDraft {
  const blank = newDraft(agent, zone, now);
  const { timing, start } = schedule;
  const draft: ScheduleDraft = { ...blank, id: schedule.schedule_id, timing: timing.kind === "other" ? "kept" : timing.kind, zone: schedule.time_zone, overlap: schedule.overlap };
  if (timing.kind === "interval") {
    const unit = ["86400", "3600", "60"].find((size) => timing.every_seconds % Number(size) === 0) ?? "1";
    Object.assign(draft, { unit, every: String(timing.every_seconds / Number(unit)), offset: timing.offset_seconds });
  } else if (timing.kind === "days") Object.assign(draft, { days: timing.days, time: timing.time });
  else if (timing.kind === "cron") draft.cron = timing.expression;
  if (schedule.runs_left !== null) Object.assign(draft, { ends: "runs", runs: String(schedule.runs_left) });
  else if (schedule.ends_at !== null) Object.assign(draft, { ends: "date", lastDay: dateIn(schedule.ends_at, schedule.time_zone) });
  if (start.kind === "readable") {
    const handler = start.first_message?.handler ?? "";
    Object.assign(draft, {
      sendInit: start.init_data !== null || agent?.init_data?.required === true,
      init: start.init_data ? formValues(initFields(agent), start.init_data) : blank.init,
      handler,
      message: formValues(messageFields(agent, handler), start.first_message?.payload ?? {}),
      idle: start.close_after_idle_seconds === null ? "default" : String(start.close_after_idle_seconds)
    });
  }
  return draft;
}

const wholeAtLeastOne = (text: string) => /^\s*\d+\s*$/.test(text) && Number(text) >= 1;

function timingOf(draft: ScheduleDraft): FormTiming | null {
  switch (draft.timing) {
    case "interval": {
      if (!wholeAtLeastOne(draft.every)) return null;
      const every = Number(draft.every) * Number(draft.unit);
      return { kind: "interval", every_seconds: every, offset_seconds: draft.offset < every ? draft.offset : 0 };
    }
    case "days":
      return draft.days.length && /^\d\d:\d\d$/.test(draft.time) ? { kind: "days", days: [...draft.days].sort(), time: draft.time } : null;
    case "cron":
      return draft.cron.trim() ? { kind: "cron", expression: draft.cron.trim() } : null;
    case "kept":
      return null;
  }
}

function endsOf(draft: ScheduleDraft): ScheduleEnds | null {
  if (draft.ends === "never") return { kind: "never" };
  if (draft.ends === "date") return /^\d{4}-\d\d-\d\d$/.test(draft.lastDay) ? { kind: "date", last_day: draft.lastDay } : null;
  return wholeAtLeastOne(draft.runs) ? { kind: "runs", runs: Number(draft.runs) } : null;
}

/** What to ask the server for the draft's next runs, or null while it says no time. */
export function previewRequest(draft: ScheduleDraft): SchedulePreviewRequest | null {
  const timing = timingOf(draft);
  const ends = endsOf(draft);
  return timing && ends ? { timing, time_zone: draft.zone, ends } : null;
}

export interface ScheduleProblems {
  /** What keeps the draft from being saved, each in a sentence. */
  messages: string[];
  /** Field problems, keyed by field path as SchemaForm shows them. */
  init: Record<string, string>;
  message: Record<string, string>;
}

function startRequest(draft: ScheduleDraft, agent: AgentDescriptor | undefined): { start: ScheduledStart } | { problems: ScheduleProblems } {
  const problems: ScheduleProblems = { messages: [], init: {}, message: {} };
  if (!agent) problems.messages.push("Pick an agent");
  const init = draft.sendInit && agent?.init_data ? initFields(agent) : null;
  const message = draft.handler ? messageFields(agent, draft.handler) : null;
  if (init) problems.init = validate(init, draft.init);
  if (message) problems.message = validate(message, draft.message);
  const wrong = Object.keys(problems.init).length + Object.keys(problems.message).length;
  if (wrong) problems.messages.push(wrong === 1 ? "Fix the marked field" : `Fix the ${wrong} marked fields`);
  if (problems.messages.length) return { problems };
  return {
    start: {
      agent: draft.agent,
      init_data: init ? buildPayload(init, draft.init) : null,
      first_message: message ? { handler: draft.handler, payload: buildPayload(message, draft.message) } : null,
      overlap: draft.overlap,
      close_after_idle_seconds: draft.idle === "default" ? null : Number(draft.idle)
    }
  };
}

const merged = (problems: ScheduleProblems | null, messages: string[]): { problems: ScheduleProblems } => ({
  problems: { init: problems?.init ?? {}, message: problems?.message ?? {}, messages: [...messages, ...(problems?.messages ?? [])] }
});

function timeProblems(draft: ScheduleDraft): string[] {
  const messages = [];
  if (draft.timing !== "kept" && !timingOf(draft)) messages.push(draft.timing === "days" && !draft.days.length ? "Pick at least one day" : "Set when it runs");
  if (!endsOf(draft)) messages.push(draft.ends === "date" ? "Set its last day" : "Set a number of runs, at least 1");
  return messages;
}

export function createRequest(draft: ScheduleDraft, agent: AgentDescriptor | undefined): { request: CreateScheduleRequest } | { problems: ScheduleProblems } {
  const checked = startRequest(draft, agent);
  const messages = [...(draft.id.trim() ? [] : ["Name the schedule"]), ...timeProblems(draft)];
  const timing = timingOf(draft);
  const ends = endsOf(draft);
  if ("problems" in checked || messages.length || !timing || !ends) return merged("problems" in checked ? checked.problems : null, messages);
  return { request: { ...checked.start, schedule_id: draft.id.trim(), timing, time_zone: draft.zone, ends } };
}

/** The changes from `was`, the draft as it opened. Timing and end stay untouched unless the reader
    changed them, so runs that start while the form is open still count. */
export function editRequest(draft: ScheduleDraft, was: ScheduleDraft, agent: AgentDescriptor | undefined): { request: EditScheduleRequest } | { problems: ScheduleProblems } {
  const checked = startRequest(draft, agent);
  const differs = (...keys: (keyof ScheduleDraft)[]) => keys.some((key) => JSON.stringify(draft[key]) !== JSON.stringify(was[key]));
  const retimed = differs("timing", "zone", ...(({ interval: ["every", "unit"], days: ["days", "time"], cron: ["cron"], kept: [] }) as const)[draft.timing]);
  const ending = differs("ends", ...(({ never: [], date: ["lastDay"], runs: ["runs"] }) as const)[draft.ends]);
  const messages = [...(retimed ? timeProblems({ ...draft, ends: "never" }) : []), ...(ending ? timeProblems({ ...draft, timing: "kept" }) : [])];
  if ("problems" in checked || messages.length) return merged("problems" in checked ? checked.problems : null, messages);
  const timing = retimed ? timingOf(draft) : null;
  return { request: { ...checked.start, when: timing && { timing, time_zone: draft.zone }, ends: ending ? endsOf(draft) : null } };
}
