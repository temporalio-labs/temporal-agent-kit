// What the schedules place says and draws about a schedule: when it runs in words, its status, and
// the marks of its row's timeline. Pure, so it can be tested without a DOM. Times are seconds since
// the epoch, shown in the reader's time zone unless one is passed.

import type { JsonRecord, ScheduleDetail, ScheduledRun, ScheduleOverlap, ScheduleStatus, ScheduleSummary, ScheduleTiming } from "$lib/api/types";
import { fieldTitle, type SchemaField } from "@temporalio/agent-kit-client";

const MINUTE = 60;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;

export const DAY_NAMES = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"] as const;
/** The days in the order a week is read. */
export const WEEK = [1, 2, 3, 4, 5, 6, 0] as const;

/* --- Times --- */

/** `zone`, or UTC when this browser has no such time zone. */
export function knownZone(zone: string): string {
  try {
    return new Intl.DateTimeFormat("en-US", { timeZone: zone }) && zone;
  } catch {
    return "UTC";
  }
}

/* A browser that can't tell where it is says "Etc/Unknown", which it then refuses. */
export const localZone = () => knownZone(Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC");

/* Making a format is slow, and a list draws hundreds of times. */
const formats = new Map<string, Intl.DateTimeFormat>();
function format(t: number, zone: string | undefined, options: Intl.DateTimeFormatOptions): string {
  const key = JSON.stringify([zone, options]);
  let made = formats.get(key);
  if (!made) formats.set(key, (made = new Intl.DateTimeFormat("en-US", { ...options, timeZone: zone && knownZone(zone) })));
  /* Some engines put a narrow space before AM and PM. */
  return made.format(t * 1000).replace(/\u202f/g, " ");
}

export const clock = (t: number, zone?: string) => format(t, zone, { hour: "numeric", minute: "2-digit" });
const yearOf = (t: number, zone?: string) => format(t, zone, { year: "numeric" });

/** "Wed Dec 30", with its year when that isn't this one. */
export function day(t: number, now: number, zone?: string): string {
  const name = format(t, zone, { weekday: "short", month: "short", day: "numeric" }).replace(",", "");
  return yearOf(t, zone) === yearOf(now, zone) ? name : `${name}, ${yearOf(t, zone)}`;
}

/** The time today, or the day and time. */
export function stamp(t: number, now: number, zone?: string): string {
  const today = format(t, zone, { dateStyle: "short" }) === format(now, zone, { dateStyle: "short" });
  return today ? clock(t, zone) : `${day(t, now, zone)}, ${clock(t, zone)}`;
}

/** How long until `t`: "15m", "2h 5m", "3d". */
export function away(t: number, now: number): string {
  const minutes = Math.max(0, Math.round((t - now) / MINUTE));
  if (minutes < 1) return "now";
  if (minutes < 60) return `${minutes}m`;
  if (minutes >= 24 * 60) return `${Math.round(minutes / (24 * 60))}d`;
  const over = minutes % 60;
  return `${Math.floor(minutes / 60)}h${over && minutes < 600 ? ` ${over}m` : ""}`;
}

/** How long a run took: "2m 04s", "1h 12m". */
export function took(run: ScheduledRun, now: number): string {
  const seconds = Math.max(0, Math.round((run.closed_at ?? now) - run.due_at));
  if (seconds >= DAY) return `${Math.floor(seconds / DAY)}d ${Math.floor((seconds % DAY) / HOUR)}h`;
  if (seconds >= HOUR) return `${Math.floor(seconds / HOUR)}h ${Math.floor((seconds % HOUR) / MINUTE)}m`;
  return `${Math.floor(seconds / MINUTE)}m ${String(seconds % MINUTE).padStart(2, "0")}s`;
}

/* --- When it runs --- */

function clockWords(time: string): string {
  const [hour, minute] = time.split(":").map(Number);
  return `${hour % 12 || 12}:${String(minute).padStart(2, "0")} ${hour < 12 ? "AM" : "PM"}`;
}

function daysWords(days: readonly number[]): string {
  const key = [...days].sort().join();
  if (days.length === 7) return "Daily";
  if (key === "1,2,3,4,5") return "Weekdays";
  if (key === "0,6") return "Weekends";
  if (days.length === 1) return `${DAY_NAMES[days[0]]}s`;
  return WEEK.filter((d) => days.includes(d)).map((d) => DAY_NAMES[d].slice(0, 3)).join(", ");
}

/** When a schedule runs, in words. A time of day names its time zone when that isn't the reader's. */
export function cadence(timing: ScheduleTiming, zone: string, reader: string = localZone()): string {
  const elsewhere = zone === reader ? "" : ` ${zoneName(zone)}`;
  switch (timing.kind) {
    case "interval": {
      const [unit, name] = ([[DAY, "day"], [HOUR, "hour"], [MINUTE, "minute"], [1, "second"]] as const).find(([size]) => timing.every_seconds % size === 0)!;
      const count = timing.every_seconds / unit;
      return count === 1 ? `Every ${name}` : `Every ${count.toLocaleString("en-US")} ${name}s`;
    }
    case "days":
      return `${daysWords(timing.days)} at ${clockWords(timing.time)}${elsewhere}`;
    case "cron":
      return `Cron ${timing.expression}${elsewhere}`;
    case "other":
      return "Custom timing";
  }
}

/** "America/Los_Angeles" as "Los Angeles". */
export const zoneName = (zone: string) => (zone.split("/").at(-1) ?? zone).replaceAll("_", " ");

/** How often that is. */
export function rate(runsAWeek: number): string {
  if (runsAWeek < 7) return `${runsAWeek} ${runsAWeek === 1 ? "run" : "runs"} a week`;
  const daily = Math.round(runsAWeek / 7);
  return `${daily.toLocaleString("en-US")} ${daily === 1 ? "run" : "runs"} a day`;
}

/* --- Its status --- */

/** A running schedule moves, and only one that needs a person takes the attention hue. */
export const STATUS_LOOKS: Record<ScheduleStatus["kind"], { word: string; color: string }> = {
  scheduled: { word: "Scheduled", color: "--text-3" },
  running: { word: "Running", color: "--accent-soft" },
  skipping: { word: "Skipping", color: "--live" },
  failed: { word: "Last failed", color: "--error" },
  paused: { word: "Paused", color: "--text-3" },
  ended: { word: "Ended", color: "--text-3" }
};

export type ScheduleFilter = "all" | "look" | "running" | "paused" | "ended";
export const FILTERS: { id: ScheduleFilter; label: string; keeps: (status: ScheduleStatus["kind"]) => boolean }[] = [
  { id: "all", label: "All", keeps: () => true },
  { id: "look", label: "Needs a look", keeps: (status) => status === "skipping" || status === "failed" },
  { id: "running", label: "Running", keeps: (status) => status === "running" },
  { id: "paused", label: "Paused", keeps: (status) => status === "paused" },
  { id: "ended", label: "Ended", keeps: (status) => status === "ended" }
];

/** The next to run first; those with no next run last. */
export function byNextRun(a: ScheduleSummary, b: ScheduleSummary): number {
  return (a.next_run_at ?? Infinity) - (b.next_run_at ?? Infinity) || a.schedule_id.localeCompare(b.schedule_id);
}

export type RunLook = "stuck" | "running" | "finished" | "failed" | "stopped";
export const RUN_LOOKS: Record<RunLook, { word: string; color: string }> = {
  stuck: { word: "Still open", color: "--live" },
  running: { word: "Running", color: "--accent-soft" },
  finished: { word: "Finished", color: "--text-3" },
  failed: { word: "Failed", color: "--error" },
  stopped: { word: "Stopped", color: "--text-3" }
};

export function runLook(run: ScheduledRun, status: ScheduleStatus): RunLook {
  if (run.outcome !== "open") return run.outcome;
  return status.kind === "skipping" && status.open_run.session_id === run.session_id ? "stuck" : "running";
}

/** What happens next, in a sentence. */
export function nextLine(schedule: ScheduleDetail, now: number, zone?: string): string {
  const { status, next_run_at: next } = schedule;
  if (status.kind === "paused") return "Paused. No runs will start until you resume it.";
  if (next === null) {
    const last = schedule.recent_runs[0];
    return last ? `No more runs. The last one was ${stamp(last.due_at, now, zone)}.` : "No more runs.";
  }
  const when = stamp(next, now, zone);
  if (status.kind === "skipping") return `Next try ${when.includes(",") ? "" : "at "}${when}`;
  return `Next run ${when.includes(",") ? "" : "at "}${when}, in ${away(next, now)}`;
}

/** When it runs out, or null when it doesn't or already has. */
export function endLine(schedule: ScheduleDetail, now: number, zone?: string): string | null {
  if (schedule.status.kind === "ended") return null;
  const parts = [];
  if (schedule.runs_left) {
    const around = schedule.last_run_at === null ? "" : `, around ${day(schedule.last_run_at, now, zone)}`;
    parts.push(`after ${schedule.runs_left.toLocaleString("en-US")} more ${schedule.runs_left === 1 ? "run" : "runs"}${around}`);
  }
  /* Its last day is a day in its own time zone. */
  if (schedule.ends_at !== null && schedule.ends_at > now) parts.push(day(schedule.ends_at, now, schedule.time_zone));
  return parts.length ? `Ends ${parts.join(", or ")}` : null;
}

export const OVERLAPS: { id: ScheduleOverlap; name: string; note: string }[] = [
  { id: "skip", name: "Skip the new run", note: "Wait for the next scheduled time." },
  { id: "buffer_one", name: "Start it afterwards", note: "Queue one run for when the open one ends." },
  { id: "cancel_other", name: "Replace the open run", note: "Cancel it, then start the new one." },
  { id: "allow_all", name: "Run both", note: "Runs can overlap without limit." },
  { id: "buffer_all", name: "Start them all afterwards", note: "Queue every run for when the open one ends." },
  { id: "terminate_other", name: "Terminate the open run", note: "End it at once, then start the new one." }
];
export const overlapName = (overlap: ScheduleOverlap) => OVERLAPS.find((o) => o.id === overlap)!.name;

export function idleWords(seconds: number | null): string {
  if (seconds === null) return "Agent’s default";
  if (seconds === 0) return "Never";
  return `After ${durationWords(seconds)}`;
}

export function durationWords(seconds: number): string {
  const [unit, name] = ([[HOUR, "hour"], [MINUTE, "minute"], [1, "second"]] as const).find(([size]) => seconds % size === 0) ?? [1, "second"];
  return `${seconds / unit} ${name}${seconds === unit ? "" : "s"}`;
}

/* --- What it sends --- */

export interface SentValue {
  label: string;
  value: string;
  /** Long enough to take a row of its own. */
  wide: boolean;
}

/** What a run is sent, labelled as the form labels it. A value its schema doesn't have, or one with
    no schema, goes by its key. */
export function sentValues(fields: readonly SchemaField[], sent: JsonRecord): SentValue[] {
  const known = fields.map((field) => ({ label: field.title, value: sent[field.name], long: field.kind === "textarea" }));
  const rest = Object.keys(sent).filter((key) => !fields.some((field) => field.name === key));
  return [...known, ...rest.map((key) => ({ label: fieldTitle(key), value: sent[key], long: false }))].map(({ label, value, long }) => {
    const text = value === undefined || value === null || value === "" ? "Not set" : typeof value === "boolean" ? (value ? "Yes" : "No") : typeof value === "object" ? JSON.stringify(value, null, 1) : String(value);
    return { label, value: text, wide: long || text.length > 28 };
  });
}

/* --- Its row's timeline --- */

export type StripWindow = "day" | "week";
export const STRIP_WINDOWS: { id: StripWindow; label: string; seconds: number }[] = [
  { id: "day", label: "Day", seconds: DAY },
  { id: "week", label: "Week", seconds: 7 * DAY }
];

export type MarkKind = "run" | "run-band" | "failed" | "open" | "stuck" | "due" | "due-wide" | "due-band";
export interface Mark {
  kind: MarkKind;
  x: number;
  width: number;
}

/* Marks closer together than this, in px, are drawn as one band. */
const BAND_GAP = 4;
const WIDE_GAP = 12;

/** One row's marks across `width` px, with now in the middle: the runs that started left of it, and
    the times still due right of it. */
export function strip(schedule: ScheduleSummary, now: number, half: number, width: number): Mark[] {
  const middle = width / 2;
  const at = (t: number) => middle + ((t - now) / half) * middle;
  const marks: Mark[] = [];
  const put = (kind: MarkKind, from: number, to: number, least = 0) => {
    const x = Math.max(0, from);
    if (x < width) marks.push({ kind, x, width: Math.min(width - x, Math.max(least, to - x)) });
  };

  const { runs, since } = schedule.past;
  const shown = runs.filter((run) => run.closed_at === null || at(run.due_at) >= 0);
  const closed = shown.filter((run) => run.closed_at !== null);
  const oldest = closed.at(-1);
  if (oldest) {
    /* More started in the window than are listed. */
    const unlisted = since !== null && since < runs.at(-1)!.due_at && at(runs.at(-1)!.due_at) > 0;
    const spread = at(closed[0].due_at) - at(oldest.due_at);
    const banded = unlisted || (closed.length > 1 && spread / (closed.length - 1) < BAND_GAP);
    if (banded) put("run-band", at(unlisted ? since : oldest.due_at), Math.min(middle, at(closed[0].closed_at!)), 2);
    for (const run of closed) {
      if (run.outcome === "failed") put("failed", at(run.due_at), at(run.closed_at!), 4);
      else if (!banded) put("run", at(run.due_at), at(run.closed_at!), 2);
    }
  }
  for (const run of shown) {
    if (run.closed_at === null) put(runLook(run, schedule.status) === "stuck" ? "stuck" : "open", at(run.due_at), middle, 4);
  }

  const { times, until } = schedule.upcoming;
  const due = times.filter((t) => t > now && at(t) <= width);
  if (due.length) {
    const unlisted = until !== null && until > times.at(-1)! && at(times.at(-1)!) < width;
    const gap = due.length > 1 ? (at(due.at(-1)!) - at(due[0])) / (due.length - 1) : Infinity;
    if (unlisted || gap < BAND_GAP) put("due-band", at(due[0]), at(unlisted ? until : due.at(-1)!), 1);
    else for (const t of due) gap < WIDE_GAP ? put("due", at(t), at(t) + 1) : put("due-wide", at(t) - 2, at(t) + 3);
  }
  return marks;
}

/** The timeline's labels, as percentages across it. */
export function axis(now: number, half: number, zone?: string): { left: number; text: string }[] {
  return [0, 25, 50, 75, 100].map((left) => {
    if (left === 50) return { left, text: "Now" };
    const t = now + ((left - 50) / 50) * half;
    if (half > DAY) return { left, text: format(t, zone, { weekday: "short", month: "short", day: "numeric" }).replace(",", "") };
    const hour = format(t, zone, { hour: "numeric" });
    return { left, text: left % 50 ? hour : `${format(t, zone, { weekday: "short" })} ${hour}` };
  });
}
