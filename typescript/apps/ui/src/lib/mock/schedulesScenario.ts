import type { AgentDescriptor, CreateScheduleRequest, EditScheduleRequest, FormTiming, JsonRecord, ScheduleDetail, ScheduledRun, ScheduledStart, ScheduleEnds, ScheduleList, SchedulePreview, SchedulePreviewRequest, ScheduleStatus } from "$lib/api/types";

/*
 * Made-up schedules in every state, kept in memory so the fixture's page can pause, edit, create
 * and delete them. Times are worked out around when the page opened, in the reader's own time zone;
 * a cron expression is shown and never falls due.
 */
const MINUTE = 60;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;
const MARKS = 100;

interface Kept extends ScheduledStart {
  id: string;
  timing: FormTiming;
  zone: string;
  ends_at: number | null;
  runs_left: number | null;
  created_at: number;
  changed_at: number | null;
  /** How long a run takes, in minutes. */
  took: number;
  paused?: { at: number; note: string | null };
  /** The run still open, holding up the rest. */
  stuck?: ScheduledRun;
  /** Its latest run failed. */
  failed?: true;
  manual: ScheduledRun[];
}

const localDay = (t: number) => new Date(t * 1000).setHours(0, 0, 0, 0) / 1000;

/** When `timing` falls due after `from`, up to `to`. */
function dueTimes(timing: FormTiming, from: number, to: number, most = Infinity): number[] {
  const out: number[] = [];
  if (timing.kind === "interval") {
    const { every_seconds: every, offset_seconds: offset } = timing;
    for (let t = (Math.floor((from - offset) / every) + 1) * every + offset; t <= to && out.length < most; t += every) out.push(t);
  }
  if (timing.kind === "days") {
    const [hour, minute] = timing.time.split(":").map(Number);
    for (const at = new Date(localDay(from) * 1000); at.getTime() / 1000 <= to && out.length < most; at.setDate(at.getDate() + 1)) {
      const t = new Date(at).setHours(hour, minute) / 1000;
      if (timing.days.includes(at.getDay()) && t > from && t <= to) out.push(t);
    }
  }
  return out;
}

const every = (minutes: number): FormTiming => ({ kind: "interval", every_seconds: minutes * MINUTE, offset_seconds: 0 });
const daysAt = (time: string, days = [0, 1, 2, 3, 4, 5, 6]): FormTiming => ({ kind: "days", days, time });

type Seed = Partial<Omit<Kept, "stuck" | "paused">> & { id: string; timing: FormTiming; payload: JsonRecord; stuckFor?: number; paused?: Kept["paused"] };

function seeds(now: number): Seed[] {
  return [
    { id: "board-coordinator", timing: every(15), took: 2, payload: { text: "Find tasks nobody has touched for a day and get them moving." }, init_data: { board_id: "release-train" } },
    { id: "support-inbox", timing: every(30), took: 11, payload: { limit: 50, draft_replies: true } },
    { id: "release-blockers", timing: every(60), took: 6, close_after_idle_seconds: null, stuckFor: 4, payload: { release: "2.14", severity: "high" }, init_data: { board_id: "release-train" } },
    { id: "token-spend", timing: every(120), took: 4, ends_at: localDay(now + 16 * DAY) + DAY - 1, payload: { compare_with: "yesterday", flag_above_percent: 100 } },
    { id: "docs-links", timing: every(360), took: 9, payload: { text: "Check every link in the docs and fix the broken ones." } },
    { id: "flaky-tests", timing: daysAt("01:20"), took: 52, runs_left: 6, payload: { text: "Rerun the week’s flaky tests and open a pull request for one fix." } },
    { id: "dependency-bumps", timing: daysAt("02:10"), took: 34, failed: true, payload: { text: "Update one outdated dependency and run the tests." } },
    { id: "review-digest", timing: daysAt("08:31", [1, 2, 3, 4, 5]), took: 3, payload: { text: "Summarize the pull requests waiting for review." } },
    { id: "weekly-report", timing: daysAt("09:02", [1]), took: 14, payload: { text: "Write the weekly report." } },
    { id: "stale-issues", timing: every(240), took: 5, paused: { at: now - 20 * HOUR, note: "Off until the new issue labels are in place." }, payload: { text: "Close issues with no activity in 90 days, with a comment." } },
    { id: "launch-week", timing: every(60), took: 7, ends_at: now - 20 * HOUR, payload: { limit: 20, draft_replies: true } }
  ];
}

export class MockSchedules {
  #kept: Map<string, Kept>;
  #agents: () => readonly AgentDescriptor[];

  constructor(agents: () => readonly AgentDescriptor[], now: number) {
    this.#agents = agents;
    this.#kept = new Map(
      seeds(now).map(({ payload, stuckFor, ...seed }, i) => {
        const kept: Kept = {
          agent: agents()[i % Math.max(1, agents().length)]?.key ?? "agent",
          init_data: null,
          first_message: { handler: "ask", payload },
          overlap: "skip",
          close_after_idle_seconds: 5 * MINUTE,
          zone: Intl.DateTimeFormat().resolvedOptions().timeZone,
          ends_at: null,
          runs_left: null,
          created_at: now - (30 + i * 11) * DAY,
          changed_at: i % 2 ? null : now - (3 + i) * DAY,
          took: 5,
          manual: [],
          ...seed
        };
        if (stuckFor) kept.stuck = { session_id: `${seed.id}-run-open`, due_at: dueTimes(seed.timing, now - stuckFor * HOUR - HOUR, now)[0], closed_at: null, outcome: "open" };
        return [seed.id, kept];
      })
    );
  }

  list(now: number): ScheduleList {
    return { schedules: [...this.#kept.values()].map((kept) => this.#detail(kept, now)), read_at: now, truncated: false, runs_since: null };
  }

  get(id: string, now: number): ScheduleDetail | null {
    const kept = this.#kept.get(id);
    return kept ? this.#detail(kept, now) : null;
  }

  create({ schedule_id: id, timing, time_zone: zone, ends, ...start }: CreateScheduleRequest, now: number): ScheduleDetail {
    if (this.#kept.has(id)) throw new Error(`There is already a schedule '${id}'.`);
    this.#kept.set(id, { ...start, id, timing, zone, ...endOf(ends), created_at: now, changed_at: null, took: 3, manual: [] });
    return this.get(id, now)!;
  }

  edit(id: string, { when, ends, ...start }: EditScheduleRequest, now: number): ScheduleDetail {
    return this.#change(id, now, { ...start, ...(when && { timing: when.timing, zone: when.time_zone }), ...(ends && endOf(ends)), changed_at: now });
  }

  pause(id: string, note: string | null, now: number): ScheduleDetail {
    return this.#change(id, now, { paused: { at: now, note: note ?? "Paused from the Agent Kit console." } });
  }

  resume(id: string, now: number): ScheduleDetail {
    return this.#change(id, now, { paused: undefined });
  }

  run(id: string, now: number): ScheduleDetail {
    const kept = this.#kept.get(id)!;
    return this.#change(id, now, { manual: [{ session_id: `${id}-run-${Math.round(now)}`, due_at: now, closed_at: null, outcome: "open" }, ...kept.manual] });
  }

  /** Close the session, when it is one of a schedule's open runs. */
  close(sessionId: string, now: number): void {
    for (const kept of this.#kept.values()) {
      const end = (run: ScheduledRun): ScheduledRun => (run.session_id === sessionId ? { ...run, closed_at: now, outcome: "finished" } : run);
      if (kept.stuck?.session_id === sessionId) {
        kept.manual = [end(kept.stuck), ...kept.manual];
        kept.stuck = undefined;
        kept.created_at = now;
      } else kept.manual = kept.manual.map(end);
    }
  }

  delete(id: string): void {
    this.#kept.delete(id);
  }

  preview({ timing, ends }: SchedulePreviewRequest, now: number): SchedulePreview {
    const { ends_at, runs_left } = endOf(ends);
    const most = Math.min(5, runs_left ?? 5);
    const times = dueTimes(timing, now, ends_at ?? now + 400 * DAY, 6);
    return { next_runs: times.slice(0, most), complete: (runs_left !== null && runs_left <= 5) || (ends_at !== null && times.length <= 5), runs_a_week: dueTimes(timing, now, now + 7 * DAY).length };
  }

  #change(id: string, now: number, change: Partial<Kept>): ScheduleDetail {
    const kept = this.#kept.get(id);
    if (!kept) throw new Error(`There is no schedule '${id}'.`);
    Object.assign(kept, change);
    return this.#detail(kept, now);
  }

  #detail(kept: Kept, now: number): ScheduleDetail {
    const agents = this.#agents();
    const agent = agents.find(({ key }) => key === kept.agent);
    const until = Math.min(kept.stuck ? kept.stuck.due_at - 1 : now, kept.paused?.at ?? now, kept.ends_at ?? now);
    const ran = dueTimes(kept.timing, Math.max(now - 7 * DAY, kept.created_at), until).map((t, i, all): ScheduledRun => {
      const length = kept.took * MINUTE * (0.75 + ((t / MINUTE) % 11) / 20);
      const failed = kept.failed && i === all.length - 1;
      return { session_id: `${kept.id}-run-${t}`, due_at: t, closed_at: failed ? t + 84 : t + length > now ? null : t + length, outcome: failed ? "failed" : t + length > now ? "open" : "finished" };
    });
    const runs = [...ran, ...kept.manual, ...(kept.stuck ? [kept.stuck] : [])].sort((a, b) => b.due_at - a.due_at);
    const coming = kept.paused ? [] : dueTimes(kept.timing, now, Math.min(now + 7 * DAY, kept.ends_at ?? Infinity), kept.runs_left ?? undefined);
    const next = coming[0] ?? null;
    const last = kept.runs_left ? (dueTimes(kept.timing, now, now + 400 * DAY, kept.runs_left).at(-1) ?? null) : null;
    const status: ScheduleStatus = kept.paused
      ? { kind: "paused", note: kept.paused.note }
      : kept.stuck
        ? { kind: "skipping", open_run: kept.stuck, missed: dueTimes(kept.timing, kept.stuck.due_at, now).length }
        : { kind: runs.some((run) => run.closed_at === null) ? "running" : next === null ? "ended" : runs[0]?.outcome === "failed" ? "failed" : "scheduled" };
    return {
      schedule_id: kept.id,
      agent: kept.agent,
      agent_label: agent?.label ?? kept.agent,
      timing: kept.timing,
      time_zone: kept.zone,
      status,
      next_run_at: next,
      past: { runs: runs.slice(0, MARKS), since: runs.at(-1)?.due_at ?? null },
      upcoming: { times: coming.slice(0, MARKS), until: coming.at(-1) ?? null },
      task_queue: agent?.task_queue ?? "agents",
      start: { kind: "readable", init_data: kept.init_data, first_message: kept.first_message, close_after_idle_seconds: kept.close_after_idle_seconds },
      overlap: kept.overlap,
      created_at: kept.created_at,
      changed_at: kept.changed_at,
      ends_at: kept.ends_at,
      runs_left: kept.runs_left,
      last_run_at: last,
      removed_at: status.kind === "ended" ? (runs[0]?.due_at ?? now) + 7 * DAY : null,
      next_runs: coming.slice(0, 10),
      recent_runs: runs.slice(0, 20)
    };
  }
}

function endOf(ends: ScheduleEnds): Pick<Kept, "ends_at" | "runs_left"> {
  return {
    ends_at: ends.kind === "date" ? new Date(`${ends.last_day}T23:59:59`).getTime() / 1000 : null,
    runs_left: ends.kind === "runs" ? ends.runs : null
  };
}
