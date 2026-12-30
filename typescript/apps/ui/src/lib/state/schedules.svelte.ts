import type { AgentApi } from "$lib/api/client";
import type { CreateScheduleRequest, EditScheduleRequest, ScheduleDetail, ScheduleList, ScheduleSummary } from "$lib/api/types";
import { byNextRun, FILTERS, type ScheduleFilter, type StripWindow } from "./scheduleView";

/* The schedules place: every schedule that starts a registered agent, and the one open. Both are
   read again every so often while the place is on screen. */

const REFRESH_MS = 15_000;
/* Temporal's list trails a change by a moment, and the server keeps its list for a few seconds, so
   what a change answered with stands in for the listed row this long. */
const LIST_TRAILS_MS = 10_000;
/* Starting or ending a run shows in the runs a moment later. */
const RUN_SHOWS_MS = 1_500;

const messageOf = (error: unknown) => (error instanceof Error ? error.message : String(error));

export type ScheduleAction = "pause" | "resume" | "run" | "close" | "delete";

class Schedules {
  list = $state.raw<ScheduleList | null>(null);
  /** Why the list couldn't be brought up to date. */
  listError = $state<string | null>(null);
  listing = $state(false);
  /** The open schedule's ID. */
  selected = $state<string | null>(null);
  /** The open schedule, once read. */
  detail = $state.raw<ScheduleDetail | null>(null);
  detailError = $state<string | null>(null);
  /** The open schedule is not there: deleted, or removed after it ended. */
  gone = $state(false);
  /** What is being done to the open schedule, and why the last thing failed. */
  acting = $state<ScheduleAction | null>(null);
  actionError = $state<string | null>(null);
  filter = $state<ScheduleFilter>("all");
  window = $state<StripWindow>("day");
  /** When what is on screen was read, in seconds since the epoch. */
  now = $state(Date.now() / 1000);
  /** The form, for a new schedule or to edit one. */
  form = $state.raw<{ editing: ScheduleDetail | null } | null>(null);
  /** Whether to ask before deleting the open schedule. */
  confirmingDelete = $state(false);
  /** The note being written for a pause, or null when it isn't. */
  pauseNote = $state<string | null>(null);

  /** What changes made here answered with, by schedule, and when. Null for one deleted. */
  #changed = $state.raw<ReadonlyMap<string, { at: number; now: ScheduleSummary | null }>>(new Map());

  /** Every schedule, the next to run first. */
  rows = $derived.by(() => {
    const rows = new Map((this.list?.schedules ?? []).map((schedule) => [schedule.schedule_id, schedule]));
    if (this.detail) rows.set(this.detail.schedule_id, this.detail);
    for (const [id, change] of this.#changed) {
      if (change.now === null) rows.delete(id);
      else if (id !== this.detail?.schedule_id) rows.set(id, change.now);
    }
    return [...rows.values()].sort(byNextRun);
  });
  shown = $derived(this.rows.filter(({ status }) => FILTERS.find(({ id }) => id === this.filter)!.keeps(status.kind)));

  #api: AgentApi | null = null;
  #listRead = 0;
  #detailRead = 0;
  #later: ReturnType<typeof setTimeout> | undefined;

  /** Read the schedules, again every so often, until the returned stop is called. */
  watch(api: AgentApi): () => void {
    this.#api = api;
    void this.refresh();
    const timer = setInterval(() => {
      if (typeof document === "undefined" || !document.hidden) void this.refresh();
    }, REFRESH_MS);
    return () => {
      clearInterval(timer);
      clearTimeout(this.#later);
    };
  }

  async refresh(): Promise<void> {
    await Promise.all([this.loadList(), this.loadDetail()]);
  }

  async loadList(): Promise<void> {
    if (!this.#api) return;
    const read = ++this.#listRead;
    this.listing = true;
    try {
      const list = await this.#api.listSchedules();
      if (read !== this.#listRead) return;
      const recent = [...this.#changed].filter(([, change]) => Date.now() - change.at < LIST_TRAILS_MS);
      if (recent.length < this.#changed.size) this.#changed = new Map(recent);
      this.list = list;
      this.listError = null;
      this.now = Date.now() / 1000;
      /* The next to run, rather than an empty pane, when no link names one. */
      if (this.selected === null && this.rows.length) this.open(this.rows[0].schedule_id);
    } catch (error) {
      if (read === this.#listRead) this.listError = messageOf(error);
    } finally {
      if (read === this.#listRead) this.listing = false;
    }
  }

  open(id: string): void {
    if (id === this.selected) return;
    this.selected = id;
    this.detail = null;
    this.detailError = this.actionError = this.pauseNote = null;
    this.gone = this.confirmingDelete = false;
    void this.loadDetail();
  }

  async loadDetail(): Promise<void> {
    const id = this.selected;
    if (!this.#api || id === null) return;
    const read = ++this.#detailRead;
    try {
      const detail = await this.#api.getSchedule(id);
      if (read !== this.#detailRead) return;
      this.detail = detail;
      this.gone = detail === null;
      this.detailError = null;
      this.now = Date.now() / 1000;
    } catch (error) {
      if (read === this.#detailRead) this.detailError = messageOf(error);
    }
  }

  /** Create a schedule and open it. Rejects with why it couldn't be. */
  async create(request: CreateScheduleRequest): Promise<void> {
    const detail = await this.#api!.createSchedule(request);
    this.filter = "all";
    this.open(detail.schedule_id);
    this.#took(detail);
  }

  /** Change a schedule. Rejects with why it couldn't be. */
  async edit(id: string, request: EditScheduleRequest): Promise<void> {
    this.#took(await this.#api!.editSchedule(id, request));
  }

  pause(note: string): Promise<boolean> {
    return this.#act("pause", (api, id) => api.pauseSchedule(id, note.trim() || null), () => (this.pauseNote = null));
  }

  resume(): Promise<boolean> {
    return this.#act("resume", (api, id) => api.resumeSchedule(id));
  }

  runNow(): Promise<boolean> {
    return this.#act("run", (api, id) => api.runScheduleNow(id), () => this.#readSoon());
  }

  /** Close the run that is keeping later ones from starting. The schedule stays as it is. */
  closeRun(sessionId: string): Promise<boolean> {
    return this.#act(
      "close",
      async (api) => {
        await api.closeSession(sessionId);
        return null;
      },
      () => this.#readSoon()
    );
  }

  remove(): Promise<boolean> {
    return this.#act(
      "delete",
      async (api, id) => {
        await api.deleteSchedule(id);
        return null;
      },
      (id) => {
        this.#changed = new Map(this.#changed).set(id, { at: Date.now(), now: null });
        this.confirmingDelete = false;
        if (this.selected !== id) return;
        this.#detailRead += 1;
        this.selected = this.detail = null;
        if (this.rows.length) this.open(this.rows[0].schedule_id);
      }
    );
  }

  /** Whether it was done; if not, `actionError` says why. */
  async #act(action: ScheduleAction, act: (api: AgentApi, id: string) => Promise<ScheduleDetail | null>, done?: (id: string) => void): Promise<boolean> {
    const id = this.selected;
    if (!this.#api || id === null || this.acting) return false;
    this.acting = action;
    this.actionError = null;
    try {
      const detail = await act(this.#api, id);
      if (detail) this.#took(detail);
      done?.(id);
      return true;
    } catch (error) {
      if (this.selected === id) this.actionError = messageOf(error);
      return false;
    } finally {
      this.acting = null;
    }
  }

  /** Show what a change answered with, over any read that began before it. */
  #took(detail: ScheduleDetail): void {
    this.#changed = new Map(this.#changed).set(detail.schedule_id, { at: Date.now(), now: detail });
    this.now = Date.now() / 1000;
    if (this.selected !== detail.schedule_id) return;
    this.#detailRead += 1;
    this.detail = detail;
    this.gone = false;
    this.detailError = null;
  }

  #readSoon(): void {
    clearTimeout(this.#later);
    this.#later = setTimeout(() => void this.loadDetail(), RUN_SHOWS_MS);
  }
}

export const schedules = new Schedules();
