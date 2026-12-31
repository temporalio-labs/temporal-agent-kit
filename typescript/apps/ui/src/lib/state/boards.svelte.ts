import type { AgentApi } from "$lib/api/client";
import type { BoardEvent, BoardEventsAnswer, BoardEventsReady, BoardListAnswer } from "$lib/api/types";
import { basePlaybackDelayMs, PLAYBACK_SPEEDS, type PlaybackSpeed } from "./agentRun.svelte";
import { readOperatorPrefs, writeOperatorPrefs } from "./agentRunStorage";
import { boardAfter } from "./boardFold";
import { replayCues, replayEvents, replayStops } from "./boardView";
import type { ReplayTransport } from "./replayHotkeys";

/* The boards place: the list of boards, the one open and the task open in it. The open board's log
   is read once, then only what is new in it, as often as the reader chose while the place is on
   screen. Each read runs an Activity on the developer's workers, which costs money, so nothing else
   is read on a timer. The board is worked out from the log here, so it can be shown as it stood
   after any event. */

/** How often the open board is read again, in seconds; 0 is only when asked. */
export const REFRESH_CHOICES = [
  { seconds: 0, label: "Manual" },
  { seconds: 5, label: "Every 5 s" },
  { seconds: 30, label: "Every 30 s" },
  { seconds: 60, label: "Every minute" },
  { seconds: 300, label: "Every 5 min" }
] as const;
const DEFAULT_REFRESH = 30;

function keptRefresh(): number {
  const kept = readOperatorPrefs().boardsRefresh;
  return REFRESH_CHOICES.some(({ seconds }) => seconds === kept) ? kept! : DEFAULT_REFRESH;
}

const PAGE = 100;
/* The most the server lists. */
const MAX_BOARDS = 500;

const messageOf = (error: unknown) => (error instanceof Error ? error.message : String(error));

type BoardLog = Pick<BoardEventsReady, "board_id" | "created_at" | "as_of" | "events">;
const NO_EVENTS: BoardEvent[] = [];

class Boards implements ReplayTransport {
  list = $state.raw<BoardListAnswer | null>(null);
  /** Why the server couldn't be asked; an answer's own status says why a store couldn't be. */
  listError = $state<string | null>(null);
  listing = $state(false);
  /** The open board is being read. */
  reading = $state(false);
  /** Seconds between reads of the open board; 0 when it is read only when asked. */
  refreshEvery = $state(keptRefresh());
  /** Everything read of the open board's log. */
  log = $state.raw<BoardLog | null>(null);
  /** Why there is no log to show. */
  unavailable = $state.raw<Exclude<BoardEventsAnswer, BoardEventsReady> | null>(null);
  /** Why the log on screen can't be brought up to date. */
  boardError = $state<string | null>(null);
  /** The open board's ID, and the open task's. */
  selected = $state<string | null>(null);
  task = $state<string | null>(null);
  /** The label (`key=value`) the lanes are narrowed to, or null for every task. */
  label = $state<string | null>(null);

  /** How many of the log's events the board on screen has had. */
  viewIndex = $state(0);
  /** At the end of the log, and staying there as it grows. */
  following = $state(true);
  playing = $state(false);
  playbackSpeed = $state<PlaybackSpeed>(1);

  /** The events up to the one on screen. */
  seen = $derived(this.following ? (this.log?.events ?? NO_EVENTS) : (this.log?.events.slice(0, this.viewIndex) ?? NO_EVENTS));
  /** The open board as it stood after them, once it has been read. */
  board = $derived.by(() => {
    if (!this.log) return null;
    const { events, as_of, created_at } = this.log;
    return boardAfter(this.seen, this.following ? as_of : (events[this.viewIndex - 1]?.ts ?? created_at));
  });
  replay = $derived(replayEvents(this.log?.events ?? NO_EVENTS));
  cues = $derived(replayCues(this.replay));
  #stops = $derived(replayStops(this.log?.events ?? NO_EVENTS));

  #api: AgentApi | null = null;
  #limit = PAGE;
  #listRead = 0;
  #boardRead = 0;
  #timer: ReturnType<typeof setInterval> | null = null;
  #watching = false;
  #nextRead: ReturnType<typeof setTimeout> | undefined;

  get total(): number {
    return this.log?.events.length ?? 0;
  }

  get canListMore(): boolean {
    return this.list?.status === "ready" && this.list.more && this.#limit < MAX_BOARDS;
  }

  /** Whether the board is closed now, whatever point of it is on screen. */
  get #closed(): boolean {
    return this.log?.events.findLast(({ body }) => body.type === "board_closed" || body.type === "board_reopened")?.body.type === "board_closed";
  }

  /** Read the boards, and the open one again as often as chosen, until the returned stop is called. */
  watch(api: AgentApi): () => void {
    this.#api = api;
    this.#watching = true;
    void this.loadList();
    if (this.selected !== null) void this.loadBoard();
    this.#scheduleRead();
    return () => {
      this.#watching = false;
      clearTimeout(this.#nextRead);
      this.pause();
    };
  }

  setRefreshEvery(seconds: number): void {
    this.refreshEvery = seconds;
    writeOperatorPrefs({ boardsRefresh: seconds });
    this.#scheduleRead();
  }

  /** Read what is new on the open board, or the list if there is none to open yet. */
  async refresh(): Promise<void> {
    if (this.selected === null) await this.loadList();
    else await this.loadBoard();
  }

  /** The next read comes a full interval after the last one, whatever asked for it. */
  #scheduleRead(): void {
    clearTimeout(this.#nextRead);
    if (!this.#watching || this.refreshEvery === 0) return;
    this.#nextRead = setTimeout(async () => {
      /* A tab nobody is looking at asks for nothing, and a closed board has nothing new. */
      const idle = (typeof document !== "undefined" && document.hidden) || this.#closed;
      if (!idle) await this.refresh();
      this.#scheduleRead();
    }, this.refreshEvery * 1_000);
  }

  async loadList(): Promise<void> {
    if (!this.#api) return;
    const read = ++this.#listRead;
    this.listing = true;
    try {
      const list = await this.#api.boards(this.#limit);
      if (read !== this.#listRead) return;
      this.list = list;
      this.listError = null;
      /* The latest board, rather than an empty desk, when no link names one. */
      if (this.selected === null && list.status === "ready" && list.boards.length > 0) this.open(list.boards[0].board_id);
    } catch (error) {
      if (read === this.#listRead) this.listError = messageOf(error);
    } finally {
      if (read === this.#listRead) this.listing = false;
    }
  }

  listMore(): void {
    this.#limit = Math.min(MAX_BOARDS, this.#limit + PAGE);
    void this.loadList();
  }

  /** Read what is new in the open board's log, all of it the first time. */
  async loadBoard(): Promise<void> {
    const boardId = this.selected;
    if (!this.#api || boardId === null) return;
    const read = ++this.#boardRead;
    this.reading = true;
    let created = this.log?.created_at;
    let events = this.log?.events ?? NO_EVENTS;
    try {
      while (true) {
        const answer = await this.#api.boardEvents(boardId, events.at(-1)?.seq ?? 0);
        /* A read started later, perhaps of another board, wins. */
        if (read !== this.#boardRead) return;
        if (answer.status !== "ready") return this.#couldNotRead(answer);
        if (created !== undefined && created !== answer.created_at) {
          /* Another board by the same name now, so its log starts over. */
          created = undefined;
          events = NO_EVENTS;
          this.jumpToLive();
          continue;
        }
        created = answer.created_at;
        if (answer.events.length > 0) events = [...events, ...answer.events];
        if (answer.more) continue;
        this.log = { board_id: boardId, created_at: created, as_of: answer.as_of, events };
        if (this.following) this.viewIndex = this.total;
        this.unavailable = null;
        this.boardError = null;
        return;
      }
    } catch (error) {
      if (read === this.#boardRead) this.boardError = messageOf(error);
    } finally {
      if (read === this.#boardRead) {
        this.reading = false;
        this.#scheduleRead();
      }
    }
  }

  #couldNotRead(answer: Exclude<BoardEventsAnswer, BoardEventsReady>): void {
    /* A worker that is down for a moment doesn't take away the board being looked at. */
    if (this.log && (answer.status === "no_worker" || answer.status === "unreadable")) {
      this.boardError = answer.status === "unreadable" ? answer.error : `no worker on ${answer.task_queue} answered`;
      return;
    }
    this.pause();
    this.log = null;
    this.unavailable = answer;
    this.boardError = null;
  }

  open(boardId: string): void {
    if (boardId === this.selected) return;
    this.pause();
    this.selected = boardId;
    this.task = null;
    this.label = null;
    this.log = null;
    this.unavailable = null;
    this.boardError = null;
    this.viewIndex = 0;
    this.following = true;
    void this.loadBoard();
  }

  openTask(taskId: string): void {
    this.task = taskId;
  }

  goTo(index: number): void {
    this.viewIndex = Math.max(0, Math.min(index, this.total));
    this.following = this.viewIndex === this.total;
    if (this.following) this.pause();
  }

  jumpToLive(): void {
    this.goTo(this.total);
  }

  reset(): void {
    this.pause();
    this.goTo(0);
  }

  play(): void {
    if (this.playing || this.total === 0) return;
    if (this.viewIndex >= this.total) this.goTo(0);
    this.playing = true;
    this.#restartTimer();
  }

  pause(): void {
    this.playing = false;
    if (this.#timer !== null) clearInterval(this.#timer);
    this.#timer = null;
  }

  #restartTimer(): void {
    if (this.#timer !== null) clearInterval(this.#timer);
    this.#timer = setInterval(() => this.goTo(this.viewIndex + 1), basePlaybackDelayMs / this.playbackSpeed);
  }

  setPlaybackSpeed(speed: PlaybackSpeed): void {
    this.playbackSpeed = speed;
    if (this.playing) this.#restartTimer();
  }

  stepPlaybackSpeed(delta: -1 | 1): void {
    const index = PLAYBACK_SPEEDS.indexOf(this.playbackSpeed) + delta;
    this.setPlaybackSpeed(PLAYBACK_SPEEDS[Math.min(Math.max(index, 0), PLAYBACK_SPEEDS.length - 1)]);
  }

  stepBack(): void {
    this.pause();
    this.goTo(this.viewIndex - 1);
  }

  stepForward(): void {
    this.goTo(this.viewIndex + 1);
  }

  /** Where a task last changed state or hands. */
  previousStep(): void {
    this.#seekBack(this.#stops.moves);
  }

  nextStep(): void {
    this.#seekOn(this.#stops.moves);
  }

  /** A board has no turns: its larger step is a task ending. */
  previousTurn(): void {
    this.#seekBack(this.#stops.endings);
  }

  nextTurn(): void {
    this.#seekOn(this.#stops.endings);
  }

  #seekBack(stops: readonly number[]): void {
    this.pause();
    this.goTo(stops.findLast((index) => index < this.viewIndex) ?? 0);
  }

  #seekOn(stops: readonly number[]): void {
    this.pause();
    this.goTo(stops.find((index) => index > this.viewIndex) ?? this.total);
  }
}

export const boards = new Boards();
