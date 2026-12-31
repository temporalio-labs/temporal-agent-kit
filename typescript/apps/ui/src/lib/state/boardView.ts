import type { BoardEvent, BoardEventBody, BoardFilter, BoardTaskEventBody } from "$lib/api/types";
import type { StatusKind } from "$lib/components/primitives/StatusChip.svelte";
import type { Board, BoardMember, BoardTask, BoardTaskState } from "./boardFold";
import type { TransportCue, TransportEvent } from "./scrubLane";

/* How a board reads: its lanes, what a card says about its task, a task's neighbours, what
   happened to it, and what each agent is doing. Pure, and measured from the board's own `as_of`,
   so a browser with a wrong clock shows right ages. */

/** How a task's state is drawn: accent is work under way, green is up for grabs, red has gone
    wrong; waiting and finished work recede. */
export const TASK_LOOKS: Record<BoardTaskState, { label: string; glyph: StatusKind; color: string }> = {
  waiting: { label: "Waiting", glyph: "queued", color: "--text-3" },
  blocked: { label: "Blocked", glyph: "blocked", color: "--error" },
  ready: { label: "Ready", glyph: "idle", color: "--success" },
  in_progress: { label: "In progress", glyph: "thinking", color: "--accent-soft" },
  done: { label: "Done", glyph: "complete", color: "--text-3" },
  failed: { label: "Failed", glyph: "error", color: "--error" },
  canceled: { label: "Canceled", glyph: "rejected", color: "--text-3" }
};

const LANES = [
  { id: "waiting", label: "Waiting", states: ["waiting", "blocked"] },
  { id: "ready", label: "Ready", states: ["ready"] },
  { id: "in_progress", label: "In progress", states: ["in_progress"] },
  { id: "finished", label: "Finished", states: ["done", "failed", "canceled"] }
] as const satisfies readonly { id: string; label: string; states: readonly BoardTaskState[] }[];

export interface Lane {
  id: (typeof LANES)[number]["id"];
  label: string;
  tasks: BoardTask[];
}

/** The board's tasks by state, those with one label if given. Each lane keeps the order the tasks
    were created in, but Finished starts with the latest. */
export function lanesOf(tasks: readonly BoardTask[], label: string | null = null): Lane[] {
  const shown = label === null ? tasks : tasks.filter((task) => labelsOf(task).includes(label));
  return LANES.map(({ id, label, states }) => {
    const mine = shown.filter((task) => (states as readonly BoardTaskState[]).includes(task.state));
    if (id === "finished") mine.sort((a, b) => ms(b.times.ended_at) - ms(a.times.ended_at));
    return { id, label, tasks: mine };
  });
}

/** A task's labels as they are written: `key=value`. */
export const labelsOf = (task: BoardTask): string[] => Object.entries(task.labels).map(([key, value]) => `${key}=${value}`);

/** Every label on the board, which is how its tasks are grouped. */
export function boardLabels(tasks: readonly BoardTask[]): string[] {
  return [...new Set(tasks.flatMap(labelsOf))].sort();
}

const ms = (at: string | null): number => (at === null ? 0 : Date.parse(at));

/** A length of time in its two largest units: "<1m", "12m", "3h 5m", "2d 4h". */
export function span(from: string, to: string): string {
  const minutes = Math.floor((ms(to) - ms(from)) / 60_000);
  if (!(minutes >= 1)) return "<1m";
  if (minutes < 60) return `${minutes}m`;
  const [big, small, units] = minutes < 1440 ? [Math.floor(minutes / 60), minutes % 60, "hm"] : [Math.floor(minutes / 1440), Math.floor((minutes % 1440) / 60), "dh"];
  return small ? `${big}${units[0]} ${small}${units[1]}` : `${big}${units[0]}`;
}

export interface CardNote {
  text: string;
  /** `state` takes the state's colour; `id` is an agent's name. */
  tone: "state" | "id" | "plain";
  /** The time beside it: how long the agent has had it, or how long the task took. */
  figure: string;
}

/** The line under a card's title. */
export function cardNote(task: BoardTask, tasks: ReadonlyMap<string, BoardTask>, asOf: string): CardNote {
  const { ready_at, taken_at, assigned_at, ended_at, finished_by } = task.times;
  const note = (text: string, tone: CardNote["tone"], figure = ""): CardNote => ({ text, tone, figure });
  switch (task.state) {
    case "waiting": {
      const open = task.needs.filter((id) => tasks.get(id)?.state !== "done");
      return note(open.length > 0 ? `Needs ${open.join(", ")}` : "Waiting", "plain");
    }
    case "blocked":
      return note(task.blocked_by ? `${task.blocked_by} ${tasks.get(task.blocked_by)?.state === "canceled" ? "was canceled" : "failed"}` : "Blocked", "state");
    case "ready":
      return note(ready_at ? `Ready for ${span(ready_at, asOf)}` : "Ready", "state");
    case "in_progress":
      return note(task.assignee ?? "", "id", assigned_at ? span(assigned_at, asOf) : "");
    case "done":
    case "failed":
      return note(finished_by ?? "", "id", taken_at && ended_at ? span(taken_at, ended_at) : "");
    case "canceled":
      return note(task.result ? `Canceled: ${task.result}` : "Canceled", "plain");
  }
}

/** Who has a task and for how long, or who finished it. */
export function agentLine(task: BoardTask, asOf: string): { label: string; text: string } {
  const { taken_at, assigned_at, ended_at, finished_by } = task.times;
  if (finished_by && ended_at) return { label: "Finished by", text: taken_at ? `${finished_by}, after ${span(taken_at, ended_at)}` : finished_by };
  if (!task.assignee) return { label: "Assignee", text: "Nobody" };
  return { label: "Assignee", text: assigned_at ? `${task.assignee}, for ${span(assigned_at, asOf)}` : task.assignee };
}

/** How long the task was last ready before an agent took it. */
export function unclaimedLine(task: BoardTask, asOf: string): string {
  const { ready_at, taken_at, ended_at } = task.times;
  if (task.state === "waiting" || task.state === "blocked") return "Not ready yet";
  if (ready_at) return span(ready_at, taken_at ?? ended_at ?? asOf);
  return taken_at ? "Claimed when created" : "Never ready";
}

/** The tasks on either side of one: those it needs, and those that need it. */
export function neighboursOf(task: BoardTask, tasks: readonly BoardTask[]): { needs: BoardTask[]; neededBy: BoardTask[] } {
  const byId = new Map(tasks.map((other) => [other.task_id, other]));
  return {
    needs: task.needs.flatMap((id) => byId.get(id) ?? []),
    neededBy: tasks.filter((other) => other.needs.includes(task.task_id))
  };
}

export interface ActivityEntry {
  seq: number;
  ts: string;
  who: string;
  /** What they did; empty for a comment, which speaks for itself. */
  line: string;
  /** What they wrote, as markdown. */
  body: string | null;
  /** The state the entry's glyph is drawn in, or its own mark. */
  mark: "blocked" | "done" | "failed" | "canceled" | "comment" | "assigned" | "change";
}

function writer(event: BoardEvent): string {
  if (event.source === "code") return "your code";
  return event.source === "system" ? "the board" : event.identity;
}

/** One change to a task, in words that follow who made it. `it` is what to call the task. */
function changeOf(event: BoardEvent<BoardTaskEventBody>, it: string): { line: string; mark: ActivityEntry["mark"]; text: string | null } {
  const { body, identity } = event;
  switch (body.type) {
    case "comment_posted":
      return { line: `commented on ${it}`, mark: "comment", text: body.text };
    case "task_created":
      return { line: `created ${it}`, mark: "change", text: body.title };
    case "task_updated":
      return { line: `changed ${it}`, mark: "change", text: body.reason };
    case "task_ready":
      return { line: `made ${it} ready`, mark: "change", text: null };
    case "task_blocked":
      return { line: `blocked ${it}: ${body.blocked_by} didn’t finish`, mark: "blocked", text: null };
    case "task_assigned": {
      const { previous, assignee } = body;
      const line =
        assignee === null ? `put ${it} back for anyone to claim`
        : assignee !== identity ? `assigned ${it} to ${assignee}`
        : previous === null ? `claimed ${it}`
        : `took ${it} over from ${previous}`;
      return { line, mark: "assigned", text: null };
    }
    case "task_finished":
      return { line: body.outcome === "done" ? `finished ${it}` : `marked ${it} failed`, mark: body.outcome, text: body.summary };
    case "task_canceled":
      return { line: `canceled ${it}`, mark: "canceled", text: body.reason };
    case "labels_changed":
      return {
        line: Object.entries(body.changes)
          .map(([key, change]) => (change.new === null ? `removed ${it}’s label ${key}` : `set ${it}’s ${key} to ${change.new}`))
          .join(", "),
        mark: "change",
        text: null
      };
  }
}

const isTaskEvent = (event: BoardEvent): event is BoardEvent<BoardTaskEventBody> => "task_id" in event.body;

/** What happened to a task, a line for each event. That it became ready goes without saying. */
export function activityOf(events: readonly BoardEvent[], taskId: string): ActivityEntry[] {
  return events.flatMap((event): ActivityEntry[] => {
    if (!isTaskEvent(event) || event.body.task_id !== taskId || event.body.type === "task_ready") return [];
    const { line, mark, text } = changeOf(event, "it");
    const entry: ActivityEntry = { seq: event.seq, ts: event.ts, who: writer(event), line, body: text || null, mark };
    if (event.body.type === "comment_posted") entry.line = "";
    /* Its title is above, and its needs' own ending is the news. */
    if (event.body.type === "task_created") entry.body = null;
    if (event.body.type === "task_blocked") Object.assign(entry, { who: event.body.blocked_by, line: "didn’t finish, so this is blocked" });
    return [entry];
  });
}

/** The board's log as the replay bar's events. */
export function replayEvents(events: readonly BoardEvent[]): TransportEvent[] {
  const waits = new Map<string, { who: string; notify: boolean }>();
  return events.map((event, i): TransportEvent => {
    const { body } = event;
    const moment = { index: i + 1, timestamp: ms(event.ts) / 1000, event: body.type, tone: "neutral" as TransportEvent["tone"] };
    if (isTaskEvent(event)) {
      const { task_id } = event.body;
      const { line, mark, text } = changeOf(event, task_id);
      const label = event.body.type === "task_ready" ? `${task_id} is ready` : event.body.type === "task_blocked" ? `${task_id} is blocked: ${event.body.blocked_by} didn’t finish` : `${writer(event)} ${line}`;
      const tone = mark === "failed" || mark === "blocked" ? "error" : mark === "done" ? "done" : mark === "assigned" ? "agent" : "neutral";
      return { ...moment, label, tone, body: text ?? undefined };
    }
    if (body.type === "wait_started") waits.set(body.wait_id, { who: event.identity, notify: body.notify });
    const wait = "wait_id" in body ? waits.get(body.wait_id) : undefined;
    return { ...moment, label: boardLine(event, wait?.who ?? writer(event), wait?.notify), body: ("reason" in body && body.type !== "wait_expired" && body.reason) || undefined };
  });
}

function boardLine({ body }: BoardEvent, who: string, notify = false): string {
  switch (body.type) {
    case "board_created":
      return `${who} created the board`;
    case "board_closed":
      return `${who} closed the board`;
    case "board_reopened":
      return `${who} reopened the board`;
    case "member_joined":
      return `${who} joined`;
    case "wait_started":
      return `${who} is ${notify ? "watching" : "waiting"} for ${filterText(body.filter)}`;
    case "wait_resolved":
      return `${who} got what it was ${notify ? "watching" : "waiting"} for`;
    case "wait_expired":
      return `${who} stopped ${notify ? "watching" : "waiting"}`;
    default:
      return body.type;
  }
}

/** Where a task went wrong, which is what the replay bar marks. */
export function replayCues(events: readonly TransportEvent[]): TransportCue[] {
  return events.flatMap(({ index, label, tone }) => (tone === "error" ? [{ id: String(index), index, label, tone }] : []));
}

const MOVES = new Set<BoardEventBody["type"]>(["task_created", "task_ready", "task_blocked", "task_assigned", "task_finished", "task_canceled"]);
const ENDINGS = new Set<BoardEventBody["type"]>(["task_finished", "task_canceled"]);

/** Where the replay keys stop: each time a task changes state or hands, and each time one ends. */
export function replayStops(events: readonly BoardEvent[]): { moves: number[]; endings: number[] } {
  const at = (types: ReadonlySet<string>) => events.flatMap(({ body }, i) => (types.has(body.type) ? [i + 1] : []));
  return { moves: at(MOVES), endings: at(ENDINGS) };
}

const WAITED_FOR: Record<NonNullable<BoardFilter["kinds"]>[number], (task: string | null) => string> = {
  comment: (task) => (task ? `a comment on ${task}` : "a comment"),
  label: (task) => `a label${task ? ` on ${task}` : ""} to change`,
  task_ready: (task) => (task ? `${task} to be ready` : "a ready task"),
  task_blocked: (task) => `${task ?? "a task"} to be blocked`,
  task_assigned: (task) => `${task ?? "a task"} to be assigned`,
  task_finished: (task) => `${task ?? "a task"} to finish`,
  board_closed: () => "the board to close"
};

/** What a wait's filter matches, to follow "Waiting for" or "Watching for". */
export function filterText({ kinds, task_id, labels }: BoardFilter): string {
  if (task_id && !kinds) return `anything on ${task_id}`;
  const words = (kinds ?? ["comment" as const]).map((kind) => WAITED_FOR[kind]?.(task_id) ?? kind);
  const either = words.length > 1 ? `${words.slice(0, -1).join(", ")} or ${words.at(-1)}` : (words[0] ?? "anything");
  const labeled = Object.entries(labels ?? {}).map(([key, value]) => `${key}=${value}`);
  return labeled.length > 0 ? `${either}, labeled ${labeled.join(", ")}` : either;
}

export interface AgentRow {
  identity: string;
  agentType: string;
  /** The session to open for it: a subagent has none of its own, so its parent's. */
  sessionId: string;
  /** It watches when it asked to be told of something, which holds no turn. */
  doing: "working" | "waiting" | "watching" | "neither";
  line: string;
  /** For how long, or how long ago it last wrote to the board. */
  since: string;
}

/** What each agent on the board is doing there. The board doesn't know whether an agent that
    has no task and isn't waiting is still running, so it says when it last wrote. */
export function agentRows(board: Board): AgentRow[] {
  return board.members.map((member: BoardMember): AgentRow => {
    const mine = board.tasks.filter((task) => task.assignee === member.identity);
    const has = `Has ${mine.map((task) => task.task_id).join(", ")}`;
    const base = { identity: member.identity, agentType: member.agent_type, sessionId: member.parent_workflow_id ?? member.workflow_id };
    const { wait } = member;
    const waiting = wait && `${wait.notify ? "atching" : "aiting"} for ${filterText(wait.filter)}`;
    if (wait && (!wait.notify || mine.length === 0)) {
      return { ...base, doing: wait.notify ? "watching" : "waiting", line: mine.length > 0 ? `${has}, w${waiting}` : `W${waiting}`, since: span(wait.since, board.as_of) };
    }
    if (mine.length > 0) {
      const oldest = mine.map((task) => task.times.assigned_at).filter((at) => at !== null).sort()[0];
      return { ...base, doing: "working", line: waiting ? `${has}, w${waiting}` : has, since: oldest ? span(oldest, board.as_of) : "" };
    }
    return { ...base, doing: "neither", line: "Last wrote to the board", since: `${span(member.last_seen, board.as_of)} ago` };
  });
}
