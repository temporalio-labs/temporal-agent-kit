import type { BoardEvent, BoardFilter, BoardTaskEventBody } from "$lib/api/types";

/* A board worked out from its log, at any point in it. This follows the same rules as the store's
   own fold, `python/temporal_agent_kit/boards/fold.py`; conformance/boards/fold.jsonl holds the two
   together. */

export type BoardTaskState = "waiting" | "blocked" | "ready" | "in_progress" | "done" | "failed" | "canceled";

export interface BoardTask {
  task_id: string;
  title: string;
  description: string;
  state: BoardTaskState;
  /** The agent that has it. */
  assignee: string | null;
  /** The agents waiting for something to happen on it. */
  waiting: string[];
  comments: number;
  needs: string[];
  labels: Record<string, string>;
  blocked_by: string | null;
  /** The summary it finished with, or why it was canceled. */
  result: string | null;
  times: {
    /** When it last became ready, and when an agent first took it since. */
    ready_at: string | null;
    taken_at: string | null;
    /** When it went to the agent that has it, or had it last. */
    assigned_at: string | null;
    ended_at: string | null;
    /** Who finished it, whoever had it. */
    finished_by: string | null;
  };
}

export interface BoardMember {
  identity: string;
  agent_type: string;
  workflow_id: string;
  parent_workflow_id: string | null;
  /** When it last wrote to the board or began to wait. */
  last_seen: string;
  /** What its turn waits for. With `notify` none is held, and it asked to be told instead. The
      oldest, if there are several. */
  wait: { filter: BoardFilter; since: string; notify: boolean } | null;
}

/** A board after some of its events. Ages are measured from `as_of`. */
export interface Board {
  open: boolean;
  as_of: string;
  /** In the order they were created. */
  tasks: BoardTask[];
  /** In the order they joined. */
  members: BoardMember[];
}

interface Wait {
  notify: boolean;
  identity: string;
  filter: BoardFilter;
  since: string;
}

/** The board after `events`, as it stood at `asOf`. */
export function boardAfter(events: Iterable<BoardEvent>, asOf: string): Board {
  let open = true;
  const tasks = new Map<string, BoardTask>();
  const members = new Map<string, BoardMember>();
  /* The waits still outstanding, oldest first. */
  const waits = new Map<string, Wait>();

  for (const event of events) {
    const { body, ts, identity } = event;
    if (body.type === "member_joined" && event.agent) {
      members.set(identity, { identity, ...event.agent, last_seen: ts, wait: null });
    }
    const member = event.source === "agent" ? members.get(identity) : undefined;
    if (member) member.last_seen = ts;

    if ("task_id" in body) {
      if (body.type === "task_created") tasks.set(body.task_id, newTask(body));
      const task = tasks.get(body.task_id);
      if (task) applyToTask(task, event as BoardEvent<typeof body>);
      continue;
    }
    switch (body.type) {
      case "board_closed":
        open = false;
        break;
      case "board_reopened":
        open = true;
        break;
      case "wait_started":
        waits.set(body.wait_id, { identity, filter: body.filter, since: ts, notify: body.notify });
        break;
      case "wait_resolved":
      case "wait_expired":
        waits.delete(body.wait_id);
        break;
    }
  }

  for (const { identity, filter, since, notify } of waits.values()) {
    const member = members.get(identity);
    if (member && (!member.wait || (member.wait.notify && !notify))) member.wait = { filter, since, notify };
    const task = filter.task_id === null ? undefined : tasks.get(filter.task_id);
    if (task && !task.waiting.includes(identity)) task.waiting.push(identity);
  }
  return { open, as_of: asOf, tasks: [...tasks.values()], members: [...members.values()] };
}

function newTask({ task_id, title, description, needs, labels }: Extract<BoardTaskEventBody, { type: "task_created" }>): BoardTask {
  return {
    task_id,
    title,
    description,
    state: "waiting",
    assignee: null,
    waiting: [],
    comments: 0,
    needs,
    labels: { ...labels },
    blocked_by: null,
    result: null,
    times: { ready_at: null, taken_at: null, assigned_at: null, ended_at: null, finished_by: null }
  };
}

function applyToTask(task: BoardTask, { body, ts, identity }: BoardEvent<BoardTaskEventBody>): void {
  switch (body.type) {
    case "comment_posted":
      task.comments += 1;
      break;
    case "labels_changed":
      for (const [key, change] of Object.entries(body.changes)) {
        if (change.new === null) delete task.labels[key];
        else task.labels[key] = change.new;
      }
      break;
    case "task_updated":
      Object.assign(task, { title: body.title, description: body.description, needs: body.needs });
      if (body.waiting) Object.assign(task, { state: "waiting", blocked_by: null });
      break;
    case "task_ready":
      Object.assign(task, { state: "ready", blocked_by: null });
      task.times = { ready_at: ts, taken_at: null, assigned_at: null, ended_at: null, finished_by: null };
      break;
    case "task_blocked":
      Object.assign(task, { state: "blocked", blocked_by: body.blocked_by });
      break;
    case "task_assigned":
      /* One put back may have to wait again; the event that says whether it is ready follows. */
      task.state = body.assignee === null ? "waiting" : "in_progress";
      task.assignee = body.assignee;
      task.times.assigned_at = body.assignee === null ? null : ts;
      task.times.taken_at ??= task.times.assigned_at;
      break;
    case "task_canceled":
      Object.assign(task, { state: "canceled", assignee: null, result: body.reason });
      task.times.ended_at = ts;
      break;
    case "task_finished":
      Object.assign(task, { state: body.outcome, assignee: null, result: body.summary });
      task.times.ended_at = ts;
      task.times.finished_by = identity;
      break;
  }
}
