"""A board's current state, and the one function that computes it from the log.

:func:`apply_event` is what a write uses to update the tables and what a replay uses to rebuild
the board as it stood at any ``seq``, so the tables and the log can't follow different rules.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, Field

from temporal_agent_kit.boards.models import (
    WAIT_EVENT_TYPES,
    Author,
    BoardCaller,
    BoardClosed,
    BoardCreated,
    BoardFilter,
    BoardReopened,
    CallbackSpec,
    CommentPosted,
    LabelsChanged,
    LogEvent,
    MemberJoined,
    Retention,
    SessionKey,
    Source,
    TaskAssigned,
    TaskBlocked,
    TaskCanceled,
    TaskCreated,
    TaskFinished,
    TaskReady,
    TaskUpdated,
    WaitContinued,
    WaitExpired,
    WaitResolved,
    WaitStarted,
)


class BoardRow(BaseModel):
    """The board itself."""

    created_at: datetime
    last_activity_at: datetime
    last_seq: int
    last_ts: datetime
    open: bool = True
    retention: Retention


class CommentRow(BaseModel):
    """A comment on a task."""

    comment_id: str
    task_id: str
    seq: int
    ts: datetime
    author: Author
    text: str


class TaskState(StrEnum):
    WAITING = "waiting"
    BLOCKED = "blocked"
    READY = "ready"
    IN_PROGRESS = "in_progress"
    DONE = "done"
    FAILED = "failed"
    CANCELED = "canceled"


ENDED = frozenset({TaskState.DONE, TaskState.FAILED, TaskState.CANCELED})


class TaskRow(BaseModel):
    task_id: str
    title: str
    description: str
    needs: tuple[str, ...]
    labels: dict[str, str] = Field(default_factory=dict)
    state: TaskState = TaskState.WAITING
    version: int = 1
    created_by: Author
    created_seq: int
    last_seq: int
    assignee: str | None = Field(default=None, description="The identity of the agent that has it.")
    comments: int = 0
    blocked_by: str | None = None
    result: str | None = Field(
        default=None, description="The summary it finished with, or why it was canceled."
    )


class MemberRow(BaseModel):
    """An agent session on the board, and the callback it registered."""

    session: SessionKey
    identity: str
    agent_id: str
    agent_type: str
    parent_workflow_id: str | None = None
    joined_seq: int
    joined_at: datetime
    callback: CallbackSpec | None = None


class WaitState(StrEnum):
    PENDING = "pending"
    CONTINUED = "continued"
    RESOLVED = "resolved"
    EXPIRED = "expired"


class WaitRow(BaseModel):
    """One ``board_wait`` call. ``continued`` is pending with its turn over: its result goes to
    the agent's handler."""

    wait_id: str
    caller: BoardCaller
    identity: str
    filter: BoardFilter
    after: int
    started_seq: int
    started_at: datetime
    state: WaitState = WaitState.PENDING
    event_seq: int | None = None
    ended_at: datetime | None = None

    @property
    def outstanding(self) -> bool:
        return self.state in (WaitState.PENDING, WaitState.CONTINUED)


class BoardState(BaseModel):
    """A whole board, or just the rows some events touch. Keys are the rows' ids, and a member's
    is its identity."""

    board: BoardRow | None = None
    comments: dict[str, CommentRow] = Field(default_factory=dict)
    tasks: dict[str, TaskRow] = Field(default_factory=dict)
    members: dict[str, MemberRow] = Field(default_factory=dict)
    waits: dict[str, WaitRow] = Field(default_factory=dict)


def apply_event(state: BoardState, event: LogEvent) -> None:
    """Update ``state`` with one event. The rows the event is about must be in ``state``; see
    :func:`task_of` and :func:`wait_of` for which those are."""
    body, seq, ts, author = event.body, event.seq, event.ts, event.author
    if isinstance(body, BoardCreated):
        state.board = BoardRow(
            created_at=ts, last_activity_at=ts, last_seq=seq, last_ts=ts, retention=body.retention
        )
    assert state.board is not None, "the first event of a board creates it"
    board = state.board
    board.last_seq, board.last_ts = seq, ts
    if author.source is not Source.SYSTEM and body.type not in WAIT_EVENT_TYPES:
        board.last_activity_at = ts

    if isinstance(body, TaskCreated):
        state.tasks[body.task_id] = TaskRow(
            task_id=body.task_id,
            title=body.title,
            description=body.description,
            needs=body.needs,
            labels=dict(body.labels),
            created_by=author,
            created_seq=seq,
            last_seq=seq,
        )
    if (task_id := task_of(event)) is not None:
        _apply_to_task(state.tasks[task_id], event)

    if isinstance(body, CommentPosted):
        state.comments[body.comment_id] = CommentRow(
            comment_id=body.comment_id,
            task_id=body.task_id,
            seq=seq,
            ts=ts,
            author=author,
            text=body.text,
        )
    elif isinstance(body, BoardClosed):
        board.open = False
    elif isinstance(body, BoardReopened):
        board.open = True
    elif isinstance(body, MemberJoined):
        assert author.agent is not None
        state.members[author.identity] = MemberRow(
            session=author.agent.session,
            identity=author.identity,
            agent_id=author.agent.agent_id,
            agent_type=author.agent.agent_type,
            parent_workflow_id=author.agent.parent_workflow_id,
            joined_seq=seq,
            joined_at=ts,
            callback=body.callback,
        )
    elif isinstance(body, WaitStarted):
        assert author.agent is not None
        state.waits[body.wait_id] = WaitRow(
            wait_id=body.wait_id,
            caller=author.agent,
            identity=author.identity,
            filter=body.filter,
            after=body.after,
            started_seq=seq,
            started_at=ts,
        )
    elif isinstance(body, WaitContinued):
        state.waits[body.wait_id].state = WaitState.CONTINUED
    elif isinstance(body, WaitResolved):
        wait = state.waits[body.wait_id]
        wait.state, wait.event_seq, wait.ended_at = (WaitState.RESOLVED, body.event_seq, ts)
    elif isinstance(body, WaitExpired):
        wait = state.waits[body.wait_id]
        wait.state, wait.ended_at = WaitState.EXPIRED, ts


def _apply_to_task(task: TaskRow, event: LogEvent) -> None:
    body = event.body
    task.last_seq = event.seq
    if isinstance(body, TaskUpdated):
        task.title, task.description, task.needs = (body.title, body.description, body.needs)
        task.version += 1
        if body.waiting:
            task.state, task.blocked_by = TaskState.WAITING, None
    elif isinstance(body, TaskReady):
        task.state, task.blocked_by = TaskState.READY, None
    elif isinstance(body, TaskBlocked):
        task.state, task.blocked_by = TaskState.BLOCKED, body.blocked_by
    elif isinstance(body, CommentPosted):
        task.comments += 1
    elif isinstance(body, TaskAssigned):
        # A task put back may have to wait again, if its needs changed meanwhile: the event that
        # says whether it is ready follows.
        task.state = TaskState.WAITING if body.assignee is None else TaskState.IN_PROGRESS
        task.assignee = body.assignee
    elif isinstance(body, LabelsChanged):
        for key, change in body.changes.items():
            if change.new is None:
                task.labels.pop(key, None)
            else:
                task.labels[key] = change.new
    elif isinstance(body, TaskCanceled):
        task.state, task.assignee, task.result = TaskState.CANCELED, None, body.reason
    elif isinstance(body, TaskFinished):
        task.state, task.assignee, task.result = (TaskState(body.outcome), None, body.summary)


def task_of(event: LogEvent) -> str | None:
    return getattr(event.body, "task_id", None)


def wait_of(event: LogEvent) -> str | None:
    return getattr(event.body, "wait_id", None)


def replay(events: Iterable[LogEvent], *, until: int | None = None) -> BoardState:
    """The board as it stood after event ``until``, or after the last of ``events``."""
    state = BoardState()
    for event in events:
        if until is not None and event.seq > until:
            break
        apply_event(state, event)
    return state
