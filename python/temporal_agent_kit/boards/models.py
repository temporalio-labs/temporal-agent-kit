"""What a board is made of: who writes to it, what a filter matches, and the events in its log.

Imported by workflow code, so it holds data types only.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

BoardId = Annotated[str, StringConstraints(min_length=1, max_length=128)]
"""A board's name, chosen by whoever starts the agents that share it."""

CODE_IDENTITY = "code"
"""The identity of the developer's own code, when it closes or reopens a board."""

SYSTEM_IDENTITY = "system"
"""The identity of what the board does by itself: expired waits and idle closes."""

DEFAULT_IDLE_TIMEOUT = timedelta(days=7)

_IDENTITY = re.compile(r"[A-Za-z0-9_]+(?:-+[A-Za-z0-9_]+)*")


def valid_identity(identity: str) -> str:
    """``identity``, if an agent can have it. Raises ``ValueError`` if not."""
    if len(identity) > 100 or not _IDENTITY.fullmatch(identity):
        raise ValueError(
            f"{identity!r} can't be an agent's identity on a board: use up to 100 letters, "
            f"digits, '-' and '_', starting and ending with a letter, digit or '_'"
        )
    return identity


def identity_from_agent_type(agent_type: str) -> str:
    """The identity an agent gets by default: its type, with anything else made ``-``."""
    return re.sub(r"[^A-Za-z0-9_]+", "-", agent_type).strip("-")[:100].strip("-") or "agent"


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True)


# ---------------------------------------------------------------------------
# Who
# ---------------------------------------------------------------------------


class Source(StrEnum):
    """What kind of writer made a change. The worker sets it, so an agent can't pass itself off
    as anything else."""

    AGENT = "agent"
    CODE = "code"
    SYSTEM = "system"


class SessionKey(_Frozen):
    """One agent session. The run id tells apart sessions that reused a workflow id."""

    namespace: str
    workflow_id: str
    first_execution_run_id: str


class BoardCaller(SessionKey):
    """The agent session, turn and tool call behind a board activity.

    Named as the exported event tables name them (``contract/event-sink.sql``), because these
    columns are what joins a board to its agents' events. The turn's are ``None`` for joining,
    which happens before the agent's first turn.
    """

    agent_id: str
    agent_type: str
    parent_workflow_id: str | None = None
    turn_id: str | None = None
    turn_number: int | None = None
    message_id: str | None = None
    tool_id: str | None = None

    @property
    def session(self) -> SessionKey:
        return SessionKey(
            namespace=self.namespace,
            workflow_id=self.workflow_id,
            first_execution_run_id=self.first_execution_run_id,
        )


class Author(_Frozen):
    """Who made one change. ``agent`` is set exactly when ``source`` is ``agent``."""

    source: Source
    identity: str
    agent: BoardCaller | None = None


# ---------------------------------------------------------------------------
# Filters
# ---------------------------------------------------------------------------


class EventKind(StrEnum):
    """The kinds of change an agent can wait for or be called about."""

    COMMENT = "comment"
    LABEL = "label"
    TASK_READY = "task_ready"
    TASK_BLOCKED = "task_blocked"
    TASK_ASSIGNED = "task_assigned"
    TASK_FINISHED = "task_finished"
    BOARD_CLOSED = "board_closed"


class BoardFilter(_Frozen):
    """Which events a wait or a callback is about. Every field given has to match."""

    task_id: str | None = Field(default=None, description="Only events on this task.")
    labels: dict[str, str] = Field(
        default_factory=dict, description="Labels the task must have, each with this value."
    )
    kinds: tuple[EventKind, ...] | None = Field(
        default=None,
        description="Kinds of event. 'task_finished' is any end: done, failed or canceled. "
        "None is every kind with a task_id, and 'comment' without one.",
    )
    only_for_me: bool = Field(
        default=False,
        description="Only text that @mentions this agent, and tasks others assign to it. For "
        "callbacks.",
    )
    include_own: bool = Field(
        default=False, description="Whether this agent's own comments and changes match."
    )

    @classmethod
    def for_me(cls) -> BoardFilter:
        """Text that @mentions the agent, and tasks other agents assign to it."""
        return cls(only_for_me=True)

    @property
    def matched_kinds(self) -> frozenset[EventKind]:
        """``kinds``, or what it stands for when it is ``None``."""
        if self.kinds is not None:
            return frozenset(self.kinds)
        return frozenset(EventKind if self.task_id is not None else (EventKind.COMMENT,))


# ---------------------------------------------------------------------------
# Lifecycle policy
# ---------------------------------------------------------------------------


class Retention(_Frozen):
    """When a board nobody writes to is closed. A closed board keeps all its data."""

    idle_timeout: timedelta | None = Field(
        default=DEFAULT_IDLE_TIMEOUT,
        description="Close the board after this long with no writes. None never closes it.",
    )

    @classmethod
    def never_close(cls) -> Retention:
        """For a board that is reused over time."""
        return cls(idle_timeout=None)


# ---------------------------------------------------------------------------
# The log
# ---------------------------------------------------------------------------


class BoardCreated(_Frozen):
    type: Literal["board_created"] = "board_created"
    retention: Retention


class BoardClosed(_Frozen):
    type: Literal["board_closed"] = "board_closed"
    reason: str | None = None


class BoardReopened(_Frozen):
    type: Literal["board_reopened"] = "board_reopened"
    reason: str | None = None


class CallbackSpec(_Frozen):
    """The handler an agent wants called about events, and which."""

    handler: str
    filter: BoardFilter


class MemberJoined(_Frozen):
    type: Literal["member_joined"] = "member_joined"
    callback: CallbackSpec | None = None


class LabelChange(_Frozen):
    old: str | None
    new: str | None


class _TaskEvent(_Frozen):
    task_id: str


_MENTIONS = "The identities @mentioned, as written, on the board or not."


class CommentPosted(_TaskEvent):
    type: Literal["comment_posted"] = "comment_posted"
    comment_id: str
    text: str
    mentions: tuple[str, ...] = Field(default=(), description=_MENTIONS)


class LabelsChanged(_TaskEvent):
    type: Literal["labels_changed"] = "labels_changed"
    changes: dict[str, LabelChange]


class TaskCreated(_TaskEvent):
    type: Literal["task_created"] = "task_created"
    title: str
    description: str
    needs: tuple[str, ...] = ()
    labels: dict[str, str] = Field(default_factory=dict)
    mentions: tuple[str, ...] = Field(default=(), description=_MENTIONS)


class TaskUpdated(_TaskEvent):
    """The task as it reads after the change, and why it was made."""

    type: Literal["task_updated"] = "task_updated"
    title: str
    description: str
    needs: tuple[str, ...]
    reason: str
    waiting: bool = Field(
        default=False, description="Whether the new needs send the task back to waiting."
    )
    mentions: tuple[str, ...] = Field(default=(), description=_MENTIONS)
    new_mentions: tuple[str, ...] = Field(
        default=(), description="Those of them the task didn't mention before the change."
    )


class TaskReady(_TaskEvent):
    type: Literal["task_ready"] = "task_ready"


class TaskBlocked(_TaskEvent):
    type: Literal["task_blocked"] = "task_blocked"
    blocked_by: str = Field(description="The needed task that failed or was canceled.")


class TaskAssigned(_TaskEvent):
    """The task changed hands: it was claimed, handed over, or put back for anyone to claim."""

    type: Literal["task_assigned"] = "task_assigned"
    previous: str | None = Field(description="The identity of who had it, or None for nobody.")
    assignee: str | None = Field(description="The identity of who has it now, or None.")


class TaskCanceled(_TaskEvent):
    type: Literal["task_canceled"] = "task_canceled"
    reason: str | None = None


class TaskFinished(_TaskEvent):
    type: Literal["task_finished"] = "task_finished"
    outcome: Literal["done", "failed"]
    summary: str


class WaitStarted(_Frozen):
    type: Literal["wait_started"] = "wait_started"
    wait_id: str
    filter: BoardFilter
    after: int


class WaitContinued(_Frozen):
    """The wait outlasted the time its turn could hold it; the agent's handler gets the result."""

    type: Literal["wait_continued"] = "wait_continued"
    wait_id: str


class WaitResolved(_Frozen):
    type: Literal["wait_resolved"] = "wait_resolved"
    wait_id: str
    event_seq: int


class WaitExpired(_Frozen):
    type: Literal["wait_expired"] = "wait_expired"
    wait_id: str
    reason: Literal["timed_out", "replaced", "agent_gone"] = Field(
        default="timed_out",
        description="'replaced': the agent waited again for the same thing. 'agent_gone': its "
        "result could not be delivered, because the agent had ended.",
    )


EventBody = Annotated[
    BoardCreated
    | BoardClosed
    | BoardReopened
    | MemberJoined
    | CommentPosted
    | LabelsChanged
    | TaskCreated
    | TaskUpdated
    | TaskReady
    | TaskBlocked
    | TaskAssigned
    | TaskCanceled
    | TaskFinished
    | WaitStarted
    | WaitContinued
    | WaitResolved
    | WaitExpired,
    Field(discriminator="type"),
]

WAIT_EVENT_TYPES = frozenset({"wait_started", "wait_continued", "wait_resolved", "wait_expired"})
"""Events about waiting. No filter matches them, and ``board_read`` leaves them out."""


class LogEvent(_Frozen):
    """One entry of a board's log. ``seq`` is the exact order; ``ts`` never runs backwards."""

    seq: int
    ts: datetime
    author: Author
    body: EventBody


class BoardEvent(_Frozen):
    """A log entry as an agent sees it: without the ids that only join it to other data."""

    seq: int
    ts: datetime
    source: Source
    identity: str
    body: EventBody

    @classmethod
    def of(cls, event: LogEvent) -> BoardEvent:
        return cls(
            seq=event.seq,
            ts=event.ts,
            source=event.author.source,
            identity=event.author.identity,
            body=event.body,
        )


# ---------------------------------------------------------------------------
# What a callback is sent
# ---------------------------------------------------------------------------


class NotificationReason(StrEnum):
    MENTION = "mention"
    ASSIGNED = "assigned"
    EVENT = "event"
    WAIT_FINISHED = "wait_finished"
    WAIT_TIMED_OUT = "wait_timed_out"


class NotificationItem(_Frozen):
    """One thing an agent is told about. ``event`` is ``None`` only for a wait that timed out;
    ``wait_id`` and ``waited_for`` are set for the two that end a wait."""

    reason: NotificationReason
    event: BoardEvent | None = None
    wait_id: str | None = None
    waited_for: BoardFilter | None = None


class BoardNotification(BaseModel):
    """What happened on a board that this agent asked to be told about, oldest first."""

    board_id: str
    items: list[NotificationItem]

    def render(self) -> str:
        """The notification as text for the model."""
        # Steering is introduced to the model as something the user sent, which this is not.
        lead = f"Activity on board {self.board_id!r} (a notice from the board, not from the user):"
        return "\n".join([lead, *(_render(item) for item in self.items)])


def _render(item: NotificationItem) -> str:
    if item.event is None:
        return "- The board_wait you made earlier reached its time limit and nothing matched."
    lead = {
        NotificationReason.MENTION: "You were mentioned.",
        NotificationReason.ASSIGNED: "A task was assigned to you. Read its comments first.",
        NotificationReason.EVENT: "New event.",
        NotificationReason.WAIT_FINISHED: "What you were waiting for happened.",
        NotificationReason.WAIT_TIMED_OUT: "",
    }[item.reason]
    event = item.event
    body = event.body.model_dump_json(exclude={"type"}, exclude_defaults=True)
    who = f"{event.identity} ({event.source.value})"
    return f"- {lead} #{event.seq} {event.body.type} by {who}: {body}"
