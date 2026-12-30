"""The extension point for where boards are kept: :class:`BoardStore`.

A store holds no logic of its own. The core (:mod:`temporal_agent_kit.boards.core`) decides what
each operation does; a store gives it one transaction per operation, which locks the board, and
plain reads and writes inside it. To check one, use
:func:`~temporal_agent_kit.boards.conformance.run_store_conformance`.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Collection
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, JsonValue

from temporal_agent_kit.boards.fold import (
    BoardRow,
    CommentRow,
    MemberRow,
    TaskRow,
    TaskState,
    WaitRow,
)
from temporal_agent_kit.boards.models import LogEvent, NotificationItem, Retention, SessionKey


@dataclass(frozen=True)
class EventQuery:
    """Events in ``seq`` order: those after ``after`` that match every field given.

    ``types`` and ``exclude_types`` are body types. ``latest`` returns the last ``limit`` matches
    instead of the first, still in ``seq`` order."""

    after: int = 0
    limit: int | None = None
    latest: bool = False
    task_id: str | None = None
    workflow_id: str | None = None
    types: Collection[str] | None = None
    exclude_types: Collection[str] = ()


class Delivery(BaseModel):
    """What the log leaves out of a wait: when to give up on it, and whether its result has
    reached the agent."""

    expires_at: datetime | None
    delivered: bool = False


class NotificationRow(BaseModel):
    """One thing an agent's callback is owed. ``batch_id`` is set once it is about to be sent, in
    one message with the others that have it, so that a retry sends the same message."""

    notification_id: str
    session: SessionKey
    seq: int
    item: NotificationItem
    batch_id: str | None = None
    delivered: bool = False


class CallbackState(StrEnum):
    ACTIVE = "active"
    ENDED = "ended"


class MemberStatus(BaseModel):
    """What the log leaves out of a member."""

    last_seen: datetime
    callback: CallbackState | None = None


class BoardSummary(BaseModel):
    """One board in a list of them."""

    board_id: str
    board: BoardRow
    members: int
    open_tasks: int


class BoardListPage(BaseModel):
    boards: list[BoardSummary]
    next_page_token: str | None = None


class BoardReader(ABC):
    """Reads one board, as of one moment."""

    @abstractmethod
    async def board(self) -> BoardRow | None:
        """The board, or ``None`` if nothing has been written to it."""

    @abstractmethod
    async def events(self, query: EventQuery) -> list[LogEvent]: ...

    @abstractmethod
    async def comment(self, comment_id: str) -> CommentRow | None: ...

    @abstractmethod
    async def task(self, task_id: str) -> TaskRow | None: ...

    @abstractmethod
    async def tasks(self, states: Collection[TaskState] | None = None) -> list[TaskRow]:
        """Tasks in the order they were created: all of them, or those in one of ``states``."""

    @abstractmethod
    async def members(self) -> list[tuple[MemberRow, MemberStatus]]:
        """Members in the order they joined."""

    @abstractmethod
    async def wait(self, wait_id: str) -> tuple[WaitRow, Delivery] | None: ...

    @abstractmethod
    async def open_waits(self) -> list[tuple[WaitRow, Delivery]]:
        """Waits still outstanding, and resolved ones whose result hasn't reached the agent,
        oldest first."""

    @abstractmethod
    async def undelivered_notifications(self) -> list[NotificationRow]:
        """In ``seq`` order."""

    @abstractmethod
    async def next_deadline(self) -> datetime | None:
        """The earliest of: an outstanding wait's ``expires_at``, and, if the board is open with an
        ``idle_timeout`` and has no outstanding wait, ``last_activity_at`` plus that timeout."""


class BoardTxn(BoardReader):
    """One operation on one board. It holds the board's lock, and what it writes is all kept or
    all discarded."""

    @abstractmethod
    async def put_board(self, row: BoardRow) -> None: ...

    @abstractmethod
    async def append(self, event: LogEvent) -> None:
        """Add an event. The core numbers it with the ``seq`` after the board's last."""

    @abstractmethod
    async def put_comment(self, row: CommentRow) -> None: ...

    @abstractmethod
    async def put_task(self, row: TaskRow) -> None: ...

    @abstractmethod
    async def put_member(self, row: MemberRow, status: MemberStatus) -> None:
        """Save a member. Raises if another session on the board has the same identity, ignoring
        case."""

    @abstractmethod
    async def put_wait(self, row: WaitRow, delivery: Delivery) -> None: ...

    @abstractmethod
    async def put_notification(self, row: NotificationRow) -> None: ...

    @abstractmethod
    async def saved_write(self, write_key: str) -> JsonValue | None:
        """What the write with this key returned, if it was committed before."""

    @abstractmethod
    async def save_write(self, write_key: str, result: JsonValue) -> None: ...


class BoardStore(ABC):
    """Where a worker keeps boards. Subclass it to keep them somewhere else, and pass an instance
    to ``AgentKitPlugin(boards=...)``.

    ``notifier_task_queue`` is the task queue whose worker wakes agents: the agents' own will do.
    ``None`` is the queue of whichever worker the store is on. ``retention`` is when a new board
    closes by itself, unless the agent that creates it says otherwise.
    """

    def __init__(
        self, *, notifier_task_queue: str | None = None, retention: Retention = Retention()
    ) -> None:
        self.notifier_task_queue = notifier_task_queue
        self.retention = retention

    async def open(self) -> None:
        """Create the tables if there are none. Called when a worker starts, and safe to repeat."""

    async def close(self) -> None:
        """Release connections. Called when a worker stops."""

    @abstractmethod
    def transaction(self, board_id: str) -> AbstractAsyncContextManager[BoardTxn]:
        """Lock the board, then commit on a normal exit and roll back on an exception. Operations
        on one board run one after another; the lock comes before the first read."""

    @abstractmethod
    def reader(self, board_id: str) -> AbstractAsyncContextManager[BoardReader]:
        """Read the board without locking it."""

    @abstractmethod
    async def list_boards(self, *, limit: int, page_token: str | None = None) -> BoardListPage:
        """Boards by ``last_activity_at``, newest first. Raises ``ValueError`` for a
        ``page_token`` it didn't return."""

    @abstractmethod
    async def boards_with_pending_work(self, now: datetime) -> list[str]:
        """Boards that owe an agent something, or have a deadline at or before ``now``."""
