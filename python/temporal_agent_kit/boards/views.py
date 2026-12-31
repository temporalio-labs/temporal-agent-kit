"""What the console reads of a store's boards, and the activities that read it.

The web server runs them as standalone activities on a worker that has the store, so it needs no
access to the database. They change nothing: unlike an agent's ``board_read``, looking at a board
from the console doesn't join it, or count as activity on it. The console gets the board's log and
works out the board from it, as :mod:`~temporal_agent_kit.boards.fold` does, so it can show the
board at any point.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field
from temporalio import activity
from temporalio.exceptions import ApplicationError

from temporal_agent_kit.boards.models import BoardEvent, BoardId, LogEvent
from temporal_agent_kit.boards.store import BoardStore, EventQuery

VIEW_BOARDS = "board.view_boards"
VIEW_EVENTS = "board.view_events"

UNKNOWN_BOARD = "unknown_board"

MAX_BOARDS = 500
MAX_EVENTS = 500
# Under the 2 MB Temporal allows an Activity's result.
MAX_PAGE_BYTES = 1_000_000


class ViewBoardsInput(BaseModel):
    model_config = ConfigDict(frozen=True)

    limit: int = Field(ge=1, le=MAX_BOARDS)


class ViewEventsInput(BaseModel):
    model_config = ConfigDict(frozen=True)

    board_id: BoardId
    after: int = Field(ge=0, description="The ``seq`` of the last event already read.")


class BoardListItem(BaseModel):
    board_id: str
    open: bool
    last_activity_at: datetime
    open_tasks: int
    members: int


class BoardList(BaseModel):
    """Boards, the most recently active first. ``more`` is whether there are others."""

    boards: list[BoardListItem]
    more: bool


class EventAgent(BaseModel):
    """The agent that made a change, and whose session to open for it."""

    agent_type: str
    workflow_id: str
    parent_workflow_id: str | None


class ViewedEvent(BoardEvent):
    """``agent`` is set exactly when ``source`` is ``agent``."""

    agent: EventAgent | None

    @classmethod
    def of(cls, event: LogEvent) -> ViewedEvent:
        author = event.author
        return cls(
            seq=event.seq,
            ts=event.ts,
            source=author.source,
            identity=author.identity,
            body=event.body,
            agent=None
            if author.agent is None
            else EventAgent(
                agent_type=author.agent.agent_type,
                workflow_id=author.agent.workflow_id,
                parent_workflow_id=author.agent.parent_workflow_id,
            ),
        )


class BoardEvents(BaseModel):
    """A stretch of a board's log, as read at ``as_of`` on the worker's clock."""

    board_id: str
    created_at: datetime = Field(description="Tells a board from a later one with the same ID.")
    as_of: datetime
    events: list[ViewedEvent]
    more: bool


def _first_page(found: list[LogEvent]) -> list[ViewedEvent]:
    """As many of ``found`` as one answer holds, and at least one."""
    page: list[ViewedEvent] = []
    size = 0
    for event in found[:MAX_EVENTS]:
        viewed = ViewedEvent.of(event)
        size += len(viewed.model_dump_json().encode())
        if page and size > MAX_PAGE_BYTES:
            break
        page.append(viewed)
    return page


class BoardViewActivities:
    """The console's reads, on every worker with a store."""

    def __init__(self, store: BoardStore) -> None:
        self._store = store

    @property
    def all(self) -> list[Callable[..., Any]]:
        return [self.view_boards, self.view_events]

    @activity.defn(name=VIEW_BOARDS)
    async def view_boards(self, call: ViewBoardsInput) -> BoardList:
        page = await self._store.list_boards(limit=call.limit)
        return BoardList(
            boards=[
                BoardListItem(
                    board_id=summary.board_id,
                    open=summary.board.open,
                    last_activity_at=summary.board.last_activity_at,
                    open_tasks=summary.open_tasks,
                    members=summary.members,
                )
                for summary in page.boards
            ],
            more=page.next_page_token is not None,
        )

    @activity.defn(name=VIEW_EVENTS)
    async def view_events(self, call: ViewEventsInput) -> BoardEvents:
        async with self._store.reader(call.board_id) as reader:
            board = await reader.board()
            if board is None:
                raise ApplicationError(
                    f"There is no board {call.board_id!r}", type=UNKNOWN_BOARD, non_retryable=True
                )
            # One more than is sent, to tell whether there is more.
            found = await reader.events(EventQuery(after=call.after, limit=MAX_EVENTS + 1))
            page = _first_page(found)
            return BoardEvents(
                board_id=call.board_id,
                created_at=board.created_at,
                as_of=datetime.now(UTC),
                events=page,
                more=len(page) < len(found),
            )
