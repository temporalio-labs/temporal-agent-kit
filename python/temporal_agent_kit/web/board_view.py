"""The console's boards page: ask a worker for what its board store holds.

The store belongs to the workers (``AgentKitPlugin(boards=...)``), and so do its credentials. The
server never opens it: it runs the plugin's ``board.view_*`` activities as standalone activities,
as the metrics page does, on the one task queue the registry names for boards.
"""

from __future__ import annotations

import hashlib
from datetime import timedelta
from typing import Annotated, Literal, TypeVar

from pydantic import BaseModel, Field
from temporalio.client import ActivityFailureError, Client
from temporalio.common import ActivityIDConflictPolicy, RetryPolicy
from temporalio.exceptions import ApplicationError, TimeoutError, TimeoutType
from temporalio.service import RPCError, RPCStatusCode

from temporal_agent_kit.boards.views import (
    UNKNOWN_BOARD,
    VIEW_BOARDS,
    VIEW_EVENTS,
    BoardEvents,
    BoardList,
    ViewBoardsInput,
    ViewEventsInput,
)

# A worker that polls picks the activity up at once, unless all its slots are busy.
_START_TIMEOUT = timedelta(seconds=5)
_READ_TIMEOUT = timedelta(seconds=15)


class BoardsNotConfigured(BaseModel):
    """The registry names no task queue to read boards on."""

    status: Literal["not_configured"] = "not_configured"


class BoardsNoWorker(BaseModel):
    """No worker on the boards task queue took the request."""

    status: Literal["no_worker"] = "no_worker"
    task_queue: str


class BoardsNoStore(BaseModel):
    """The worker that took the request has no board store."""

    status: Literal["no_store"] = "no_store"
    task_queue: str


class BoardsUnreadable(BaseModel):
    status: Literal["unreadable"] = "unreadable"
    error: str


class BoardNotFound(BaseModel):
    status: Literal["not_found"] = "not_found"
    board_id: str


class BoardListReady(BoardList):
    status: Literal["ready"] = "ready"


class BoardEventsReady(BoardEvents):
    status: Literal["ready"] = "ready"


BoardsUnavailable = BoardsNotConfigured | BoardsNoWorker | BoardsNoStore | BoardsUnreadable

BoardListAnswer = Annotated[BoardListReady | BoardsUnavailable, Field(discriminator="status")]
BoardEventsAnswer = Annotated[
    BoardEventsReady | BoardNotFound | BoardsUnavailable, Field(discriminator="status")
]

_Read = TypeVar("_Read", bound=BaseModel)


async def list_boards(client: Client, task_queue: str | None, *, limit: int) -> BoardListAnswer:
    """The boards in the store of a worker on ``task_queue``, or why there are none to show."""
    answer = await _read(client, task_queue, VIEW_BOARDS, ViewBoardsInput(limit=limit), BoardList)
    if isinstance(answer, BoardList):
        return BoardListReady(**dict(answer))
    return answer


async def view_events(
    client: Client, task_queue: str | None, board_id: str, *, after: int
) -> BoardEventsAnswer:
    """A board's log after ``seq`` ``after``, a page at a time, or why it can't be shown."""
    call = ViewEventsInput(board_id=board_id, after=after)
    try:
        answer = await _read(client, task_queue, VIEW_EVENTS, call, BoardEvents)
    except _UnknownBoard:
        return BoardNotFound(board_id=board_id)
    if isinstance(answer, BoardEvents):
        return BoardEventsReady(**dict(answer))
    return answer


class _UnknownBoard(Exception):
    pass


async def _read(
    client: Client, task_queue: str | None, name: str, call: BaseModel, result_type: type[_Read]
) -> _Read | BoardsUnavailable:
    """Run one of the views. Requests for the same thing while it is being read share the read,
    however many people have the page open."""
    if task_queue is None:
        return BoardsNotConfigured()
    asked = hashlib.sha256(call.model_dump_json().encode()).hexdigest()[:32]
    try:
        return await client.execute_activity(
            name,
            call,
            id=f"{name}-{task_queue}-{asked}",
            id_conflict_policy=ActivityIDConflictPolicy.USE_EXISTING,
            task_queue=task_queue,
            result_type=result_type,
            schedule_to_start_timeout=_START_TIMEOUT,
            start_to_close_timeout=_READ_TIMEOUT,
            retry_policy=RetryPolicy(maximum_attempts=1),
        )
    except RPCError as e:
        if e.status == RPCStatusCode.UNIMPLEMENTED:
            return BoardsUnreadable(error="This Temporal server can't run standalone activities.")
        raise
    except ActivityFailureError as e:
        cause = e.cause
        if isinstance(cause, TimeoutError):
            if cause.type == TimeoutType.SCHEDULE_TO_START:
                return BoardsNoWorker(task_queue=task_queue)
            return BoardsUnreadable(error="The worker didn't answer in time.")
        if isinstance(cause, ApplicationError):
            if cause.type == UNKNOWN_BOARD:
                raise _UnknownBoard from e
            # What a worker says of an activity it doesn't have.
            if cause.type == "NotFoundError" and "is not registered" in cause.message:
                return BoardsNoStore(task_queue=task_queue)
            return BoardsUnreadable(error=cause.message)
        return BoardsUnreadable(error=str(cause))
