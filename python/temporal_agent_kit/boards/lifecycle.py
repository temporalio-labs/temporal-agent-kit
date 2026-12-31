"""Closing and reopening a board from the code that started its agents."""

from __future__ import annotations

import uuid
from datetime import timedelta
from typing import TypeVar

from pydantic import BaseModel
from temporalio.client import Client
from temporalio.common import RetryPolicy

from temporal_agent_kit.boards.operations import (
    CLOSE,
    REOPEN,
    BoardClosedResult,
    Joined,
    LifecycleInput,
)

_R = TypeVar("_R", bound=BaseModel)


async def close_board(
    client: Client, *, board_id: str, task_queue: str, reason: str | None = None
) -> None:
    """Close a board, once its agents are done with it. Closing a closed board does nothing.

    Unfinished tasks are canceled, waiting agents are told, and later writes are refused. All its
    data is kept. It runs on a worker on ``task_queue``, one with ``AgentKitPlugin(boards=...)``,
    so the caller needs no access to the database."""
    await _run(client, CLOSE, board_id, task_queue, reason, BoardClosedResult)


async def reopen_board(
    client: Client, *, board_id: str, task_queue: str, reason: str | None = None
) -> None:
    """Let agents write to a closed board again. Tasks its closing canceled stay canceled."""
    await _run(client, REOPEN, board_id, task_queue, reason, Joined)


async def _run(
    client: Client, name: str, board_id: str, task_queue: str, reason: str | None, result: type[_R]
) -> _R:
    return await client.execute_activity(
        name,
        LifecycleInput(board_id=board_id, reason=reason),
        id=f"{name}-{uuid.uuid4()}",
        task_queue=task_queue,
        result_type=result,
        start_to_close_timeout=timedelta(seconds=30),
        schedule_to_close_timeout=timedelta(minutes=2),
        retry_policy=RetryPolicy(non_retryable_error_types=["NotFoundError"]),
    )
