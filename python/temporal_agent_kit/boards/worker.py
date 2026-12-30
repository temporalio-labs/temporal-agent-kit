"""What a worker with a board store registers, and does as it starts."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator, Callable
from typing import Any

from temporalio.client import Client

from temporal_agent_kit.boards.activities import BoardActivities, NotifierActivities
from temporal_agent_kit.boards.notifier import BoardNotifierWorkflow
from temporal_agent_kit.boards.store import BoardStore
from temporal_agent_kit.boards.views import BoardViewActivities
from temporal_agent_kit.web.task_queue_status import NO_WORKER, describe_task_queue_workers

logger = logging.getLogger(__name__)


def board_registrations(
    client: Client, store: BoardStore, task_queue: str
) -> tuple[list[Callable[..., Any]], list[type]]:
    """The activities and workflows for a worker on ``task_queue``."""
    activities = [*BoardActivities(client, store).all, *BoardViewActivities(store).all]
    if store.notifier_task_queue not in (None, task_queue):
        return activities, []
    return [*activities, *NotifierActivities(client, store).all], [BoardNotifierWorkflow]


@contextlib.asynccontextmanager
async def serve_boards(client: Client, store: BoardStore, task_queue: str) -> AsyncIterator[None]:
    """Set up ``store`` as a worker starts, and release its connections when the worker stops."""
    starting = asyncio.create_task(_start(client, store, task_queue))
    try:
        yield
    finally:
        starting.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await starting
        await store.close()


async def _start(client: Client, store: BoardStore, task_queue: str) -> None:
    # Nothing here is worth stopping the worker for: each operation opens the store for itself.
    notifier_queue = store.notifier_task_queue or task_queue
    try:
        await store.open()
        if notifier_queue != task_queue:
            workers = await describe_task_queue_workers(client, [notifier_queue])
            if workers.for_task_queue(notifier_queue).status == NO_WORKER:
                logger.warning(
                    "No worker serves task queue %r, which the board store names for waking "
                    "agents. Until one does, agents waiting on a board won't be woken.",
                    notifier_queue,
                )
    except Exception:  # noqa: BLE001
        logger.exception("Couldn't open the board store, or check its notifier's task queue")
