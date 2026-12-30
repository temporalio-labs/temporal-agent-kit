"""The workflow that wakes a board's agents and acts on its deadlines."""

from __future__ import annotations

import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from temporal_agent_kit.boards.operations import (
        DELIVER,
        NOTIFIER_SIGNAL,
        NOTIFIER_WORKFLOW,
        PROCESS_DUE,
        DeliverInput,
        Due,
        ProcessDueInput,
    )

_ATTEMPT = timedelta(seconds=30)
_RETRY = RetryPolicy(maximum_interval=timedelta(seconds=30))


@workflow.defn(name=NOTIFIER_WORKFLOW)
class BoardNotifierWorkflow:
    """One runs for each board that owes an agent something or has a deadline ahead.

    It holds nothing of the board's, so ending it loses nothing: the next write that needs it, or
    the next worker to start, starts it again."""

    @workflow.init
    def __init__(self, board_id: str) -> None:
        self._board_id = board_id
        self._look_again = False
        self._delivering: dict[str, asyncio.Task[None]] = {}

    @workflow.signal(name=NOTIFIER_SIGNAL)
    def look_again(self) -> None:
        self._look_again = True

    @workflow.run
    async def run(self, board_id: str) -> None:
        while True:
            # Cleared before the read, so a signal that arrives during it means another look.
            self._look_again = False
            due = await workflow.execute_activity(
                PROCESS_DUE,
                ProcessDueInput(board_id=board_id, now=workflow.now()),
                result_type=Due,
                start_to_close_timeout=_ATTEMPT,
                retry_policy=_RETRY,
            )
            for delivery in due.deliveries:
                if delivery.id not in self._delivering:
                    self._delivering[delivery.id] = asyncio.create_task(self._deliver(delivery))
            if due.next_due_in is None and not self._delivering and not self._look_again:
                return
            if workflow.info().is_continue_as_new_suggested():
                # What is being delivered is still owed, so the next run delivers it.
                for task in self._delivering.values():
                    task.cancel()
                workflow.continue_as_new(board_id)
            try:
                await workflow.wait_condition(lambda: self._look_again, timeout=due.next_due_in)
            except asyncio.TimeoutError:
                pass

    async def _deliver(self, delivery: DeliverInput) -> None:
        # On its own, so that an agent that can't be reached doesn't hold up the others.
        try:
            await workflow.execute_activity(
                DELIVER, delivery, start_to_close_timeout=_ATTEMPT, retry_policy=_RETRY
            )
        finally:
            del self._delivering[delivery.id]
            # For what that agent has been owed since.
            self._look_again = True
