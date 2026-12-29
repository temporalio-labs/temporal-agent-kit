"""The agent's side of export: when to schedule ``export_events``, and how far it has got.

Workflow code. The agent keeps the watermark and runs one export at a time as a background
task, so a turn never waits on the sink and an idle agent schedules nothing. Triggers that
arrive while an export runs merge into the next one.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, is_cancelled_exception

from temporal_agent_kit.event_export.activity import EXPORT_EVENTS_ACTIVITY, ExportEventsInput
from temporal_agent_kit.event_export.stream import (
    ExportedStream,
    ExportWatermark,
    StreamKey,
    WorkflowStreamCursor,
)

EXPORT_INTERVAL_WHILE_BUSY = timedelta(seconds=30)
"""The longest a running turn's events wait for an export, so a long turn (and the subagent turns
it links) is not invisible in the sink until it ends."""

EXPORT_AFTER_EVENTS = 1000
"""Export once this many events have been published since the last export."""

FINAL_EXPORT_TIMEOUT = timedelta(seconds=30)
"""The longest a closing agent waits for its last export before it closes anyway. What it didn't
export stays in the stream, readable while the closed workflow's history is retained."""

_START_TO_CLOSE_TIMEOUT = timedelta(seconds=10)
"""Far longer than storing a page takes, and short enough that a sink that hangs doesn't hold the
worker's Activity slots, which tools and model calls need too."""

_RETRY = RetryPolicy(
    initial_interval=timedelta(minutes=1),
    backoff_coefficient=2,
    maximum_interval=timedelta(minutes=10),
)
"""Retries until the sink is back, so an idle agent's last turn gets there too. The waits are long
because the export is in no hurry, and hold no Activity slot."""

_FINAL_RETRY = RetryPolicy(maximum_attempts=2)
"""The agent is waiting to close, so the last export gets one prompt retry."""


class EventExporter:
    """Schedules ``export_events`` for one agent's stream.

    ``stream_offset`` reads the stream's current offset; everything before it was published by
    workflow tasks the server has seen by the time it sees the export's command, so it is the
    export's ``until``. ``busy`` says whether a turn is running.
    """

    def __init__(self, stream_offset: Callable[[], int], busy: Callable[[], bool]) -> None:
        self._stream_offset = stream_offset
        self._busy = busy
        self._watermark = ExportWatermark(cursor=WorkflowStreamCursor(offset=0), next_seq=0)
        # Where the last export was to end, whether or not it got there: after an error that
        # isn't retried, the next export waits for more events.
        self._attempted = 0
        # While an export runs: the workflow time by which its page's first attempt is over.
        self._first_attempt_ends: float | None = None
        self._requested = False
        self._finishing = False
        self._task: asyncio.Task[None] | None = None

    def request(self) -> None:
        """Export soon: at a turn's end, say. Requests made while an export runs merge."""
        self._requested = True

    def start(self) -> None:
        """Start exporting in the background. Call it once, from the workflow's run."""
        self._task = asyncio.create_task(self._run())

    async def finish(self) -> None:
        """Export everything published so far, then stop. Gives up when the export fails or
        ``FINAL_EXPORT_TIMEOUT`` runs out."""
        if self._task is None:
            return
        deadline = workflow.time() + FINAL_EXPORT_TIMEOUT.total_seconds()
        self._finishing = True
        # An export past its first attempt is one the sink failed, most likely waiting to retry:
        # the final export replaces it.
        await _finish_by(self._task, self._first_attempt_ends)
        self._task = None
        await _finish_by(asyncio.create_task(self._export(_FINAL_RETRY)), deadline)
        if left := self._stream_offset() - self._watermark.cursor.offset:
            workflow.logger.warning("Closing with %d events not exported", left)

    def _interval_needed(self) -> bool:
        """Whether a running turn has events no export has tried to copy. Without that condition,
        a turn waiting days for an approval would fill its history with timers."""
        return self._busy() and self._stream_offset() > self._attempted

    def _volume_reached(self) -> bool:
        return self._stream_offset() - self._attempted >= EXPORT_AFTER_EVENTS

    async def _run(self) -> None:
        while not self._finishing:
            interval_needed = self._interval_needed()
            try:
                # The timeout is the interval timer. A change in whether it is needed wakes the
                # loop to arm or disarm it.
                await workflow.wait_condition(
                    lambda: (
                        self._finishing
                        or self._requested
                        or self._volume_reached()
                        or self._interval_needed() != interval_needed
                    ),
                    timeout=EXPORT_INTERVAL_WHILE_BUSY if interval_needed else None,
                    timeout_summary="event export interval",
                )
            except asyncio.TimeoutError:
                self._requested = True
            if not self._finishing and (self._requested or self._volume_reached()):
                self._requested = False
                await self._export(_RETRY)

    async def _export(self, retry: RetryPolicy) -> None:
        """Export everything published so far. A failure that isn't retried leaves the watermark
        after the last page stored, where the next trigger's export starts."""
        until = self._stream_offset()
        self._attempted = until
        try:
            while self._watermark.cursor.offset < until:
                await self._export_page(until, retry)
        except ActivityError as e:
            if is_cancelled_exception(e):
                raise
            workflow.logger.warning("Event export failed: %s", e.cause or e)
        finally:
            self._first_attempt_ends = None

    async def _export_page(self, until: int, retry: RetryPolicy) -> None:
        info = workflow.info()
        self._first_attempt_ends = workflow.time() + _START_TO_CLOSE_TIMEOUT.total_seconds()
        self._watermark = await workflow.execute_activity(
            EXPORT_EVENTS_ACTIVITY,
            ExportEventsInput(
                stream=ExportedStream(
                    key=StreamKey(
                        namespace=info.namespace,
                        workflow_id=info.workflow_id,
                        first_execution_run_id=info.first_execution_run_id,
                    ),
                    agent_type=info.workflow_type,
                ),
                watermark=self._watermark,
                until=WorkflowStreamCursor(offset=until),
            ),
            result_type=ExportWatermark,
            start_to_close_timeout=_START_TO_CLOSE_TIMEOUT,
            retry_policy=retry,
            summary="export events",
        )


async def _finish_by(task: asyncio.Task[None], deadline: float | None) -> None:
    """Wait for ``task`` until the workflow time ``deadline`` (``None`` for no limit), then
    cancel it and the export it is running."""
    timeout = None if deadline is None else deadline - workflow.time()
    if timeout is not None and timeout <= 0:
        task.cancel()
    else:
        try:
            await workflow.wait_condition(
                task.done, timeout=timeout, timeout_summary="final event export"
            )
        except asyncio.TimeoutError:
            task.cancel()
    try:
        await task
    except (asyncio.CancelledError, ActivityError) as e:
        if not is_cancelled_exception(e):
            raise
