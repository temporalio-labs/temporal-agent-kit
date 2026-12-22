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
from temporalio.exceptions import ActivityError, is_cancelled_exception

from temporal_agent_kit.event_export.activity import EXPORT_EVENTS_ACTIVITY, ExportEventsInput
from temporal_agent_kit.event_export.stream import (
    ExportedStream,
    ExportWatermark,
    StreamKey,
    WorkflowStreamCursor,
)

EXPORT_INTERVAL_WHILE_BUSY = timedelta(seconds=30)
"""How often a running turn exports, so a long turn (and the subagent turns it links) is not
invisible in the sink until it ends."""

EXPORT_AFTER_EVENTS = 1000
"""Export once this many events have been published since the last export."""

FINAL_EXPORT_TIMEOUT = timedelta(seconds=30)
"""How long a closing agent waits for its last export before it closes anyway. What it didn't
export stays in the stream, readable while the closed workflow's history is retained."""

_START_TO_CLOSE_TIMEOUT = timedelta(minutes=5)
_HEARTBEAT_TIMEOUT = timedelta(minutes=1)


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
        self._requested = False
        self._task: asyncio.Task[None] | None = None

    def request(self) -> None:
        """Export soon: at a turn's end, say. Requests made while an export runs merge."""
        self._requested = True

    def start(self) -> None:
        """Start exporting in the background. Call it once, from the workflow's run."""
        self._task = asyncio.create_task(self._run())

    async def finish(self, timeout: timedelta = FINAL_EXPORT_TIMEOUT) -> None:
        """Export everything published so far, waiting up to ``timeout``, then stop."""
        target = self._stream_offset()
        self.request()
        try:
            await workflow.wait_condition(
                lambda: self._watermark.cursor.offset >= target,
                timeout=timeout,
                timeout_summary="final event export",
            )
        except asyncio.TimeoutError:
            workflow.logger.warning(
                "Closing with %d events not exported: the last export did not finish within %s",
                target - self._watermark.cursor.offset,
                timeout,
            )
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, ActivityError) as e:
                # An export still running is cancelled with the loop.
                if not is_cancelled_exception(e):
                    raise
            self._task = None

    def _volume_reached(self) -> bool:
        return self._stream_offset() - self._watermark.cursor.offset >= EXPORT_AFTER_EVENTS

    async def _run(self) -> None:
        while True:
            busy = self._busy()
            try:
                # While a turn runs, the timeout is the interval timer. A change in busy wakes
                # the loop to arm or disarm it.
                await workflow.wait_condition(
                    lambda: self._requested or self._volume_reached() or self._busy() != busy,
                    timeout=EXPORT_INTERVAL_WHILE_BUSY if busy else None,
                    timeout_summary="event export interval",
                )
            except asyncio.TimeoutError:
                self._requested = True
            if self._requested or self._volume_reached():
                self._requested = False
                try:
                    await self._export()
                except ActivityError as e:
                    if is_cancelled_exception(e):
                        raise
                    # Only a failure the Activity won't retry gets here. The next trigger
                    # tries again from the same watermark.
                    workflow.logger.warning("Event export failed: %s", e.cause or e)

    async def _export(self) -> None:
        until = self._stream_offset()
        if until <= self._watermark.cursor.offset:
            return
        info = workflow.info()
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
            heartbeat_timeout=_HEARTBEAT_TIMEOUT,
            summary="export events",
        )
