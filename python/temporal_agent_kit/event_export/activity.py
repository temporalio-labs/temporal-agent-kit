"""The ``export_events`` Activity: copy a committed range of an agent's stream to the sink.

The agent schedules it with its watermark and the range's end. It reads the range page by page
through the backend's :class:`StreamReader`, assigns each event the next ``seq``, appends each
page to the :class:`EventSink` in one call, and heartbeats the watermark between pages, so a
retry resumes after the last page stored instead of rewriting them all. Rewriting would store
nothing new (the sink is idempotent on ``(stream key, seq)``), but slowly.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta

from pydantic import BaseModel, ConfigDict, Field
from temporalio import activity
from temporalio.client import Client

from temporal_agent_kit.event_export.sink import EventSink
from temporal_agent_kit.event_export.stream import (
    ExportedStream,
    ExportWatermark,
    StreamCursor,
    StreamReader,
)
from temporal_agent_kit.event_export.workflow_stream_reader import WorkflowStreamReader

EXPORT_EVENTS_ACTIVITY = "agentkit.export_events"

DEFAULT_EXPORT_PAGE_SIZE = 500
"""The most events one page, and so one sink transaction, holds."""


HEARTBEAT_INTERVAL = timedelta(seconds=15)
"""How often an export heartbeats while the sink stores a page, well within its heartbeat timeout."""


class ExportEventsInput(BaseModel):
    """What the agent hands the export: which stream, how far it has got, and where to stop."""

    model_config = ConfigDict(frozen=True)

    stream: ExportedStream
    watermark: ExportWatermark
    until: StreamCursor | None = Field(
        description="Export only events before this boundary. Required for a workflow stream: "
        "the stream's offset when the agent scheduled the export."
    )


class EventExportActivities:
    """The ``export_events`` Activity, bound to the sink it appends to and the client its
    reader Queries agents with."""

    def __init__(
        self,
        client: Client,
        sink: EventSink,
        *,
        page_size: int = DEFAULT_EXPORT_PAGE_SIZE,
    ) -> None:
        self._reader: StreamReader = WorkflowStreamReader(client)
        self._sink = sink
        self._page_size = page_size

    @activity.defn(name=EXPORT_EVENTS_ACTIVITY)
    async def export_events(self, input: ExportEventsInput) -> ExportWatermark:
        """Export ``input``'s range, returning the watermark after it."""
        watermark = input.watermark
        # A retry resumes after the last page an earlier attempt stored. Heartbeat details
        # arrive decoded to plain values.
        details = activity.info().heartbeat_details
        if details:
            watermark = ExportWatermark.model_validate(details[-1])
        while True:
            batch = await self._reader.read(
                input.stream.key, watermark.cursor, input.until, self._page_size
            )
            async with _heartbeating(watermark):
                await self._sink.append(input.stream, watermark.next_seq, batch.items)
            watermark = ExportWatermark(
                cursor=batch.next_cursor, next_seq=watermark.next_seq + len(batch.items)
            )
            if batch.caught_up:
                # No heartbeat for the last page: the result carries the same watermark, and
                # most exports are one page, so it would be a billed heartbeat per turn.
                return watermark
            activity.heartbeat(watermark)


@asynccontextmanager
async def _heartbeating(watermark: ExportWatermark) -> AsyncIterator[None]:
    """Heartbeat ``watermark``, what is stored so far, for as long as the block runs.

    Without it, an append slower than the heartbeat timeout would be retried while it is still
    writing, and a sink with no unique constraints could store the page twice."""

    async def heartbeat() -> None:
        while True:
            await asyncio.sleep(HEARTBEAT_INTERVAL.total_seconds())
            activity.heartbeat(watermark)

    task = asyncio.create_task(heartbeat())
    try:
        yield
    finally:
        task.cancel()
        await asyncio.wait([task])
