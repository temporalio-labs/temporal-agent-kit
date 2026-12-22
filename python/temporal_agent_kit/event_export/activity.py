"""The ``export_events`` Activity: copy one page of an agent's stream to the sink.

The agent schedules it with its watermark and the range's end, and again from the watermark it
returns until it reaches that end. A page is one read and one append, so an export is short and a
failed one repeats at most a page (the sink is idempotent on ``(stream key, seq)``).
"""

from __future__ import annotations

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

DEFAULT_EXPORT_PAGE_SIZE = 1000
"""The most events one page, and so one sink transaction, holds."""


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
        """Export the first page of ``input``'s range, returning the watermark after it."""
        batch = await self._reader.read(
            input.stream.key, input.watermark.cursor, input.until, self._page_size
        )
        await self._sink.append(input.stream, input.watermark.next_seq, batch.items)
        return ExportWatermark(
            cursor=batch.next_cursor, next_seq=input.watermark.next_seq + len(batch.items)
        )
