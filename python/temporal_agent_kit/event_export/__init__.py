"""Export every agent session's event stream to a queryable sink.

The sink is a copy of the stream, kept in step by the ``export_events`` Activity the agent
schedules at the end of each turn, while a long turn runs, and when it closes: one typed table
per event type, plus span views (``turns``, ``tool_calls``, …) over them. ``AgentKitPlugin``
exports to :data:`DEFAULT_EVENT_SINK`, a DuckLake on the local machine, unless given another
``event_sink``; pass :class:`NullEventSink` to export nothing.
"""

from temporal_agent_kit.event_export.ducklake import (
    DEFAULT_EVENT_SINK,
    EVENTS_DIR_ENV,
    DuckLakeEventSink,
    default_events_dir,
)
from temporal_agent_kit.event_export.sink import EventSink, NullEventSink
from temporal_agent_kit.event_export.stream import (
    ExportedStream,
    ExportWatermark,
    StreamBatch,
    StreamCursor,
    StreamItem,
    StreamKey,
    StreamReader,
    WorkflowStreamCursor,
)

__all__ = [
    "DEFAULT_EVENT_SINK",
    "EVENTS_DIR_ENV",
    "DuckLakeEventSink",
    "EventSink",
    "ExportWatermark",
    "ExportedStream",
    "NullEventSink",
    "StreamBatch",
    "StreamCursor",
    "StreamItem",
    "StreamKey",
    "StreamReader",
    "WorkflowStreamCursor",
    "default_events_dir",
]
