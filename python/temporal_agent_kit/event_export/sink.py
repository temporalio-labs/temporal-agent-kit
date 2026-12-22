"""The extension point every exported event goes through: :class:`EventSink`."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sequence

from temporal_agent_kit.event_export.metrics import (
    MetricsReport,
    MetricsUnsupported,
    MetricsWindow,
)
from temporal_agent_kit.event_export.stream import ExportedStream, StreamItem


class EventSink(ABC):
    """Where the export Activity appends each page of a stream it reads. Subclass it to export
    somewhere else.

    A sink runs in-process on the worker. ``items[i]`` gets ``seq`` ``first_seq + i``, an
    ordinal within the stream that the exporter assigns contiguously, so a retried export
    appends the same events under the same ``seq``. ``append`` must therefore be idempotent on
    ``(stream key, seq)``: re-appending a range already stored stores nothing new.
    """

    @abstractmethod
    async def append(
        self, stream: ExportedStream, first_seq: int, items: Sequence[StreamItem]
    ) -> None:
        """Store ``items``, or raise to have the export retried."""

    async def read_metrics(self, window: MetricsWindow) -> MetricsReport:
        """The deployment's metrics over ``window``, for the console's metrics page. It runs on
        the worker, so with the sink's own credentials. Override it to give a sink the page; one
        that doesn't is shown as not supporting it."""
        return MetricsUnsupported(source=type(self).__name__)


class NullEventSink(EventSink):
    """A sink that stores nothing: pass it to ``AgentKitPlugin(event_sink=...)`` to turn export
    off, for tests or compliance."""

    async def append(
        self, stream: ExportedStream, first_seq: int, items: Sequence[StreamItem]
    ) -> None:
        return None
