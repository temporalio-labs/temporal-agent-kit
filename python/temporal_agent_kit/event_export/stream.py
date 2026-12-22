"""What export reads: one agent's stream, the positions in it, and the base class a stream backend
implements so the export Activity can read it.

Everything here is independent of the backend except :data:`StreamCursor`, a union with one
member per backend. Only a :class:`StreamReader` looks inside a cursor.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from temporal_agent_kit.agent_protocol.events import AgentEvent


class StreamKey(BaseModel):
    """Identifies one agent's stream for as long as it exists.

    ``first_execution_run_id`` is Temporal's id for the first run of a workflow's
    Continue-As-New chain. It changes only when a closed workflow id is reused for a new
    session, which starts a new stream, so the key never names two streams.
    """

    model_config = ConfigDict(frozen=True)

    namespace: str = Field(min_length=1)
    workflow_id: str = Field(min_length=1)
    first_execution_run_id: str = Field(min_length=1)


class ExportedStream(BaseModel):
    """A stream being exported, with what the exporter stamps on every row it writes."""

    model_config = ConfigDict(frozen=True)

    key: StreamKey
    agent_type: str = Field(
        min_length=1, description="The agent's registered workflow type, stamped as `agent_type`."
    )


class WorkflowStreamCursor(BaseModel):
    """A boundary in a workflow stream: everything before global offset ``offset``."""

    model_config = ConfigDict(frozen=True)

    backend: Literal["workflow_stream"] = "workflow_stream"
    offset: int = Field(ge=0)


StreamCursor = WorkflowStreamCursor
"""A boundary between two items of one stream, opaque outside its backend's reader and totally
ordered within the stream. Each stream backend adds its own cursor type here, as a union
discriminated by ``backend``."""


class StreamItem(BaseModel):
    """One event read from a stream, with its backend-native position."""

    model_config = ConfigDict(frozen=True)

    event: AgentEvent
    position: int = Field(
        ge=0, description="Where the event sits in its stream: a workflow stream's global offset."
    )


class StreamBatch(BaseModel):
    """One page read from a stream."""

    model_config = ConfigDict(frozen=True)

    items: list[StreamItem]
    next_cursor: StreamCursor = Field(description="The boundary after the last item read.")
    caught_up: bool = Field(description="Whether the read reached its end (`until`, or the stream's end).")


class ExportWatermark(BaseModel):
    """How far export has got in one stream: everything before ``cursor`` is in the sink, and
    the next event exported gets ``seq`` ``next_seq``."""

    model_config = ConfigDict(frozen=True)

    cursor: StreamCursor
    next_seq: int = Field(ge=0)


class StreamReader(ABC):
    """Reads committed ranges of a stream: the only backend-specific part of export.

    A reader never returns an item past ``until``. A reader may accept ``until=None`` (read to
    the end) only if every item it can see is committed.
    """

    @abstractmethod
    async def read(
        self,
        stream: StreamKey,
        after: StreamCursor | None,
        until: StreamCursor | None,
        limit: int,
    ) -> StreamBatch:
        """Up to ``limit`` items from ``after`` (the stream's start when ``None``) to ``until``."""

