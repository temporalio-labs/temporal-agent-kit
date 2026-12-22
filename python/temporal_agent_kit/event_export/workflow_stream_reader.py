"""The :class:`StreamReader` for workflow streams: the stream's poll Query.

A workflow stream's events live only in the agent workflow's memory. The poll Query reads them
without copying their payloads into the workflow's history and without making the agent wait,
which an Activity input or the poll Update would not.
"""

from __future__ import annotations

import base64

from temporalio.api.common.v1 import Payload
from temporalio.client import Client
from temporalio.contrib.workflow_streams import PollInput, PollResult
from temporalio.exceptions import ApplicationError

from temporal_agent_kit.agent_protocol.events import TURN_EVENTS_TOPIC, AgentEvent
from temporal_agent_kit.event_export.stream import (
    StreamBatch,
    StreamCursor,
    StreamItem,
    StreamKey,
    StreamReader,
    WorkflowStreamCursor,
)

POLL_QUERY = "__temporal_workflow_stream_poll"


def _decode_wire_payload(data: str) -> Payload:
    """A stream item's payload, as the poll returns it: base64 of the serialized ``Payload``."""
    payload = Payload()
    payload.ParseFromString(base64.b64decode(data))
    return payload


class WorkflowStreamReader(StreamReader):
    """Reads an agent's ``turn_events`` through the stream's poll Query.

    A Query can be answered from workflow state that includes events of a workflow task that has
    not completed, so this reader requires ``until``: the stream's offset when the agent
    scheduled the export, before which everything is committed. It Queries by workflow id with
    no run id, so a read that straddles a Continue-As-New reaches the new run, whose offsets
    continue.
    """

    def __init__(self, client: Client) -> None:
        self._client = client

    async def read(
        self,
        stream: StreamKey,
        after: StreamCursor | None,
        until: StreamCursor | None,
        limit: int,
    ) -> StreamBatch:
        if until is None:
            raise ValueError("a workflow stream is read only up to an explicit `until`")
        if limit < 1:
            raise ValueError(f"limit must be at least 1, got {limit}")
        start = 0 if after is None else after.offset
        if start >= until.offset:
            return StreamBatch(items=[], next_cursor=WorkflowStreamCursor(offset=start), caught_up=True)
        await self._check_stream(stream)
        handle = self._client.get_workflow_handle(stream.workflow_id)
        result = await handle.query(
            POLL_QUERY,
            PollInput(topics=[TURN_EVENTS_TOPIC], from_offset=start),
            result_type=PollResult,
        )
        converter = self._client.data_converter.payload_converter
        items: list[StreamItem] = []
        next_offset = min(result.next_offset, until.offset)
        for wire in result.items:
            if wire.offset >= until.offset:
                break
            if len(items) == limit:
                next_offset = wire.offset
                break
            event = converter.from_payload(_decode_wire_payload(wire.data), AgentEvent)
            items.append(StreamItem(event=event, position=wire.offset))
        return StreamBatch(
            items=items,
            next_cursor=WorkflowStreamCursor(offset=next_offset),
            caught_up=next_offset >= until.offset,
        )

    async def _check_stream(self, stream: StreamKey) -> None:
        """Fail, for good, when the workflow id now belongs to another session's stream."""
        description = await self._client.get_workflow_handle(stream.workflow_id).describe()
        first_run_id = description.raw_description.workflow_execution_info.first_run_id
        if first_run_id and first_run_id != stream.first_execution_run_id:
            raise ApplicationError(
                f"workflow {stream.workflow_id!r} is now another session (first run "
                f"{first_run_id}, not {stream.first_execution_run_id}); its stream is gone",
                type="StreamReplaced",
                non_retryable=True,
            )
