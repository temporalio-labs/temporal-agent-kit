# ABOUTME: Tests for exporting an agent's stream: the agent schedules export_events after each
# turn, while a long or busy turn runs, and before it closes; it never waits on the sink, and it
# closes anyway when the sink is unreachable. Also the workflow-stream reader's bounds and the
# Activity resuming after the last page an earlier attempt stored.

from __future__ import annotations

import asyncio
import dataclasses
import uuid
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import dataclass, field
from datetime import timedelta

import pytest
import pytest_asyncio
from pydantic import BaseModel
from temporalio import workflow
from temporalio.client import Client, WorkflowHandle
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.contrib.workflow_streams import WorkflowStream, WorkflowStreamClient
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment
from temporalio.worker import UnsandboxedWorkflowRunner, Worker

from temporal_agent_kit import AgentWorkflowRunner, agent
from temporal_agent_kit.agent_protocol import (
    AGENT_STATUS_QUERY,
    SEND_AGENT_MESSAGE_UPDATE,
    TURN_EVENTS_TOPIC,
    AgentConfig,
    AgentEvent,
    AgentEventType,
    AgentMessage,
    AgentMessageReply,
    AgentStatus,
    TextMessage,
    TextReply,
    ToolApprovalPolicy,
    ToolProgressDelta,
)
from temporal_agent_kit.event_export import (
    EventSink,
    ExportedStream,
    ExportWatermark,
    StreamItem,
    StreamKey,
    WorkflowStreamCursor,
)
from temporal_agent_kit.event_export import activity as export_activity
from temporal_agent_kit.event_export.activity import (
    EXPORT_EVENTS_ACTIVITY,
    EventExportActivities,
    ExportEventsInput,
)
from temporal_agent_kit.event_export.exporter import (
    EXPORT_AFTER_EVENTS,
    EXPORT_INTERVAL_WHILE_BUSY,
    FINAL_EXPORT_TIMEOUT,
)
from temporal_agent_kit.event_export.workflow_stream_reader import WorkflowStreamReader
from temporal_agent_kit.plugin import AgentKitPlugin

WAIT = 30


class Work(BaseModel):
    """How many events to publish, then how long to keep the turn open."""

    seconds: float
    publish: int = 0


@agent.defn(name="ExportProbeAgent")
class ExportProbeAgent:
    @agent.init
    def __init__(self, config: AgentConfig) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            stream=WorkflowStream(),
            approval_policy_default=ToolApprovalPolicy.dangerously_skip_all(),
        )

    @agent.accepts
    async def say(self, message: TextMessage) -> TextReply:
        """Reply at once."""
        return TextReply(text=message.text)

    @agent.accepts
    async def work(self, message: Work) -> TextReply:
        """Publish ``publish`` events, then keep the turn open for ``seconds``."""
        for i in range(message.publish):
            self._runner.publish(
                ToolProgressDelta(tool_id="t", tool_name="work", progress_delta=str(i))
            )
        await workflow.sleep(message.seconds)
        return TextReply(text="done")


@dataclass
class Append:
    stream: ExportedStream
    first_seq: int
    items: list[StreamItem]


@dataclass
class RecordingSink(EventSink):
    """Keeps every append. ``gate``, while unset, holds appends; ``failing`` makes them raise."""

    appends: list[Append] = field(default_factory=list)
    gate: asyncio.Event | None = None
    failing: bool = False

    async def append(self, stream: ExportedStream, first_seq: int, items: Sequence[StreamItem]) -> None:
        if self.failing:
            raise RuntimeError("the sink is unreachable")
        if self.gate is not None:
            await self.gate.wait()
        self.appends.append(Append(stream, first_seq, list(items)))

    @property
    def seqs(self) -> list[int]:
        return [a.first_seq + i for a in self.appends for i in range(len(a.items))]

    @property
    def events(self) -> list[AgentEvent]:
        return [item.event for a in self.appends for item in a.items]


@dataclass
class Env:
    environment: WorkflowEnvironment
    task_queue: str
    sink: RecordingSink

    @property
    def client(self) -> Client:
        return self.environment.client


@pytest_asyncio.fixture
async def env() -> AsyncIterator[Env]:
    env = await WorkflowEnvironment.start_time_skipping(data_converter=pydantic_data_converter)
    sink = RecordingSink()
    task_queue = f"export-{uuid.uuid4()}"
    try:
        async with Worker(
            env.client,
            task_queue=task_queue,
            workflows=[ExportProbeAgent],
            activities=[EventExportActivities(env.client, sink).export_events],
            workflow_runner=UnsandboxedWorkflowRunner(),
        ):
            yield Env(env, task_queue, sink)
    finally:
        await env.shutdown()


async def _start(env: Env) -> WorkflowHandle:
    return await env.client.start_workflow(
        "ExportProbeAgent",
        AgentConfig(),
        id=f"export-probe-{uuid.uuid4()}",
        task_queue=env.task_queue,
    )


async def _send(handle: WorkflowHandle, type: str, payload: dict) -> AgentMessageReply:
    return await handle.execute_update(
        SEND_AGENT_MESSAGE_UPDATE, AgentMessage(type=type, payload=payload), result_type=AgentMessageReply
    )


async def _status(handle: WorkflowHandle) -> AgentStatus:
    return await handle.query(AGENT_STATUS_QUERY, result_type=AgentStatus)


async def _until(check: Callable[[], object]) -> None:
    async with asyncio.timeout(WAIT):
        while not await check() if asyncio.iscoroutinefunction(check) else not check():
            await asyncio.sleep(0.05)


async def _exported(env: Env, handle: WorkflowHandle) -> None:
    """Wait until no turn is running and the sink holds everything the agent published."""

    async def done() -> bool:
        if (await _status(handle)).turn_active:
            return False
        head = await WorkflowStreamClient.create(env.client, handle.id).get_offset()
        return len(env.sink.seqs) >= head

    await _until(done)


async def _stream(client: Client, workflow_id: str, through: int) -> list[tuple[int, AgentEvent]]:
    items: list[tuple[int, AgentEvent]] = []
    async for item in WorkflowStreamClient.create(client, workflow_id).subscribe(
        topics=[TURN_EVENTS_TOPIC], from_offset=0, result_type=AgentEvent,
        poll_cooldown=timedelta(milliseconds=10),
    ):
        items.append((item.offset, item.data))
        if item.offset + 1 >= through:
            return items
    return items


def _types(events: Sequence[AgentEvent]) -> list[AgentEventType]:
    return [e.event.type for e in events]


async def test_a_turn_is_exported_once_it_ends(env: Env):
    handle = await _start(env)
    await _send(handle, "say", {"text": "hi"})
    await _exported(env, handle)

    description = await handle.describe()
    head = await WorkflowStreamClient.create(env.client, handle.id).get_offset()
    stream = await _stream(env.client, handle.id, head)
    assert env.sink.seqs == list(range(head))
    assert [(item.position, item.event) for a in env.sink.appends for item in a.items] == stream
    assert _types(env.sink.events)[-1] == AgentEventType.TURN_END
    assert {a.stream for a in env.sink.appends} == {
        ExportedStream(
            key=StreamKey(
                namespace=env.client.namespace,
                workflow_id=handle.id,
                first_execution_run_id=description.run_id,
            ),
            agent_type="ExportProbeAgent",
        )
    }


async def test_a_turn_never_waits_for_the_sink(env: Env):
    env.sink.gate = asyncio.Event()
    handle = await _start(env)
    for text in ("one", "two", "three"):
        reply = await _send(handle, "say", {"text": text})
        await _until_turn_ended(handle, reply.turn_number)
    assert env.sink.appends == []

    env.sink.gate.set()
    await _exported(env, handle)
    head = await WorkflowStreamClient.create(env.client, handle.id).get_offset()
    # Turns that ended while an export ran merged into the next one; nothing went twice.
    assert env.sink.seqs == list(range(head))
    assert len(env.sink.appends) <= 2


async def _until_turn_ended(handle: WorkflowHandle, turn_number: int) -> None:
    async def ended() -> bool:
        status = await _status(handle)
        return status.current_turn >= turn_number and not status.turn_active

    await _until(ended)


async def test_a_closing_agent_exports_what_it_published_last(env: Env):
    handle = await _start(env)
    await _send(handle, "say", {"text": "hi"})
    await handle.signal("close")
    async with asyncio.timeout(WAIT):
        await handle.result()

    assert _types(env.sink.events)[-1] == AgentEventType.AGENT_CLOSED
    head = await WorkflowStreamClient.create(env.client, handle.id).get_offset()
    assert env.sink.seqs == list(range(head))


async def test_a_closing_agent_stops_waiting_for_an_unreachable_sink(env: Env):
    env.sink.failing = True
    handle = await _start(env)
    await _send(handle, "say", {"text": "hi"})
    before = await env.environment.get_current_time()
    await handle.signal("close")
    # Time skips by itself only while no Activity is outstanding, and this one retries forever.
    await env.environment.sleep(FINAL_EXPORT_TIMEOUT.total_seconds())
    async with asyncio.timeout(WAIT):
        await handle.result()

    assert await env.environment.get_current_time() - before >= FINAL_EXPORT_TIMEOUT
    assert env.sink.appends == []


async def _export_ranges(env: Env, handle: WorkflowHandle) -> list[tuple[int, int]]:
    """The ``[from, until)`` offsets of every export the agent scheduled, in order."""
    ranges: list[tuple[int, int]] = []
    async for event in handle.fetch_history_events():
        if not event.HasField("activity_task_scheduled_event_attributes"):
            continue
        scheduled = event.activity_task_scheduled_event_attributes
        if scheduled.activity_type.name != EXPORT_EVENTS_ACTIVITY:
            continue
        [input] = await env.client.data_converter.decode(
            scheduled.input.payloads, [ExportEventsInput]
        )
        assert input.until is not None
        ranges.append((input.watermark.cursor.offset, input.until.offset))
    return ranges


def _turn_end_offset(env: Env) -> int:
    [turn_end] = [
        item.position
        for a in env.sink.appends
        for item in a.items
        if item.event.event.type == AgentEventType.TURN_END
    ]
    return turn_end


async def test_a_long_turn_exports_while_it_runs(env: Env):
    handle = await _start(env)
    long_turn = EXPORT_INTERVAL_WHILE_BUSY * 3
    await _send(handle, "work", {"seconds": long_turn.total_seconds()})
    await env.environment.sleep(long_turn.total_seconds())
    await _exported(env, handle)

    ranges = await _export_ranges(env, handle)
    during_turn = [r for r in ranges if r[1] <= _turn_end_offset(env)]
    assert during_turn[0][0] == 0
    # The first export ran at the first interval; the later ones had nothing new to copy.
    assert len(during_turn) == 1
    assert ranges[-1][1] == _turn_end_offset(env) + 1


async def test_a_busy_turn_exports_before_it_ends(env: Env):
    handle = await _start(env)
    reply = await _send(handle, "work", {"seconds": 1, "publish": EXPORT_AFTER_EVENTS})
    await _until_turn_ended(handle, reply.turn_number)
    await _exported(env, handle)

    ranges = await _export_ranges(env, handle)
    first_from, first_until = ranges[0]
    assert first_from == 0
    assert EXPORT_AFTER_EVENTS <= first_until <= _turn_end_offset(env)


async def test_the_reader_stops_at_until_and_pages_by_limit(env: Env):
    handle = await _start(env)
    await _send(handle, "say", {"text": "hi"})
    await _exported(env, handle)
    head = await WorkflowStreamClient.create(env.client, handle.id).get_offset()
    key = env.sink.appends[0].stream.key
    reader = WorkflowStreamReader(env.client)

    first = await reader.read(key, None, WorkflowStreamCursor(offset=head - 1), limit=2)
    assert [i.position for i in first.items] == [0, 1]
    assert (first.next_cursor.offset, first.caught_up) == (2, False)
    rest = await reader.read(key, first.next_cursor, WorkflowStreamCursor(offset=head - 1), limit=100)
    assert [i.position for i in rest.items] == list(range(2, head - 1))
    assert (rest.next_cursor.offset, rest.caught_up) == (head - 1, True)
    with pytest.raises(ValueError, match="until"):
        await reader.read(key, None, None, limit=10)


async def test_the_reader_refuses_a_workflow_id_reused_by_another_session(env: Env):
    handle = await _start(env)
    await _send(handle, "say", {"text": "hi"})
    await _exported(env, handle)
    key = env.sink.appends[0].stream.key
    await handle.signal("close")
    async with asyncio.timeout(WAIT):
        await handle.result()
    await env.client.start_workflow(
        "ExportProbeAgent", AgentConfig(), id=handle.id, task_queue=env.task_queue
    )

    with pytest.raises(ApplicationError, match="another session") as raised:
        await WorkflowStreamReader(env.client).read(
            key, None, WorkflowStreamCursor(offset=1), limit=10
        )
    assert raised.value.non_retryable


async def test_a_retried_export_resumes_after_the_last_page_it_stored(env: Env):
    handle = await _start(env)
    await _send(handle, "say", {"text": "hi"})
    await _exported(env, handle)
    head = await WorkflowStreamClient.create(env.client, handle.id).get_offset()
    stream = env.sink.appends[0].stream
    sink = RecordingSink()
    activities = EventExportActivities(env.client, sink, page_size=1)
    heartbeats: list[ExportWatermark] = []
    activity_env = ActivityEnvironment()
    activity_env.on_heartbeat = lambda *details: heartbeats.append(details[0])
    stored = ExportWatermark(cursor=WorkflowStreamCursor(offset=2), next_seq=2)
    activity_env.info = dataclasses.replace(
        activity_env.info, heartbeat_details=[stored.model_dump(mode="json")]
    )

    result = await activity_env.run(
        activities.export_events,
        ExportEventsInput(
            stream=stream,
            watermark=ExportWatermark(cursor=WorkflowStreamCursor(offset=0), next_seq=0),
            until=WorkflowStreamCursor(offset=head),
        ),
    )

    assert sink.seqs == list(range(2, head))
    assert len(sink.appends) == head - 2 > 1
    assert result == ExportWatermark(cursor=WorkflowStreamCursor(offset=head), next_seq=head)
    # One heartbeat between each two pages, and none for the last: the result says the same.
    assert [h.next_seq for h in heartbeats] == [a.first_seq for a in sink.appends[1:]]


async def test_a_slow_append_keeps_heartbeating_what_is_already_stored(env: Env, monkeypatch):
    handle = await _start(env)
    await _send(handle, "say", {"text": "hi"})
    await _exported(env, handle)
    head = await WorkflowStreamClient.create(env.client, handle.id).get_offset()
    monkeypatch.setattr(export_activity, "HEARTBEAT_INTERVAL", timedelta(milliseconds=10))
    sink = RecordingSink(gate=asyncio.Event())
    heartbeats: list[ExportWatermark] = []
    beating = asyncio.Event()

    def on_heartbeat(*details: ExportWatermark) -> None:
        heartbeats.append(details[0])
        if len(heartbeats) == 3:
            beating.set()

    activity_env = ActivityEnvironment()
    activity_env.on_heartbeat = on_heartbeat
    start = ExportWatermark(cursor=WorkflowStreamCursor(offset=0), next_seq=0)
    export = asyncio.create_task(
        activity_env.run(
            EventExportActivities(env.client, sink).export_events,
            ExportEventsInput(
                stream=env.sink.appends[0].stream,
                watermark=start,
                until=WorkflowStreamCursor(offset=head),
            ),
        )
    )
    async with asyncio.timeout(WAIT):
        await beating.wait()
        # Nothing is stored yet, so a retry from here must start over.
        assert sink.appends == [] and set(heartbeats) == {start}
        sink.gate.set()
        assert (await export).next_seq == head


async def test_the_plugin_exports_to_the_sink_it_was_given():
    sink = RecordingSink()
    async with await WorkflowEnvironment.start_time_skipping(
        plugins=[AgentKitPlugin(event_sink=sink)]
    ) as environment:
        task_queue = f"export-plugin-{uuid.uuid4()}"
        async with Worker(
            environment.client,
            task_queue=task_queue,
            workflows=[ExportProbeAgent],
            workflow_runner=UnsandboxedWorkflowRunner(),
        ):
            env = Env(environment, task_queue, sink)
            handle = await _start(env)
            await _send(handle, "say", {"text": "hi"})
            await _exported(env, handle)

    assert _types(sink.events)[-1] == AgentEventType.TURN_END
