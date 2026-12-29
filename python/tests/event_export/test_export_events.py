# ABOUTME: Tests for exporting an agent's stream: the agent schedules export_events after each
# turn, while a long or busy turn runs, and before it closes; its turns never wait on the
# sink, an export the sink fails is retried, and it closes anyway when the sink is
# unreachable or hangs. Also the workflow-stream reader's bounds and the page one Activity copies.

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import dataclass, field
from datetime import timedelta

import pytest
import pytest_asyncio
from pydantic import BaseModel
from temporalio import workflow
from temporalio.client import (
    Client,
    WorkflowExecutionStatus,
    WorkflowFailureError,
    WorkflowHandle,
)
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
from temporal_agent_kit.event_export import exporter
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
from temporal_agent_kit.state import AgentState

WAIT = 30
UNREACHABLE = RuntimeError("the sink is unreachable")


class Work(BaseModel):
    """How many events to publish, then how long to keep the turn open, ``rounds`` times over."""

    seconds: float
    publish: int = 0
    rounds: int = 1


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
        """Publish ``publish`` events, then keep the turn open for ``seconds``: one round."""
        for _ in range(message.rounds):
            for i in range(message.publish):
                self._runner.publish(
                    ToolProgressDelta(tool_id="t", tool_name="work", progress_delta=str(i))
                )
            await workflow.sleep(message.seconds)
        return TextReply(text="done")


class Resource(AgentState):
    released: bool = False


@agent.defn(name="TeardownProbeAgent")
class TeardownProbeAgent:
    """Records in its observable state, which publishes a patch, that teardown ran."""

    resource = agent.state(Resource)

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

    @workflow.query
    def released(self) -> bool:
        return self.resource.current.released

    @agent.teardown
    async def release(self) -> None:
        with self.resource.mutate() as resource:
            resource.released = True


@dataclass
class Append:
    stream: ExportedStream
    first_seq: int
    items: list[StreamItem]


@dataclass
class RecordingSink(EventSink):
    """Keeps every append. ``gate``, while unset, holds appends; ``failure`` is what they raise."""

    appends: list[Append] = field(default_factory=list)
    gate: asyncio.Event | None = None
    failure: Exception | None = None
    attempts: int = 0

    async def append(self, stream: ExportedStream, first_seq: int, items: Sequence[StreamItem]) -> None:
        self.attempts += 1
        if self.failure is not None:
            raise self.failure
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
            workflows=[ExportProbeAgent, TeardownProbeAgent],
            activities=[EventExportActivities(env.client, sink).export_events],
            workflow_runner=UnsandboxedWorkflowRunner(),
        ):
            yield Env(env, task_queue, sink)
    finally:
        await env.shutdown()


async def _start(env: Env, agent_type: str = "ExportProbeAgent") -> WorkflowHandle:
    return await env.client.start_workflow(
        agent_type,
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


async def test_a_closing_agent_stops_waiting_once_its_last_export_fails(env: Env, monkeypatch):
    monkeypatch.setattr(exporter, "_START_TO_CLOSE_TIMEOUT", timedelta(seconds=1))
    env.sink.failure = UNREACHABLE
    handle = await _start(env)
    await _send(handle, "say", {"text": "hi"})
    before = await env.environment.get_current_time()
    await handle.signal("close")
    # Skipping ahead between the two attempts could reach the agent's own timeout.
    with env.environment.auto_time_skipping_disabled():
        async with asyncio.timeout(WAIT):
            await handle.result()

    assert await env.environment.get_current_time() - before < FINAL_EXPORT_TIMEOUT
    assert env.sink.appends == []


async def test_a_closing_agent_stops_waiting_for_a_sink_that_hangs(env: Env, monkeypatch):
    # The test server doesn't skip time while an Activity runs, so its timeout passes for real.
    monkeypatch.setattr(exporter, "_START_TO_CLOSE_TIMEOUT", timedelta(seconds=0.5))
    env.sink.gate = asyncio.Event()
    handle = await _start(env)
    await _send(handle, "say", {"text": "hi"})
    await handle.signal("close")
    with env.environment.auto_time_skipping_disabled():
        async with asyncio.timeout(WAIT):
            await handle.result()

    assert env.sink.appends == []
    env.sink.gate.set()  # or the worker waits for the hung exports before it stops


async def test_an_idle_agent_retries_its_export_until_the_sink_is_back(env: Env):
    env.sink.failure = UNREACHABLE
    handle = await _start(env)
    await _send(handle, "say", {"text": "hi"})

    await _until(lambda: env.sink.attempts == 1)
    await env.environment.sleep(90)
    await _until(lambda: env.sink.attempts == 2)
    env.sink.failure = None
    await env.environment.sleep(150)
    await _exported(env, handle)

    head = await WorkflowStreamClient.create(env.client, handle.id).get_offset()
    assert env.sink.seqs == list(range(head))
    assert env.sink.attempts == 3
    assert len(await _export_ranges(env, handle)) == 1


async def test_a_closing_agent_does_not_wait_for_a_retry(env: Env, monkeypatch):
    monkeypatch.setattr(exporter, "_START_TO_CLOSE_TIMEOUT", timedelta(seconds=1))
    env.sink.failure = UNREACHABLE
    handle = await _start(env)
    await _send(handle, "say", {"text": "hi"})
    await _until(lambda: env.sink.attempts == 1)
    env.sink.failure = None
    before = await env.environment.get_current_time()
    await handle.signal("close")
    with env.environment.auto_time_skipping_disabled():
        async with asyncio.timeout(WAIT):
            await handle.result()

    assert await env.environment.get_current_time() - before < FINAL_EXPORT_TIMEOUT
    head = await WorkflowStreamClient.create(env.client, handle.id).get_offset()
    assert env.sink.seqs == list(range(head))


async def test_the_next_turn_exports_what_an_export_failed_for_good_did_not(env: Env):
    env.sink.failure = ApplicationError("the sink refuses", non_retryable=True)
    handle = await _start(env)
    busy = await _send(handle, "work", {"seconds": 1, "publish": EXPORT_AFTER_EVENTS})
    await _until_turn_ended(handle, busy.turn_number)

    async def failures() -> int:
        return sum(
            [
                event.HasField("activity_task_failed_event_attributes")
                async for event in handle.fetch_history_events()
            ]
        )

    # One export for the volume and one for the turn's end.
    async def both_failed() -> bool:
        return await failures() == 2

    await _until(both_failed)
    env.sink.failure = None
    await _send(handle, "say", {"text": "hi"})
    await _exported(env, handle)

    head = await WorkflowStreamClient.create(env.client, handle.id).get_offset()
    assert env.sink.seqs == list(range(head))
    assert await failures() == 2


@pytest.mark.parametrize("cancel", [False, True], ids=["closed", "cancelled"])
async def test_what_teardown_publishes_is_exported(env: Env, cancel: bool):
    handle = await _start(env, "TeardownProbeAgent")
    await _send(handle, "say", {"text": "hi"})
    async with asyncio.timeout(WAIT):
        if cancel:
            await handle.cancel()
            with pytest.raises(WorkflowFailureError):
                await handle.result()
        else:
            await handle.signal("close")
            await handle.result()

    assert _types(env.sink.events)[-1] == AgentEventType.STATE_PATCH


async def test_teardown_does_not_wait_for_an_unreachable_sink(env: Env):
    env.sink.failure = UNREACHABLE
    handle = await _start(env, "TeardownProbeAgent")
    await _send(handle, "say", {"text": "hi"})
    await handle.signal("close")

    # The test server's clock stands still here, so the final export's wait cannot run out.
    async def released() -> bool:
        return await handle.query("released")

    await _until(released)
    assert (await handle.describe()).status == WorkflowExecutionStatus.RUNNING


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


async def test_a_turn_that_waits_for_days_starts_one_timer_per_export(env: Env):
    handle = await _start(env)
    wait = timedelta(days=2)
    await _send(handle, "work", {"seconds": wait.total_seconds(), "publish": 1, "rounds": 2})
    await env.environment.sleep(wait.total_seconds() * 2)
    await _exported(env, handle)

    ranges = await _export_ranges(env, handle)
    during_turn = [r for r in ranges if r[1] <= _turn_end_offset(env)]
    assert len(during_turn) == 2
    fired = [
        event.timer_fired_event_attributes
        async for event in handle.fetch_history_events()
        if event.HasField("timer_fired_event_attributes")
    ]
    # Each round's own wait, and the interval that exported what it published.
    assert len(fired) == 4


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
    assert first.next_cursor.offset == 2
    rest = await reader.read(key, first.next_cursor, WorkflowStreamCursor(offset=head - 1), limit=100)
    assert [i.position for i in rest.items] == list(range(2, head - 1))
    assert rest.next_cursor.offset == head - 1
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


async def test_an_export_copies_one_page_from_the_watermark(env: Env):
    handle = await _start(env)
    await _send(handle, "say", {"text": "hi"})
    await _exported(env, handle)
    head = await WorkflowStreamClient.create(env.client, handle.id).get_offset()
    sink = RecordingSink()

    result = await ActivityEnvironment().run(
        EventExportActivities(env.client, sink, page_size=2).export_events,
        ExportEventsInput(
            stream=env.sink.appends[0].stream,
            watermark=ExportWatermark(cursor=WorkflowStreamCursor(offset=1), next_seq=1),
            until=WorkflowStreamCursor(offset=head),
        ),
    )

    assert sink.seqs == [1, 2]
    assert result == ExportWatermark(cursor=WorkflowStreamCursor(offset=3), next_seq=3)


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
