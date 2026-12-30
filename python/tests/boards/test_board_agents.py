"""Agents on a board, end to end: the tools, the notifier that wakes waiting agents, callbacks,
and requests to be notified. The model is scripted: each message names a tool to call."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from pydantic import BaseModel, Field
from temporalio import workflow
from temporalio.client import (
    Client,
    WorkflowExecutionStatus,
    WorkflowFailureError,
    WorkflowHandle,
)
from temporalio.contrib.workflow_streams import WorkflowStream, WorkflowStreamClient
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

with workflow.unsafe.imports_passed_through():
    from agents import FunctionTool

    from temporal_agent_kit import AgentWorkflowRunner, agent
    from temporal_agent_kit.agent_protocol import (
        AGENT_STATUS_QUERY,
        SEND_AGENT_MESSAGE_UPDATE,
        TURN_EVENTS_TOPIC,
        AgentConfig,
        AgentEvent,
        AgentMessage,
        AgentStatus,
        MessageContext,
        MidTurn,
        TextReply,
        ToolApprovalPolicy,
    )
    from temporal_agent_kit.agent_workflow import Injected
    from temporal_agent_kit.ai_sdks.openai_agents import OpenAIAgentsPlugin, as_openai_agent_tools
    from temporal_agent_kit.boards import (
        BoardFilter,
        BoardNotification,
        BoardStore,
        MemoryBoardStore,
        NotificationItem,
        NotificationReason,
        Retention,
    )
    from temporal_agent_kit.boards.core import CODE, Boards
    from temporal_agent_kit.boards.fold import WaitState
    from temporal_agent_kit.boards.models import CallbackSpec
    from temporal_agent_kit.boards.operations import RegisteredWait, notifier_workflow_id
    from temporal_agent_kit.boards.store import CallbackState, EventQuery
    from temporal_agent_kit.boards.toolset import Board
    from temporal_agent_kit.boards.worker import serve_boards
    from temporal_agent_kit.event_export import NullEventSink
    from temporal_agent_kit.plugin import AgentKitPlugin

LIMIT = 45


class CallTool(BaseModel):
    """A tool call the scripted model makes."""

    tool: str
    args: dict[str, Any] = Field(default_factory=dict)


@dataclass
class ModelCall:
    """What the adapter reads of the SDK's tool context."""

    tool_call_id: str


class OnBoard(BaseModel):
    """How the agent joins its board."""

    board_id: str
    identity: str | None = None
    callback: bool = False
    close_after_idle: timedelta | None = None


class Handled(BaseModel):
    """Nothing: the board doesn't look at what a handler returns."""


@agent.defn
class Swarmer:
    """Calls the tools it is told to, as the OpenAI Agents SDK does, and keeps what its board
    tells it."""

    @agent.init
    def __init__(self, config: AgentConfig, data: OnBoard) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            stream=WorkflowStream(),
            approval_policy_default=ToolApprovalPolicy.dangerously_skip_all(),
            close_after_idle_default=data.close_after_idle or timedelta(0),
        )
        self._board = agent.join_board(
            data.board_id,
            identity=data.identity,
            on_event=self.on_board if data.callback else None,
        )
        tools = self._board.toolset(can_close=True, wait_default=timedelta(minutes=5))
        self._tools = {
            tool.name: cast("FunctionTool", tool)
            for tool in as_openai_agent_tools(
                self._runner, [*tools, agent.code_mode_tool(tools, name="run_code")]
            )
        }
        self._calls = 0
        self._told: list[str] = []

    @agent.accepts(mid_turn=MidTurn.ENQUEUE)
    async def call(self, message: CallTool) -> TextReply:
        """Call a tool, and reply with its result."""
        self._calls += 1
        context = cast("Any", ModelCall(tool_call_id=f"call-{self._calls}"))
        result = await self._tools[message.tool].on_invoke_tool(context, json.dumps(message.args))
        # Steering comes after the result.
        result = result.split("\n\n<steering_messages>")[0]
        return TextReply(text=result if result[0] == "{" else json.dumps({"error": result}))

    @agent.accepts(mid_turn=MidTurn.ACCEPT, model_callable=False)
    async def on_board(self, message: BoardNotification, ctx: Injected[MessageContext]) -> Handled:
        """Something happened on the board."""
        if ctx.joined_turn:
            self._runner.steer(message.render())
        else:
            self._told.append(message.render())
        return Handled()

    @workflow.query
    def told(self) -> list[str]:
        return self._told

    @workflow.query
    def identity(self) -> str | None:
        return self._board.identity


class BadJoin(BaseModel):
    """Which mistake to make."""

    mistake: str


@agent.defn
class Misjoiner:
    """Joins a board with something wrong."""

    @agent.init
    def __init__(self, config: AgentConfig, data: BadJoin) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            stream=WorkflowStream(),
            approval_policy_default=ToolApprovalPolicy.dangerously_skip_all(),
        )
        if data.mistake == "joined twice":
            agent.join_board("board")
            agent.join_board("board")
        elif data.mistake == "events without a handler":
            agent.join_board("board", events=BoardFilter.for_me())
        else:
            handlers = {
                "not a handler": self.not_a_handler,
                "wrong input": self.takes_a_tool_call,
                "rejects when busy": self.rejects_when_busy,
            }
            agent.join_board("board", on_event=handlers[data.mistake])

    async def not_a_handler(self, message: BoardNotification) -> Handled:
        return Handled()

    @agent.accepts(mid_turn=MidTurn.ACCEPT)
    async def takes_a_tool_call(self, message: CallTool) -> Handled:
        """Takes something else."""
        return Handled()

    @agent.accepts
    async def rejects_when_busy(self, message: BoardNotification) -> Handled:
        """Would bounce notifications."""
        return Handled()


@dataclass
class Swarm:
    env: WorkflowEnvironment
    client: Client
    store: BoardStore
    task_queue: str
    board_id: str

    async def start(self, identity: str | None = None, **data: Any) -> Swarmed:
        data = {"board_id": self.board_id, "identity": identity, **data}
        handle = await self.client.start_workflow(
            "Swarmer",
            args=[AgentConfig(), data],
            id=f"swarmer-{uuid.uuid4()}",
            task_queue=self.task_queue,
        )
        return Swarmed(self, handle)

    async def read(self, query: EventQuery = EventQuery()) -> list[Any]:
        async with self.store.reader(self.board_id) as reader:
            return await reader.events(query)

    async def notifier_ended(self) -> None:
        notifier = self.client.get_workflow_handle(notifier_workflow_id(self.board_id))

        async def ended() -> bool:
            return (await notifier.describe()).status is WorkflowExecutionStatus.COMPLETED

        await _until(ended)


@dataclass
class Swarmed:
    swarm: Swarm
    handle: WorkflowHandle[Any, Any]

    async def begin(self, tool: str, **args: Any) -> int:
        """Start a call and return its turn's number."""
        reply = await self.handle.execute_update(
            SEND_AGENT_MESSAGE_UPDATE,
            AgentMessage(type="call", payload={"tool": tool, "args": args}),
        )
        return reply["turn_number"]

    async def result(self, turn: int) -> dict[str, Any]:
        async for event in self.events():
            if event.event.type == "message_handler_end" and event.turn_number == turn:
                output = event.event.output
                if "text" in output:
                    return json.loads(output["text"])
        raise AssertionError("the stream ended")

    async def call(self, tool: str, **args: Any) -> dict[str, Any]:
        return await self.result(await self.begin(tool, **args))

    async def create_task(self, title: str = "a task", **args: Any) -> str:
        saved = await self.call("board_task_create", title=title, **args)
        return saved["task"]["task_id"]

    async def events(self) -> AsyncIterator[AgentEvent]:
        stream = WorkflowStreamClient.create(self.swarm.client, self.handle.id).subscribe(
            topics=[TURN_EVENTS_TOPIC],
            from_offset=0,
            result_type=AgentEvent,
            poll_cooldown=timedelta(milliseconds=10),
        )
        async for item in stream:
            yield item.data

    async def until_waiting(self) -> None:
        async def waiting() -> bool:
            async with self.swarm.store.reader(self.swarm.board_id) as reader:
                waits = await reader.open_waits()
            return any(row.caller.workflow_id == self.handle.id for row, _ in waits)

        await _until(waiting)

    async def told(self, count: int = 1) -> list[str]:
        async def enough() -> bool:
            return len(await self.handle.query("told")) >= count

        await _until(enough)
        return await self.handle.query("told")


async def _until(condition: Any) -> None:
    while not await condition():
        await asyncio.sleep(0.02)


@asynccontextmanager
async def _swarm(store: BoardStore | None = None, **plugin: Any) -> AsyncIterator[Swarm]:
    async with asyncio.timeout(LIMIT):
        store = store or MemoryBoardStore()
        kit = AgentKitPlugin(
            boards=store, event_sink=NullEventSink(), large_payload_offload=None, **plugin
        )
        env = await WorkflowEnvironment.start_time_skipping(plugins=[OpenAIAgentsPlugin(), kit])
        queue = f"boards-{uuid.uuid4()}"
        try:
            async with Worker(env.client, task_queue=queue, workflows=[Swarmer, Misjoiner]):
                yield Swarm(env, env.client, store, queue, f"board-{uuid.uuid4()}")
        finally:
            await env.shutdown()


async def test_a_comment_wakes_an_agent_waiting_in_its_turn():
    async with _swarm() as swarm:
        waiter, author = await swarm.start("waiter"), await swarm.start("author")
        task = await author.create_task()
        turn = await waiter.begin("board_wait")
        await waiter.until_waiting()
        comment = await author.call("board_comment", task_id=task, text="ready for you")
        woke = await waiter.result(turn)

        assert woke["status"] == "happened"
        assert woke["event"]["seq"] == comment["seq"]
        assert (woke["event"]["identity"], woke["event"]["source"]) == ("author", "agent")
        assert woke["event"]["body"]["text"] == "ready for you"
        # Having seen it, the agent waits for what comes next.
        turn = await waiter.begin("board_wait")
        await waiter.until_waiting()
        second = await author.call("board_comment", task_id=task, text="and another")
        assert (await waiter.result(turn))["event"]["seq"] == second["seq"]


async def test_a_wait_returns_what_the_agent_has_not_seen_and_not_what_it_has_read():
    async with _swarm() as swarm:
        reader, author = await swarm.start("reader"), await swarm.start("author")
        task, other = await author.create_task(), await author.create_task("another")
        first = await author.call("board_comment", task_id=task, text="one")
        assert (await reader.call("board_wait"))["event"]["seq"] == first["seq"]
        await author.call("board_comment", task_id=task, text="two")
        await author.call("board_comment", task_id=other, text="elsewhere")
        page = await reader.call("board_read", task_id=task)
        assert [e["body"].get("text") for e in page["events"]][-2:] == ["one", "two"]
        assert [(t["task_id"], t["comments"]) for t in page["tasks"]] == [(task, 2)]
        # Reading one task is not having seen the other.
        waited = await reader.call("board_wait")
        assert waited["event"]["body"]["text"] == "two"
        assert (await reader.call("board_wait"))["event"]["body"]["text"] == "elsewhere"


async def test_the_wait_is_a_callback_the_board_fulfills_and_carries_the_callers_ids():
    async with _swarm() as swarm:
        waiter, author = await swarm.start("waiter"), await swarm.start("author")
        turn = await waiter.begin("board_wait")
        await waiter.until_waiting()
        status = await waiter.handle.query(AGENT_STATUS_QUERY, result_type=AgentStatus)
        (pending,) = status.pending_callbacks
        assert pending.tool_name == "board_wait"
        await author.call("board_comment", task_id=await author.create_task(), text="hello")
        await waiter.result(turn)

        (started,) = await swarm.read(EventQuery(types=("wait_started",)))
        caller = started.author.agent
        async for event in waiter.events():
            if event.event.type == "callback_requested":
                assert (event.event.tool_id, event.turn_id) == (caller.tool_id, caller.turn_id)
                assert event.message_id == caller.message_id
                assert event.agent_id == caller.agent_id
                break


async def test_without_a_handler_a_wait_ends_with_its_turn():
    async with _swarm() as swarm:
        waiter = await swarm.start("waiter")
        turn = await waiter.begin("board_wait", max_wait_seconds=600)
        await waiter.until_waiting()
        await swarm.env.sleep(timedelta(minutes=9))
        await waiter.until_waiting()
        await swarm.env.sleep(timedelta(minutes=2))
        assert (await waiter.result(turn))["status"] == "nothing_yet"
        async with swarm.store.reader(swarm.board_id) as reader:
            assert await reader.open_waits() == []


async def test_a_wait_ends_with_its_time_even_for_an_agent_with_a_handler():
    async with _swarm() as swarm:
        waiter = await swarm.start("waiter", callback=True)
        turn = await waiter.begin("board_wait")
        await waiter.until_waiting()
        await swarm.env.sleep(timedelta(minutes=6))
        assert (await waiter.result(turn))["status"] == "nothing_yet"
        async with swarm.store.reader(swarm.board_id) as reader:
            assert await reader.open_waits() == []


async def test_an_agent_that_asks_to_be_notified_stays_open_until_it_is():
    async with _swarm() as swarm:
        asker = await swarm.start("asker", callback=True, close_after_idle=timedelta(minutes=10))
        author = await swarm.start("author")
        task = await author.create_task()
        asked = await asker.call("board_notify_me", task_id=task, kinds=["comment"])
        assert asked["status"] == "will_notify"
        await swarm.env.sleep(timedelta(hours=5))
        posted = await author.call("board_comment", task_id=task, text="at last")
        (told,) = await asker.told()
        assert f"What you asked to be told about happened. #{posted['seq']}" in told
        assert "not from the user" in told
        # It has nothing to stay open for now.
        await swarm.env.sleep(timedelta(minutes=11))
        await asker.handle.result()


async def test_an_agent_that_asks_to_be_notified_can_set_a_time_limit():
    async with _swarm() as swarm:
        asker = await swarm.start("asker", callback=True)
        asked = await asker.call("board_notify_me", max_wait_seconds=3600)
        assert asked["status"] == "will_notify"
        await swarm.env.sleep(timedelta(hours=1, minutes=1))
        assert "time limit" in (await asker.told())[0]


async def test_a_notification_that_beats_its_request_leaves_nothing_outstanding(
    monkeypatch: pytest.MonkeyPatch,
):
    callback = CallbackSpec(handler="on_board", filter=BoardFilter.for_me())
    board = Board(cast("Any", None), "b", identity="agent", callback=callback, retention=None)

    async def register(*args: Any, **kwargs: Any) -> RegisteredWait:
        item = NotificationItem(reason=NotificationReason.WAIT_TIMED_OUT, wait_id="w1")
        payload = BoardNotification(board_id="b", items=[item]).model_dump(mode="json")
        board._notified(AgentMessage(type="on_board", payload=payload), False)
        return RegisteredWait(wait_id="w1")

    monkeypatch.setattr(board, "_register", register)
    await board._notify(BoardFilter(), after=None, timeout=None)
    assert not board._asked


async def test_mentions_reach_an_idle_agent_even_from_before_it_joined():
    async with _swarm() as swarm:
        author = await swarm.start("author")
        task = await author.create_task()
        posted = await author.call("board_comment", task_id=task, text="@late see this, @nobody")
        assert posted["mentions_not_on_board"] == ["late", "nobody"]
        assert posted["on_board"] == ["author"]
        late = await swarm.start("late", callback=True)
        assert f"You were mentioned. #{posted['seq']}" in (await late.told())[0]


async def test_agents_that_ask_for_the_same_identity_get_different_ones():
    async with _swarm() as swarm:
        agents = [await swarm.start("reviewer") for _ in range(3)] + [await swarm.start()]
        for each in agents:
            await each.call("board_read")
        identities = {await each.handle.query("identity") for each in agents}
        assert identities == {"reviewer", "reviewer-2", "reviewer-3", "Swarmer"}


async def test_agents_group_tasks_with_labels_and_wait_for_labels():
    async with _swarm() as swarm:
        one, two = await swarm.start("one"), await swarm.start("two")
        task = {"task_id": await one.create_task("api", labels=["area=api"])}
        await one.create_task("docs", labels=["area=docs"])
        page = await two.call("board_read", show="tasks", labels=["area=api"])
        assert [t["title"] for t in page["tasks"]] == ["api"]
        turn = await two.begin("board_wait", kinds=["label"], labels=["area=api", "size=big"])
        await two.until_waiting()
        taken = await one.call("board_label", **task, set=["size=big"], only_if=["size="])
        assert taken["labels"] == {"area": "api", "size": "big"}
        assert (await two.result(turn))["event"]["body"]["type"] == "labels_changed"
        late = await two.call("board_label", **task, set=["size=small"], only_if=["size="])
        assert "Nothing was changed" in late["error"]
        left = await one.call("board_label", **task, unset=["size"], only_if=["size=big"])
        assert left["labels"] == {"area": "api"}
        wrong = await one.call("board_label", **task, set=["urgent"])
        assert "write 'key=value'" in wrong["error"]
        assert (await two.call("board_task_claim", labels=["area=docs"]))["title"] == "docs"


async def test_a_code_mode_script_uses_the_board():
    script = """
import asyncio, json
async def main():
    saved = await board_task_create(title="from a script", labels=["kind=note"], claim=True)
    task_id = saved["task"]["task_id"]
    posted = await board_comment(task_id=task_id, text="noted")
    page = await board_read(task_id=task_id)
    seen = await board_wait(include_own=True, after=0)
    texts = []
    for event in page["events"]:
        body = event["body"]
        if body["type"] == "comment_posted":
            texts.append(body["text"])
    return json.dumps([posted["seq"], texts, seen["status"]])
asyncio.run(main())
"""
    async with _swarm() as swarm:
        scripter = await swarm.start("scripter")
        answer = await scripter.call("run_code", script=script)
        (posted,) = await swarm.read(EventQuery(types=("comment_posted",)))
        assert json.dumps([posted.seq, ["noted"], "happened"]) in str(answer)


async def test_a_review_goes_back_and_forth_on_one_task():
    async with _swarm() as swarm:
        writer = await swarm.start("writer", callback=True)
        editor = await swarm.start("editor", callback=True)
        # Joined, so that it can be handed the task.
        await editor.call("board_read")
        task = {"task_id": await writer.create_task("Tagline", claim=True)}
        taken = await editor.call("board_task_claim", **task)
        assert "writer has task" in taken["error"]
        await writer.call("board_comment", **task, text="Ring true.")
        await writer.call("board_task_assign", **task, to="@editor")
        (told,) = await editor.told()
        assert "A task was assigned to you." in told
        await editor.call("board_comment", **task, text="Shorter.")
        await editor.call("board_task_assign", **task, to="writer")
        assert "A task was assigned to you." in (await writer.told())[0]
        await writer.call("board_comment", **task, text="Ring.")
        given = await writer.call("board_task_assign", **task, to="editor")
        turn = await writer.begin("board_wait", **task, after=given["task"]["last_seq"])
        await writer.until_waiting()
        seen = await editor.call("board_read", **task)
        (row,) = seen["tasks"]
        assert (row["assignee"], row["waiting"], row["comments"]) == ("editor", ["writer"], 3)
        done = await editor.call(
            "board_task_finish",
            **task,
            action="complete",
            summary="Ring.",
            after=row["last_seq"],
        )
        assert done["task"]["state"] == "done"
        assert (await writer.result(turn))["event"]["body"]["summary"] == "Ring."
        assert len(await swarm.read(EventQuery(types=("task_created",)))) == 1
        # Neither was told more than once about each handover.
        assert (len(await writer.told()), len(await editor.told(2))) == (1, 2)


async def test_closing_a_board_wakes_agents_and_they_can_still_read_it():
    async with _swarm() as swarm:
        lead, waiter = await swarm.start("lead"), await swarm.start("waiter")
        turn = await waiter.begin("board_wait", kinds=["label"])
        await waiter.until_waiting()
        await lead.call("board_close", reason="goal met")
        woke = await waiter.result(turn)
        assert woke["event"]["body"] == {"type": "board_closed", "reason": "goal met"}
        refused = await lead.call("board_task_create", title="one more thing")
        assert "closed" in refused["error"]
        analyst = await swarm.start("analyst")
        page = await analyst.call("board_read", show="full_history")
        assert not page["board_open"] and page["your_identity"] is None
        assert (await analyst.call("board_wait"))["event"]["body"]["type"] == "board_closed"


async def test_an_agent_that_ends_loses_its_callback_and_holds_up_nobody():
    async with _swarm() as swarm:
        gone, waiter = await swarm.start("gone", callback=True), await swarm.start("waiter")
        await gone.call("board_read")
        await gone.handle.terminate()
        author = await swarm.start("author")
        turn = await waiter.begin("board_wait")
        await waiter.until_waiting()
        await author.call("board_comment", task_id=await author.create_task(), text="@gone")
        assert (await waiter.result(turn))["status"] == "happened"

        async def ended() -> bool:
            async with swarm.store.reader(swarm.board_id) as reader:
                members = {row.identity: status for row, status in await reader.members()}
            return members["gone"].callback is CallbackState.ENDED

        await _until(ended)


async def test_the_notifier_ends_when_nothing_is_left_to_do():
    store = MemoryBoardStore(retention=Retention.never_close())
    async with _swarm(store) as swarm:
        waiter, author = await swarm.start("waiter"), await swarm.start("author")
        turn = await waiter.begin("board_wait")
        await waiter.until_waiting()
        await author.call("board_comment", task_id=await author.create_task(), text="done")
        await waiter.result(turn)
        await swarm.notifier_ended()


async def test_an_idle_board_closes_by_itself():
    store = MemoryBoardStore(retention=Retention(idle_timeout=timedelta(days=1)))
    async with _swarm(store) as swarm:
        await (await swarm.start("author")).create_task("anyone?")
        await swarm.env.sleep(timedelta(hours=25))
        await swarm.notifier_ended()
        (closed,) = await swarm.read(EventQuery(types=("board_closed",)))
        assert closed.author.source == "system"


async def test_a_starting_worker_sends_what_a_missing_notifier_owed():
    async with _swarm() as swarm:
        waiter = await swarm.start("waiter")
        turn = await waiter.begin("board_wait")
        await waiter.until_waiting()
        notifier = swarm.client.get_workflow_handle(notifier_workflow_id(swarm.board_id))
        await notifier.terminate()

        # A write whose signal reached a notifier that then died: nobody will signal again.
        async def lost(board_id: str) -> None: ...

        await Boards(swarm.store, lost).close(swarm.board_id, CODE, None, "key")
        assert swarm.board_id in await swarm.store.boards_with_pending_work(datetime.now(UTC))
        async with serve_boards(swarm.client, swarm.store, swarm.task_queue):
            woke = await waiter.result(turn)
        assert woke["event"]["body"]["type"] == "board_closed"


async def test_an_agent_whose_worker_has_no_store_fails_with_what_to_do():
    async with asyncio.timeout(LIMIT):
        kit = AgentKitPlugin(event_sink=NullEventSink(), large_payload_offload=None)
        env = await WorkflowEnvironment.start_time_skipping(plugins=[OpenAIAgentsPlugin(), kit])
        try:
            async with Worker(env.client, task_queue="none", workflows=[Swarmer]):
                handle = await env.client.start_workflow(
                    "Swarmer",
                    args=[AgentConfig(), {"board_id": "b"}],
                    id="storeless",
                    task_queue="none",
                )
                with pytest.raises(WorkflowFailureError) as failure:
                    await handle.result()
                assert "AgentKitPlugin(boards=...)" in str(failure.value.cause)
        finally:
            await env.shutdown()


async def test_an_agent_given_an_identity_no_agent_can_have_fails_to_start():
    async with _swarm() as swarm:
        agent = await swarm.start("code reviewer")
        with pytest.raises(WorkflowFailureError) as failure:
            await agent.handle.result()
        assert "'code reviewer' can't be an agent's identity" in str(failure.value.cause)


@pytest.mark.parametrize(
    ("mistake", "error"),
    [
        ("not a handler", "not_a_handler is not one of this agent's @agent.accepts handlers"),
        ("wrong input", "takes_a_tool_call must take a BoardNotification, not CallTool"),
        ("rejects when busy", "rejects_when_busy rejects messages while the agent is busy"),
        ("events without a handler", "without the on_event= handler"),
        ("joined twice", "already joined board 'board'"),
    ],
)
async def test_an_agent_that_joins_a_board_wrongly_fails_to_start(mistake: str, error: str):
    async with _swarm() as swarm:
        handle = await swarm.client.start_workflow(
            "Misjoiner",
            args=[AgentConfig(), {"mistake": mistake}],
            id=f"misjoiner-{uuid.uuid4()}",
            task_queue=swarm.task_queue,
        )
        with pytest.raises(WorkflowFailureError) as failure:
            await handle.result()
        assert error in str(failure.value.cause)


async def test_wait_rows_end_in_a_final_state():
    async with _swarm() as swarm:
        waiter, author = await swarm.start("waiter"), await swarm.start("author")
        turn = await waiter.begin("board_wait")
        await waiter.until_waiting()
        await author.call("board_comment", task_id=await author.create_task(), text="hello")
        await waiter.result(turn)
        (started,) = await swarm.read(EventQuery(types=("wait_started",)))

        async def delivered() -> bool:
            async with swarm.store.reader(swarm.board_id) as reader:
                found = await reader.wait(started.body.wait_id)
            assert found is not None
            return found[0].state is WaitState.RESOLVED and found[1].delivered

        await _until(delivered)
