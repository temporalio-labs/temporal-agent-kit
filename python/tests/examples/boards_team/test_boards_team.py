"""The boards team example with a scripted model: one agent hands another a task to review, and is
woken when it is finished. A starter agent starts the two of them."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Any

from agents import Model
from openai.types.responses import (
    Response,
    ResponseCompletedEvent,
    ResponseFunctionToolCall,
    ResponseOutputMessage,
    ResponseOutputText,
)
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from examples.boards_team.starter import TOOLS, BoardsTeamStarterWorkflow, StartedTeam
from examples.boards_team.workflow import BoardsTeamAgentWorkflow
from temporal_agent_kit.agent_client import AgentClient
from temporal_agent_kit.agent_protocol import TITLE_MEMO, AgentConfig, AgentEvent
from temporal_agent_kit.ai_sdks.openai_agents import (
    ModelActivityParameters,
    OpenAIAgentsPlugin,
    kit_observer_factory,
    stream_to_provider,
)
from temporal_agent_kit.ai_sdks.openai_agents.testing import TestModelProvider
from temporal_agent_kit.boards import MemoryBoardStore
from temporal_agent_kit.boards.fold import TaskState
from temporal_agent_kit.boards.store import EventQuery
from temporal_agent_kit.event_export import NullEventSink
from temporal_agent_kit.plugin import AgentKitPlugin

# Three events come first: the board is created, and both agents join it.
TASK = "t4"


class _TeamModel(Model):
    """Plays both agents, told apart by their instructions."""

    __test__ = False

    async def get_response(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("the example only streams")

    def stream_response(
        self, system_instructions: str | None, input: Any, *args: Any, **kwargs: Any
    ) -> AsyncIterator[Any]:
        assert system_instructions is not None
        results = [
            i for i in input if isinstance(i, dict) and i.get("type") == "function_call_output"
        ]
        calls: list[tuple[str, dict[str, Any]]]
        if system_instructions.startswith("You start teams"):
            team = {"agents": [{"name": n, "role": f"the {n}"} for n in ("editor", "writer")]}
            calls = [("start_team", team)]
            last = str(results[-1]["output"]) if results else ""
        elif system_instructions.startswith("You are writer"):
            calls = [
                ("board_task_create", {"title": "Tagline", "claim": True}),
                ("board_comment", {"task_id": TASK, "text": "Ring true."}),
                ("board_task_assign", {"task_id": TASK, "to": "editor"}),
                ("board_wait", {"task_id": TASK}),
            ]
            last = str(results[-1]["output"]) if results else ""
        else:
            done = {"task_id": TASK, "action": "complete", "summary": "Approved: Ring true."}
            calls = [("board_read", {"task_id": TASK}), ("board_task_finish", done)]
            last = str(input[0]["content"])
        if len(results) < len(calls):
            return self._respond(self._call(len(results), *calls[len(results)]))
        return self._respond(self._say(last))

    def _call(self, number: int, name: str, args: dict[str, Any]) -> ResponseFunctionToolCall:
        return ResponseFunctionToolCall(
            type="function_call", call_id=f"call_{number}", name=name, arguments=json.dumps(args)
        )

    def _say(self, text: str) -> ResponseOutputMessage:
        content = ResponseOutputText(type="output_text", text=text, annotations=[])
        return ResponseOutputMessage(
            id="msg", type="message", role="assistant", status="completed", content=[content]
        )

    async def _respond(self, item: Any) -> AsyncIterator[Any]:
        response = Response(
            id="resp",
            created_at=0.0,
            model="scripted",
            object="response",
            output=[item],
            parallel_tool_calls=False,
            tool_choice="auto",
            tools=[],
        )
        yield ResponseCompletedEvent(
            type="response.completed", response=response, sequence_number=1
        )


async def test_a_started_team_reviews_on_the_task_the_review_is_about():
    store = MemoryBoardStore()
    openai = OpenAIAgentsPlugin(
        model_params=ModelActivityParameters(
            start_to_close_timeout=timedelta(seconds=30), stream_to_provider=stream_to_provider
        ),
        model_provider=TestModelProvider(_TeamModel()),
        observer_factory=kit_observer_factory,
    )
    kit = AgentKitPlugin(
        tools=TOOLS, boards=store, event_sink=NullEventSink(), large_payload_offload=None
    )
    async with asyncio.timeout(45):
        env = await WorkflowEnvironment.start_time_skipping(plugins=[openai, kit])
        queue = f"boards-team-{uuid.uuid4()}"
        try:
            workflows = [BoardsTeamAgentWorkflow, BoardsTeamStarterWorkflow]
            async with Worker(env.client, task_queue=queue, workflows=workflows):
                starter = await env.client.start_workflow(
                    "BoardsTeamStarter",
                    AgentConfig(),
                    id=f"starter-{uuid.uuid4()}",
                    task_queue=queue,
                )
                started = await _ask(AgentClient(env.client, starter.id), "A writer and an editor.")
                team = StartedTeam.model_validate_json(started)
                sessions = {each.name: each.session_id for each in team.agents}
                for name, session_id in sessions.items():
                    session = await env.client.get_workflow_handle(session_id).describe()
                    # A session of its own, titled so that the console tells them apart.
                    assert session.parent_id is None
                    assert await session.memo_value(TITLE_MEMO) == name
                await _joined(store, team.board_id, 2)
                # Asking the writer doesn't involve the starter.
                writer = AgentClient(env.client, sessions["writer"])
                reply = await _ask(writer, "Get @editor's approval.")
        finally:
            await env.shutdown()
        woke = json.loads(reply)
        assert woke["event"]["identity"] == "editor"
        assert woke["event"]["body"]["summary"] == "Approved: Ring true."
        async with store.reader(team.board_id) as reader:
            (task,) = await reader.tasks()
            events = await reader.events(EventQuery(task_id=TASK))
        assert (task.state, task.comments) == (TaskState.DONE, 1)
        assert [(event.author.identity, event.body.type) for event in events] == [
            ("writer", "task_created"),
            ("writer", "task_assigned"),
            ("writer", "comment_posted"),
            ("writer", "task_assigned"),
            ("editor", "task_finished"),
        ]


async def _joined(store: MemoryBoardStore, board_id: str, count: int) -> None:
    while True:
        async with store.reader(board_id) as reader:
            if len(await reader.members()) == count:
                return
        await asyncio.sleep(0.02)


async def _ask(agent: AgentClient, text: str) -> str:
    turn = await agent.send_message("ask", {"text": text}, on_item=lambda item, _offset: item)
    async for item in turn:
        assert isinstance(item, AgentEvent), item
        event = item.event
        if event.type == "message_handler_error":
            raise AssertionError(event.message)
        if event.type == "message_handler_end":
            return event.output["text"]
    raise AssertionError("the turn ended without a reply")
