"""A crew of agents that draws one illustrated city map together, each a tile of it.

You talk to the planner. It lays out the city, starts the artists and a critic as sessions of their
own, and creates the tasks on a board they share. See ``README.md``.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any, Literal, cast

from temporalio import workflow
from temporalio.contrib.workflow_streams import WorkflowStream
from temporalio.workflow import ActivityConfig

with workflow.unsafe.imports_passed_through():
    from google.genai._interactions.types import FunctionCallStep, StepParam, ToolParam
    from google.genai._interactions.types.function_result_step_param import (
        FunctionResultStepParam,
    )
    from pydantic_core import to_json

    from examples.city_map import prompts
    from examples.city_map.tools import (
        ARTIST_TOOLS,
        PLANNER_TOOLS,
        CrewMember,
        Picture,
        look_at_map,
        read_picture,
    )
    from temporal_agent_kit import agent
    from temporal_agent_kit.agent_protocol import (
        AgentConfig,
        MessageContext,
        MidTurn,
        TextMessage,
        TextReply,
        ToolApprovalPolicy,
    )
    from temporal_agent_kit.agent_workflow import AgentWorkflowRunner, Injected
    from temporal_agent_kit.ai_sdks.google_genai_plugin import (
        InteractionConversation,
        function_param,
        google_genai_client,
    )
    from temporal_agent_kit.boards import BoardNotification


TASK_QUEUE = "city-map"
PLANNER_MODEL = "gemini-4-neon"
CREW_MODEL = "gemini-helium"

Tool = Callable[..., Awaitable[Any]]


class Mind:
    """One agent's model, its conversation, and the tools it calls."""

    def __init__(
        self,
        runner: AgentWorkflowRunner,
        *,
        model: str,
        thinking: Literal["low", "medium", "high"],
        instructions: str,
        city_id: str,
        name: str,
        tools: list[Tool],
    ) -> None:
        self._runner = runner
        self._model = model
        self._thinking = thinking
        self._instructions = instructions
        self._city_id = city_id
        self._name = name
        self._tools = {tool.__name__: tool for tool in tools}
        self._declared: list[ToolParam] = [function_param(tool) for tool in tools]
        self._declared.append({"type": "google_search"})
        self._conversation = InteractionConversation()
        self._gemini = google_genai_client(
            activity_config=ActivityConfig(start_to_close_timeout=timedelta(minutes=5)),
            runner=runner,
        )

    async def hear(self, text: str, ctx: MessageContext) -> TextReply:
        """Answer a message, or add it to the turn that is under way."""
        if ctx.joined_turn:
            self._runner.steer(text)
            return TextReply(text="")
        self._conversation.add_user_text(text)
        while True:
            stream = await self._gemini.interactions.create(
                model=self._model,
                input=with_latest_picture(self._conversation.steps),
                system_instruction=self._instructions,
                tools=self._declared,
                generation_config={
                    "thinking_level": self._thinking,
                    "thinking_summaries": "auto",
                },
                stream=True,
            )
            reply = await self._conversation.read_reply(stream)
            if reply.function_calls:
                results = await asyncio.gather(*(self._call(c) for c in reply.function_calls))
                self._conversation.add_function_results(results)
            elif steering := self._runner.claim_steering():
                # It came after the last tool call, and would be dropped with the turn.
                self._conversation.add_user_text(steering.render())
            else:
                return TextReply(text=reply.text)

    async def _call(self, call: FunctionCallStep) -> FunctionResultStepParam:
        shown: str | None = None
        try:
            result = await self._runner.run_tool(
                call.id,
                self._tools[call.name],
                injections={"city_id": self._city_id, "artist": self._name},
                **call.arguments,
            )
            if isinstance(result, Picture):
                shown = await workflow.execute_activity(
                    read_picture,
                    args=[self._city_id, result.picture],
                    start_to_close_timeout=timedelta(seconds=30),
                )
            text, is_error = to_json(result).decode(), False
        except Exception as e:
            text, is_error = str(e.__cause__ or e), True
        if steering := self._runner.claim_steering(tool_id=call.id):
            text = steering.append_to(text)
        response: FunctionResultStepParam = {
            "type": "function_result",
            "call_id": call.id,
            "name": call.name,
            "result": text,
            "is_error": is_error,
        }
        if shown is not None:
            response["result"] = [
                {"type": "text", "text": text},
                {"type": "image", "data": shown, "mime_type": "image/png"},
            ]
        if call.signature:
            response["signature"] = call.signature
        return response


def with_latest_picture(steps: list[StepParam]) -> list[StepParam]:
    """The conversation with only its last picture. The whole of it goes out on every call, and the
    earlier pictures are of a map that has changed since."""
    found: list[StepParam] = []
    shown = False
    for step in reversed(steps):
        result = step.get("result")
        if step["type"] == "function_result" and isinstance(result, list):
            if shown:
                step = cast(StepParam, {**step, "result": result[0]["text"]})
            shown = True
        found.append(step)
    return found[::-1]


@agent.defn(name="CityMapPlanner")
class CityMapPlannerWorkflow:
    """Plans a city and leads the crew that draws it."""

    @agent.init
    def __init__(self, config: AgentConfig) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            stream=WorkflowStream(),
            approval_policy_default=ToolApprovalPolicy.dangerously_skip_all(),
        )
        city_id = workflow.info().workflow_id
        board = agent.join_board(city_id, identity="planner", on_event=self.on_board)
        self._mind = Mind(
            self._runner,
            model=PLANNER_MODEL,
            thinking="high",
            instructions=prompts.PLANNER,
            city_id=city_id,
            name="planner",
            tools=[*PLANNER_TOOLS, *board.toolset()],
        )

    @agent.accepts(mid_turn=MidTurn.ACCEPT)
    async def ask(self, message: TextMessage, ctx: Injected[MessageContext]) -> TextReply:
        """Name a city to draw, real or made up, or ask for a change to the map."""
        return await self._mind.hear(message.text, ctx)

    @agent.accepts(mid_turn=MidTurn.ACCEPT, model_callable=False)
    async def on_board(
        self, message: BoardNotification, ctx: Injected[MessageContext]
    ) -> TextReply:
        """A mention, or something it asked to be told about."""
        return await self._mind.hear(message.render(), ctx)


@agent.defn(name="CityMapArtist")
class CityMapArtistWorkflow:
    """An artist or the critic of a crew. The planner starts it."""

    @agent.init
    def __init__(self, config: AgentConfig, data: CrewMember) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            stream=WorkflowStream(),
            approval_policy_default=ToolApprovalPolicy.dangerously_skip_all(),
        )
        self._board = agent.join_board(data.city_id, identity=data.name, on_event=self.on_board)
        artist = data.part == "artist"
        instructions = prompts.ARTIST if artist else prompts.CRITIC
        self._mind = Mind(
            self._runner,
            model=CREW_MODEL,
            thinking="medium",
            instructions=instructions.format(name=data.name, role=data.role),
            city_id=data.city_id,
            name=data.name,
            tools=[*(ARTIST_TOOLS if artist else [look_at_map]), *self._board.toolset()],
        )

    @agent.accepts(mid_turn=MidTurn.ACCEPT)
    async def ask(self, message: TextMessage, ctx: Injected[MessageContext]) -> TextReply:
        """Ask it about its work, or for a change to one of its tiles."""
        return await self._mind.hear(message.text, ctx)

    @agent.accepts(mid_turn=MidTurn.ACCEPT, model_callable=False)
    async def on_board(
        self, message: BoardNotification, ctx: Injected[MessageContext]
    ) -> TextReply:
        """A mention, a task from another agent, or something it asked to be told about."""
        return await self._mind.hear(message.render(), ctx)

    @workflow.query
    def has_joined(self) -> bool:
        return self._board.identity is not None
