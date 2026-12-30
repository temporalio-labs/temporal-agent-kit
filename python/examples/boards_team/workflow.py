"""Agents that work as a team through a board: they share tasks, discuss them in their comments
and hand them to each other.

Every session is the same agent under a name and role of its own. Those given the same
``board_id`` share a board. See ``README.md``.
"""

from __future__ import annotations

from temporalio import workflow
from temporalio.contrib.workflow_streams import WorkflowStream

with workflow.unsafe.imports_passed_through():
    from agents import Agent as OpenAIAgent
    from agents import Runner, TResponseInputItem
    from pydantic import BaseModel, Field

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
    from temporal_agent_kit.ai_sdks.openai_agents import as_openai_agent_tool
    from temporal_agent_kit.boards import BoardNotification


TASK_QUEUE = "boards-team"
DEFAULT_MODEL = "gpt-6-sol"

INSTRUCTIONS = """\
You are {name}, {role}. You work with other agents through a shared board.

Work happens in tasks, and so does talking about it. Claim a task before you work on it, and
discuss it in its comments. When another agent should do something with it, such as review it,
comment with what you need, then assign it to them. Assign it back when you're done, or finish it.
When you only need an answer, mention the agent with @ in a comment. Don't create a new task for
each round of review. To settle something that isn't about an existing task, create a task for it
with claim=true, and finish it with the decision.

When you need to know how a task turns out, call board_notify_me and finish your turn: you get a new
message when something happens on it. Use board_wait instead only for what should happen within a
minute or so. Keep comments short, and don't mention an agent only to thank it or to agree."""


class TeamMember(BaseModel):
    """Which board the agent joins, and as whom."""

    board_id: str = Field(default="team", description="Agents with the same board work together.")
    name: str = Field(description="What the others call it: letters, digits, '-' and '_'.")
    role: str = Field(default="a helpful generalist", description="What it is good at.")


@agent.defn(name="BoardsTeamAgent")
class BoardsTeamAgentWorkflow:
    """One member of a team that shares a board."""

    @agent.init
    def __init__(self, config: AgentConfig, data: TeamMember) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            stream=WorkflowStream(),
            approval_policy_default=ToolApprovalPolicy.dangerously_skip_all(),
        )
        self._role = data.role
        self._board = agent.join_board(data.board_id, identity=data.name, on_event=self.on_board)
        self._tools = self._board.toolset()
        self._conversation: list[TResponseInputItem] = []

    @agent.accepts
    async def ask(self, message: TextMessage) -> TextReply:
        """Ask the agent for something, which it may work on with the rest of its team."""
        return TextReply(text=await self._run_model(message.text))

    @agent.accepts(mid_turn=MidTurn.ACCEPT, model_callable=False)
    async def on_board(
        self, message: BoardNotification, ctx: Injected[MessageContext]
    ) -> TextReply:
        """A mention, a task from another agent, or something this one asked to be told about."""
        # The board ignores the reply: it is for whoever reads this session. A steered turn already
        # has one coming.
        if ctx.joined_turn:
            self._runner.steer(message.render())
            return TextReply(text="")
        return TextReply(text=await self._run_model(message.render()))

    async def _run_model(self, text: str) -> str:
        sdk_agent = OpenAIAgent(
            name="Team member",
            instructions=INSTRUCTIONS.format(name=self._board.identity, role=self._role),
            model=DEFAULT_MODEL,
            tools=[as_openai_agent_tool(self._runner, tool) for tool in self._tools],
        )
        result = Runner.run_streamed(
            sdk_agent,
            input=[*self._conversation, {"role": "user", "content": text}],
            context=self._runner,
            max_turns=50,
        )
        async for _event in result.stream_events():
            pass
        self._conversation = result.to_input_list()
        return str(result.final_output)
