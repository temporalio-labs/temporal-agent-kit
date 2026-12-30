"""An agent that starts teams: tell it in plain English which agents you want.

It starts each one as a session of its own, a peer and not a subagent, and has nothing to do with
them afterwards. Talk to them, or to one of them, in their own sessions.
"""

import hashlib
from datetime import timedelta

from temporalio import activity, workflow
from temporalio.contrib.workflow_streams import WorkflowStream
from temporalio.workflow import ActivityConfig

with workflow.unsafe.imports_passed_through():
    from agents import Agent as OpenAIAgent
    from agents import Runner, TResponseInputItem
    from pydantic import BaseModel, Field
    from temporalio.common import WorkflowIDConflictPolicy
    from temporalio.exceptions import ApplicationError

    from examples.boards_team.workflow import DEFAULT_MODEL, TeamMember
    from temporal_agent_kit import agent
    from temporal_agent_kit.agent_protocol import (
        TITLE_MEMO,
        AgentConfig,
        TextMessage,
        TextReply,
        ToolApprovalPolicy,
    )
    from temporal_agent_kit.agent_workflow import AgentWorkflowRunner
    from temporal_agent_kit.ai_sdks.openai_agents import as_openai_agent_tools
    from temporal_agent_kit.boards.models import valid_identity

INSTRUCTIONS = """\
You start teams of agents for the user, with start_team. The agents on a team work together through
a shared board. You can't talk to them once they have started: the user does that, in each agent's
own session.

Start exactly the agents the user asks for. Give each a short name that says what it does, unless
the user names it, and write its role from what the user says about it. Only ask a question if you
can't tell which agents they want. A role says what the agent is good at, not what to work on now:
if the user mentions a task, tell them which agent to give it to.

Then list the agents you started, with their session ids, and the team's board id."""


class NewAgent(BaseModel):
    """An agent to start."""

    name: str = Field(description="What the others call it: letters, digits, '-' and '_'.")
    role: str = Field(
        description="What it is good at, to follow 'You are <name>,': 'a strict editor who cuts "
        "every needless word'."
    )


class StartedAgent(BaseModel):
    name: str
    session_id: str


class StartedTeam(BaseModel):
    board_id: str
    agents: list[StartedAgent]


@agent.activity_tool_defn(
    activity_config=ActivityConfig(start_to_close_timeout=timedelta(seconds=30))
)
async def start_team(agents: list[NewAgent], board_id: str | None = None) -> StartedTeam:
    """Start agents that share a board, each in a session of its own.

    They get a new board, unless you pass the `board_id` of a team you started earlier to add to
    it. An agent that is already running on that board under the same name is left as it is.
    """
    names = [new.name for new in agents]
    try:
        for name in names:
            valid_identity(name)
    except ValueError as e:
        raise ApplicationError(str(e), type="InvalidName", non_retryable=True) from e
    if not names or len({name.casefold() for name in names}) < len(names):
        raise ApplicationError(
            "Name at least one agent, and each differently", type="InvalidName", non_retryable=True
        )
    info = activity.info()
    if board_id is None:
        # The same on every attempt, so that a retry doesn't start a second team.
        call = f"{info.workflow_id}/{info.workflow_run_id}/{info.activity_id}"
        board_id = f"team-{hashlib.sha256(call.encode()).hexdigest()[:8]}"
    started = []
    for new in agents:
        handle = await activity.client().start_workflow(
            "BoardsTeamAgent",
            args=[AgentConfig(), TeamMember(board_id=board_id, name=new.name, role=new.role)],
            id=f"{board_id}-{new.name.casefold()}",
            task_queue=info.task_queue,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
            # What the session list shows until the agent's first message.
            memo={TITLE_MEMO: new.name},
        )
        started.append(StartedAgent(name=new.name, session_id=handle.id))
    return StartedTeam(board_id=board_id, agents=started)


TOOLS = [start_team]


@agent.defn(name="BoardsTeamStarter")
class BoardsTeamStarterWorkflow:
    """Starts the agents you describe, on a board they share."""

    @agent.init
    def __init__(self, config: AgentConfig) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            stream=WorkflowStream(),
            approval_policy_default=ToolApprovalPolicy.dangerously_skip_all(),
        )
        self._conversation: list[TResponseInputItem] = []

    @agent.accepts
    async def ask(self, message: TextMessage) -> TextReply:
        """Say which agents to start, in plain English."""
        starter = OpenAIAgent(
            name="Team starter",
            instructions=INSTRUCTIONS,
            model=DEFAULT_MODEL,
            tools=as_openai_agent_tools(self._runner, TOOLS),
        )
        result = Runner.run_streamed(
            starter,
            input=[*self._conversation, {"role": "user", "content": message.text}],
            context=self._runner,
        )
        async for _event in result.stream_events():
            pass
        self._conversation = result.to_input_list()
        return TextReply(text=str(result.final_output))
