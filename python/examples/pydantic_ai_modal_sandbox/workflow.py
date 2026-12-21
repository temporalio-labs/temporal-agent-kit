"""A Pydantic AI agent that reads and writes files in a named Modal sandbox."""

from datetime import timedelta
from typing import Literal

from temporalio import workflow
from temporalio.contrib.workflow_streams import WorkflowStream

with workflow.unsafe.imports_passed_through():
    from pydantic import BaseModel
    from pydantic_ai import Agent, RunContext
    from pydantic_ai.messages import ModelMessage
    from pydantic_ai.toolsets import FunctionToolset
    from temporalio.common import RetryPolicy

    from examples.pydantic_ai_modal_sandbox import sandbox
    from temporal_agent_kit import agent
    from temporal_agent_kit.agent_protocol import (
        AgentConfig,
        TextMessage,
        TextReply,
        ToolApprovalPolicy,
    )
    from temporal_agent_kit.agent_workflow import AgentWorkflowRunner
    from temporal_agent_kit.ai_sdks.pydantic_ai import KitDeps, TemporalAgentKitDurability


class SandboxSettings(BaseModel):
    """The Modal sandbox name and who releases it after the agent closes."""

    sandbox_id: str
    workspace_cleanup: Literal["agent", "caller"] = "agent"


class SandboxDeps(KitDeps):
    sandbox_id: str


_files = FunctionToolset(id="sandbox-files")


@_files.tool
async def read_file(ctx: RunContext[SandboxDeps], path: str) -> str:
    """Read a UTF-8 file at an absolute path in the sandbox."""
    workspace = await sandbox.open_workspace(ctx.deps.sandbox_id)
    return await workspace.filesystem.read_text.aio(path)


@_files.tool
async def write_file(ctx: RunContext[SandboxDeps], path: str, text: str) -> None:
    """Write UTF-8 text to an absolute path in the sandbox."""
    workspace = await sandbox.open_workspace(ctx.deps.sandbox_id)
    await workspace.filesystem.write_text.aio(path, text)


modal_agent = Agent(
    "openai:gpt-6-sol",
    name="pydantic-ai-modal-sandbox",
    instructions="Use the sandbox file tools when a task asks you to read or write a file.",
    deps_type=SandboxDeps,
    toolsets=[_files],
    capabilities=[TemporalAgentKitDurability()],
)


@agent.defn
class PydanticAIModalSandboxAgent:
    """Run the agent's file tools in its own Modal workspace."""

    @agent.init
    def __init__(self, config: AgentConfig, settings: SandboxSettings | None = None) -> None:
        if settings is None:
            settings = SandboxSettings(sandbox_id=str(workflow.uuid4()))
        self._sandbox_id = settings.sandbox_id
        self._workspace_cleanup = settings.workspace_cleanup
        self._runner = AgentWorkflowRunner(
            config,
            stream=WorkflowStream(),
            approval_policy_default=ToolApprovalPolicy.allow_tools([]),
        )
        self._history: list[ModelMessage] = []

    @agent.setup
    async def setup(self) -> None:
        await workflow.execute_activity(
            sandbox.create_workspace,
            self._sandbox_id,
            schedule_to_close_timeout=timedelta(seconds=60),
            retry_policy=RetryPolicy(maximum_attempts=3),
        )

    @agent.accepts
    async def ask(self, message: TextMessage) -> TextReply:
        """Answer the request using the sandbox file tools."""
        result = await modal_agent.run(
            f"Your sandbox ID is {self._sandbox_id}.\n\n{message.text}",
            deps=SandboxDeps(runner=self._runner, sandbox_id=self._sandbox_id),
            message_history=self._history,
        )
        self._history = result.all_messages()
        return TextReply(text=result.output)

    @agent.teardown
    async def teardown(self) -> None:
        if self._workspace_cleanup == "agent":
            await workflow.execute_activity(
                sandbox.release_modal_trial_workspace,
                self._sandbox_id,
                schedule_to_close_timeout=timedelta(seconds=30),
                retry_policy=RetryPolicy(maximum_attempts=3),
            )
