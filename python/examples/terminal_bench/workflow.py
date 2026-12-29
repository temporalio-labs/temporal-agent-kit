"""Run Pydantic AI locally and execute tools in the trial's Modal sandbox."""

from datetime import timedelta

from temporalio import activity, workflow
from temporalio.common import RetryPolicy
from temporalio.contrib.workflow_streams import WorkflowStream

with workflow.unsafe.imports_passed_through():
    from anthropic import AsyncAnthropic
    from pydantic import BaseModel
    from pydantic_ai import Agent, FunctionToolset, RunContext
    from pydantic_ai.exceptions import UsageLimitExceeded
    from pydantic_ai.models import ModelResolutionContext
    from pydantic_ai.models.anthropic import AnthropicModel
    from pydantic_ai.providers.anthropic import AnthropicProvider
    from pydantic_ai.usage import UsageLimits

    from examples.terminal_bench import modal_sandbox
    from temporal_agent_kit import AgentWorkflowRunner, agent
    from temporal_agent_kit.agent_protocol import (
        AgentConfig,
        TextReply,
        ToolApprovalPolicy,
    )
    from temporal_agent_kit.ai_sdks.pydantic_ai import (
        KitDeps,
        TemporalAgentKitDurability,
    )
    from temporal_agent_kit.sandbox import SandboxConfig, UnsupportedSandbox


class CodingTask(BaseModel):
    """Instructions loaded from the benchmark task."""

    instructions: str


class ModelVariant(BaseModel):
    """Model settings and the sandbox for a trial."""

    model: str
    additional_instructions: str | None = None
    sandbox: SandboxConfig | None = None


class CodingDeps(KitDeps):
    sandbox_id: str
    workdir: str | None = None


def _resolve_model(
    _ctx: ModelResolutionContext[CodingDeps], model_id: str
) -> AnthropicModel:
    if activity.in_activity():
        client = AsyncAnthropic()
    else:
        # Model selection also runs during Workflow replay. Credentials are used by Activities.
        client = AsyncAnthropic(
            api_key="workflow-placeholder", base_url="https://api.anthropic.com"
        )
    return AnthropicModel(
        model_id.removeprefix("anthropic:"),
        provider=AnthropicProvider(anthropic_client=client),
    )


_WORKSPACE_TOOLS = FunctionToolset[CodingDeps](id="workspace")


@_WORKSPACE_TOOLS.tool
async def run_command(ctx: RunContext[CodingDeps], command: str) -> str:
    """Run a shell command in the task's sandbox."""
    sandbox = await modal_sandbox.get_sandbox(ctx.deps.sandbox_id)
    status, stdout, stderr = await modal_sandbox.run_command(
        sandbox, "/bin/sh", "-c", command, timeout=120, workdir=ctx.deps.workdir
    )
    return f"Exit code: {status}\n{stdout[-20000:]}\n{stderr[-20000:]}"


CODING_AGENT = Agent(
    "anthropic:claude-sonnet-5-5",
    name="coding-agent",
    deps_type=CodingDeps,
    instructions="Complete the user's task in the provided workspace. Use the shell tool to make and verify changes.",
    toolsets=[_WORKSPACE_TOOLS],
    capabilities=[
        TemporalAgentKitDurability(
            model_resolver=_resolve_model,
            model_activity_config=workflow.ActivityConfig(
                start_to_close_timeout=timedelta(minutes=6),
                heartbeat_timeout=timedelta(minutes=2),
                retry_policy=RetryPolicy(maximum_attempts=2),
            ),
            toolset_activity_config={
                "workspace": workflow.ActivityConfig(
                    start_to_close_timeout=timedelta(minutes=3),
                    retry_policy=RetryPolicy(maximum_attempts=1),
                ),
            },
        ),
    ],
)


@agent.defn
class CodingAgent:
    @agent.init
    def __init__(self, config: AgentConfig, variant: ModelVariant) -> None:
        self.variant = variant
        self.runner = AgentWorkflowRunner(
            config,
            stream=WorkflowStream(),
            approval_policy_default=ToolApprovalPolicy.allow_tools(("run_command",)),
        )

    @agent.setup
    async def setup(self) -> None:
        sandbox = self.variant.sandbox
        if sandbox is None or sandbox.sandbox_id is None:
            raise UnsupportedSandbox("The coding agent requires a sandbox ID")
        if sandbox.sandbox_files_uri != f"{modal_sandbox.CARGO_DATASET_URI}/environment":
            raise UnsupportedSandbox("This agent supports only the pinned Cargo Flight Dispatch task")
        await workflow.execute_activity_method(
            modal_sandbox.SandboxActivities.create_trial_sandbox,
            sandbox,
            schedule_to_close_timeout=(
                timedelta(seconds=sandbox.build_timeout_sec)
                if sandbox.build_timeout_sec is not None
                else modal_sandbox.DEFAULT_START_TIMEOUT
            ),
            retry_policy=RetryPolicy(maximum_attempts=1),
        )

    @agent.accepts
    async def solve(self, request: CodingTask) -> TextReply:
        """Complete the coding task in the workspace created during setup."""
        sandbox = self.variant.sandbox
        assert sandbox is not None and sandbox.sandbox_id is not None
        try:
            result = await CODING_AGENT.run(
                request.instructions,
                model=f"anthropic:{self.variant.model}",
                instructions=self.variant.additional_instructions,
                deps=CodingDeps(
                    runner=self.runner,
                    sandbox_id=sandbox.sandbox_id,
                    workdir="/app",
                ),
                usage_limits=UsageLimits(request_limit=60),
            )
        except UsageLimitExceeded:
            return TextReply(text="Reached the 60-request limit.")
        return TextReply(text=result.output)
