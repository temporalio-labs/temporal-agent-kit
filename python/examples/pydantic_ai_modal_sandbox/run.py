"""Start a local worker and run an inline Modal sandbox experiment."""

import asyncio
from uuid import uuid4

from modal.exception import NotFoundError
from pydantic_ai.durable_exec.temporal import AgentPlugin, PydanticAIPlugin
from temporalio.client import Client
from temporalio.worker import Worker

from examples.pydantic_ai_modal_sandbox import sandbox
from examples.pydantic_ai_modal_sandbox.evaluation import ModalSandboxEvals, build_modal_experiment
from examples.pydantic_ai_modal_sandbox.workflow import PydanticAIModalSandboxAgent, modal_agent
from temporal_agent_kit.evals import AgentExperiment
from temporal_agent_kit.plugin import AgentKitPlugin


async def main() -> None:
    workflow_id = f"modal-sandbox-eval-{uuid4()}"
    client = await Client.connect(
        "localhost:7233",
        plugins=[PydanticAIPlugin(), AgentKitPlugin(evaluators=ModalSandboxEvals.evaluators)],
    )
    async with Worker(
        client,
        task_queue=workflow_id,
        workflows=[PydanticAIModalSandboxAgent, AgentExperiment, ModalSandboxEvals],
        activities=[sandbox.create_workspace, sandbox.release_modal_trial_workspace],
        plugins=[AgentPlugin(modal_agent)],
    ):
        result = await client.execute_workflow(
            AgentExperiment.run,
            build_modal_experiment(workflow_id),
            id=workflow_id,
            task_queue=workflow_id,
        )
    print(result.model_dump_json(indent=2))
    [trial] = result.trials
    if trial.outcome.status != "scored" or trial.outcome.result.verdict != "pass":
        raise SystemExit("Expected the evaluator to read the trial ID from the agent's sandbox")
    try:
        await sandbox.open_workspace(trial.trial.trial_uuid)
    except NotFoundError:
        return
    raise SystemExit("Expected the experiment to terminate the trial sandbox")


if __name__ == "__main__":
    asyncio.run(main())
