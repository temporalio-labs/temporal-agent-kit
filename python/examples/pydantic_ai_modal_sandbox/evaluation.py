"""Grade the file the agent left in its Modal sandbox."""

from temporal_agent_kit import agent
from temporal_agent_kit.evals import (
    TRIAL_UUID,
    AgentVariant,
    Check,
    Equals,
    EvalSuite,
    EvalSuiteParams,
    EvaluatorInput,
    EvaluatorResult,
    ExperimentBuilder,
)
from temporal_agent_kit.evals.agent_experiment import AgentExperimentInput

from examples.pydantic_ai_modal_sandbox import sandbox


class TrialSandboxParams(EvalSuiteParams):
    sandbox_id: str = TRIAL_UUID


@agent.activity_evaluator_defn
async def trial_id_file(evaluation: EvaluatorInput) -> EvaluatorResult[str]:
    """Read the trial ID written by the agent into its existing workspace."""
    workspace = await sandbox.open_workspace(evaluation.trial_uuid)
    text = await workspace.filesystem.read_text.aio("/root/trial_id.txt")
    return EvaluatorResult(status="completed", value=text.strip())


@agent.eval_suite_defn
class ModalSandboxEvals(EvalSuite[TrialSandboxParams]):
    checks = (Check(trial_id_file, criterion=Equals(TrialSandboxParams.sandbox_id)),)


def build_modal_experiment(agent_task_queue: str) -> AgentExperimentInput:
    return (
        ExperimentBuilder(
            agent="PydanticAIModalSandboxAgent",
            agent_task_queue=agent_task_queue,
            default_eval_suite=ModalSandboxEvals,
            workspace_cleanup_activity=sandbox.release_modal_trial_workspace.__name__,
        )
        .variant(
            AgentVariant(
                id="baseline",
                start_data={"sandbox_id": TRIAL_UUID, "workspace_cleanup": "caller"},
            )
        )
        .task(
            "write-trial-id",
            handler="ask",
            payload={"text": "Write your sandbox's ID, and nothing else, to /root/trial_id.txt."},
        )
        .build()
    )
