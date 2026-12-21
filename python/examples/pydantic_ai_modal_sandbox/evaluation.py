"""Run behavior checks against the Python module the agent wrote in Modal."""

from pathlib import Path

from temporal_agent_kit import agent
from temporal_agent_kit.evals import (
    TRIAL_UUID,
    AgentVariant,
    Check,
    Equals,
    EvalSuite,
    EvaluatorInput,
    EvaluatorResult,
    ExperimentBuilder,
)
from temporal_agent_kit.evals.agent_experiment import AgentExperimentInput

from examples.pydantic_ai_modal_sandbox import sandbox


_MODULE_PATH = "/root/slugify.py"


@agent.activity_evaluator_defn
async def slugify_tests(evaluation: EvaluatorInput) -> EvaluatorResult[int]:
    """Run the tests in the agent's existing workspace and grade their exit code."""
    workspace = await sandbox.open_workspace(evaluation.trial_uuid)
    check_script = Path(__file__).with_name("check_slugify.py")
    remote_path = f"/root/{check_script.name}"
    await workspace.filesystem.write_text.aio(
        data=check_script.read_text(encoding="utf-8"), remote_path=remote_path
    )
    process = await workspace.exec.aio("python", "-I", remote_path, _MODULE_PATH, timeout=10)
    return EvaluatorResult(status="completed", value=await process.wait.aio())


@agent.eval_suite_defn
class ModalSandboxEvals(EvalSuite):
    checks = (Check(slugify_tests, criterion=Equals(0)),)


def build_modal_experiment(agent_task_queue: str) -> AgentExperimentInput:
    return (
        ExperimentBuilder(
            agent="PydanticAIModalSandboxAgent",
            agent_task_queue=agent_task_queue,
            default_eval_suite=ModalSandboxEvals,
        )
        .variant(AgentVariant(id="baseline", start_data={"sandbox_id": TRIAL_UUID}))
        .task(
            "implement-slugify",
            handler="ask",
            payload={
                "text": (
                    f"Create {_MODULE_PATH} with a Python function slugify(title: str) -> str "
                    "that converts a page title to a URL slug. Keep ASCII letters and digits, "
                    "lowercase the letters, replace each run of other characters with one "
                    "hyphen, and remove leading and trailing hyphens. Use only the Python "
                    "standard library."
                )
            },
        )
        .build()
    )
