"""Run behavior checks against the Python module the agent wrote in Modal."""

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

_SLUG_TESTS = """\
import runpy
import sys

cases = (
    ("Nightly Build #42", "nightly-build-42"),
    ("  Hello,   WORLD!  ", "hello-world"),
    ("release---notes_v2", "release-notes-v2"),
    ("?!", ""),
    ("", ""),
)

try:
    slugify = runpy.run_path(sys.argv[1])["slugify"]
    for title, expected in cases:
        actual = slugify(title)
        if actual != expected:
            raise AssertionError(f"slugify({title!r}) returned {actual!r}, expected {expected!r}")
except SystemExit as exc:
    raise RuntimeError("slugify.py exited before the tests finished") from exc
"""


@agent.activity_evaluator_defn
async def slugify_tests(evaluation: EvaluatorInput) -> EvaluatorResult[int]:
    """Run the tests in the agent's existing workspace and grade their exit code."""
    workspace = await sandbox.open_workspace(evaluation.trial_uuid)
    process = await workspace.exec.aio("python", "-I", "-c", _SLUG_TESTS, _MODULE_PATH, timeout=10)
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
            workspace_cleanup_activity=sandbox.release_modal_trial_workspace.__name__,
        )
        .variant(
            AgentVariant(
                id="baseline",
                start_data={"sandbox_id": TRIAL_UUID, "workspace_cleanup": "caller"},
            )
        )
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
