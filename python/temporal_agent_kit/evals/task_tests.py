"""Run a dataset task's own tests, and score each one."""

from dataclasses import dataclass
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

from temporal_agent_kit.evals.evaluators import EvaluatorInput, EvaluatorResult, evaluator_defn
from temporal_agent_kit.evals.task_test_activities import TaskTestActivities

__all__ = [
    "TaskTestInput",
    "run_task_tests",
    "task_test_score",
]


@dataclass(frozen=True, kw_only=True)
class TaskTestInput(EvaluatorInput):
    """The score of a task's reward or of one of its tests."""

    # ``None`` for a test that has none, such as one the script skipped. ``note`` then says why.
    score: float | None
    note: str | None = None


async def run_task_tests(evaluation: EvaluatorInput) -> dict[str, TaskTestInput]:
    """Run the task's ``test.sh`` once, and return the reward and each test it reported, by name.

    The ``inputs`` of a ``CheckEach`` over ``task_test_score``. It raises when the run says nothing
    about the agent's work, such as when the script leaves no reward."""
    if evaluation.task_ref is None:
        raise ValueError("this suite needs a dataset task")
    scores = await workflow.execute_activity_method(
        TaskTestActivities.run,
        args=[evaluation.task_ref, evaluation.trial_uuid],
        # The Activity limits the script itself, by the task's own timeout.
        start_to_close_timeout=timedelta(days=1),
        heartbeat_timeout=timedelta(minutes=1),
        retry_policy=RetryPolicy(maximum_attempts=3),
    )
    return {
        name: TaskTestInput(**vars(evaluation), score=entry.score, note=entry.note)
        for name, entry in scores.items()
    }


@evaluator_defn
async def task_test_score(evaluation: TaskTestInput) -> EvaluatorResult[float]:
    """The score a task's own tests gave."""
    if evaluation.score is None:
        return EvaluatorResult(status="skipped", reasoning=evaluation.note)
    return EvaluatorResult(status="completed", value=evaluation.score)
