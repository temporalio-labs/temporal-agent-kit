"""The eval suite that scores a dataset task with its own tests."""

from temporal_agent_kit.evals.eval_workflow import CheckEach, Custom, EvalSuite, eval_suite_defn
from temporal_agent_kit.evals.task_tests import run_task_tests, task_test_score

__all__ = ["RunTaskTests"]


@eval_suite_defn
class RunTaskTests(EvalSuite):
    """Scores any dataset task with the tests in its own ``tests/`` folder.

    The reward and each test is a check, and passes with a score of 1. Its worker needs
    ``AgentKitPlugin(dataset_loader=..., open_agent_sandbox=...)``."""

    checks = (
        CheckEach(
            task_test_score,
            inputs=run_task_tests,
            criterion=Custom(lambda score: score >= 1, description="Scores 1"),
        ),
    )
