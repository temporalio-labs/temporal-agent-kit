"""Check a dataset's eval params against the suites they are for, on those suites' workers."""

from collections.abc import Sequence
from typing import Any

from pydantic import JsonValue
from temporalio import activity
from temporalio.exceptions import ApplicationError

from temporal_agent_kit.evals.eval_workflow import EvalSuite, _resolve_suite_checks, _suite_spec
from temporal_agent_kit.evals.suite_params import _decode_params
from temporal_agent_kit.evals.value_errors import value_error_message

VALIDATE_EVAL_SUITE_ACTIVITY = "agentkit.eval.validate_suite"
"""The Activity an experiment runs on each suite's own task queue, before any trial, to check the
params its dataset's tasks give that suite."""


class EvalSuiteActivities:
    """Checks params against the eval suites registered on this worker."""

    def __init__(self, suites: Sequence[type[EvalSuite[Any]]]) -> None:
        self._suites = dict(_suite_spec(suite) for suite in suites)

    @activity.defn(name=VALIDATE_EVAL_SUITE_ACTIVITY)
    async def validate(
        self, suite: str, params_by_task: dict[str, dict[str, JsonValue] | None]
    ) -> dict[str, str]:
        """What is wrong with each task's params, by task ID, leaving out the tasks whose params
        ``suite`` accepts."""
        declaration = self._suites.get(suite)
        if declaration is None:
            raise ApplicationError(
                "Eval suite is not registered on this worker",
                type="EvalSuiteNotRegistered",
                non_retryable=True,
            )
        errors = {}
        for task_id, params in params_by_task.items():
            try:
                _resolve_suite_checks(declaration, _decode_params(declaration.params, params))
            except ValueError as exc:
                errors[task_id] = value_error_message(exc)
        return errors
