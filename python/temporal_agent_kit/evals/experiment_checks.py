"""Whether an experiment's variants and tasks fit its agents, checked before any trial starts.

``ExperimentBuilder`` knows an agent by its class and the web route by its published schemas. Both
describe it as an ``AgentContract``, so they refuse the same mistakes in the same words.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Generic, TypeVar
from uuid import uuid4

from pydantic import JsonValue, ValidationError

from temporal_agent_kit.agent_workflow import InitDataShape, init_data_problem
from temporal_agent_kit.evals.suite_params import TRIAL_UUID, _fill_trial_uuid

_Shape = TypeVar("_Shape")


@dataclass(frozen=True, kw_only=True)
class AgentContract(Generic[_Shape]):
    """What one agent accepts. Each ``_Shape`` is a Pydantic model or a JSON Schema."""

    # The agent as problems name it.
    agent: str
    # ``None`` when the agent takes no init data.
    init_data: InitDataShape[_Shape] | None
    # The input of each handler, by handler name.
    handlers: Mapping[str, _Shape]
    # Why a value does not fit a shape: empty when it does.
    errors: Callable[[_Shape, JsonValue], list[str]]

    def variant_problems(
        self, variant_id: str, start_data: dict[str, JsonValue] | None
    ) -> list[str]:
        """Why the agent cannot start with ``start_data``: empty when it can."""
        problem = init_data_problem(self.agent, self.init_data, start_data)
        if problem is not None:
            return [f"variant {variant_id!r}: {problem}"]
        if self.init_data is None or start_data is None:
            return []
        # Checked as a trial's agent receives it, but reported as the caller wrote it.
        trial_uuid = str(uuid4())
        return [
            f"variant {variant_id!r}: {self.agent} refuses its start_data: "
            f"{error.replace(trial_uuid, TRIAL_UUID)}"
            for error in self.errors(
                self.init_data.shape, _fill_trial_uuid(start_data, trial_uuid)
            )
        ]

    def task_problems(
        self, task_id: str, handler: str, payload: dict[str, JsonValue]
    ) -> list[str]:
        """Why the agent cannot take the task's message: empty when it can."""
        if handler not in self.handlers:
            return [
                f"task {task_id!r}: {self.agent} has no handler {handler!r}, only "
                f"{', '.join(sorted(self.handlers))}"
            ]
        return [
            f"task {task_id!r}: {self.agent} refuses its payload: {error}"
            for error in self.errors(self.handlers[handler], payload)
        ]


def validation_errors(exc: ValidationError) -> list[str]:
    """Each error in ``exc`` as its field and message, without the input or Pydantic's links."""
    errors = []
    for error in exc.errors(include_url=False, include_input=False):
        path = ".".join(str(part) for part in error["loc"])
        message = error["msg"].removeprefix("Value error, ")
        errors.append(f"{path}: {message}" if path else message)
    return errors
