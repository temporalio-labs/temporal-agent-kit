"""Build an experiment from Python suite classes and typed parameters."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Generic, Self, overload

from pydantic import AliasChoices, BaseModel, JsonValue, RootModel, ValidationError
from temporalio import workflow
from typing_extensions import TypeVar

from temporal_agent_kit.agent_workflow import agent_handlers
from temporal_agent_kit.evals.agent_experiment import (
    AgentExperimentInput,
    AgentVariant,
    ExperimentDataset,
    ExperimentTask,
)
from temporal_agent_kit.evals.datasets import DatasetRef
from temporal_agent_kit.evals.eval_workflow import EvalSuite, _resolve_suite_checks, _suite_spec
from temporal_agent_kit.evals.suite_params import (
    EvalSuiteParams,
    NoParams,
    _decode_params,
    _encode_params,
)

_D = TypeVar("_D", bound=EvalSuiteParams, default=NoParams)
_P = TypeVar("_P", bound=EvalSuiteParams)


@dataclass(frozen=True)
class _Task:
    data: ExperimentTask
    suite: type[EvalSuite[Any]] | None
    params: EvalSuiteParams | None


def _dataset_instruction_field(model: type[BaseModel]) -> str:
    if len(model.model_fields) != 1 or issubclass(model, RootModel):
        raise ValueError(f"{model.__qualname__} must declare an object with exactly one string field")
    field, info = next(iter(model.model_fields.items()))
    if info.annotation is not str:
        raise ValueError(f"{model.__qualname__} must declare exactly one string field")

    alias = info.validation_alias
    if alias is None or model.model_config.get("validate_by_alias") is False:
        return field
    choices = alias.choices if isinstance(alias, AliasChoices) else [alias]
    for choice in choices:
        if isinstance(choice, str):
            return choice
        if len(choice.path) == 1 and isinstance(choice.path[0], str):
            return choice.path[0]
    if model.model_config.get("validate_by_name"):
        return field
    raise ValueError(f"{model.__qualname__}.{field} must accept the instruction at a top-level key")


class ExperimentBuilder(Generic[_D]):
    """Build a wire request after validating tasks against their selected suites."""

    def __init__(
        self,
        *,
        agent: str,
        agent_task_queue: str,
        default_eval_suite: type[EvalSuite[_D]] | None = None,
        default_eval_task_queue: str | None = None,
        repetitions: int = 1,
        max_concurrency: int = 4,
        trial_timeout_seconds: int = 300,
        stream_model_deltas: bool = False,
    ) -> None:
        self._agent = agent
        self._agent_task_queue = agent_task_queue
        self._default_suite = default_eval_suite
        self._default_task_queue = default_eval_task_queue
        self._suite_task_queues: dict[type[EvalSuite[Any]], str] = {}
        self._repetitions = repetitions
        self._max_concurrency = max_concurrency
        self._trial_timeout_seconds = trial_timeout_seconds
        self._stream_model_deltas = stream_model_deltas
        self._variants: list[AgentVariant] = []
        self._tasks: list[_Task] = []

    @classmethod
    def from_dataset(
        cls,
        ref: DatasetRef,
        *,
        agent: type,
        handler: Callable[..., Any],
        agent_task_queue: str,
        repetitions: int = 1,
        max_concurrency: int = 4,
        load_timeout_seconds: int = 300,
        trial_timeout_seconds: int = 300,
        stream_model_deltas: bool = False,
    ) -> DatasetExperimentBuilder:
        """Build a dataset experiment using one accepted handler with one string field."""
        name = handler.__name__
        accepted = agent_handlers(agent).get(name)
        if accepted is None or accepted.method is not handler:
            raise TypeError(f"{name!r} is not an accepted handler on {agent.__qualname__}")
        instruction_field = _dataset_instruction_field(accepted.input_type)
        definition = workflow._Definition.from_class(agent)
        if definition is None or definition.name is None:
            raise TypeError(f"{agent.__qualname__} must have a registered Workflow Type")
        return DatasetExperimentBuilder(
            definition.name,
            agent_task_queue,
            ExperimentDataset(
                ref=ref,
                handler=name,
                instruction_field=instruction_field,
                load_timeout_seconds=load_timeout_seconds,
            ),
            repetitions=repetitions,
            max_concurrency=max_concurrency,
            trial_timeout_seconds=trial_timeout_seconds,
            stream_model_deltas=stream_model_deltas,
        )

    def eval_suite(self, suite: type[EvalSuite[Any]], *, task_queue: str) -> Self:
        """Run ``suite`` on ``task_queue``, the queue its worker polls. A suite not given here
        runs on the experiment's own task queue; the default suite takes
        ``default_eval_task_queue`` instead."""
        if suite is self._default_suite:
            raise ValueError(
                f"{suite.__qualname__} is the default suite: set default_eval_task_queue instead"
            )
        _suite_spec(suite)
        self._suite_task_queues[suite] = task_queue
        return self

    def variant(self, variant: AgentVariant) -> Self:
        self._variants.append(variant)
        return self

    @overload
    def task(
        self, id: str, *, handler: str, payload: dict[str, JsonValue], eval_params: _D | None = None
    ) -> Self: ...

    @overload
    def task(
        self,
        id: str,
        *,
        handler: str,
        payload: dict[str, JsonValue],
        eval_suite: type[EvalSuite[_P]],
        eval_params: _P | None = None,
    ) -> Self: ...

    def task(
        self,
        id: str,
        *,
        handler: str,
        payload: dict[str, JsonValue],
        eval_suite: type[EvalSuite[Any]] | None = None,
        eval_params: EvalSuiteParams | None = None,
    ) -> Self:
        self._tasks.append(
            _Task(
                ExperimentTask(id=id, handler=handler, payload=payload),
                eval_suite,
                eval_params,
            )
        )
        return self

    def build(self) -> AgentExperimentInput:
        default = self._default_suite
        default_spec = _suite_spec(default) if default is not None else None
        suites_by_name: dict[str, type[EvalSuite[Any]]] = {}
        tasks: list[ExperimentTask] = []
        for task in self._tasks:
            suite = task.suite or default
            if suite is None:
                # The matrix validator reports all tasks missing a suite together.
                tasks.append(task.data.model_copy())
                continue
            name, declaration = (
                default_spec if suite is default and default_spec is not None else _suite_spec(suite)
            )
            registered = suites_by_name.setdefault(name, suite)
            if registered is not suite:
                raise ValueError(
                    f"Task {task.data.id!r}: Workflow Type {name!r} is used by both "
                    f"{registered.__module__}.{registered.__qualname__} and "
                    f"{suite.__module__}.{suite.__qualname__}"
                )
            params_type = declaration.params
            params = task.params
            if params is not None and not isinstance(params, params_type):
                raise TypeError(
                    f"Task {task.data.id!r} uses {name}, which requires {params_type.__name__}"
                )
            data = _encode_params(params) if params is not None else None
            try:
                validated_params = _decode_params(params_type, data)
            except ValidationError as exc:
                raise ValueError(f"Invalid eval params for task {task.data.id!r}: {exc}") from exc
            try:
                _resolve_suite_checks(declaration, validated_params)
            except ValueError as exc:
                raise ValueError(f"Task {task.data.id!r}: {exc}") from exc
            tasks.append(
                task.data.model_copy(
                    update={
                        "eval_suite": name if task.suite is not None else None,
                        "eval_params": data,
                    }
                )
            )
        eval_task_queues = {}
        for suite, task_queue in self._suite_task_queues.items():
            name = _suite_spec(suite)[0]
            if suites_by_name.get(name) is not suite:
                raise ValueError(f"{suite.__qualname__} has a task queue but no task uses it")
            eval_task_queues[name] = task_queue
        return AgentExperimentInput(
            agent=self._agent,
            agent_task_queue=self._agent_task_queue,
            default_eval_suite=default_spec[0] if default_spec is not None else None,
            default_eval_task_queue=self._default_task_queue,
            eval_task_queues=eval_task_queues,
            tasks=tasks,
            variants=list(self._variants),
            repetitions=self._repetitions,
            max_concurrency=self._max_concurrency,
            trial_timeout_seconds=self._trial_timeout_seconds,
            stream_model_deltas=self._stream_model_deltas,
        )


class DatasetExperimentBuilder:
    """Configure variants and eval suite queues for a dataset experiment."""

    def __init__(
        self,
        agent: str,
        agent_task_queue: str,
        dataset: ExperimentDataset,
        *,
        repetitions: int,
        max_concurrency: int,
        trial_timeout_seconds: int,
        stream_model_deltas: bool,
    ) -> None:
        self._agent = agent
        self._agent_task_queue = agent_task_queue
        self._dataset = dataset
        self._repetitions = repetitions
        self._max_concurrency = max_concurrency
        self._trial_timeout_seconds = trial_timeout_seconds
        self._stream_model_deltas = stream_model_deltas
        self._variants: list[AgentVariant] = []
        self._eval_task_queues: dict[str, str] = {}

    def eval_suite(self, suite: type[EvalSuite[Any]], *, task_queue: str) -> Self:
        """Route tasks that select this suite to the worker polling ``task_queue``."""
        name, _ = _suite_spec(suite)
        self._eval_task_queues[name] = task_queue
        return self

    def variant(self, variant: AgentVariant) -> Self:
        self._variants.append(variant)
        return self

    def build(self) -> AgentExperimentInput:
        return AgentExperimentInput(
            agent=self._agent,
            agent_task_queue=self._agent_task_queue,
            dataset=self._dataset,
            eval_task_queues=dict(self._eval_task_queues),
            variants=list(self._variants),
            repetitions=self._repetitions,
            max_concurrency=self._max_concurrency,
            trial_timeout_seconds=self._trial_timeout_seconds,
            stream_model_deltas=self._stream_model_deltas,
        )
