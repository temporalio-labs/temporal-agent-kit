"""Build an experiment from Python suite classes and typed parameters."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Concatenate, Generic, Self, overload

from pydantic import BaseModel, JsonValue, ValidationError
from temporalio import workflow
from typing_extensions import TypeVar

from temporal_agent_kit.agent_workflow import agent_handlers, agent_init_data
from temporal_agent_kit.evals.agent_experiment import (
    AgentExperimentInput,
    AgentVariant,
    DatasetTasks,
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
_AgentT = TypeVar("_AgentT")


@dataclass(frozen=True)
class _Task:
    data: ExperimentTask
    suite: type[EvalSuite[Any]] | None
    params: EvalSuiteParams | None


class _Builder:
    """What both builders share: an experiment's variants, suite queues and limits."""

    def __init__(
        self,
        *,
        agent_task_queue: str,
        default_eval_suite: type[EvalSuite[Any]] | None,
        default_eval_task_queue: str | None,
        repetitions: int,
        max_concurrency: int,
        default_agent_timeout_seconds: float,
        default_eval_timeout_seconds: float,
        stream_model_deltas: bool,
    ) -> None:
        self._agent_task_queue = agent_task_queue
        self._default_suite = default_eval_suite
        self._default_task_queue = default_eval_task_queue
        self._suite_task_queues: dict[type[EvalSuite[Any]], str] = {}
        self._repetitions = repetitions
        self._max_concurrency = max_concurrency
        self._default_agent_timeout_seconds = default_agent_timeout_seconds
        self._default_eval_timeout_seconds = default_eval_timeout_seconds
        self._stream_model_deltas = stream_model_deltas
        self._variants: list[AgentVariant] = []

    def eval_suite(self, suite: type[EvalSuite[Any]], *, task_queue: str) -> Self:
        """Run ``suite`` on ``task_queue``, the queue its worker polls, for the tasks that select
        it. A suite not given here runs on the experiment's own task queue; the default suite takes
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


class ExperimentBuilder(_Builder, Generic[_D]):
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
        default_agent_timeout_seconds: float = 300,
        default_eval_timeout_seconds: float = 300,
        stream_model_deltas: bool = False,
    ) -> None:
        super().__init__(
            agent_task_queue=agent_task_queue,
            default_eval_suite=default_eval_suite,
            default_eval_task_queue=default_eval_task_queue,
            repetitions=repetitions,
            max_concurrency=max_concurrency,
            default_agent_timeout_seconds=default_agent_timeout_seconds,
            default_eval_timeout_seconds=default_eval_timeout_seconds,
            stream_model_deltas=stream_model_deltas,
        )
        self._agent = agent
        self._tasks: list[_Task] = []

    @overload
    def task(
        self,
        id: str,
        *,
        handler: str,
        payload: dict[str, JsonValue],
        eval_params: _D | None = None,
        start_data: dict[str, JsonValue] | None = None,
        agent_timeout_seconds: float | None = None,
        eval_timeout_seconds: float | None = None,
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
        start_data: dict[str, JsonValue] | None = None,
        agent_timeout_seconds: float | None = None,
        eval_timeout_seconds: float | None = None,
    ) -> Self: ...

    def task(
        self,
        id: str,
        *,
        handler: str,
        payload: dict[str, JsonValue],
        eval_suite: type[EvalSuite[Any]] | None = None,
        eval_params: EvalSuiteParams | None = None,
        start_data: dict[str, JsonValue] | None = None,
        agent_timeout_seconds: float | None = None,
        eval_timeout_seconds: float | None = None,
    ) -> Self:
        self._tasks.append(
            _Task(
                ExperimentTask(
                    id=id,
                    handler=handler,
                    payload=payload,
                    start_data=start_data,
                    agent_timeout_seconds=agent_timeout_seconds,
                    eval_timeout_seconds=eval_timeout_seconds,
                ),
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
            default_agent_timeout_seconds=self._default_agent_timeout_seconds,
            default_eval_timeout_seconds=self._default_eval_timeout_seconds,
            stream_model_deltas=self._stream_model_deltas,
        )


class DatasetExperimentBuilder(_Builder):
    """Build a wire request that runs an agent on a dataset's tasks.

    ``handler`` is the agent's ``@agent.accepts`` method that takes each task's instruction, in an
    input model with exactly one string field. ``default_eval_suite`` scores the tasks that name no
    suite of their own. The dataset's tasks and params are checked when the experiment starts,
    before its first trial."""

    def __init__(
        self,
        ref: DatasetRef,
        *,
        agent: type[_AgentT],
        handler: Callable[Concatenate[_AgentT, ...], Awaitable[BaseModel]],
        agent_task_queue: str,
        default_eval_suite: type[EvalSuite[Any]] | None = None,
        default_eval_task_queue: str | None = None,
        repetitions: int = 1,
        max_concurrency: int = 4,
        load_timeout_seconds: int = 100,
        default_agent_timeout_seconds: float = 300,
        default_eval_timeout_seconds: float = 300,
        stream_model_deltas: bool = False,
    ) -> None:
        handler_name = handler.__name__
        accepted = agent_handlers(agent).get(handler_name)
        if accepted is None or accepted.method is not handler:
            raise TypeError(f"{handler_name!r} is not an accepted handler on {agent.__qualname__}")
        definition = workflow._Definition.from_class(agent)
        if definition is None or definition.name is None:
            raise TypeError(f"{agent.__qualname__} must have a registered Workflow Type")
        init_data = agent_init_data(agent)
        model = accepted.input_type
        if [field.annotation for field in model.model_fields.values()] != [str]:
            raise ValueError(
                f"{model.__qualname__} must have exactly one field, a string, to take a dataset "
                "task's instruction"
            )
        super().__init__(
            agent_task_queue=agent_task_queue,
            default_eval_suite=default_eval_suite,
            default_eval_task_queue=default_eval_task_queue,
            repetitions=repetitions,
            max_concurrency=max_concurrency,
            default_agent_timeout_seconds=default_agent_timeout_seconds,
            default_eval_timeout_seconds=default_eval_timeout_seconds,
            stream_model_deltas=stream_model_deltas,
        )
        self._agent = definition.name
        self._tasks = DatasetTasks(
            dataset=ref,
            handler=handler_name,
            instruction_field=next(iter(model.model_fields)),
            init_data_fields=list(init_data.model.model_fields) if init_data is not None else [],
            load_timeout_seconds=load_timeout_seconds,
        )

    def build(self) -> AgentExperimentInput:
        default = self._default_suite
        return AgentExperimentInput(
            agent=self._agent,
            agent_task_queue=self._agent_task_queue,
            default_eval_suite=_suite_spec(default)[0] if default is not None else None,
            default_eval_task_queue=self._default_task_queue,
            eval_task_queues={
                _suite_spec(suite)[0]: queue for suite, queue in self._suite_task_queues.items()
            },
            tasks=self._tasks,
            variants=list(self._variants),
            repetitions=self._repetitions,
            max_concurrency=self._max_concurrency,
            default_agent_timeout_seconds=self._default_agent_timeout_seconds,
            default_eval_timeout_seconds=self._default_eval_timeout_seconds,
            stream_model_deltas=self._stream_model_deltas,
        )
