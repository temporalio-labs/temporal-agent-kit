"""Build an experiment from Python agent and suite classes and typed parameters."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Generic, Self, overload

from pydantic import BaseModel, JsonValue, ValidationError
from typing_extensions import TypeVar

from temporal_agent_kit.agent_workflow import (
    InitDataShape,
    agent_handlers,
    agent_init_data,
    agent_workflow_type,
)
from temporal_agent_kit.evals.agent_experiment import AgentExperimentInput
from temporal_agent_kit.evals.eval_workflow import EvalSuite, _resolve_suite_checks, _suite_spec
from temporal_agent_kit.evals.experiment_checks import AgentContract, validation_errors
from temporal_agent_kit.evals.suite_params import (
    EvalSuiteParams,
    NoParams,
    _decode_params,
    _encode_params,
)

_D = TypeVar("_D", bound=EvalSuiteParams, default=NoParams)
_P = TypeVar("_P", bound=EvalSuiteParams)


@dataclass(frozen=True, kw_only=True)
class AgentVariant:
    """One agent to compare: an ``@agent.defn`` class whose worker polls ``agent_task_queue``,
    started with ``start_data``, its complete init data, or with its defaults when unset. One
    variant can be used in several experiments."""

    id: str
    agent: type
    agent_task_queue: str
    start_data: dict[str, JsonValue] | None = None

    def __post_init__(self) -> None:
        agent_workflow_type(self.agent)


@dataclass(frozen=True)
class _Task:
    id: str
    handler: str
    payload: dict[str, JsonValue]
    suite: type[EvalSuite[Any]] | None
    params: EvalSuiteParams | None


def _model_errors(model: type[BaseModel], value: JsonValue) -> list[str]:
    try:
        model.model_validate(value)
    except ValidationError as exc:
        return validation_errors(exc)
    return []


def _agent_contract(agent: type) -> AgentContract[type[BaseModel]]:
    init_data = agent_init_data(agent)
    return AgentContract(
        agent=agent.__qualname__,
        init_data=(
            InitDataShape(init_data.model, init_data.required, init_data.model.__name__)
            if init_data is not None
            else None
        ),
        handlers={name: handler.input_type for name, handler in agent_handlers(agent).items()},
        errors=_model_errors,
    )


class ExperimentBuilder(Generic[_D]):
    """Build a wire request after validating variants and tasks against the agents and suites that
    run them."""

    def __init__(
        self,
        *,
        default_eval_suite: type[EvalSuite[_D]] | None = None,
        default_eval_task_queue: str | None = None,
        repetitions: int = 1,
        max_concurrency: int = 4,
        trial_timeout_seconds: int = 300,
        stream_model_deltas: bool = False,
    ) -> None:
        if default_eval_suite is not None:
            _suite_spec(default_eval_suite)
        self._default_suite = default_eval_suite
        self._default_task_queue = default_eval_task_queue
        self._suite_task_queues: dict[type[EvalSuite[Any]], str] = {}
        self._repetitions = repetitions
        self._max_concurrency = max_concurrency
        self._trial_timeout_seconds = trial_timeout_seconds
        self._stream_model_deltas = stream_model_deltas
        self._variants: list[AgentVariant] = []
        self._tasks: list[_Task] = []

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
        if eval_suite is not None:
            _suite_spec(eval_suite)
        self._tasks.append(_Task(id, handler, payload, eval_suite, eval_params))
        return self

    def _suite_problems(self) -> list[str]:
        """Why tasks do not fit the suites that score them, and suites given a queue for nothing."""
        problems: list[str] = []
        suites_by_name: dict[str, type[EvalSuite[Any]]] = {}
        for task in self._tasks:
            suite = task.suite or self._default_suite
            if suite is None:
                # AgentExperimentInput reports all tasks missing a suite together.
                continue
            name, declaration = _suite_spec(suite)
            registered = suites_by_name.setdefault(name, suite)
            if registered is not suite:
                problems.append(
                    f"task {task.id!r}: Workflow Type {name!r} is used by both "
                    f"{registered.__module__}.{registered.__qualname__} and "
                    f"{suite.__module__}.{suite.__qualname__}"
                )
            if task.params is not None and not isinstance(task.params, declaration.params):
                problems.append(
                    f"task {task.id!r}: {name} requires {declaration.params.__name__}, not "
                    f"{type(task.params).__name__}"
                )
                continue
            try:
                params = _encode_params(task.params) if task.params is not None else None
                _resolve_suite_checks(declaration, _decode_params(declaration.params, params))
            except ValidationError as exc:
                problems += [
                    f"task {task.id!r}: {name} refuses its eval_params: {error}"
                    for error in validation_errors(exc)
                ]
            except ValueError as exc:
                problems.append(f"task {task.id!r}: {exc}")
        used_suites = {task.suite for task in self._tasks}
        problems += [
            f"{suite.__qualname__} has a task queue but no task uses it"
            for suite in self._suite_task_queues
            if suite not in used_suites
        ]
        return problems

    def build(self) -> AgentExperimentInput:
        """The request, once every task fits its suite and every variant's agent, and every
        variant's start data fits its own agent. Raises one ``ValueError`` listing every problem."""
        contracts = {variant.agent: _agent_contract(variant.agent) for variant in self._variants}
        problems: list[str] = []
        for variant in self._variants:
            problems += contracts[variant.agent].variant_problems(variant.id, variant.start_data)
        for task in self._tasks:
            for contract in contracts.values():
                problems += contract.task_problems(task.id, task.handler, task.payload)
        problems += self._suite_problems()
        used_suites = {task.suite for task in self._tasks}
        default = self._default_suite
        try:
            # Validated from plain values, so one error covers every field, task and variant.
            request = AgentExperimentInput.model_validate(
                {
                    "default_eval_suite": _suite_spec(default)[0] if default is not None else None,
                    "default_eval_task_queue": self._default_task_queue,
                    "eval_task_queues": {
                        _suite_spec(suite)[0]: task_queue
                        for suite, task_queue in self._suite_task_queues.items()
                        if suite in used_suites
                    },
                    "tasks": [
                        {
                            "id": task.id,
                            "handler": task.handler,
                            "payload": task.payload,
                            "eval_suite": _suite_spec(task.suite)[0] if task.suite else None,
                            "eval_params": (
                                _encode_params(task.params)
                                if isinstance(task.params, EvalSuiteParams)
                                else None
                            ),
                        }
                        for task in self._tasks
                    ],
                    "variants": [
                        {
                            "id": variant.id,
                            "agent": agent_workflow_type(variant.agent),
                            "agent_task_queue": variant.agent_task_queue,
                            "start_data": variant.start_data,
                        }
                        for variant in self._variants
                    ],
                    "repetitions": self._repetitions,
                    "max_concurrency": self._max_concurrency,
                    "trial_timeout_seconds": self._trial_timeout_seconds,
                    "stream_model_deltas": self._stream_model_deltas,
                }
            )
            if not problems:
                return request
        except ValidationError as exc:
            problems += validation_errors(exc)
        raise ValueError("Invalid experiment:\n" + "\n".join(problems))
