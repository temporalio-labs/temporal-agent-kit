"""Build an experiment from Python agent and suite classes and typed parameters."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Generic, Self, overload
from uuid import uuid4

from pydantic import JsonValue, ValidationError
from temporalio import workflow
from typing_extensions import TypeVar

from temporal_agent_kit.agent_workflow import _HANDLERS_ATTR, agent_handlers, agent_init_data
from temporal_agent_kit.evals.agent_experiment import AgentExperimentInput, AgentVariant, ExperimentTask
from temporal_agent_kit.evals.eval_workflow import EvalSuite, _resolve_suite_checks, _suite_spec
from temporal_agent_kit.evals.suite_params import (
    EvalSuiteParams,
    NoParams,
    _decode_params,
    _encode_params,
    _fill_trial_uuid,
)

_D = TypeVar("_D", bound=EvalSuiteParams, default=NoParams)
_P = TypeVar("_P", bound=EvalSuiteParams)


@dataclass(frozen=True)
class _Task:
    data: ExperimentTask
    suite: type[EvalSuite[Any]] | None
    params: EvalSuiteParams | None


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
        self._default_suite = default_eval_suite
        self._default_task_queue = default_eval_task_queue
        self._suite_task_queues: dict[type[EvalSuite[Any]], str] = {}
        self._repetitions = repetitions
        self._max_concurrency = max_concurrency
        self._trial_timeout_seconds = trial_timeout_seconds
        self._stream_model_deltas = stream_model_deltas
        self._variants: list[tuple[type, AgentVariant]] = []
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

    def variant(
        self,
        id: str,
        *,
        agent: type,
        agent_task_queue: str,
        start_data: dict[str, JsonValue] | None = None,
    ) -> Self:
        """Compare ``agent``, an ``@agent.defn`` class whose worker polls ``agent_task_queue``,
        started with ``start_data``: its complete init data, or its defaults when unset."""
        definition = workflow._Definition.from_class(agent)
        # Eval suites and plain workflows have a definition too; only @agent.defn stamps handlers.
        if definition is None or definition.name is None or not hasattr(agent, _HANDLERS_ATTR):
            raise TypeError(f"{agent.__qualname__} is not an @agent.defn class")
        self._variants.append(
            (
                agent,
                AgentVariant(
                    id=id,
                    agent=definition.name,
                    agent_task_queue=agent_task_queue,
                    start_data=start_data,
                ),
            )
        )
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
        """The request, once every task and variant fits what runs it.

        Raises one ``ValueError`` listing everything the agents and suites refuse, along with why
        ``AgentExperimentInput`` refuses the matrix. A task must fit every variant's agent."""
        problems: list[str] = []
        for agent, variant in self._variants:
            init_data = agent_init_data(agent)
            if variant.start_data is None:
                if init_data is not None and init_data.required:
                    problems.append(
                        f"variant {variant.id!r}: {agent.__qualname__} requires start_data "
                        f"({init_data.model.__name__})"
                    )
            elif init_data is None:
                problems.append(f"variant {variant.id!r}: {agent.__qualname__} takes no start_data")
            else:
                try:
                    # As the agent validates it when a trial starts, with the trial's UUID in place.
                    init_data.model.model_validate(
                        _fill_trial_uuid(variant.start_data, str(uuid4()))
                    )
                except ValidationError as exc:
                    problems.append(f"variant {variant.id!r}: {exc}")
        for agent in dict.fromkeys(agent for agent, _ in self._variants):
            handlers = agent_handlers(agent)
            for task in self._tasks:
                handler = handlers.get(task.data.handler)
                if handler is None:
                    problems.append(
                        f"task {task.data.id!r}: {agent.__qualname__} has no handler "
                        f"{task.data.handler!r}, only {', '.join(sorted(handlers))}"
                    )
                    continue
                try:
                    handler.input_type.model_validate(task.data.payload)
                except ValidationError as exc:
                    problems.append(
                        f"task {task.data.id!r}: {agent.__qualname__}.{handler.name} refuses its "
                        f"payload: {exc}"
                    )
        default = self._default_suite
        default_spec = _suite_spec(default) if default is not None else None
        suites_by_name: dict[str, type[EvalSuite[Any]]] = {}
        tasks: list[ExperimentTask] = []
        for task in self._tasks:
            suite = task.suite or default
            if suite is None:
                # The matrix validator reports all tasks missing a suite together.
                tasks.append(task.data)
                continue
            name, declaration = (
                default_spec if suite is default and default_spec is not None else _suite_spec(suite)
            )
            registered = suites_by_name.setdefault(name, suite)
            if registered is not suite:
                problems.append(
                    f"task {task.data.id!r}: Workflow Type {name!r} is used by both "
                    f"{registered.__module__}.{registered.__qualname__} and "
                    f"{suite.__module__}.{suite.__qualname__}"
                )
            data = None
            if task.params is not None and not isinstance(task.params, declaration.params):
                problems.append(
                    f"task {task.data.id!r}: {name} requires {declaration.params.__name__}, not "
                    f"{type(task.params).__name__}"
                )
            else:
                if task.params is not None:
                    data = _encode_params(task.params)
                try:
                    _resolve_suite_checks(declaration, _decode_params(declaration.params, data))
                except ValidationError as exc:
                    problems.append(f"task {task.data.id!r}: {name} refuses its eval_params: {exc}")
                except ValueError as exc:
                    problems.append(f"task {task.data.id!r}: {exc}")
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
            if all(task.suite is not suite for task in self._tasks):
                problems.append(f"{suite.__qualname__} has a task queue but no task uses it")
                continue
            eval_task_queues[_suite_spec(suite)[0]] = task_queue
        try:
            request = AgentExperimentInput(
                default_eval_suite=default_spec[0] if default_spec is not None else None,
                default_eval_task_queue=self._default_task_queue,
                eval_task_queues=eval_task_queues,
                tasks=tasks,
                variants=[variant for _, variant in self._variants],
                repetitions=self._repetitions,
                max_concurrency=self._max_concurrency,
                trial_timeout_seconds=self._trial_timeout_seconds,
                stream_model_deltas=self._stream_model_deltas,
            )
            if not problems:
                return request
        except ValidationError as exc:
            problems.append(str(exc))
        raise ValueError("Invalid experiment:\n" + "\n".join(problems))
