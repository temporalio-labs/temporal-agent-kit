"""Run a matrix of fresh, single-turn agent sessions and score each completed turn.

The events the experiment publishes are in ``agent_experiment_events``."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from itertools import product
from typing import Any, Self, cast

from pydantic import BaseModel, ConfigDict, Field, JsonValue, ValidationError, model_validator
from temporalio import workflow
from temporalio.common import RetryPolicy, WorkflowIDReusePolicy
from temporalio.contrib.workflow_streams import WorkflowStream, WorkflowTopicHandle
from temporalio.exceptions import (
    ActivityError,
    ApplicationError,
    ChildWorkflowError,
    FailureError,
    is_cancelled_exception,
)
from temporalio.exceptions import TimeoutError as TemporalTimeoutError

from temporal_agent_kit.agent_protocol import AGENT_KIT_MEMO_PREFIX, AgentConfig, AgentMessage
from temporal_agent_kit.evals.agent_experiment_events import (
    EXPERIMENT_EVENTS_TOPIC,
    ExperimentEnded,
    ExperimentEvent,
    ExperimentPreparing,
    ExperimentStarted,
    ExperimentStop,
    ExperimentStopping,
    ExperimentTrialResult,
    TrialAgentEnded,
    TrialAgentStarted,
    TrialEnded,
    TrialEvalStarted,
    TrialAgentFailed,
    TrialEvalFailed,
    TrialNotRun,
    TrialOutcome,
    TrialRef,
    TrialScored,
    TrialStopped,
    TrialUnsupported,
    WorkflowExecution,
)
from temporal_agent_kit.evals.datasets import (
    LOAD_DATASET_TASK_ACTIVITY,
    READ_DATASET_ACTIVITY,
    UNSUPPORTED_TASK_ERROR,
    AgentTaskSettings,
    DatasetManifest,
    DatasetRef,
    Task,
    TaskRef,
)
from temporal_agent_kit.evals.eval_workflow import (
    VALIDATE_EVAL_SUITE_ACTIVITY,
    EvalSuiteInput,
    EvalSuiteResult,
    _error_message,
)
from temporal_agent_kit.evals.suite_params import _fill_trial_uuid
from temporal_agent_kit.evals.trajectory_activities import AgentTurn
from temporal_agent_kit.evals.trial_usage import TrialUsage, price_usage
from temporal_agent_kit.sandbox import UNSUPPORTED_SANDBOX_ERROR, SandboxConfig

__all__ = [
    "EXPERIMENT_MEMO",
    "EXPERIMENT_STOP_MEMO",
    "STOP_EXPERIMENT_UPDATE",
    "AgentExperiment",
    "AgentExperimentInput",
    "AgentExperimentResult",
    "AgentTaskInput",
    "AgentVariant",
    "DatasetIdentity",
    "ExperimentSummary",
    "ExperimentTask",
    "StopExperimentAck",
    "StopExperimentRequest",
]

EXPERIMENT_MEMO = f"{AGENT_KIT_MEMO_PREFIX}experiment"
"""The memo key under which every experiment records its ``ExperimentSummary`` as it starts, so a
visibility listing shows each experiment's agent, suite, and matrix size without reading its
history."""

EXPERIMENT_STOP_MEMO = f"{AGENT_KIT_MEMO_PREFIX}experiment_stop"
"""The memo key under which a stopped experiment records its ``ExperimentStop``, so a visibility
listing shows which experiments were stopped without reading their results."""

STOP_EXPERIMENT_UPDATE = "stop_experiment"
"""The Update that stops an experiment: see ``AgentExperiment.stop_experiment``."""

_CLOSE_GRACE_SECONDS = 5
_USAGE_RETRY = RetryPolicy(maximum_attempts=3)
# Each attempt to read a dataset or load a task gets an equal share of the load timeout, so one
# lost with its worker leaves time to retry.
_LOAD_ATTEMPTS = 3
_LOAD_RETRY = RetryPolicy(maximum_attempts=_LOAD_ATTEMPTS)
# The experiment passes each loader's data through as JSON; its load Activity gives it a type.
_Manifest = DatasetManifest[JsonValue]


class AgentVariant(BaseModel):
    """An agent configuration to compare in an experiment."""

    id: str = Field(min_length=1)
    start_data: dict[str, JsonValue] | None = None


class ExperimentTask(BaseModel):
    """One input to a named agent handler."""

    model_config = ConfigDict(extra="forbid")

    id: str = Field(min_length=1)
    handler: str = Field(min_length=1)
    payload: dict[str, JsonValue]
    eval_suite: str | None = Field(default=None, min_length=1)
    eval_params: dict[str, JsonValue] | None = None


class AgentTaskInput(BaseModel):
    """How an experiment's agent receives a dataset's tasks. The dataset itself names no agent, so
    the same one runs with any."""

    model_config = ConfigDict(extra="forbid")

    handler: str = Field(min_length=1)
    # The field of the handler's input that takes the task's instruction.
    instruction_field: str = Field(min_length=1)
    # Whether the agent's init data has a ``sandbox`` field. When it has none, a task that needs a
    # sandbox is reported as unsupported.
    accepts_sandbox: bool = False
    # Whether the agent's init data has a ``task_settings`` field. When it has none, the agent runs
    # without seeing the task's ``AgentTaskSettings``.
    accepts_task_settings: bool = False


class AgentExperimentInput(BaseModel):
    """Run every task, variant, and repetition using one agent and a suite per trial."""

    model_config = ConfigDict(extra="forbid")

    agent: str = Field(min_length=1)
    agent_task_queue: str = Field(min_length=1)
    default_eval_suite: str | None = Field(default=None, min_length=1)
    default_eval_task_queue: str | None = Field(
        default=None,
        min_length=1,
        description="The task queue of the default suite's worker. The experiment's own task "
        "queue when unset.",
    )
    eval_task_queues: dict[str, str] = Field(
        default_factory=dict,
        description="Task queues of other suites' workers, by suite workflow type. A suite not "
        "listed runs on the experiment's own task queue.",
    )
    tasks: list[ExperimentTask] | None = Field(
        default=None, min_length=1, exclude_if=lambda value: value is None
    )
    dataset: DatasetRef | None = Field(
        default=None,
        exclude_if=lambda value: value is None,
        description="The dataset to run, instead of tasks.",
    )
    task_input: AgentTaskInput | None = Field(
        default=None,
        exclude_if=lambda value: value is None,
        description="How the agent receives the dataset's tasks. Required with a dataset.",
    )
    load_timeout_seconds: int = Field(
        default=300,
        ge=1,
        description="The time limit for reading the dataset, for loading each of its tasks, and "
        "for checking each eval suite's params. Unused without a dataset.",
    )
    variants: list[AgentVariant] = Field(min_length=1)
    repetitions: int = Field(default=1, ge=1)
    max_concurrency: int = Field(default=4, ge=1)
    trial_timeout_seconds: int = Field(default=300, ge=1)
    stream_model_deltas: bool = Field(
        default=False,
        description="Whether trial agents stream model text deltas. Off by default: nobody "
        "watches a trial live, and the built-in evaluator helpers read the reply from "
        "message_handler_end. Turn it on for an evaluator that reads ReplyDelta events.",
    )

    @model_validator(mode="after")
    def validate_matrix(self) -> Self:
        if len({variant.id for variant in self.variants}) != len(self.variants):
            raise ValueError("experiment variant IDs must be unique")
        if any(not queue for queue in self.eval_task_queues.values()):
            raise ValueError("eval_task_queues requires non-empty task queues")
        if (self.tasks is None) == (self.dataset is None):
            raise ValueError("Specify exactly one of tasks or dataset")
        if (self.dataset is None) != (self.task_input is None):
            raise ValueError("task_input is required with a dataset, and only with one")
        tasks = self.tasks
        if tasks is None:
            if self.default_eval_suite or self.default_eval_task_queue:
                raise ValueError(
                    "Set the default eval suite in the dataset and route it by name in "
                    "eval_task_queues"
                )
            return self
        if len({task.id for task in tasks}) != len(tasks):
            raise ValueError("experiment task IDs must be unique")
        if self.default_eval_suite is None:
            missing = [task.id for task in tasks if task.eval_suite is None]
            if missing:
                raise ValueError(f"tasks missing an eval suite: {', '.join(missing)}")
            if self.default_eval_task_queue is not None:
                raise ValueError("default_eval_task_queue requires a default_eval_suite")
        used = {task.eval_suite for task in tasks if task.eval_suite is not None}
        unused = sorted(set(self.eval_task_queues) - used)
        if unused:
            raise ValueError(f"eval_task_queues names suites no task uses: {', '.join(unused)}")
        return self

    def eval_task_queue(self, task: ExperimentTask) -> str | None:
        """The task queue of the suite that scores ``task``: ``None`` for the experiment's own."""
        if task.eval_suite is not None and task.eval_suite in self.eval_task_queues:
            return self.eval_task_queues[task.eval_suite]
        if task.eval_suite is None or task.eval_suite == self.default_eval_suite:
            return self.default_eval_task_queue
        return None


class DatasetIdentity(BaseModel):
    """The dataset an experiment ran."""

    uri: str
    name: str
    # The version the dataset's author gave it.
    version: str | None
    # The exact revision read, such as a commit SHA. ``None`` for a folder, whose files can change
    # between experiments.
    source_revision: str | None


class ExperimentSummary(BaseModel):
    """An experiment's agent, dataset, shared eval suite if set, and matrix dimensions."""

    agent: str
    # ``None`` for an experiment with inline tasks, or one stopped before it read its dataset.
    dataset: DatasetIdentity | None = None
    eval_suite: str | None
    # 0 until the dataset's tasks are loaded.
    tasks: int
    variants: int
    repetitions: int

    @classmethod
    def of(cls, request: AgentExperimentInput) -> ExperimentSummary:
        tasks = request.tasks or []
        suites = {task.eval_suite or request.default_eval_suite for task in tasks}
        return cls(
            agent=request.agent,
            eval_suite=next(iter(suites)) if len(suites) == 1 else None,
            tasks=len(tasks),
            variants=len(request.variants),
            repetitions=request.repetitions,
        )


class AgentExperimentResult(BaseModel):
    """Every trial in the matrix, in task, variant, then one-based repetition order."""

    experiment_id: str
    experiment_run_id: str
    # ``None`` for an experiment with inline tasks, or one stopped before it read its dataset.
    dataset: DatasetIdentity | None = None
    trials: list[ExperimentTrialResult]
    # ``None`` when the experiment ran every trial.
    stop: ExperimentStop | None = None


class StopExperimentRequest(BaseModel):
    """Stop an experiment: no further trial starts, and the trials in flight are cancelled."""

    # Why, such as "every trial is failing". Recorded with the stop.
    reason: str | None = None


class StopExperimentAck(BaseModel):
    """What a stop found. Counts are taken as the stop is handled."""

    # An earlier stop was already recorded; this one changed nothing.
    already_stopping: bool
    in_flight: int
    not_started: int


@dataclass(frozen=True)
class _TrialTimeouts:
    """How long each part of a trial may run.

    A task that sets none of its own limits shares the trial timeout between its agent and suite.
    One that sets any gives each part a limit of its own, and the agent or suite it sets none for
    gets the trial timeout."""

    sandbox_build: timedelta
    agent: timedelta
    eval: timedelta
    trial: timedelta
    # The agent's execution timeout: its build, its run, and the grace period it has to close.
    agent_execution: timedelta

    @classmethod
    def of(cls, trial_timeout_seconds: int, task: Task | None = None) -> _TrialTimeouts:
        """The limits for ``task``, or for an inline task. Raises ``OverflowError`` when they add
        up to more than a ``timedelta`` holds."""
        trial = timedelta(seconds=trial_timeout_seconds)
        build_seconds = task.environment.build_timeout_sec if task and task.environment else None
        agent_seconds = task.agent.timeout_sec if task else None
        eval_seconds = task.verifier.timeout_sec if task else None
        sandbox_build = timedelta(seconds=build_seconds or 0)
        agent = timedelta(seconds=agent_seconds or 0) or trial
        evaluation = timedelta(seconds=eval_seconds or 0) or trial
        if build_seconds or agent_seconds or eval_seconds:
            trial = sandbox_build + agent + evaluation
        return cls(
            sandbox_build=sandbox_build,
            agent=agent,
            eval=evaluation,
            trial=trial,
            agent_execution=sandbox_build + agent + timedelta(seconds=_CLOSE_GRACE_SECONDS),
        )

    def agent_exceeded(self) -> str:
        parts = [
            f"{_seconds(self.agent)} to run",
            f"{_CLOSE_GRACE_SECONDS}s shutdown grace",
        ]
        if self.sandbox_build:
            parts.insert(0, f"{_seconds(self.sandbox_build)} to build its sandbox")
        breakdown = f"{', '.join(parts[:-1])} and {parts[-1]}"
        return (
            f"Agent exceeded its {_seconds(self.agent_execution)} execution timeout ({breakdown})"
        )


@dataclass(frozen=True)
class _RunnableTask:
    data: ExperimentTask
    timeouts: _TrialTimeouts
    sandbox: SandboxConfig | None = None
    # ``None`` when the task sets none or the agent does not accept them.
    agent_settings: AgentTaskSettings | None = None

    @property
    def id(self) -> str:
        return self.data.id


@dataclass(frozen=True)
class _UnsupportedTask:
    id: str
    reason: str


@dataclass
class _Trial:
    ref: TrialRef
    task: _RunnableTask | _UnsupportedTask
    variant: AgentVariant
    outcome: TrialOutcome = field(default_factory=TrialNotRun)
    started: bool = False
    done: bool = False
    # Set once the suite has scored the trial: a stop leaves it to price its usage.
    scored: bool = False
    # Set by a stop while the trial's agent or eval suite runs, or is starting.
    stopped: bool = False
    # The trial's agent or eval suite while the trial waits on it.
    child: workflow.ChildWorkflowHandle[Any, Any] | None = None


@workflow.defn(failure_exception_types=[ValidationError])
class AgentExperiment:
    """Coordinate a matrix, using the configured task queue for each eval suite.

    Publishes its progress as ``ExperimentEvent``s on ``EXPERIMENT_EVENTS_TOPIC``, and stops on
    the ``stop_experiment`` Update. Trials start repetition first, then task, then variant, so
    the trials finished at any point cover the tasks evenly and the variants advance together.

    A dataset's tasks are all loaded and checked before the first trial. Any mistake in them fails
    the experiment then, naming every task at fault. A task the agent cannot run is not a mistake:
    its trials are reported as unsupported and the others run."""

    @workflow.init
    def __init__(self, request: AgentExperimentInput) -> None:
        self._events: WorkflowTopicHandle[ExperimentEvent] = WorkflowStream().topic(
            EXPERIMENT_EVENTS_TOPIC, type=ExperimentEvent
        )
        self._stop: ExperimentStop | None = None
        self._dataset: DatasetIdentity | None = None
        self._trials: list[_Trial] = []
        # Whether the dataset's tasks are still to be loaded, so there is no matrix yet.
        self._preparing = request.dataset is not None
        self._preparation: asyncio.Task[list[_RunnableTask | _UnsupportedTask]] | None = None
        if request.tasks is not None:
            timeouts = _TrialTimeouts.of(request.trial_timeout_seconds)
            self._build_matrix(request, [_RunnableTask(task, timeouts) for task in request.tasks])

    def _build_matrix(
        self,
        request: AgentExperimentInput,
        tasks: Sequence[_RunnableTask | _UnsupportedTask],
    ) -> None:
        matrix = product(tasks, request.variants, range(1, request.repetitions + 1))
        self._trials = [
            _Trial(
                ref=TrialRef(
                    index=index,
                    task_id=task.id,
                    variant_id=variant.id,
                    repetition=repetition,
                    trial_uuid=str(workflow.uuid4()),
                ),
                task=task,
                variant=variant,
            )
            for index, (task, variant, repetition) in enumerate(matrix, start=1)
        ]

    @workflow.run
    async def run(self, request: AgentExperimentInput) -> AgentExperimentResult:
        summary = ExperimentSummary.of(request)
        workflow.upsert_memo({EXPERIMENT_MEMO: summary.model_dump(mode="json")})
        if request.dataset is not None and request.task_input is not None:
            tasks = await self._prepare(request, request.dataset, request.task_input)
            self._build_matrix(request, tasks)
            self._preparing = False
            suites = {task.data.eval_suite for task in tasks if isinstance(task, _RunnableTask)}
            summary.dataset = self._dataset
            summary.eval_suite = next(iter(suites)) if len(suites) == 1 else None
            summary.tasks = len(tasks)
            workflow.upsert_memo({EXPERIMENT_MEMO: summary.model_dump(mode="json")})
        if self._trials:
            self._publish(
                ExperimentStarted(trials=len(self._trials), max_concurrency=request.max_concurrency)
            )
        slots = asyncio.Semaphore(request.max_concurrency)
        info = workflow.info()

        async def run_trial(trial: _Trial) -> None:
            # The semaphore admits waiters in the order they arrived, which is launch order.
            async with slots:
                if self._stop is None:
                    trial.started = True
                    if isinstance(trial.task, _UnsupportedTask):
                        trial.outcome = TrialUnsupported(agent=None, reason=trial.task.reason)
                        trial.done = True
                        self._publish(TrialEnded(trial=trial.ref, outcome=trial.outcome))
                        return
                    trial_id = f"agent-experiment/{info.run_id}/{trial.ref.index}"
                    await self._run_trial(request, trial_id, trial, trial.task)

        # Within a repetition, matrix order is task then variant.
        launch_order = sorted(self._trials, key=lambda trial: (trial.ref.repetition, trial.ref.index))
        await asyncio.gather(*(run_trial(trial) for trial in launch_order))
        self._publish(ExperimentEnded(outcome="completed" if self._stop is None else "stopped"))
        return AgentExperimentResult(
            experiment_id=info.workflow_id,
            experiment_run_id=info.run_id,
            dataset=self._dataset,
            trials=[
                ExperimentTrialResult(trial=trial.ref, outcome=trial.outcome)
                for trial in self._trials
            ],
            stop=self._stop,
        )

    async def _prepare(
        self, request: AgentExperimentInput, dataset: DatasetRef, task_input: AgentTaskInput
    ) -> list[_RunnableTask | _UnsupportedTask]:
        """The dataset's tasks once every one is ready, or none when a stop came first."""
        if self._stop is not None:
            return []
        self._preparation = asyncio.create_task(self._load_dataset(request, dataset, task_input))
        try:
            return await self._preparation
        except (FailureError, asyncio.CancelledError) as exc:
            if self._stop is None or not is_cancelled_exception(exc):
                raise
            return []

    async def _load_dataset(
        self, request: AgentExperimentInput, dataset: DatasetRef, task_input: AgentTaskInput
    ) -> list[_RunnableTask | _UnsupportedTask]:
        """Load every task and check it against its eval suite and the agent. Raises one
        ``DatasetPreparationFailed`` naming every task at fault."""
        self._publish(ExperimentPreparing(dataset=dataset))
        timeout = timedelta(seconds=request.load_timeout_seconds)
        try:
            manifest = await workflow.execute_activity(
                READ_DATASET_ACTIVITY,
                dataset,
                result_type=_Manifest,
                schedule_to_close_timeout=timeout,
                start_to_close_timeout=timeout / _LOAD_ATTEMPTS,
                retry_policy=_LOAD_RETRY,
            )
        except ActivityError as exc:
            if is_cancelled_exception(exc):
                raise
            raise _preparation_failed(_error_message(exc.cause or exc)) from exc
        self._dataset = DatasetIdentity(
            uri=dataset.uri,
            name=manifest.name,
            version=manifest.version,
            source_revision=manifest.source_revision,
        )

        # What is wrong with each task, in the dataset's order.
        problems: dict[str, list[str]] = {ref.id: [] for ref in manifest.tasks}
        slots = asyncio.Semaphore(request.max_concurrency)

        async def load(ref: TaskRef[JsonValue]) -> Task | _UnsupportedTask | None:
            try:
                async with slots:
                    return await workflow.execute_activity(
                        LOAD_DATASET_TASK_ACTIVITY,
                        ref,
                        result_type=Task,
                        schedule_to_close_timeout=timeout,
                        start_to_close_timeout=timeout / _LOAD_ATTEMPTS,
                        retry_policy=_LOAD_RETRY,
                    )
            except ActivityError as exc:
                if is_cancelled_exception(exc):
                    raise
                cause = exc.cause or exc
                if isinstance(cause, ApplicationError) and cause.type == UNSUPPORTED_TASK_ERROR:
                    return _UnsupportedTask(ref.id, cause.message)
                problems[ref.id].append(_error_message(cause))
                return None

        loaded = await asyncio.gather(*(load(ref) for ref in manifest.tasks))

        def variants_setting(field: str) -> str:
            return ", ".join(
                repr(variant.id) for variant in request.variants if field in (variant.start_data or {})
            )

        sandbox_variants = variants_setting("sandbox")
        settings_variants = variants_setting("task_settings")
        tasks: list[_RunnableTask | _UnsupportedTask] = []
        params_by_suite: dict[str, dict[str, dict[str, JsonValue] | None]] = {}
        for task in loaded:
            if task is None:
                continue
            if isinstance(task, _UnsupportedTask):
                tasks.append(task)
                continue
            suite = task.eval.suite or manifest.default_eval_suite
            if suite is None:
                problems[task.id].append(
                    "names no eval suite, and the dataset has no default suite"
                )
            else:
                params_by_suite.setdefault(suite, {})[task.id] = task.eval.params
            try:
                timeouts = _TrialTimeouts.of(request.trial_timeout_seconds, task)
            except OverflowError:
                problems[task.id].append("its timeouts add up to more than the supported duration")
                continue
            if task.environment is not None and not task_input.accepts_sandbox:
                tasks.append(
                    _UnsupportedTask(
                        task.id, f"needs a sandbox, but {request.agent} does not accept one"
                    )
                )
                continue
            if task.environment is not None and sandbox_variants:
                problems[task.id].append(
                    "sets a sandbox, but the start_data of these variants sets one too: "
                    + sandbox_variants
                )
            agent_settings = (
                task.agent
                if task_input.accepts_task_settings and task.agent != AgentTaskSettings()
                else None
            )
            if agent_settings is not None and settings_variants:
                problems[task.id].append(
                    "has [agent] settings, but the start_data of these variants sets task_settings "
                    f"too: {settings_variants}"
                )
            tasks.append(
                _RunnableTask(
                    ExperimentTask(
                        id=task.id,
                        handler=task_input.handler,
                        payload={task_input.instruction_field: task.instruction},
                        eval_suite=suite,
                        eval_params=task.eval.params,
                    ),
                    timeouts,
                    task.environment,
                    agent_settings,
                )
            )

        async def validate(suite: str, params: dict[str, dict[str, JsonValue] | None]) -> None:
            queue = request.eval_task_queues.get(suite) or workflow.info().task_queue
            try:
                errors = await workflow.execute_activity(
                    VALIDATE_EVAL_SUITE_ACTIVITY,
                    args=[suite, params],
                    result_type=dict[str, str],
                    task_queue=queue,
                    schedule_to_close_timeout=timeout,
                    retry_policy=_LOAD_RETRY,
                )
            except ActivityError as exc:
                if is_cancelled_exception(exc):
                    raise
                errors = dict.fromkeys(
                    params, f"cannot run on queue {queue!r}: {_error_message(exc.cause or exc)}"
                )
            for task_id, error in errors.items():
                problems[task_id].append(f"eval suite {suite!r}: {error}")

        await asyncio.gather(*(validate(suite, params) for suite, params in params_by_suite.items()))
        if any(problems.values()):
            raise _preparation_failed(_describe_problems(problems))
        return tasks

    @workflow.update(name=STOP_EXPERIMENT_UPDATE)
    def stop_experiment(self, request: StopExperimentRequest) -> StopExperimentAck:
        """Start no further trial, and cancel the dataset's loading or every agent and eval suite in
        flight.

        A trial already pricing its usage is left to finish. The experiment then returns a
        result listing every trial, with ``stop`` set. The first stop's reason is the one
        recorded; a stop once every trial has ended records nothing."""
        in_flight = [trial for trial in self._trials if trial.started and not trial.done]
        not_started = sum(not trial.started for trial in self._trials)
        stoppable = self._preparing or in_flight or not_started
        if self._stop is not None or not stoppable:
            return StopExperimentAck(
                already_stopping=self._stop is not None,
                in_flight=len(in_flight),
                not_started=not_started,
            )
        self._stop = ExperimentStop(reason=request.reason, requested_at=workflow.now())
        workflow.upsert_memo({EXPERIMENT_STOP_MEMO: self._stop.model_dump(mode="json")})
        self._publish(
            ExperimentStopping(stop=self._stop, in_flight=len(in_flight), not_started=not_started)
        )
        if self._preparation is not None:
            self._preparation.cancel()
        for trial in in_flight:
            if not trial.scored:
                trial.stopped = True
                if trial.child is not None:
                    trial.child.cancel()
        return StopExperimentAck(
            already_stopping=False, in_flight=len(in_flight), not_started=not_started
        )

    def _publish(
        self,
        event: ExperimentPreparing
        | ExperimentStarted
        | TrialAgentStarted
        | TrialAgentEnded
        | TrialEvalStarted
        | TrialEnded
        | ExperimentStopping
        | ExperimentEnded,
    ) -> None:
        self._events.publish(ExperimentEvent(timestamp=workflow.now(), event=event))

    async def _wait_on(
        self, trial: _Trial, child: workflow.ChildWorkflowHandle[Any, Any], *, shield: bool
    ) -> Any:
        """Wait on the trial's agent or eval suite, cancelling it at once when a stop came while
        it was starting."""
        trial.child = child
        if trial.stopped:
            child.cancel()
        try:
            return await (asyncio.shield(child) if shield else child)
        finally:
            trial.child = None

    async def _run_trial(
        self,
        request: AgentExperimentInput,
        trial_id: str,
        trial: _Trial,
        runnable: _RunnableTask,
    ) -> None:
        task, timeouts, sandbox = runnable.data, runnable.timeouts, runnable.sandbox
        handle: workflow.ChildWorkflowHandle[Any, Any] | None = None
        # How far the trial got: its agent once started, the same once its turn completed, its
        # suite once started, and the suite's result.
        agent: WorkflowExecution | None = None
        completed_agent: WorkflowExecution | None = None
        evaluation: WorkflowExecution | None = None
        scored: tuple[WorkflowExecution, WorkflowExecution, EvalSuiteResult] | None = None
        deadline = asyncio.timeout(timeouts.trial.total_seconds())
        try:
            async with deadline:
                args: list[Any] = [
                    AgentConfig(
                        close_after_idle=timedelta(milliseconds=100),
                        stream_model_deltas=request.stream_model_deltas,
                        initial_message=AgentMessage(type=task.handler, payload=task.payload),
                    )
                ]
                start_data = trial.variant.start_data
                if start_data is not None:
                    start_data = cast(
                        dict[str, JsonValue], _fill_trial_uuid(start_data, trial.ref.trial_uuid)
                    )
                if sandbox is not None:
                    trial_sandbox = sandbox.model_copy(update={"sandbox_id": trial.ref.trial_uuid})
                    start_data = {
                        **(start_data or {}),
                        "sandbox": trial_sandbox.model_dump(mode="json"),
                    }
                if runnable.agent_settings is not None:
                    start_data = {
                        **(start_data or {}),
                        "task_settings": runnable.agent_settings.model_dump(mode="json"),
                    }
                if start_data is not None:
                    args.append(start_data)
                handle = await workflow.start_child_workflow(
                    request.agent,
                    args=args,
                    id=f"{trial_id}/agent",
                    task_queue=request.agent_task_queue,
                    id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
                    execution_timeout=timeouts.agent_execution,
                    cancellation_type=workflow.ChildWorkflowCancellationType.WAIT_CANCELLATION_COMPLETED,
                )
                agent = WorkflowExecution(
                    workflow_id=handle.id, run_id=cast(str, handle.first_execution_run_id)
                )
                self._publish(TrialAgentStarted(trial=trial.ref, agent_execution=agent))
                # Shielded so that the trial's deadline closes the agent rather than cancelling
                # it; a stop cancels the handle itself.
                await self._wait_on(trial, handle, shield=True)
                completed_agent = agent
                self._publish(TrialAgentEnded(trial=trial.ref, error=None))
                turn = AgentTurn(workflow_id=agent.workflow_id, run_id=agent.run_id, turn_number=1)
                suite = await workflow.start_child_workflow(
                    cast(str, task.eval_suite or request.default_eval_suite),
                    EvalSuiteInput(
                        source=turn,
                        params=task.eval_params,
                        trial_uuid=trial.ref.trial_uuid,
                    ),
                    id=f"{trial_id}/eval",
                    task_queue=request.eval_task_queue(task),
                    result_type=EvalSuiteResult,
                    id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
                    execution_timeout=timeouts.eval,
                    cancellation_type=workflow.ChildWorkflowCancellationType.WAIT_CANCELLATION_COMPLETED,
                )
                evaluation = WorkflowExecution(
                    workflow_id=suite.id, run_id=cast(str, suite.first_execution_run_id)
                )
                self._publish(TrialEvalStarted(trial=trial.ref, eval_execution=evaluation))
                result: EvalSuiteResult = await self._wait_on(trial, suite, shield=False)
                scored = (agent, evaluation, result)
                trial.scored = True
                # TODO: record evaluator usage too; only the agent tree's model calls are counted.
                usage, usage_error = await _price_usage(result)
                trial.outcome = TrialScored(
                    agent=agent,
                    eval=evaluation,
                    result=result,
                    usage=usage,
                    usage_error=usage_error,
                )
        except asyncio.CancelledError:
            # A stop cancels only a child it has seen start. Any other cancellation is the
            # experiment's own.
            if not trial.stopped or agent is None:
                raise
            trial.outcome = TrialStopped(agent=agent, eval=evaluation)
        except (FailureError, TimeoutError) as exc:
            unsupported = _unsupported_sandbox(exc)
            if trial.stopped and agent is not None and is_cancelled_exception(exc):
                trial.outcome = TrialStopped(agent=agent, eval=evaluation)
            elif unsupported is not None and completed_agent is None:
                trial.outcome = TrialUnsupported(agent=agent, reason=unsupported)
            else:
                if deadline.expired() or isinstance(exc, TimeoutError):
                    error = f"Trial exceeded its {_seconds(timeouts.trial)} timeout"
                elif not _ran_out_of_time(exc):
                    error = _failure_message(exc)
                elif completed_agent is not None:
                    error = f"Eval suite exceeded its {_seconds(timeouts.eval)} timeout"
                else:
                    error = timeouts.agent_exceeded()
                if scored is not None:
                    scored_agent, scored_eval, result = scored
                    trial.outcome = TrialScored(
                        agent=scored_agent,
                        eval=scored_eval,
                        result=result,
                        usage=None,
                        usage_error=error,
                    )
                elif completed_agent is not None:
                    trial.outcome = TrialEvalFailed(
                        agent=completed_agent, eval=evaluation, error=error
                    )
                else:
                    trial.outcome = TrialAgentFailed(agent=agent, error=error)
                    if agent is not None:
                        self._publish(TrialAgentEnded(trial=trial.ref, error=error))
        finally:
            trial.done = True
            if handle is not None and not handle.done():
                await _close_agent(handle)
        # TODO: automatic stop rules, such as "stop once more than 90% of the first 50 trials
        # fail" or "stop past $20", would be checked here, against each trial as it ends, and
        # stop the experiment through the same path as stop_experiment. See
        # docs/design/experiment-progress-stream.md.
        self._publish(TrialEnded(trial=trial.ref, outcome=trial.outcome))


def _preparation_failed(message: str) -> ApplicationError:
    return ApplicationError(message, type="DatasetPreparationFailed", non_retryable=True)


def _describe_problems(problems: dict[str, list[str]]) -> str:
    """Every problem on its own line, with all the tasks that have it."""
    tasks_by_problem: dict[str, list[str]] = {}
    for task_id, messages in problems.items():
        for message in messages:
            tasks_by_problem.setdefault(message, []).append(repr(task_id))
    count = sum(bool(messages) for messages in problems.values())
    lines = [f"{count} of {len(problems)} tasks cannot run"]
    for message, tasks in tasks_by_problem.items():
        lines.append(f"{'Task' if len(tasks) == 1 else 'Tasks'} {', '.join(tasks)}: {message}")
    return "\n".join(lines)


def _seconds(duration: timedelta) -> str:
    return f"{duration.total_seconds():.15g}s"


def _ran_out_of_time(exc: FailureError) -> bool:
    """Whether a child ran past its own execution timeout, rather than failing on a timeout of
    something it called."""
    return isinstance(exc, ChildWorkflowError) and isinstance(exc.cause, TemporalTimeoutError)


def _unsupported_sandbox(exc: BaseException) -> str | None:
    """Why the agent refused its sandbox, when ``exc`` is its ``UnsupportedSandbox``."""
    cause = _child_cause(exc) if isinstance(exc, FailureError) else None
    if isinstance(cause, ApplicationError) and cause.type == UNSUPPORTED_SANDBOX_ERROR:
        return cause.message
    return None


def _child_cause(exc: FailureError) -> BaseException | None:
    """What failed a child: the error it raised, or the one an Activity it ran raised."""
    cause = exc.cause
    return cause.cause or cause if isinstance(cause, ActivityError) else cause


def _failure_message(exc: FailureError) -> str:
    cause = _child_cause(exc)
    return _error_message(cause) if cause is not None else exc.message


async def _price_usage(evaluation: EvalSuiteResult) -> tuple[TrialUsage | None, str | None]:
    """Price the token usage the suite reported: the usage, or why there is none. A failure to
    price does not fail the trial; a cancellation at the trial's deadline propagates."""
    if evaluation.usage is None:
        return None, "The eval suite reported no usage"
    try:
        usage = await workflow.execute_activity(
            price_usage,
            evaluation.usage,
            start_to_close_timeout=timedelta(minutes=2),
            retry_policy=_USAGE_RETRY,
        )
    except ActivityError as exc:
        if is_cancelled_exception(exc):
            raise
        cause = exc.cause
        return None, _error_message(cause) if cause is not None else exc.message
    return usage, None


async def _close_agent(handle: workflow.ChildWorkflowHandle[Any, Any]) -> None:
    try:
        async with asyncio.timeout(_CLOSE_GRACE_SECONDS):
            if not handle.done():
                await handle.signal("close")
            await asyncio.shield(handle)
    except (FailureError, TimeoutError) as exc:
        # A failed or already-closed agent needs no cleanup. The execution timeout
        # and the coordinator's parent-close policy bound a slow teardown.
        workflow.logger.debug(
            "Agent %s closed or reached its cleanup deadline: %s", handle.id, exc
        )
