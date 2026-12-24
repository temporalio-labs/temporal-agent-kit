"""Integration tests for the experiment coordinator and its worker activities."""

from __future__ import annotations

import asyncio
import json
from datetime import date, timedelta
from itertools import product
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pytest
import pytest_asyncio
from pydantic import (
    AliasPath,
    BaseModel,
    ConfigDict,
    Field,
    Json,
    JsonValue,
    StrictInt,
    ValidationError,
)
from temporalio import activity, workflow
from temporalio.client import (
    WithStartWorkflowOperation,
    WorkflowExecutionStatus,
    WorkflowFailureError,
)
from temporalio.common import RetryPolicy, WorkflowIDConflictPolicy
from temporalio.exceptions import ApplicationError
from temporalio.contrib.workflow_streams import WorkflowStream, WorkflowStreamClient
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, UnsandboxedWorkflowRunner, Worker

with workflow.unsafe.imports_passed_through():
    from temporal_agent_kit import AgentWorkflowRunner, agent
    from temporal_agent_kit.agent_protocol import (
        AgentConfig,
        ModelInteractionEnded,
        ModelInteractionStarted,
        TokenUsage,
        ToolApprovalPolicy,
    )
    from temporal_agent_kit.evals import (
        EvalSuite,
        Custom,
        EvalSuiteInput,
        EvalSuiteParams,
        ExperimentBuilder,
        DatasetExperimentBuilder,
        DatasetIdentity,
        DatasetRef,
        FolderDatasetLoader,
        EVAL_SOURCE_MEMO,
        EXPERIMENT_EVENTS_TOPIC,
        EXPERIMENT_MEMO,
        EXPERIMENT_STOP_MEMO,
        STOP_EXPERIMENT_UPDATE,
        TRIAL_UUID,
        AgentExperiment,
        AgentExperimentResult,
        AgentTurn,
        AgentVariant,
        AtMost,
        Check,
        CheckOutcome,
        Equals,
        EvaluatorInput,
        EvaluatorResult,
        ExperimentEvent,
        ExperimentStop,
        ExperimentSummary,
        StopExperimentAck,
        StopExperimentRequest,
        TrialAgentFailed,
        TrialEvalFailed,
        TrialNotRun,
        TrialScored,
        TrialStopped,
        TrialUnsupported,
        TrialUsage,
    )
    from temporal_agent_kit import plugin as plugin_module
    from temporal_agent_kit.evals.agent_experiment import AgentExperimentInput, ExperimentTask
    from temporal_agent_kit.evals.datasets import (
        LOAD_DATASET_TASK_ACTIVITY,
        READ_DATASET_ACTIVITY,
        DatasetManifest,
        Task,
        TaskRef,
    )
    from temporal_agent_kit.evals.eval_workflow import (
        VALIDATE_EVAL_SUITE_ACTIVITY,
        _resolve_suite_checks,
        _suite_spec,
    )
    from temporal_agent_kit.evals.suite_params import _decode_params, _fill_trial_uuid, _ParamRef
    from temporal_agent_kit.evals.trial_usage import PRICE_USAGE_ACTIVITY, ModelTokens
    from temporal_agent_kit.sandbox import SandboxConfig, UnsupportedSandbox
    from temporal_agent_kit.plugin import AgentKitPlugin


MODEL = "gpt-4o-mini"
CALL_USAGE = TokenUsage(input_tokens=1_000, cached_tokens=200, output_tokens=500)


class Settings(BaseModel):
    suffix: str
    reject: str | None = None
    sandbox_id: str = ""
    sandbox: SandboxConfig | None = None


class Request(BaseModel):
    """The text to echo."""

    model_config = ConfigDict(extra="forbid")

    text: str
    wait: bool = False


class Reply(BaseModel):
    """The transformed text."""

    text: str


class Prompt(BaseModel):
    """The text of a dataset task."""

    text: str = Field(min_length=5)


class NestedPrompt(BaseModel):
    """A prompt supplied through a message envelope."""

    text: str = Field(validation_alias=AliasPath("message", "text"))


class AliasedPrompt(BaseModel):
    """A prompt supplied under another key."""

    text: str = Field(validation_alias="instruction")


class NamedPrompt(BaseModel):
    """A prompt supplied under its field name only, whatever its alias."""

    model_config = ConfigDict(validate_by_name=True, validate_by_alias=False)

    text: str = Field(validation_alias="instruction")


@activity.defn
async def validate_test_sandbox(sandbox: SandboxConfig) -> None:
    if sandbox.docker_image == "stuck":
        await asyncio.Future()
    if not sandbox.gpus or sandbox.sandbox_files_uri is None:
        return
    uri = urlsplit(sandbox.sandbox_files_uri)
    if uri.scheme == "file" and (Path(unquote(uri.path)) / "compose.yaml").is_file():
        raise UnsupportedSandbox("needs a GPU in a Compose service")


@agent.defn
class ExperimentTestAgent:
    @agent.init
    def __init__(self, config: AgentConfig, data: Settings | None = None) -> None:
        self._settings = data or Settings(suffix="!")
        self._runner = AgentWorkflowRunner(
            config,
            stream=WorkflowStream(),
            approval_policy_default=ToolApprovalPolicy.allow_tools([]),
        )

    @agent.setup
    async def setup(self) -> None:
        sandbox = self._settings.sandbox
        if sandbox is not None:
            if sandbox.network_mode == "allowlist":
                raise UnsupportedSandbox("cannot limit network access to some hosts")
            if sandbox.memory_mb is not None and sandbox.memory_mb > 8192:
                raise UnsupportedSandbox("needs more than 8 GB of memory")
            await workflow.execute_activity(
                validate_test_sandbox,
                sandbox,
                start_to_close_timeout=timedelta(seconds=5),
                retry_policy=RetryPolicy(maximum_attempts=1),
            )

    @agent.accepts
    async def reply(self, request: Request) -> Reply:
        """Return the input with the suffix from start data."""
        call_id = f"call-{workflow.info().workflow_id}"
        self._runner.publish(ModelInteractionStarted(model_interaction_id=call_id, model=MODEL))
        self._runner.publish(
            ModelInteractionEnded(model_interaction_id=call_id, model=MODEL, usage=CALL_USAGE)
        )
        if request.wait:
            await workflow.sleep(60)
        if request.text == self._settings.reject:
            raise ValueError("test handler failure")
        text = request.text + self._settings.suffix + self._settings.sandbox_id
        sandbox = self._settings.sandbox
        if sandbox is not None and sandbox.sandbox_id is not None:
            text += sandbox.sandbox_id
        return Reply(text=text)

    @agent.accepts
    async def reply_to_prompt(self, request: Prompt) -> Reply:
        """Reply to a text-only prompt, a minute late when it is "stall"."""
        return await self.reply(Request(text=request.text, wait=request.text == "stall"))

    @agent.accepts
    async def reply_to_nested_prompt(self, request: NestedPrompt) -> Reply:
        """Reply to a nested prompt."""
        return await self.reply(Request(text=request.text))

    @agent.accepts
    async def reply_to_aliased_prompt(self, request: AliasedPrompt) -> Reply:
        """Reply to a prompt supplied under another key."""
        return await self.reply(Request(text=request.text))

    @agent.accepts
    async def reply_to_named_prompt(self, request: NamedPrompt) -> Reply:
        """Reply to a prompt supplied under its field name."""
        return await self.reply(Request(text=request.text))


@agent.evaluator_defn
async def count_replies(evaluation: EvaluatorInput) -> EvaluatorResult[int]:
    return EvaluatorResult(
        status="completed", value=len(evaluation.turn_events.source_events.replies)
    )


@agent.evaluator_defn
async def reply_text(evaluation: EvaluatorInput) -> EvaluatorResult[str]:
    text = evaluation.turn_events.source_events.reply_text
    if text is None:
        return EvaluatorResult(status="skipped", reasoning="No reply.")
    return EvaluatorResult(status="completed", value=text)


@agent.eval_suite_defn
class ExperimentTestEvals(EvalSuite):
    checks = (Check(count_replies, criterion=Custom(lambda count: count > 0, description="Agent replied")),)
    observations = (reply_text,)


@agent.eval_suite_defn(name="ExperimentTestEvals")
class AlternateEvals(EvalSuite):
    checks = (Check(count_replies, criterion=AtMost(0)),)


@agent.evaluator_defn
async def slow_reply_text(evaluation: EvaluatorInput) -> EvaluatorResult[str]:
    """Hold the suite for a minute, long enough to stop the experiment while it scores."""
    await workflow.sleep(60)
    return EvaluatorResult(
        status="completed", value=evaluation.turn_events.source_events.reply_text
    )


@agent.eval_suite_defn
class SlowExperimentEvals(EvalSuite):
    observations = (slow_reply_text,)


@agent.activity_evaluator_defn
async def reply_json(evaluation: EvaluatorInput) -> EvaluatorResult[JsonValue]:
    text = evaluation.turn_events.source_events.reply_text
    return EvaluatorResult(status="completed", value={"text": text})


class ReplyLimit(EvalSuiteParams):
    max_replies: StrictInt = 0
    suffix: str = "!"


class ReplyParams(ReplyLimit):
    expected_json: JsonValue = {"text": "default!"}


def has_suffix(text: str, params: ReplyParams) -> bool:
    return text.endswith(params.suffix)


@agent.eval_suite_defn
class ParameterizedEvals(EvalSuite[ReplyParams]):
    checks = (
        Check(count_replies, criterion=AtMost(ReplyParams.max_replies)),
        Check(reply_json, criterion=Equals(ReplyParams.expected_json)),
        Check(reply_text, criterion=Custom(has_suffix, description="Checks the reply suffix")),
    )


class RequiredParams(EvalSuiteParams):
    expected_json: JsonValue


@agent.eval_suite_defn
class RequiredEvals(EvalSuite[RequiredParams]):
    checks = (Check(reply_json, criterion=Equals(RequiredParams.expected_json)),)


class RoundTripParams(EvalSuiteParams):
    expected_json: Json[JsonValue]
    as_of: date = Field(strict=True)
    max_replies: int | None = None


@agent.eval_suite_defn
class RoundTripEvals(EvalSuite[RoundTripParams]):
    checks = (
        # Ill-typed on purpose: a type checker rejects it, and the tests use it to cover the
        # runtime fallback for a None limit.
        Check(count_replies, criterion=AtMost(RoundTripParams.max_replies)),  # pyright: ignore[reportArgumentType]
        Check(reply_json, criterion=Equals(RoundTripParams.expected_json)),
    )


class SandboxParams(EvalSuiteParams):
    sandbox_id: str = TRIAL_UUID
    labels: list[str] = []


@agent.evaluator_defn
async def inline_trial_uuid(evaluation: EvaluatorInput) -> EvaluatorResult[str]:
    return EvaluatorResult(status="completed", value=evaluation.trial_uuid)


@agent.activity_evaluator_defn
async def activity_trial_uuid(evaluation: EvaluatorInput) -> EvaluatorResult[str]:
    return EvaluatorResult(status="completed", value=evaluation.trial_uuid)


def replied_in_sandbox(text: str, params: SandboxParams) -> bool:
    return text.endswith(params.sandbox_id)


@agent.eval_suite_defn
class SandboxEvals(EvalSuite[SandboxParams]):
    checks = (
        Check(
            reply_text,
            criterion=Custom(replied_in_sandbox, description="Replied with the trial's sandbox ID"),
        ),
        Check(inline_trial_uuid, criterion=Equals(SandboxParams.sandbox_id)),
        Check(activity_trial_uuid, criterion=Equals(SandboxParams.sandbox_id)),
    )


@agent.evaluator_defn
async def inline_task_ref(evaluation: EvaluatorInput) -> EvaluatorResult[TaskRef[JsonValue]]:
    if evaluation.task_ref is None:
        return EvaluatorResult(status="skipped", reasoning="Not a dataset task.")
    return EvaluatorResult(status="completed", value=evaluation.task_ref)


@agent.activity_evaluator_defn
async def activity_task_ref(evaluation: EvaluatorInput) -> EvaluatorResult[TaskRef[JsonValue]]:
    if evaluation.task_ref is None:
        return EvaluatorResult(status="skipped", reasoning="Not a dataset task.")
    return EvaluatorResult(status="completed", value=evaluation.task_ref)


@agent.eval_suite_defn
class TaskRefEvals(EvalSuite):
    observations = (inline_task_ref, activity_task_ref)


def _input(**overrides) -> AgentExperimentInput:
    return AgentExperimentInput.model_validate(
        {
            "agent": "ExperimentTestAgent",
            "agent_task_queue": "experiment-agents",
            "default_eval_suite": "ExperimentTestEvals",
            "tasks": [{"id": "alpha", "handler": "reply", "payload": {"text": "alpha"}}],
            "variants": [{"id": "default"}],
            **overrides,
        }
    )


# One time-skipping server and its workers for the whole module: starting a server takes about a
# second. Every test that uses it runs on the module's event loop.
@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def experiment_env():
    async with await WorkflowEnvironment.start_time_skipping(
        plugins=[
            AgentKitPlugin(
                evaluators=[
                    *ExperimentTestEvals.evaluators,
                    *SlowExperimentEvals.evaluators,
                    *ParameterizedEvals.evaluators,
                    *SandboxEvals.evaluators,
                ]
            )
        ]
    ) as env:
        client = env.client
        async with (
            Worker(
                client,
                task_queue="experiment-agents",
                workflows=[ExperimentTestAgent],
                activities=[validate_test_sandbox],
                workflow_runner=UnsandboxedWorkflowRunner(),
            ),
            Worker(
                client,
                task_queue="experiments",
                workflow_runner=UnsandboxedWorkflowRunner(),
                workflows=[
                    AgentExperiment,
                    ExperimentTestEvals,
                    SlowExperimentEvals,
                    ParameterizedEvals,
                    RoundTripEvals,
                    SandboxEvals,
                ],
            ),
        ):
            yield client


def _types(events: list[ExperimentEvent]) -> list[tuple[str, int | None]]:
    return [
        (event.event.type, getattr(getattr(event.event, "trial", None), "index", None))
        for event in events
    ]


async def _read_events(
    client, workflow_id: str, *, until: int | None = None, of_type: str | None = None
) -> list[ExperimentEvent]:
    """The experiment's events: all of them once it has closed, or, while it runs, those up to
    the ``until``-th event of type ``of_type``."""
    events: list[ExperimentEvent] = []
    stream = WorkflowStreamClient.create(client, workflow_id)
    async with asyncio.timeout(20):
        async for item in stream.subscribe(
            EXPERIMENT_EVENTS_TOPIC, result_type=ExperimentEvent, poll_cooldown=timedelta(0)
        ):
            events.append(item.data)
            if until is not None and sum(e.event.type == of_type for e in events) == until:
                break
    return events


def _waiting_tasks(count: int) -> list[ExperimentTask]:
    return [
        ExperimentTask(id=f"wait-{n}", handler="reply", payload={"text": "wait", "wait": True})
        for n in range(1, count + 1)
    ]


@pytest.mark.asyncio(loop_scope="module")
async def test_experiment_applies_typed_task_params_and_records_resolved_criteria(experiment_env):
    request = (
        ExperimentBuilder(
            agent="ExperimentTestAgent",
            agent_task_queue="experiment-agents",
            default_eval_suite=ParameterizedEvals,
        )
        .variant(AgentVariant(id="default"))
        .task(
            "alpha",
            handler="reply",
            payload={"text": "alpha"},
            eval_params=ReplyParams(max_replies=1, expected_json={"text": "alpha!"}),
        )
        .task(
            "beta",
            handler="reply",
            payload={"text": "beta"},
            eval_params=ReplyParams(expected_json={"text": "beta!"}),
        )
        .build()
    )

    result = await experiment_env.execute_workflow(
        AgentExperiment.run, request, id="task-params", task_queue="experiments"
    )

    alpha, beta = result.trials
    assert isinstance(alpha.outcome, TrialScored)
    assert isinstance(beta.outcome, TrialScored)
    first = alpha.outcome.result
    assert first.verdict == "pass"
    assert first.params == {"max_replies": 1, "suffix": "!", "expected_json": {"text": "alpha!"}}
    assert first.checks["count_replies"].criterion == AtMost(1)
    assert first.checks["reply_json"].criterion == Equals({"text": "alpha!"})
    assert first.checks["reply_json"].result.value == {"text": "alpha!"}
    assert first.checks["reply_text"].criterion.description == "Checks the reply suffix"
    second = beta.outcome.result
    assert second.verdict == "fail"
    assert second.checks["count_replies"].criterion == AtMost(0)
    assert second.checks["reply_json"].outcome is CheckOutcome.PASS

    standalone = await experiment_env.execute_workflow(
        ParameterizedEvals.run,
        EvalSuiteInput(source=first.source),
        id="standalone-defaults",
        task_queue="experiments",
    )
    assert standalone.params == {
        "max_replies": 0,
        "suffix": "!",
        "expected_json": {"text": "default!"},
    }
    assert standalone.checks["reply_json"].outcome is CheckOutcome.FAIL


@pytest.mark.asyncio(loop_scope="module")
async def test_typed_params_round_trip_in_experiment_and_standalone_suite(experiment_env):
    params = RoundTripParams(
        expected_json='{"text": "alpha!"}', as_of=date(2026, 4, 18), max_replies=1
    )
    request = (
        ExperimentBuilder(
            agent="ExperimentTestAgent",
            agent_task_queue="experiment-agents",
            default_eval_suite=RoundTripEvals,
        )
        .variant(AgentVariant(id="default"))
        .task("alpha", handler="reply", payload={"text": "alpha"}, eval_params=params)
        .build()
    )
    experiment = await experiment_env.execute_workflow(
        AgentExperiment.run, request, id="round-trip-params", task_queue="experiments"
    )
    [trial] = experiment.trials
    assert isinstance(trial.outcome, TrialScored)
    scored = trial.outcome.result
    standalone = await experiment_env.execute_workflow(
        RoundTripEvals.run,
        EvalSuiteInput.of(scored.source, params),
        id="standalone-round-trip-params",
        task_queue="experiments",
    )
    assert scored.verdict == standalone.verdict == "pass"
    assert scored.params == standalone.params == {
        "expected_json": {"text": "alpha!"},
        "as_of": "2026-04-18",
        "max_replies": 1,
    }
    expected = Equals({"text": "alpha!"})
    assert scored.checks["reply_json"].criterion == standalone.checks["reply_json"].criterion == expected


@pytest.mark.asyncio(loop_scope="module")
async def test_each_trial_shares_its_own_id_with_its_agent_suite_params_and_evaluators(
    experiment_env,
):
    request = (
        ExperimentBuilder(
            agent="ExperimentTestAgent",
            agent_task_queue="experiment-agents",
            default_eval_suite=SandboxEvals,
            repetitions=2,
        )
        .variant(
            AgentVariant(
                id="default", start_data={"suffix": "!", "sandbox_id": TRIAL_UUID}
            )
        )
        .task(
            "alpha",
            handler="reply",
            payload={"text": "alpha"},
            eval_params=SandboxParams(labels=[TRIAL_UUID, "fixed"]),
        )
        .build()
    )
    experiment = await experiment_env.execute_workflow(
        AgentExperiment.run, request, id="trial-ids", task_queue="experiments"
    )

    trial_uuids = [row.trial.trial_uuid for row in experiment.trials]
    assert len(set(trial_uuids)) == 2
    for row in experiment.trials:
        assert isinstance(row.outcome, TrialScored)
        # The agent's reply ends with the ID it was started with, both evaluators receive the
        # same ID, and the suite's params hold it.
        checks = row.outcome.result.checks
        assert {name: check.outcome for name, check in checks.items()} == {
            "reply_text": CheckOutcome.PASS,
            "inline_trial_uuid": CheckOutcome.PASS,
            "activity_trial_uuid": CheckOutcome.PASS,
        }
        assert checks["activity_trial_uuid"].result.value == row.trial.trial_uuid
        assert row.outcome.result.params == {
            "sandbox_id": row.trial.trial_uuid,
            "labels": [row.trial.trial_uuid, "fixed"],
        }
    # The recorded input keeps the placeholder.
    assert request.variants[0].start_data == {"suffix": "!", "sandbox_id": TRIAL_UUID}


@pytest.mark.asyncio(loop_scope="module")
async def test_a_suite_outside_an_experiment_generates_one_trial_uuid_for_params_and_evaluators(
    experiment_env,
):
    experiment = await experiment_env.execute_workflow(
        AgentExperiment.run,
        _input(default_eval_suite="ExperimentTestEvals"),
        id="standalone-trial-id-source",
        task_queue="experiments",
    )
    [row] = experiment.trials
    assert isinstance(row.outcome, TrialScored)

    standalone = await experiment_env.execute_workflow(
        SandboxEvals.run,
        EvalSuiteInput(source=row.outcome.result.source),
        id="standalone-trial-id",
        task_queue="experiments",
    )

    trial_uuid = standalone.params["sandbox_id"]
    assert isinstance(trial_uuid, str) and trial_uuid not in (TRIAL_UUID, row.trial.trial_uuid)
    assert standalone.checks["inline_trial_uuid"].result.value == trial_uuid
    assert standalone.checks["activity_trial_uuid"].result.value == trial_uuid


def test_trial_uuid_fills_only_whole_string_values():
    value = {
        "id": TRIAL_UUID,
        "nested": [TRIAL_UUID, {"deep": TRIAL_UUID}],
        "prefixed": f"x-{TRIAL_UUID}",
    }
    assert _fill_trial_uuid(value, "u") == {
        "id": "u",
        "nested": ["u", {"deep": "u"}],
        "prefixed": f"x-{TRIAL_UUID}",
    }


@pytest.mark.parametrize(
    ("default_suite", "first_task_suite"),
    [
        (ExperimentTestEvals, {}),
        (None, {"eval_suite": ExperimentTestEvals}),
    ],
    ids=["default-with-override", "per-task-only"],
)
@pytest.mark.asyncio(loop_scope="module")
async def test_experiment_runs_the_suite_selected_by_each_task(
    experiment_env, default_suite, first_task_suite
):
    request = (
        ExperimentBuilder(
            agent="ExperimentTestAgent",
            agent_task_queue="experiment-agents",
            default_eval_suite=default_suite,
        )
        .variant(AgentVariant(id="default"))
        .task("alpha", handler="reply", payload={"text": "alpha"}, **first_task_suite)
        .task(
            "beta",
            handler="reply",
            payload={"text": "beta"},
            eval_suite=ParameterizedEvals,
            eval_params=ReplyParams(expected_json={"text": "beta!"}),
        )
        .build()
    )

    handle = await experiment_env.start_workflow(
        AgentExperiment.run, request, id="task-suites", task_queue="experiments"
    )
    alpha, beta = (await handle.result()).trials
    summary = await (await handle.describe()).memo_value(
        EXPERIMENT_MEMO, type_hint=ExperimentSummary
    )
    assert summary.eval_suite is None
    assert isinstance(alpha.outcome, TrialScored)
    assert isinstance(beta.outcome, TrialScored)
    assert set(alpha.outcome.result.checks) == {"count_replies"}
    assert alpha.outcome.result.observations["reply_text"].value == "alpha!"
    assert beta.outcome.result.checks["reply_json"].criterion == Equals({"text": "beta!"})


@agent.eval_suite_defn
class RemoteQueueEvals(EvalSuite):
    checks = (Check(count_replies, criterion=AtMost(1)),)


@pytest.mark.asyncio(loop_scope="module")
async def test_a_suite_runs_on_the_task_queue_its_worker_polls(experiment_env):
    request = (
        ExperimentBuilder(
            agent="ExperimentTestAgent",
            agent_task_queue="experiment-agents",
            default_eval_suite=ExperimentTestEvals,
        )
        .eval_suite(RemoteQueueEvals, task_queue="remote-evals")
        .variant(AgentVariant(id="default"))
        .task("alpha", handler="reply", payload={"text": "alpha"})
        .task("beta", handler="reply", payload={"text": "beta"}, eval_suite=RemoteQueueEvals)
        .build()
    )
    assert request.eval_task_queues == {"RemoteQueueEvals": "remote-evals"}

    # Only this worker knows RemoteQueueEvals, so its trial scores only if it runs here.
    async with Worker(
        experiment_env,
        task_queue="remote-evals",
        workflows=[RemoteQueueEvals],
        workflow_runner=UnsandboxedWorkflowRunner(),
    ):
        result = await experiment_env.execute_workflow(
            AgentExperiment.run, request, id="remote-suite", task_queue="experiments"
        )

    alpha, beta = result.trials
    assert isinstance(alpha.outcome, TrialScored)
    assert isinstance(beta.outcome, TrialScored)
    evals = {
        trial.trial.task_id: await experiment_env.get_workflow_handle(
            trial.outcome.eval.workflow_id, run_id=trial.outcome.eval.run_id
        ).describe()
        for trial in (alpha, beta)
        if isinstance(trial.outcome, TrialScored)
    }
    assert {task: run.task_queue for task, run in evals.items()} == {
        "alpha": "experiments",
        "beta": "remote-evals",
    }


@pytest.mark.parametrize(
    ("task_suite", "expected"),
    [
        pytest.param(None, "default-queue", id="default-suite"),
        pytest.param("ExperimentTestEvals", "default-queue", id="default-suite-by-name"),
        pytest.param("ParameterizedEvals", "listed-queue", id="listed-suite"),
        pytest.param("RoundTripEvals", None, id="unlisted-suite"),
    ],
)
def test_each_suite_runs_on_its_listed_queue_or_the_experiments(task_suite, expected):
    request = _input(
        default_eval_task_queue="default-queue",
        eval_task_queues={"ParameterizedEvals": "listed-queue"},
        tasks=[
            ExperimentTask(id="alpha", handler="reply", payload={}, eval_suite=task_suite),
            ExperimentTask(id="beta", handler="reply", payload={}, eval_suite="ParameterizedEvals"),
        ],
    )

    assert request.tasks is not None
    assert request.eval_task_queue(request.tasks[0].eval_suite) == expected


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        pytest.param(
            {"eval_task_queues": {"Unused": "queue"}},
            "eval_task_queues names suites no task uses: Unused",
            id="unused-suite",
        ),
        pytest.param(
            {
                "default_eval_suite": None,
                "default_eval_task_queue": "queue",
                "tasks": [
                    ExperimentTask(id="alpha", handler="reply", payload={}, eval_suite="Evals")
                ],
            },
            "default_eval_task_queue requires a default_eval_suite",
            id="queue-without-default",
        ),
    ],
)
def test_task_queues_must_name_suites_in_use(overrides, message):
    with pytest.raises(ValidationError, match=message):
        _input(**overrides)


def test_builder_rejects_a_queue_for_a_suite_no_task_uses():
    builder = (
        ExperimentBuilder(
            agent="ExperimentTestAgent",
            agent_task_queue="experiment-agents",
            default_eval_suite=ExperimentTestEvals,
        )
        .eval_suite(RemoteQueueEvals, task_queue="remote-evals")
        .variant(AgentVariant(id="default"))
        .task("alpha", handler="reply", payload={})
    )
    with pytest.raises(ValueError, match="RemoteQueueEvals has a task queue but no task uses it"):
        builder.build()
    with pytest.raises(ValueError, match="set default_eval_task_queue instead"):
        builder.eval_suite(ExperimentTestEvals, task_queue="elsewhere")


@pytest.mark.parametrize(
    ("suite", "params", "error_type", "reason"),
    [
        pytest.param(
            "ParameterizedEvals",
            {"max_replise": 2},
            "InvalidEvalParams",
            "max_replise",
            id="unknown-param",
        ),
        pytest.param(
            "ParameterizedEvals",
            {"max_replies": True},
            "InvalidEvalParams",
            "max_replies",
            id="boolean-for-number",
        ),
        pytest.param(
            "ParameterizedEvals",
            {"max_replies": "2"},
            "InvalidEvalParams",
            "max_replies",
            id="string-for-number",
        ),
        pytest.param(
            "RoundTripEvals",
            {"expected_json": '{"text": "alpha!"}', "as_of": "2026-04-18"},
            "InvalidEvalCriterion",
            "Check 'count_replies': AtMost requires a numeric threshold",
            id="param-incompatible-with-criterion",
        ),
    ],
)
@pytest.mark.asyncio(loop_scope="module")
async def test_suite_rejects_invalid_wire_params_and_records_source(
    experiment_env, suite, params, error_type, reason
):
    request = _input(
        default_eval_suite=suite,
        tasks=[
            ExperimentTask(
                id="alpha",
                handler="reply",
                payload={"text": "alpha"},
                eval_params=params,
            )
        ],
    )
    result = await experiment_env.execute_workflow(
        AgentExperiment.run, request, id="bad-eval-params", task_queue="experiments"
    )

    [trial] = result.trials
    assert isinstance(trial.outcome, TrialEvalFailed)
    assert trial.outcome.error.startswith(f"{error_type}:")
    assert reason in trial.outcome.error
    assert trial.outcome.eval is not None
    handle = experiment_env.get_workflow_handle(
        trial.outcome.eval.workflow_id, run_id=trial.outcome.eval.run_id
    )
    run = await handle.describe()
    assert await run.memo_value(EVAL_SOURCE_MEMO, type_hint=AgentTurn) == AgentTurn(
        workflow_id=trial.outcome.agent.workflow_id,
        run_id=trial.outcome.agent.run_id,
        turn_number=1,
    )
    assert not any(
        event.HasField("activity_task_scheduled_event_attributes")
        for event in (await handle.fetch_history()).events
    )


@pytest.mark.asyncio(loop_scope="module")
async def test_experiment_runs_matrix_and_scores_even_completed_handler_errors(
    experiment_env,
):
    client = experiment_env
    request = _input(
        tasks=[
            ExperimentTask(id=text, handler="reply", payload={"text": text})
            for text in ("alpha", "beta")
        ],
        variants=[
            AgentVariant(id="default"),
            AgentVariant(id="variant", start_data={"suffix": "?", "reject": "beta"}),
        ],
        repetitions=2,
        max_concurrency=2,
    )
    handle = await client.start_workflow(
        AgentExperiment.run, request, id="matrix", task_queue="experiments"
    )
    result = await handle.result()

    assert result.experiment_id == "matrix"
    assert result.experiment_run_id == handle.result_run_id
    assert [
        (row.trial.task_id, row.trial.variant_id, row.trial.repetition) for row in result.trials
    ] == list(product(("alpha", "beta"), ("default", "variant"), (1, 2)))
    assert [row.trial.index for row in result.trials] == list(range(1, 9))
    scored = [row.outcome for row in result.trials]
    assert all(isinstance(outcome, TrialScored) for outcome in scored)
    assert len({outcome.agent.workflow_id for outcome in scored}) == 8
    assert len({outcome.eval.workflow_id for outcome in scored}) == 8
    assert result.stop is None
    history = await handle.fetch_history()
    # Trials start repetition first, then task, then variant; IDs keep the matrix position.
    agent_starts = [
        attrs.workflow_id
        for event in history.events
        if event.HasField("start_child_workflow_execution_initiated_event_attributes")
        and (
            attrs := event.start_child_workflow_execution_initiated_event_attributes
        ).workflow_type.name
        == "ExperimentTestAgent"
    ]
    assert [int(workflow_id.split("/")[-2]) for workflow_id in agent_starts] == [
        1,
        3,
        5,
        7,
        2,
        4,
        6,
        8,
    ]
    child_completed = {
        event.child_workflow_execution_completed_event_attributes.workflow_execution.workflow_id: event.event_id
        for event in history.events
        if event.HasField("child_workflow_execution_completed_event_attributes")
    }
    child_start_requested = {
        event.start_child_workflow_execution_initiated_event_attributes.workflow_id: event.event_id
        for event in history.events
        if event.HasField("start_child_workflow_execution_initiated_event_attributes")
    }
    for row in result.trials:
        outcome = row.outcome
        assert isinstance(outcome, TrialScored)
        assert outcome.result.source == AgentTurn(
            workflow_id=outcome.agent.workflow_id, run_id=outcome.agent.run_id, turn_number=1
        )
        assert outcome.usage_error is None
        (usage,) = outcome.usage.models
        assert (usage.model, usage.calls, usage.unreported_calls) == (MODEL, 1, 0)
        assert (usage.input_tokens, usage.cached_tokens, usage.output_tokens) == (1_000, 200, 500)
        assert usage.cost_usd == pytest.approx(0.000435)
        assert outcome.usage.pricing.startswith("genai-prices ")
        reply_check = outcome.result.checks["count_replies"]
        if (row.trial.task_id, row.trial.variant_id) == ("beta", "variant"):
            assert reply_check.result.value == 0
            assert reply_check.outcome is CheckOutcome.FAIL
            assert outcome.result.verdict == "fail"
        else:
            suffix = "?" if row.trial.variant_id == "variant" else "!"
            assert reply_check.result.value == 1
            assert reply_check.outcome is CheckOutcome.PASS
            assert outcome.result.observations["reply_text"].value == row.trial.task_id + suffix
            assert outcome.result.verdict == "pass"
        assert (
            child_completed[outcome.agent.workflow_id]
            < child_start_requested[outcome.eval.workflow_id]
        )

    await Replayer(
        workflows=[AgentExperiment], data_converter=client.data_converter
    ).replay_workflow(history)
    # The workers run unsandboxed for speed. Replaying in the sandbox, the Replayer's default,
    # still checks the experiment, a suite, and an agent for code that is unsafe in a workflow.
    first = scored[0]
    assert isinstance(first, TrialScored)
    for workflow_class, execution in (
        (ExperimentTestEvals, first.eval),
        (ExperimentTestAgent, first.agent),
    ):
        trial_history = await client.get_workflow_handle(
            execution.workflow_id, run_id=execution.run_id
        ).fetch_history()
        await Replayer(
            workflows=[workflow_class], data_converter=client.data_converter
        ).replay_workflow(trial_history)


@pytest.mark.asyncio(loop_scope="module")
async def test_experiment_memo_summarizes_its_agent_suite_and_matrix(experiment_env):
    client = experiment_env
    handle = await client.start_workflow(
        AgentExperiment.run,
        _input(variants=[AgentVariant(id="a"), AgentVariant(id="b")], repetitions=3),
        id="memo",
        task_queue="experiments",
    )
    await handle.result()

    summary = await (await handle.describe()).memo_value(
        EXPERIMENT_MEMO, type_hint=ExperimentSummary
    )
    assert summary == ExperimentSummary(
        agent="ExperimentTestAgent",
        eval_suite="ExperimentTestEvals",
        tasks=1,
        variants=2,
        repetitions=3,
    )


@activity.defn(name=PRICE_USAGE_ACTIVITY)
async def _unpriceable_usage(models: list[ModelTokens]) -> TrialUsage:
    raise ApplicationError("prices unavailable", type="PricingUnavailable", non_retryable=True)


@pytest.mark.asyncio(loop_scope="module")
async def test_pricing_failure_is_recorded_without_failing_the_trial_or_its_scores(
    experiment_env, monkeypatch
):
    client = experiment_env
    monkeypatch.setattr(plugin_module, "price_usage", _unpriceable_usage)
    async with Worker(
        client,
        task_queue="experiments-without-usage",
        workflows=[AgentExperiment, ExperimentTestEvals],
        workflow_runner=UnsandboxedWorkflowRunner(),
    ):
        (trial,) = (
            await client.execute_workflow(
                AgentExperiment.run,
                _input(),
                id="usage-failure",
                task_queue="experiments-without-usage",
            )
        ).trials

    outcome = trial.outcome
    assert isinstance(outcome, TrialScored)
    assert outcome.usage is None
    assert outcome.usage_error == "PricingUnavailable: prices unavailable"
    assert outcome.result.verdict == "pass"
    (totals,) = outcome.result.usage
    assert (totals.model, totals.calls, totals.input_tokens) == (MODEL, 1, 1_000)


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [({}, False), ({"stream_model_deltas": True}, True)],
    ids=["off_by_default", "turned_on"],
)
@pytest.mark.asyncio(loop_scope="module")
async def test_trial_agents_stream_model_deltas_only_when_the_experiment_asks(
    experiment_env, overrides, expected
):
    client = experiment_env
    handle = await client.start_workflow(
        AgentExperiment.run,
        _input(**overrides),
        id=f"stream-model-deltas-{expected}",
        task_queue="experiments",
    )
    await handle.result()

    history = await handle.fetch_history()
    (agent_config,) = [
        json.loads(attrs.input.payloads[0].data)
        for event in history.events
        if event.HasField("start_child_workflow_execution_initiated_event_attributes")
        and (
            attrs := event.start_child_workflow_execution_initiated_event_attributes
        ).workflow_type.name
        == "ExperimentTestAgent"
    ]
    assert agent_config["stream_model_deltas"] is expected


@pytest.mark.asyncio(loop_scope="module")
async def test_rejection_and_turn_timeout_have_no_scores(experiment_env):
    client = experiment_env
    request = _input(
        tasks=[
            ExperimentTask(id="bad-handler", handler="missing", payload={}),
            ExperimentTask(id="stalled", handler="reply", payload={"text": "test", "wait": True}),
        ],
        trial_timeout_seconds=2,
    )
    rejected, stalled = (
        row.outcome
        for row in (
            await client.execute_workflow(
                AgentExperiment.run, request, id="failures", task_queue="experiments"
            )
        ).trials
    )
    assert isinstance(rejected, TrialAgentFailed)
    assert rejected.error.startswith("UnknownFunction: Unknown function 'missing'.")
    agent = client.get_workflow_handle(rejected.agent.workflow_id, run_id=rejected.agent.run_id)
    assert (await agent.describe()).status == WorkflowExecutionStatus.FAILED
    assert isinstance(stalled, TrialAgentFailed)
    assert stalled.agent is not None
    assert "timeout" in stalled.error


@pytest.mark.asyncio(loop_scope="module")
async def test_a_suite_past_the_trial_timeout_fails_the_eval_but_not_the_agent(experiment_env):
    client = experiment_env
    (trial,) = (
        await client.execute_workflow(
            AgentExperiment.run,
            _input(default_eval_suite="SlowExperimentEvals", trial_timeout_seconds=2),
            id="eval-timeout",
            task_queue="experiments",
        )
    ).trials

    outcome = trial.outcome
    assert isinstance(outcome, TrialEvalFailed)
    assert outcome.eval is not None
    assert outcome.error == "Trial exceeded its 2s timeout"
    agent = client.get_workflow_handle(outcome.agent.workflow_id, run_id=outcome.agent.run_id)
    assert (await agent.describe()).status == WorkflowExecutionStatus.COMPLETED


@pytest.mark.asyncio(loop_scope="module")
async def test_invalid_start_data_is_attributed_to_its_variant(experiment_env):
    client = experiment_env
    request = _input(
        tasks=[ExperimentTask(id="check-init", handler="reply", payload={"text": "hello"})],
        variants=[
            AgentVariant(id="default"),
            AgentVariant(id="invalid", start_data={}),
        ],
    )
    baseline, invalid = (
        row.outcome
        for row in (
            await client.execute_workflow(
                AgentExperiment.run, request, id="start-data", task_queue="experiments"
            )
        ).trials
    )
    assert isinstance(baseline, TrialScored)
    assert baseline.result.checks["count_replies"].result.value == 1
    assert isinstance(invalid, TrialAgentFailed)
    assert invalid.agent is not None
    assert invalid.error.startswith(
        "InvalidAgentInput: ExperimentTestAgent was started with an invalid Settings:"
    )
    assert "suffix" in invalid.error


@pytest.mark.parametrize("field_name", ["repetitions", "max_concurrency"])
def test_input_rejects_zero_repetitions_or_concurrency(field_name):
    with pytest.raises(ValidationError, match="greater than or equal to 1"):
        _input(**{field_name: 0})


@pytest.mark.parametrize(
    ("params", "error", "message"),
    [
        pytest.param(None, ValueError, "expected_json", id="required-field"),
        pytest.param(
            ReplyParams(),
            TypeError,
            "Task 'alpha' uses RequiredEvals, which requires RequiredParams",
            id="wrong-model",
        ),
    ],
)
@pytest.mark.parametrize(
    ("default_suite", "suite_override"),
    [
        pytest.param(RequiredEvals, {}, id="default-suite"),
        pytest.param(ParameterizedEvals, {"eval_suite": RequiredEvals}, id="task-suite-override"),
    ],
)
def test_builder_rejects_invalid_suite_params_before_start(
    params, error, message, default_suite, suite_override
):
    builder = ExperimentBuilder(
        agent="ExperimentTestAgent",
        agent_task_queue="experiment-agents",
        default_eval_suite=default_suite,
    )
    builder.variant(AgentVariant(id="default"))
    builder.task("alpha", handler="reply", payload={}, eval_params=params, **suite_override)
    with pytest.raises(error, match=message):
        builder.build()


def test_builder_rejects_params_incompatible_with_a_criterion():
    builder = (
        ExperimentBuilder(
            agent="ExperimentTestAgent",
            agent_task_queue="experiment-agents",
            default_eval_suite=RoundTripEvals,
        )
        .variant(AgentVariant(id="default"))
        .task(
            "alpha",
            handler="reply",
            payload={},
            eval_params=RoundTripParams(expected_json="{}", as_of=date(2026, 4, 18)),
        )
    )

    with pytest.raises(
        ValueError, match="Task 'alpha': Check 'count_replies': AtMost requires a numeric threshold"
    ):
        builder.build()


class DatedParams(EvalSuiteParams):
    as_of: date = date(2026, 4, 18)


@agent.eval_suite_defn
class DatedEvals(EvalSuite[DatedParams]):
    checks = (Check(reply_json, criterion=Equals(DatedParams.as_of)),)


def test_equals_references_resolve_to_json_values():
    request = (
        ExperimentBuilder(
            agent="ExperimentTestAgent",
            agent_task_queue="experiment-agents",
            default_eval_suite=DatedEvals,
        )
        .variant(AgentVariant(id="default"))
        .task("alpha", handler="reply", payload={}, eval_params=DatedParams(as_of=date(2026, 5, 1)))
        .build()
    )

    assert request.tasks is not None
    [task] = request.tasks
    assert task.eval_params == {"as_of": "2026-05-01"}
    _, declaration = _suite_spec(DatedEvals)
    [(_, criterion)] = _resolve_suite_checks(declaration, DatedParams(as_of=date(2026, 5, 1))).values()
    assert criterion == Equals("2026-05-01")


@pytest.mark.parametrize(
    "data",
    [{"max_replies": True}, {"max_replies": "2"}, {"max_replies": 2.0}],
    ids=["boolean", "string", "float"],
)
def test_suite_params_do_not_coerce(data):
    with pytest.raises(ValidationError, match="max_replies"):
        _decode_params(ReplyParams, data)


def test_suite_params_must_be_strict():
    with pytest.raises(TypeError, match="must be frozen, strict, and forbid extra"):

        class LooseParams(EvalSuiteParams):
            model_config = ConfigDict(strict=False)
            limit: int = 1


class InheritedParams(ReplyParams):
    extra_limit: StrictInt = 3


class RedeclaredParams(ReplyLimit):
    max_replies: StrictInt


def test_params_fields_read_as_references_on_the_class_and_values_on_instances():
    assert InheritedParams.max_replies == _ParamRef(InheritedParams, "max_replies")
    assert InheritedParams.extra_limit == _ParamRef(InheritedParams, "extra_limit")
    assert InheritedParams().max_replies == 0
    assert InheritedParams(max_replies=2).max_replies == 2
    with pytest.raises(AttributeError):
        InheritedParams.max_replise  # noqa: B018


def test_params_subclasses_inherit_defaults_not_references():
    assert InheritedParams() == InheritedParams(
        max_replies=0, suffix="!", expected_json={"text": "default!"}, extra_limit=3
    )
    assert RedeclaredParams.model_fields["max_replies"].is_required()
    assert RedeclaredParams.model_fields["suffix"].default == "!"


def test_params_references_cannot_be_read_as_values():
    for read in (bool, str, lambda ref: f"{ref}"):
        with pytest.raises(TypeError, match="only be used in a criterion"):
            read(ReplyParams.suffix)


def test_custom_criterion_requires_a_description():
    with pytest.raises(TypeError, match="description"):
        Custom(lambda value: value > 0)  # type: ignore[call-arg]
    with pytest.raises(TypeError, match="requires a description"):
        Custom(lambda value: value > 0, description=" ")


@pytest.mark.parametrize("use_default", [True, False], ids=["default-and-override", "overrides-only"])
def test_builder_rejects_distinct_suites_with_the_same_workflow_type(use_default):
    builder = ExperimentBuilder(
        agent="ExperimentTestAgent",
        agent_task_queue="experiment-agents",
        default_eval_suite=ExperimentTestEvals if use_default else None,
    ).variant(AgentVariant(id="default"))
    if use_default:
        builder.task("alpha", handler="reply", payload={})
    else:
        builder.task("alpha", handler="reply", payload={}, eval_suite=ExperimentTestEvals)
    builder.task("beta", handler="reply", payload={}, eval_suite=AlternateEvals)

    with pytest.raises(
        ValueError, match="Task 'beta': Workflow Type 'ExperimentTestEvals'.*AlternateEvals"
    ):
        builder.build()


def test_builder_reports_all_tasks_missing_a_suite():
    builder = (
        ExperimentBuilder(agent="ExperimentTestAgent", agent_task_queue="experiment-agents")
        .variant(AgentVariant(id="default"))
        .task("alpha", handler="reply", payload={})
        .task("scored", handler="reply", payload={}, eval_suite=ExperimentTestEvals)
        .task("beta", handler="reply", payload={})
    )

    with pytest.raises(ValidationError, match="tasks missing an eval suite: alpha, beta"):
        builder.build()


def test_builder_summary_names_effective_shared_suite():
    request = (
        ExperimentBuilder(
            agent="ExperimentTestAgent",
            agent_task_queue="experiment-agents",
            default_eval_suite=ExperimentTestEvals,
        )
        .variant(AgentVariant(id="default"))
        .task("inherited", handler="reply", payload={})
        .task("explicit", handler="reply", payload={}, eval_suite=ExperimentTestEvals)
        .build()
    )
    assert ExperimentSummary.of(request).eval_suite == "ExperimentTestEvals"


@pytest.mark.parametrize(
    ("invalid_fields", "message"),
    [
        ({"tasks": []}, "tasks"),
        ({"tasks": None}, "Specify exactly one of tasks or dataset"),
        (
            {
                "dataset": {"uri": "file:///srv/evals/support"},
                "task_input": {"handler": "reply_to_prompt", "instruction_field": "text"},
            },
            "Specify exactly one of tasks or dataset",
        ),
        (
            {"task_input": {"handler": "reply_to_prompt", "instruction_field": "text"}},
            "task_input is required with a dataset, and only with one",
        ),
        (
            {
                "tasks": None,
                "default_eval_suite": None,
                "dataset": {"uri": "file:///srv/evals/support"},
            },
            "task_input is required with a dataset, and only with one",
        ),
        (
            {
                "tasks": None,
                "default_eval_suite": None,
                "default_eval_task_queue": "evals",
                "dataset": {"uri": "file:///srv/evals/support"},
                "task_input": {"handler": "reply_to_prompt", "instruction_field": "text"},
            },
            "default_eval_task_queue requires a default_eval_suite",
        ),
        ({"trial_timeout_seconds": 0}, "trial_timeout_seconds"),
        (
            {"tasks": [{"id": "same", "handler": "reply", "payload": {}}] * 2},
            "experiment task IDs must be unique",
        ),
        (
            {
                "variants": [
                    {"id": "same"},
                    {"id": "same", "start_data": {"suffix": "?"}},
                ]
            },
            "experiment variant IDs must be unique",
        ),
        (
            {
                "default_eval_suite": None,
                "tasks": [
                    {"id": "beta", "handler": "reply", "payload": {}},
                    {
                        "id": "alpha",
                        "handler": "reply",
                        "payload": {},
                        "eval_suite": "ExperimentTestEvals",
                    },
                    {"id": "gamma", "handler": "reply", "payload": {}},
                ],
            },
            "tasks missing an eval suite: beta, gamma",
        ),
    ],
    ids=[
        "empty-tasks",
        "neither-tasks-nor-dataset",
        "both-tasks-and-dataset",
        "task-input-without-dataset",
        "dataset-without-task-input",
        "dataset-with-queue-but-no-default-suite",
        "zero-timeout",
        "duplicate-task-ids",
        "duplicate-variant-ids",
        "tasks-missing-suite",
    ],
)
@pytest.mark.asyncio(loop_scope="module")
async def test_invalid_wire_input_fails_experiment(experiment_env, invalid_fields, message):
    client = experiment_env
    wire = _input().model_dump(mode="json")
    handle = await client.start_workflow(
        "AgentExperiment",
        wire | invalid_fields,
        id="invalid-experiment",
        task_queue="experiments",
        retry_policy=RetryPolicy(non_retryable_error_types=["ValidationError"]),
    )
    async with asyncio.timeout(10):
        with pytest.raises(WorkflowFailureError) as error:
            await handle.result(follow_runs=False)
    assert error.value.cause.type == "ValidationError"
    assert message in error.value.cause.message
    history = await handle.fetch_history()
    failure = history.events[-1].workflow_execution_failed_event_attributes
    assert not failure.new_execution_run_id
    assert not any(
        event.HasField("start_child_workflow_execution_initiated_event_attributes")
        for event in history.events
    )


@pytest.mark.asyncio(loop_scope="module")
async def test_experiment_publishes_each_trial_phase_and_its_result(experiment_env):
    client = experiment_env
    request = _input(
        tasks=[
            ExperimentTask(id="alpha", handler="reply", payload={"text": "alpha"}),
            ExperimentTask(id="bad-handler", handler="missing", payload={}),
        ],
        max_concurrency=1,
    )
    result = await client.execute_workflow(
        AgentExperiment.run, request, id="events", task_queue="experiments"
    )
    events = await _read_events(client, "events")

    assert _types(events) == [
        ("experiment_started", None),
        ("trial_agent_started", 1),
        ("trial_agent_ended", 1),
        ("trial_eval_started", 1),
        ("trial_ended", 1),
        ("trial_agent_started", 2),
        ("trial_agent_ended", 2),
        ("trial_ended", 2),
        ("experiment_ended", None),
    ]
    started, _, scored_agent, eval_started, scored, _, failed_agent, failed, ended = (
        event.event for event in events
    )
    assert (started.trials, started.max_concurrency) == (2, 1)
    assert scored_agent.error is None
    assert eval_started.eval_execution == result.trials[0].outcome.eval
    assert (scored.trial, scored.outcome) == (result.trials[0].trial, result.trials[0].outcome)
    assert failed_agent.error.startswith("UnknownFunction:")
    assert (failed.trial, failed.outcome) == (result.trials[1].trial, result.trials[1].outcome)
    assert ended.outcome == "completed"
    timestamps = [event.timestamp for event in events]
    assert timestamps == sorted(timestamps)


@pytest.mark.asyncio(loop_scope="module")
async def test_stop_cancels_running_agents_and_lists_trials_that_never_ran(experiment_env):
    client = experiment_env
    handle = await client.start_workflow(
        AgentExperiment.run,
        _input(tasks=_waiting_tasks(3), max_concurrency=2),
        id="stop-agents",
        task_queue="experiments",
    )
    await _read_events(client, "stop-agents", until=2, of_type="trial_agent_started")

    ack = await handle.execute_update(
        STOP_EXPERIMENT_UPDATE,
        StopExperimentRequest(reason="every trial is stuck"),
        result_type=StopExperimentAck,
    )
    assert ack == StopExperimentAck(already_stopping=False, in_flight=2, not_started=1)
    async with asyncio.timeout(20):
        result = await handle.result()

    first, second, third = (row.outcome for row in result.trials)
    assert result.stop.reason == "every trial is stuck"
    for stopped in (first, second):
        assert isinstance(stopped, TrialStopped)
        assert stopped.eval is None
        agent = client.get_workflow_handle(stopped.agent.workflow_id, run_id=stopped.agent.run_id)
        async with asyncio.timeout(20):
            while (await agent.describe()).status == WorkflowExecutionStatus.RUNNING:
                await asyncio.sleep(0.1)
        assert (await agent.describe()).status == WorkflowExecutionStatus.CANCELED
    assert third == TrialNotRun()
    stop = await (await handle.describe()).memo_value(
        EXPERIMENT_STOP_MEMO, type_hint=ExperimentStop
    )
    assert stop == result.stop

    events = await _read_events(client, "stop-agents")
    # The stopped trials end in whichever order their agents finish cancelling.
    after_stop = _types(events)[3:]
    assert after_stop[0] == ("experiment_stopping", None)
    assert sorted(after_stop[1:3]) == [("trial_ended", 1), ("trial_ended", 2)]
    assert after_stop[3:] == [("experiment_ended", None)]
    stopping = events[3].event
    assert (stopping.stop, stopping.in_flight, stopping.not_started) == (result.stop, 2, 1)
    assert events[-1].event.outcome == "stopped"

    await Replayer(
        workflows=[AgentExperiment], data_converter=client.data_converter
    ).replay_workflow(await handle.fetch_history())


@pytest.mark.asyncio(loop_scope="module")
async def test_stop_cancels_a_running_eval_suite_after_the_agent_completed(experiment_env):
    client = experiment_env
    handle = await client.start_workflow(
        AgentExperiment.run,
        _input(default_eval_suite="SlowExperimentEvals"),
        id="stop-eval",
        task_queue="experiments",
    )
    await _read_events(client, "stop-eval", until=1, of_type="trial_eval_started")

    ack = await handle.execute_update(
        STOP_EXPERIMENT_UPDATE, StopExperimentRequest(), result_type=StopExperimentAck
    )
    assert ack == StopExperimentAck(already_stopping=False, in_flight=1, not_started=0)
    async with asyncio.timeout(20):
        (trial,) = (await handle.result()).trials

    stopped = trial.outcome
    assert isinstance(stopped, TrialStopped)
    assert stopped.eval is not None
    agent = client.get_workflow_handle(stopped.agent.workflow_id, run_id=stopped.agent.run_id)
    assert (await agent.describe()).status == WorkflowExecutionStatus.COMPLETED
    suite = client.get_workflow_handle(stopped.eval.workflow_id, run_id=stopped.eval.run_id)
    async with asyncio.timeout(20):
        while (await suite.describe()).status == WorkflowExecutionStatus.RUNNING:
            await asyncio.sleep(0.1)
    assert (await suite.describe()).status == WorkflowExecutionStatus.CANCELED


@pytest.mark.asyncio(loop_scope="module")
async def test_a_second_stop_keeps_the_first_reason(experiment_env):
    client = experiment_env
    handle = await client.start_workflow(
        AgentExperiment.run,
        _input(tasks=_waiting_tasks(2), max_concurrency=1),
        id="stop-twice",
        task_queue="experiments",
    )
    await _read_events(client, "stop-twice", until=1, of_type="trial_agent_started")

    first = await handle.execute_update(
        STOP_EXPERIMENT_UPDATE, StopExperimentRequest(reason="first"), result_type=StopExperimentAck
    )
    second = await handle.execute_update(
        STOP_EXPERIMENT_UPDATE,
        StopExperimentRequest(reason="second"),
        result_type=StopExperimentAck,
    )
    async with asyncio.timeout(20):
        result = await handle.result()

    assert first.already_stopping is False
    assert second.already_stopping is True
    assert result.stop.reason == "first"
    assert [type(trial.outcome) for trial in result.trials] == [TrialStopped, TrialNotRun]


@pytest.mark.asyncio(loop_scope="module")
async def test_cancelling_the_experiment_still_ends_it_without_a_result(experiment_env):
    client = experiment_env
    handle = await client.start_workflow(
        AgentExperiment.run,
        _input(tasks=_waiting_tasks(1)),
        id="cancel",
        task_queue="experiments",
        result_type=AgentExperimentResult,
    )
    await _read_events(client, "cancel", until=1, of_type="trial_agent_started")

    await handle.cancel()
    async with asyncio.timeout(20):
        with pytest.raises(WorkflowFailureError):
            await handle.result()
    assert (await handle.describe()).status == WorkflowExecutionStatus.CANCELED


def _dataset_request(
    uri: str, *variants: AgentVariant, agent=None, handler=None, **settings
) -> AgentExperimentInput:
    builder = DatasetExperimentBuilder(
        DatasetRef(uri=uri),
        agent=agent or ExperimentTestAgent,
        handler=handler or ExperimentTestAgent.reply_to_prompt,
        agent_task_queue="experiment-agents",
        **{"default_eval_suite": ExperimentTestEvals, **settings},
    )
    for variant in variants or (AgentVariant(id="baseline", start_data={"suffix": "!"}),):
        builder.variant(variant)
    return builder.build()


def _dataset_worker(client, queue: str, *suites: type, loader=None, activities=()) -> Worker:
    return Worker(
        client,
        task_queue=queue,
        workflows=[AgentExperiment, *suites],
        activities=list(activities),
        workflow_runner=UnsandboxedWorkflowRunner(),
        plugins=[AgentKitPlugin(dataset_loader=loader or FolderDatasetLoader())],
    )


def _write_dataset(root: Path, tasks: dict[str, tuple[str, str]]) -> None:
    """Write each task's instruction and ``task.toml``, by ID."""
    for task_id, (instruction, settings) in tasks.items():
        (root / task_id).mkdir()
        (root / task_id / "instruction.md").write_text(instruction, encoding="utf-8")
        (root / task_id / "task.toml").write_text(settings, encoding="utf-8")


async def _run_dataset(client, request: AgentExperimentInput, queue: str) -> AgentExperimentResult:
    async with asyncio.timeout(20):
        return await client.execute_workflow(
            AgentExperiment.run, request, id=queue, task_queue=queue
        )


async def _preparation_failure(client, request: AgentExperimentInput, queue: str) -> str:
    """The message the experiment fails with before it starts any trial."""
    with pytest.raises(WorkflowFailureError) as error:
        await _run_dataset(client, request, queue)
    cause = error.value.cause
    assert isinstance(cause, ApplicationError)
    assert cause.type == "DatasetPreparationFailed"
    history = await client.get_workflow_handle(queue).fetch_history()
    assert not any(
        event.HasField("start_child_workflow_execution_initiated_event_attributes")
        for event in history.events
    )
    return cause.message


def test_dataset_builder_rejects_a_field_not_read_from_one_key():
    with pytest.raises(ValueError, match=r"NestedPrompt\.text must take .* under one name"):
        _dataset_request("file:///tasks", handler=ExperimentTestAgent.reply_to_nested_prompt)


def test_dataset_builder_rejects_an_input_with_more_than_one_field():
    with pytest.raises(ValueError, match="Request must have exactly one field, a string"):
        _dataset_request("file:///tasks", handler=ExperimentTestAgent.reply)


@pytest.mark.parametrize(
    ("handler", "model", "key"),
    [
        (ExperimentTestAgent.reply_to_aliased_prompt, AliasedPrompt, "instruction"),
        (ExperimentTestAgent.reply_to_named_prompt, NamedPrompt, "text"),
    ],
)
def test_dataset_builder_sends_the_instruction_under_the_key_the_field_is_read_from(
    handler, model, key
):
    task_input = _dataset_request("file:///tasks", handler=handler).task_input
    assert task_input is not None
    assert task_input.instruction_field == key
    assert model.model_validate({key: "hello"}).text == "hello"


@agent.defn(name="RegisteredDatasetAgent")
class DatasetBuilderAgent:
    @agent.init
    def __init__(self, config: AgentConfig) -> None:
        pass

    @agent.accepts
    async def ask(self, request: Prompt) -> Reply:
        """Reply to the task prompt."""
        return Reply(text=request.text)


def test_dataset_builder_reads_the_workflow_type_from_the_agent():
    request = _dataset_request(
        "file:///tasks", agent=DatasetBuilderAgent, handler=DatasetBuilderAgent.ask
    )
    assert request.agent == "RegisteredDatasetAgent"
    assert request.task_input is not None
    assert request.task_input.init_data_fields == []


class AliasedSettings(BaseModel):
    plain: str = ""
    renamed: str = Field(default="", validation_alias="persona")
    nested: str = Field(default="", validation_alias=AliasPath("outer", "inner"))


@agent.defn
class AliasedSettingsAgent:
    @agent.init
    def __init__(self, config: AgentConfig, data: AliasedSettings | None = None) -> None:
        pass

    @agent.accepts
    async def ask(self, request: Prompt) -> Reply:
        """Reply to the task prompt."""
        return Reply(text=request.text)


def test_dataset_builder_lists_the_keys_the_agents_init_data_is_read_from():
    task_input = _dataset_request(
        "file:///tasks", agent=AliasedSettingsAgent, handler=AliasedSettingsAgent.ask
    ).task_input
    assert task_input is not None
    assert task_input.init_data_fields == ["plain", "persona"]


@pytest.mark.asyncio(loop_scope="module")
async def test_every_broken_task_is_reported_before_the_first_trial(experiment_env, tmp_path):
    max_seconds = timedelta.max // timedelta(seconds=1)
    _write_dataset(
        tmp_path,
        {
            "bad-params": (
                "alpha",
                '[eval]\nsuite = "ParameterizedEvals"\nparams = { max_replies = "many" }\n',
            ),
            "bad-setting": ("alpha", '[agent]\ntimeout_sec = "soon"\n'),
            "both-timeouts": (
                "alpha",
                '[eval]\nsuite = "ExperimentTestEvals"\n'
                "[agent]\ntimeout_sec = 50_000_000_000_000\n"
                "[verifier]\ntimeout_sec = 50_000_000_000_000\n",
            ),
            "grace-timeout": (
                "alpha",
                '[eval]\nsuite = "ExperimentTestEvals"\n'
                f"[agent]\ntimeout_sec = {max_seconds - 2}\n",
            ),
            "no-suite": ("alpha", ""),
            "unregistered-1": ("alpha", '[eval]\nsuite = "MissingEvals"\n'),
            "unregistered-2": ("alpha", '[eval]\nsuite = "MissingEvals"\n'),
            "valid": ("alpha", '[eval]\nsuite = "ExperimentTestEvals"\n'),
        },
    )
    (tmp_path / "no-instruction").mkdir()
    (tmp_path / "no-instruction" / "task.toml").touch()
    queue = "dataset-broken-tasks"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals, ParameterizedEvals):
        message = await _preparation_failure(
            experiment_env, _dataset_request(tmp_path.as_uri(), default_eval_suite=None), queue
        )
        events = await _read_events(experiment_env, queue)

    header, *lines = message.split("\n")
    assert header == "8 of 9 tasks cannot run"
    assert len(lines) == 6
    problems = dict(line.split(": ", 1) for line in lines)
    assert problems["Task 'bad-params'"].startswith("eval suite 'ParameterizedEvals': max_replies: ")
    assert problems["Task 'bad-setting'"] == (
        "InvalidExperimentTask: task.toml: agent.timeout_sec: Input should be a valid number"
    )
    assert problems["Tasks 'both-timeouts', 'grace-timeout'"] == (
        "its timeouts add up to more than the supported duration"
    )
    assert "instruction.md is missing" in problems["Task 'no-instruction'"]
    assert problems["Task 'no-suite'"] == (
        "names no eval suite, and the experiment has no default_eval_suite"
    )
    assert problems["Tasks 'unregistered-1', 'unregistered-2'"] == (
        "eval suite 'MissingEvals': cannot run on queue 'dataset-broken-tasks': "
        "EvalSuiteNotRegistered: Eval suite is not registered on this worker"
    )
    assert _types(events) == [("experiment_preparing", None)]


@pytest.mark.asyncio(loop_scope="module")
async def test_a_tasks_agent_settings_replace_those_of_its_sandbox(experiment_env, tmp_path):
    allowlist = 'network_mode = "allowlist"\nallowed_hosts = ["example.com"]\n'
    _write_dataset(
        tmp_path,
        {
            "limited": (
                "alpha",
                f'[environment]\ncpus = 2\nnetwork_mode = "no-network"\n[agent]\n{allowlist}',
            ),
            "none": ("alpha", ""),
            "opened": ("alpha", f'[environment]\n{allowlist}[agent]\nnetwork_mode = "public"\n'),
            "user": ("alpha", '[agent]\nuser = "analyst"\n'),
        },
    )
    queue = "dataset-agent-settings"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals):
        result = await _run_dataset(experiment_env, _dataset_request(tmp_path.as_uri()), queue)

    sandboxes = {}
    for trial in result.trials:
        assert isinstance(trial.outcome, TrialScored | TrialUnsupported)
        history = await experiment_env.get_workflow_handle(
            trial.outcome.agent.workflow_id
        ).fetch_history()
        [_, start_data] = await experiment_env.data_converter.decode(
            history.events[0].workflow_execution_started_event_attributes.input.payloads
        )
        if sandbox := start_data.get("sandbox"):
            assert sandbox.pop("sandbox_id") == trial.trial.trial_uuid
            sandboxes[trial.trial.task_id] = sandbox
    assert sandboxes == {
        "limited": {"cpus": 2, "network_mode": "allowlist", "allowed_hosts": ["example.com"]},
        "opened": {"network_mode": "public"},
        "user": {"user": "analyst"},
    }
    outcomes = {trial.trial.task_id: trial.outcome for trial in result.trials}
    refused = outcomes.pop("limited")
    assert isinstance(refused, TrialUnsupported)
    assert refused.reason == "cannot limit network access to some hosts"
    assert all(isinstance(outcome, TrialScored) for outcome in outcomes.values())


@pytest.mark.asyncio(loop_scope="module")
async def test_an_agent_with_no_sandbox_field_runs_a_task_without_its_sandbox(
    experiment_env, tmp_path
):
    # ExperimentTestAgent refuses this much memory when it is told of it.
    _write_dataset(tmp_path, {"memory": ("alpha", "[environment]\nmemory_mb = 16384\n")})
    request = _dataset_request(tmp_path.as_uri())
    assert request.task_input is not None
    request.task_input.init_data_fields.remove("sandbox")
    queue = "dataset-no-sandbox-field"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals):
        result = await _run_dataset(experiment_env, request, queue)

    [trial] = result.trials
    assert isinstance(trial.outcome, TrialScored)


@pytest.mark.asyncio(loop_scope="module")
async def test_each_evaluator_gets_the_reference_of_the_task_its_trial_ran(experiment_env):
    class NumberedTasks:
        async def read_dataset(self, ref: DatasetRef) -> DatasetManifest[int]:
            return DatasetManifest[int](
                name="numbered",
                tasks=tuple(
                    TaskRef[int](id=task_id, uri=f"{ref.uri}/{task_id}", loader_data=number)
                    for number, task_id in enumerate(("one", "two"), start=1)
                ),
            )

        async def load_task(self, ref: TaskRef[int]) -> Task:
            return Task(id=ref.id, instruction="alpha")

    queue = "dataset-task-refs"
    async with _dataset_worker(
        experiment_env,
        queue,
        TaskRefEvals,
        loader=NumberedTasks(),
        activities=[activity_task_ref.activity],
    ):
        dataset = _dataset_request("memory:numbered", default_eval_suite=TaskRefEvals)
        result = await _run_dataset(experiment_env, dataset, queue)
        inline = await experiment_env.execute_workflow(
            AgentExperiment.run,
            _input(default_eval_suite="TaskRefEvals"),
            id="inline-task-refs",
            task_queue=queue,
        )

    for trial, expected in zip(
        result.trials,
        (
            {"id": "one", "uri": "memory:numbered/one", "loader_data": 1},
            {"id": "two", "uri": "memory:numbered/two", "loader_data": 2},
        ),
        strict=True,
    ):
        assert isinstance(trial.outcome, TrialScored)
        observed = trial.outcome.result.observations
        assert {name: seen.value for name, seen in observed.items()} == {
            "inline_task_ref": expected,
            "activity_task_ref": expected,
        }
    [trial] = inline.trials
    assert isinstance(trial.outcome, TrialScored)
    assert {seen.status for seen in trial.outcome.result.observations.values()} == {"skipped"}


@pytest.mark.asyncio(loop_scope="module")
async def test_a_tasks_own_agent_fields_fill_the_agents_init_data(experiment_env, tmp_path):
    _write_dataset(
        tmp_path,
        {
            "filled": ("alpha", '[agent]\nsuffix = "?"\n'),
            "invalid": ("alpha", "[agent]\nsuffix = 3\n"),
            "unknown": ("alpha", '[agent]\npersona = "strict"\n'),
        },
    )
    request = _dataset_request(
        tmp_path.as_uri(),
        AgentVariant(id="none"),
        AgentVariant(id="sandbox", start_data={"sandbox_id": TRIAL_UUID}),
    )
    queue = "dataset-agent-fields"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals):
        result = await _run_dataset(experiment_env, request, queue)

    outcomes = {
        (trial.trial.task_id, trial.trial.variant_id): (trial.trial.trial_uuid, trial.outcome)
        for trial in result.trials
    }

    def reply(task: str, variant: str) -> JsonValue:
        outcome = outcomes[task, variant][1]
        assert isinstance(outcome, TrialScored)
        return outcome.result.observations["reply_text"].value

    sandbox_id = outcomes["filled", "sandbox"][0]
    assert reply("filled", "none") == "alpha?"
    assert reply("filled", "sandbox") == f"alpha?{sandbox_id}"
    assert reply("unknown", "none") == "alpha!"
    invalid = outcomes["invalid", "none"][1]
    assert isinstance(invalid, TrialAgentFailed)
    assert "invalid Settings" in invalid.error and "suffix" in invalid.error


@pytest.mark.asyncio(loop_scope="module")
async def test_a_task_and_a_variant_cannot_both_set_a_start_data_field(experiment_env, tmp_path):
    _write_dataset(
        tmp_path,
        {
            "plain": ("alpha", ""),
            "sandboxed": ("alpha", "[environment]\ncpus = 1\n"),
            "suffixed": ("alpha", '[agent]\nsuffix = "?"\n'),
        },
    )
    request = _dataset_request(
        tmp_path.as_uri(),
        AgentVariant(id="baseline"),
        AgentVariant(id="loud", start_data={"suffix": "!!"}),
        AgentVariant(id="large", start_data={"sandbox": {"cpus": 8}}),
    )
    queue = "dataset-field-set-twice"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals):
        message = await _preparation_failure(experiment_env, request, queue)

    assert message == (
        "2 of 3 tasks cannot run\n"
        "Task 'sandboxed': fills the start_data field 'sandbox', which these variants set too: 'large'\n"
        "Task 'suffixed': fills the start_data field 'suffix', which these variants set too: 'loud'"
    )


@pytest.mark.asyncio(loop_scope="module")
async def test_tasks_the_agent_cannot_run_are_unsupported_and_the_others_run(
    experiment_env, tmp_path
):
    _write_dataset(
        tmp_path,
        {
            "gpu": ("alpha", "[environment]\ngpus = 1\n"),
            "memory": ("alpha", "[environment]\nmemory_mb = 16384\n"),
            "separate-verifier": ("alpha", "[verifier.environment]\ncpus = 1\n"),
            "short": ("no", ""),
            "valid": ("alpha", ""),
        },
    )
    (tmp_path / "gpu" / "environment").mkdir()
    (tmp_path / "gpu" / "environment" / "compose.yaml").write_text(
        "services:\n  app:\n    image: alpine\n", encoding="utf-8"
    )
    queue = "dataset-unsupported"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals):
        result = await _run_dataset(experiment_env, _dataset_request(tmp_path.as_uri()), queue)
        events = await _read_events(experiment_env, queue)

    outcomes = {trial.trial.task_id: trial.outcome for trial in result.trials}
    for task_id, reason in (
        ("gpu", "needs a GPU in a Compose service"),
        ("memory", "needs more than 8 GB of memory"),
    ):
        refused = outcomes[task_id]
        assert isinstance(refused, TrialUnsupported)
        assert refused.reason == reason
    assert isinstance(outcomes["separate-verifier"], TrialScored)
    short = outcomes["short"]
    assert isinstance(short, TrialAgentFailed)
    assert short.error.startswith("MalformedMessage: Payload for function 'reply_to_prompt'")
    assert isinstance(outcomes["valid"], TrialScored)

    ended = [event.event for event in events if event.event.type == "trial_ended"]
    assert {event.trial.task_id: event.outcome for event in ended} == outcomes
    assert {
        event.event.trial.task_id for event in events if event.event.type == "trial_agent_ended"
    } == {"separate-verifier", "short", "valid"}


@pytest.mark.asyncio(loop_scope="module")
async def test_a_dataset_task_past_its_own_timeout_names_the_limit(experiment_env, tmp_path):
    _write_dataset(
        tmp_path,
        {
            "agent": ("stall", "[agent]\ntimeout_sec = 2.5\n"),
            "agent-and-build": (
                "stall",
                "[agent]\ntimeout_sec = 2\n[environment]\nbuild_timeout_sec = 3\n",
            ),
            "sandbox": ("alpha", '[environment]\ndocker_image = "stuck"\n'),
            "suite": (
                "alpha",
                '[eval]\nsuite = "SlowExperimentEvals"\n[verifier]\ntimeout_sec = 4\n',
            ),
        },
    )
    queue = "dataset-timeouts"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals, SlowExperimentEvals):
        result = await _run_dataset(experiment_env, _dataset_request(tmp_path.as_uri()), queue)

    outcomes = {trial.trial.task_id: trial.outcome for trial in result.trials}
    assert isinstance(outcomes["agent"], TrialAgentFailed)
    assert outcomes["agent"].error == (
        "Agent exceeded its 7.5s execution timeout (2.5s to run and 5s shutdown grace)"
    )
    assert isinstance(outcomes["agent-and-build"], TrialAgentFailed)
    assert outcomes["agent-and-build"].error == (
        "Agent exceeded its 10s execution timeout (3s to build its sandbox, 2s to run and 5s shutdown grace)"
    )
    # An Activity that ran out of time is not the agent running out of its own.
    assert isinstance(outcomes["sandbox"], TrialAgentFailed)
    assert outcomes["sandbox"].error.startswith("TimeoutError: ")
    assert isinstance(outcomes["suite"], TrialEvalFailed)
    assert outcomes["suite"].error == "Eval suite exceeded its 4s timeout"


@pytest.mark.asyncio(loop_scope="module")
async def test_dataset_checks_and_runs_each_suite_on_the_queue_it_is_given(experiment_env, tmp_path):
    _write_dataset(
        tmp_path,
        {
            "default": ("alpha", ""),
            "own": ("alpha", '[eval]\nsuite = "ParameterizedEvals"\n'),
        },
    )
    queue = "dataset-coordinator"
    suites = {
        "default": (ExperimentTestEvals, "dataset-default-evals"),
        "own": (ParameterizedEvals, "dataset-own-evals"),
    }
    request = (
        DatasetExperimentBuilder(
            DatasetRef(uri=tmp_path.as_uri()),
            agent=ExperimentTestAgent,
            handler=ExperimentTestAgent.reply_to_prompt,
            agent_task_queue="experiment-agents",
            default_eval_suite=ExperimentTestEvals,
            default_eval_task_queue="dataset-default-evals",
        )
        .eval_suite(ParameterizedEvals, task_queue="dataset-own-evals")
        .variant(AgentVariant(id="baseline"))
        .build()
    )
    default_worker, own_worker = (
        Worker(
            experiment_env,
            task_queue=eval_queue,
            workflows=[suite],
            workflow_runner=UnsandboxedWorkflowRunner(),
        )
        for suite, eval_queue in suites.values()
    )
    async with _dataset_worker(experiment_env, queue), default_worker, own_worker:
        result = await _run_dataset(experiment_env, request, queue)

    assert [trial.trial.task_id for trial in result.trials] == list(suites)
    for trial in result.trials:
        assert isinstance(trial.outcome, TrialScored)
        assert trial.outcome.usage is not None
        evaluation = await experiment_env.get_workflow_handle(
            trial.outcome.eval.workflow_id, run_id=trial.outcome.eval.run_id
        ).describe()
        suite, eval_queue = suites[trial.trial.task_id]
        assert evaluation.task_queue == eval_queue
        assert evaluation.workflow_type == suite.__name__


@pytest.mark.asyncio(loop_scope="module")
async def test_a_queue_for_a_suite_no_dataset_task_uses_fails_preparation(experiment_env, tmp_path):
    _write_dataset(tmp_path, {"valid": ("alpha", "")})
    request = _dataset_request(tmp_path.as_uri())
    request.eval_task_queues["RemoteQueueEvals"] = "remote-evals"
    async with _dataset_worker(experiment_env, "dataset-unused-queue", ExperimentTestEvals):
        unused = await _preparation_failure(experiment_env, request, "dataset-unused-queue")
    # A task that failed to load may be the one that uses the suite.
    _write_dataset(tmp_path, {"broken": ("alpha", "[eval]\nsuite = false\n")})
    async with _dataset_worker(experiment_env, "dataset-broken-queue", ExperimentTestEvals):
        broken = await _preparation_failure(experiment_env, request, "dataset-broken-queue")

    assert unused == "eval_task_queues names suites no task uses: RemoteQueueEvals"
    assert broken.startswith("1 of 2 tasks cannot run\nTask 'broken': ")
    assert "eval_task_queues" not in broken


@pytest.mark.asyncio(loop_scope="module")
async def test_a_suite_queue_with_no_worker_fails_preparation(experiment_env, tmp_path):
    _write_dataset(tmp_path, {"valid": ("alpha", "")})
    request = _dataset_request(
        tmp_path.as_uri(), default_eval_task_queue="nobody", load_timeout_seconds=1
    )
    queue = "dataset-no-suite-worker"
    async with _dataset_worker(experiment_env, queue):
        message = await _preparation_failure(experiment_env, request, queue)

    assert message.startswith(
        "1 of 1 tasks cannot run\n"
        "Task 'valid': eval suite 'ExperimentTestEvals': cannot run on queue 'nobody': TimeoutError: "
    )


def test_dataset_builder_routes_the_default_suite_by_default_eval_task_queue():
    builder = DatasetExperimentBuilder(
        DatasetRef(uri="file:///tasks"),
        agent=ExperimentTestAgent,
        handler=ExperimentTestAgent.reply_to_prompt,
        agent_task_queue="experiment-agents",
        default_eval_suite=ExperimentTestEvals,
    )
    with pytest.raises(ValueError, match="set default_eval_task_queue instead"):
        builder.eval_suite(ExperimentTestEvals, task_queue="evals")


class TableRow(BaseModel):
    """What ``TableLoader`` records about a task."""

    model_config = ConfigDict(frozen=True)

    row: int
    added: date


class TableLoader:
    def __init__(self) -> None:
        self.received: list[TaskRef[TableRow]] = []

    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest[TableRow]:
        return DatasetManifest[TableRow](
            name="support",
            tasks=(
                TaskRef[TableRow](
                    id="refund",
                    uri="table:support/refund",
                    loader_data=TableRow(row=3, added=date(2026, 5, 1)),
                ),
            ),
        )

    async def load_task(self, ref: TaskRef[TableRow]) -> Task:
        self.received.append(ref)
        return Task(id=ref.id, instruction="alpha")


class MismatchedLoader(TableLoader):
    async def load_task(self, ref: TaskRef[Prompt]) -> Task:  # type: ignore[override]
        raise AssertionError("not called with data of another type")


@pytest.mark.asyncio(loop_scope="module")
async def test_a_loader_gets_its_recorded_data_back_as_the_type_it_declares(experiment_env):
    loader = TableLoader()
    queue = "dataset-table"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals, loader=loader):
        result = await _run_dataset(experiment_env, _dataset_request("table:support"), queue)

    [trial] = result.trials
    assert isinstance(trial.outcome, TrialScored)
    [ref] = loader.received
    assert ref.loader_data == TableRow(row=3, added=date(2026, 5, 1))


@pytest.mark.asyncio(loop_scope="module")
async def test_a_loader_is_not_called_with_data_of_another_type(experiment_env):
    queue = "dataset-mismatched-table"
    async with _dataset_worker(
        experiment_env, queue, ExperimentTestEvals, loader=MismatchedLoader()
    ):
        message = await _preparation_failure(
            experiment_env, _dataset_request("table:support"), queue
        )

    assert "Task 'refund': InvalidExperimentTask: loader_data.text: Field required" in message


@pytest.mark.asyncio(loop_scope="module")
async def test_each_load_attempt_gets_the_whole_load_timeout(experiment_env, tmp_path):
    (tmp_path / "instruction.md").write_text("alpha", encoding="utf-8")
    calls = []

    class StuckOnceLoader(FolderDatasetLoader):
        async def _stick_once(self, call):
            calls.append(call)
            if calls.count(call) == 1:
                await asyncio.Future()
            await asyncio.sleep(1)

        async def read_dataset(self, ref):
            await self._stick_once("read")
            return await super().read_dataset(ref)

        async def load_task(self, ref):
            await self._stick_once("load")
            return await super().load_task(ref)

    queue = "dataset-stuck-loads"
    request = _dataset_request(tmp_path.as_uri(), load_timeout_seconds=2)
    async with _dataset_worker(
        experiment_env, queue, ExperimentTestEvals, loader=StuckOnceLoader()
    ):
        result = await _run_dataset(experiment_env, request, queue)

    assert calls == ["read", "read", "load", "load"]
    [trial] = result.trials
    assert isinstance(trial.outcome, TrialScored)


@pytest.mark.asyncio(loop_scope="module")
async def test_an_unreadable_dataset_fails_preparation(experiment_env, tmp_path):
    (tmp_path / "dataset.toml").write_text("[eval\n", encoding="utf-8")
    queue = "dataset-preparation-failure"
    async with _dataset_worker(experiment_env, queue):
        message = await _preparation_failure(
            experiment_env, _dataset_request(tmp_path.as_uri()), queue
        )

    assert "dataset.toml" in message


class RepeatingLoader(TableLoader):
    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest[TableRow]:
        manifest = await super().read_dataset(ref)
        return manifest.model_copy(update={"tasks": manifest.tasks * 2})


class EmptyLoader(TableLoader):
    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest[TableRow]:
        return (await super().read_dataset(ref)).model_copy(update={"tasks": ()})


@pytest.mark.asyncio(loop_scope="module")
@pytest.mark.parametrize(
    ("loader", "message"),
    [
        (RepeatingLoader(), "table:support repeats task IDs: refund"),
        (EmptyLoader(), "table:support has no tasks"),
    ],
    ids=["repeated-id", "empty"],
)
async def test_a_dataset_needs_tasks_with_unique_ids(experiment_env, loader, message):
    queue = f"dataset-{type(loader).__name__}"
    async with _dataset_worker(experiment_env, queue, loader=loader):
        failure = await _preparation_failure(
            experiment_env, _dataset_request("table:support"), queue
        )

    assert failure == f"InvalidExperimentDataset: {message}"


@pytest.mark.asyncio(loop_scope="module")
async def test_stop_at_start_cancels_dataset_preparation(experiment_env, tmp_path):
    (tmp_path / "instruction.md").write_text("alpha", encoding="utf-8")
    queue = "stop-dataset-at-start"
    start = WithStartWorkflowOperation(
        AgentExperiment.run,
        _dataset_request(tmp_path.as_uri()),
        id=queue,
        task_queue=queue,
        id_conflict_policy=WorkflowIDConflictPolicy.FAIL,
    )
    async with _dataset_worker(experiment_env, queue):
        async with asyncio.timeout(20):
            ack = await experiment_env.execute_update_with_start_workflow(
                AgentExperiment.stop_experiment,
                StopExperimentRequest(reason="stop at start"),
                start_workflow_operation=start,
            )
            result = await (await start.workflow_handle()).result()

    assert ack == StopExperimentAck(already_stopping=False, in_flight=0, not_started=0)
    assert result.stop is not None and result.stop.reason == "stop at start"
    assert result.trials == []


@pytest.mark.asyncio(loop_scope="module")
@pytest.mark.parametrize("phase", ["load", "validation"])
async def test_a_stop_while_tasks_are_prepared_starts_no_trial(experiment_env, tmp_path, phase):
    _write_dataset(tmp_path, {"first": ("alpha", ""), "second": ("alpha", "")})
    reads = []
    preparing = asyncio.Event()

    class BlockingLoader(FolderDatasetLoader):
        async def load_task(self, ref):
            reads.append(ref.id)
            if phase == "load":
                preparing.set()
                await asyncio.Future()
            return await super().load_task(ref)

    @activity.defn(name=VALIDATE_EVAL_SUITE_ACTIVITY)
    async def block_validation(
        _suite: str,
        _params: dict[str, dict[str, JsonValue] | None],
        _tasks_without_tests: list[str],
    ) -> dict[str, str]:
        preparing.set()
        return await asyncio.Future()

    queue = f"stop-dataset-{phase}"
    async with _dataset_worker(
        experiment_env,
        queue,
        ExperimentTestEvals,
        loader=BlockingLoader(),
        activities=[block_validation] if phase == "validation" else [],
    ):
        async with asyncio.timeout(20):
            handle = await experiment_env.start_workflow(
                AgentExperiment.run,
                _dataset_request(tmp_path.as_uri(), max_concurrency=1),
                id=queue,
                task_queue=queue,
            )
            await preparing.wait()
            ack = await handle.execute_update(
                STOP_EXPERIMENT_UPDATE, StopExperimentRequest(), result_type=StopExperimentAck
            )
            result = await handle.result()
        events = await _read_events(experiment_env, queue)

    assert ack == StopExperimentAck(already_stopping=False, in_flight=0, not_started=0)
    assert reads == (["first"] if phase == "load" else ["first", "second"])
    assert result.trials == []
    assert result.stop is not None
    assert result.dataset is not None and result.dataset.uri == tmp_path.as_uri()
    assert _types(events) == [
        ("experiment_preparing", None),
        ("experiment_stopping", None),
        ("experiment_ended", None),
    ]


@pytest.mark.asyncio(loop_scope="module")
async def test_a_dataset_task_is_loaded_and_checked_once_for_all_its_trials(experiment_env, tmp_path):
    (tmp_path / "instruction.md").write_text("alpha", encoding="utf-8")
    (tmp_path / "task.toml").write_text(
        '[eval]\nsuite = "ExperimentTestEvals"\n'
        "[environment]\n"
        'docker_image = "alpine"\n'
        "build_timeout_sec = 20\ncpus = 2\nmemory_mb = 4096\nstorage_mb = 10240\n"
        'sandbox_id = "mine"\nnetwork = { mode = "none" }\n'
        "[agent]\ntimeout_sec = 30\n",
        encoding="utf-8",
    )
    (tmp_path / "environment").mkdir()
    (tmp_path / "environment" / "Dockerfile").write_text("FROM alpine\n", encoding="utf-8")
    queue = "dataset-experiment"
    request = _dataset_request(
        tmp_path.as_uri(), default_eval_suite=SandboxEvals, repetitions=2
    )
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals, SandboxEvals):
        handle = await experiment_env.start_workflow(
            AgentExperiment.run, request, id=queue, task_queue=queue
        )
        async with asyncio.timeout(20):
            result = await handle.result()
        events = await _read_events(experiment_env, queue)
    identity = DatasetIdentity(
        uri=tmp_path.as_uri(), name=tmp_path.name, version=None, source_revision=None
    )
    assert result.dataset == identity
    summary = await (await handle.describe()).memo_value(
        EXPERIMENT_MEMO, type_hint=ExperimentSummary
    )
    assert summary == ExperimentSummary(
        agent="ExperimentTestAgent",
        dataset=identity,
        eval_suite="ExperimentTestEvals",
        tasks=1,
        variants=1,
        repetitions=2,
    )
    assert _types(events)[:2] == [("experiment_preparing", None), ("experiment_started", None)]
    assert len(result.trials) == 2
    for trial in result.trials:
        assert isinstance(trial.outcome, TrialScored)
        reply = trial.outcome.result.observations["reply_text"].value
        assert reply == f"alpha!{trial.trial.trial_uuid}"
        agent_handle = experiment_env.get_workflow_handle(
            trial.outcome.agent.workflow_id, run_id=trial.outcome.agent.run_id
        )
        agent_history = await agent_handle.fetch_history()
        started = agent_history.events[0].workflow_execution_started_event_attributes
        # 20s to build the sandbox, 30s to run, and 5s shutdown grace.
        assert started.workflow_execution_timeout.ToTimedelta() == timedelta(seconds=55)
        [_, start_data] = await experiment_env.data_converter.decode(started.input.payloads)
        assert set(start_data) == {"suffix", "sandbox"}
        sandbox = SandboxConfig.model_validate(start_data["sandbox"])
        assert sandbox.sandbox_id == trial.trial.trial_uuid
        assert (sandbox.cpus, sandbox.memory_mb, sandbox.storage_mb) == (2, 4096, 10240)
        assert sandbox.docker_image == "alpine"
        assert sandbox.build_timeout_sec == 20
        assert sandbox.model_extra == {"network": {"mode": "none"}}
        assert sandbox.sandbox_files_uri == (tmp_path.resolve() / "environment").as_uri()
    history = (await handle.fetch_history()).events
    [input_payload] = await experiment_env.data_converter.decode(
        history[0].workflow_execution_started_event_attributes.input.payloads
    )
    assert "tasks" not in input_payload
    assert input_payload["dataset"] == {"uri": tmp_path.as_uri()}
    scheduled = {
        name: [
            event.event_id
            for event in history
            if event.HasField("activity_task_scheduled_event_attributes")
            and event.activity_task_scheduled_event_attributes.activity_type.name == name
        ]
        for name in (READ_DATASET_ACTIVITY, LOAD_DATASET_TASK_ACTIVITY, VALIDATE_EVAL_SUITE_ACTIVITY)
    }
    [read_manifest] = scheduled[READ_DATASET_ACTIVITY]
    [load_task] = scheduled[LOAD_DATASET_TASK_ACTIVITY]
    [validate_suite] = scheduled[VALIDATE_EVAL_SUITE_ACTIVITY]
    completed = {
        event.activity_task_completed_event_attributes.scheduled_event_id: event
        for event in history
        if event.HasField("activity_task_completed_event_attributes")
    }
    [manifest] = await experiment_env.data_converter.decode(
        completed[read_manifest].activity_task_completed_event_attributes.result.payloads
    )
    [task_ref] = manifest["tasks"]
    assert task_ref["uri"] == tmp_path.resolve().as_uri()
    [loaded] = await experiment_env.data_converter.decode(
        completed[load_task].activity_task_completed_event_attributes.result.payloads
    )
    assert loaded["instruction"] == "alpha"
    assert loaded["eval"]["suite"] == "ExperimentTestEvals"
    sandbox = loaded["environment"]
    assert sandbox["sandbox_id"] == "mine"
    assert sandbox["sandbox_files_uri"] == (tmp_path.resolve() / "environment").as_uri()
    assert completed[read_manifest].event_id < load_task
    assert completed[load_task].event_id < validate_suite
    assert completed[validate_suite].event_id < min(
        event.event_id
        for event in history
        if event.HasField("start_child_workflow_execution_initiated_event_attributes")
    )
