"""Integration tests for experiments that run a dataset's tasks."""

from __future__ import annotations

import asyncio
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pytest
import pytest_asyncio
from pydantic import AliasPath, BaseModel, ConfigDict, Field, JsonValue, StrictInt
from temporalio import activity, workflow
from temporalio.client import WithStartWorkflowOperation, WorkflowFailureError
from temporalio.common import RetryPolicy, WorkflowIDConflictPolicy
from temporalio.contrib.workflow_streams import WorkflowStream, WorkflowStreamClient
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import UnsandboxedWorkflowRunner, Worker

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
        EXPERIMENT_EVENTS_TOPIC,
        EXPERIMENT_MEMO,
        STOP_EXPERIMENT_UPDATE,
        TRIAL_UUID,
        AgentExperiment,
        AgentExperimentResult,
        AgentVariant,
        AtMost,
        Check,
        Custom,
        DatasetExperimentBuilder,
        DatasetIdentity,
        DatasetRef,
        EvalSuite,
        EvalSuiteParams,
        EvaluatorInput,
        EvaluatorResult,
        ExperimentEvent,
        ExperimentSummary,
        FolderDatasetLoader,
        StopExperimentAck,
        StopExperimentRequest,
        TrialAgentFailed,
        TrialEvalFailed,
        TrialScored,
        TrialUnsupported,
        WorkflowExecution,
    )
    from temporal_agent_kit.evals.agent_experiment import AgentExperimentInput, DatasetTasks
    from temporal_agent_kit.evals.dataset_activities import (
        LOAD_DATASET_TASK_ACTIVITY,
        READ_DATASET_ACTIVITY,
    )
    from temporal_agent_kit.evals.datasets import DatasetManifest, Task, TaskRef
    from temporal_agent_kit.evals.eval_suite_activities import VALIDATE_EVAL_SUITE_ACTIVITY
    from temporal_agent_kit.plugin import AgentKitPlugin
    from temporal_agent_kit.sandbox import SandboxConfig, UnsupportedSandbox


MODEL = "gpt-4o-mini"
CALL_USAGE = TokenUsage(input_tokens=1_000, cached_tokens=200, output_tokens=500)


class Settings(BaseModel):
    suffix: str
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


class ReplyLimit(EvalSuiteParams):
    max_replies: StrictInt = 1


@agent.eval_suite_defn
class ParameterizedEvals(EvalSuite[ReplyLimit]):
    checks = (Check(count_replies, criterion=AtMost(ReplyLimit.max_replies)),)


# One time-skipping server and the agent's worker for the whole module: starting a server takes about
# a second. Every test that uses it runs on the module's event loop.
@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def experiment_env():
    async with await WorkflowEnvironment.start_time_skipping(plugins=[AgentKitPlugin()]) as env:
        async with Worker(
            env.client,
            task_queue="experiment-agents",
            workflows=[ExperimentTestAgent],
            activities=[validate_test_sandbox],
            workflow_runner=UnsandboxedWorkflowRunner(),
        ):
            yield env.client


def _types(events: list[ExperimentEvent]) -> list[str]:
    return [event.event.type for event in events]


async def _read_events(client, workflow_id: str) -> list[ExperimentEvent]:
    """The events of an experiment that has closed."""
    stream = WorkflowStreamClient.create(client, workflow_id)
    async with asyncio.timeout(20):
        return [
            item.data
            async for item in stream.subscribe(
                EXPERIMENT_EVENTS_TOPIC, result_type=ExperimentEvent, poll_cooldown=timedelta(0)
            )
        ]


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


async def _agent_start(client, agent_execution: WorkflowExecution) -> tuple[timedelta, dict]:
    """The execution timeout and start data an experiment started a trial's agent with."""
    history = await client.get_workflow_handle(
        agent_execution.workflow_id, run_id=agent_execution.run_id
    ).fetch_history()
    started = history.events[0].workflow_execution_started_event_attributes
    [_, start_data] = await client.data_converter.decode(started.input.payloads)
    return started.workflow_execution_timeout.ToTimedelta(), start_data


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


def test_dataset_builder_sends_the_dataset_with_how_to_run_its_tasks():
    request = _dataset_request("file:///tasks", load_timeout_seconds=30)
    assert request.tasks == DatasetTasks(
        dataset=DatasetRef(uri="file:///tasks"),
        handler="reply_to_prompt",
        instruction_field="text",
        init_data_fields=["suffix", "sandbox_id", "sandbox"],
        load_timeout_seconds=30,
    )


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
    tasks = _dataset_request("file:///tasks", handler=handler).tasks
    assert isinstance(tasks, DatasetTasks)
    assert tasks.instruction_field == key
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
    assert isinstance(request.tasks, DatasetTasks)
    assert request.tasks.init_data_fields == []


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
    tasks = _dataset_request(
        "file:///tasks", agent=AliasedSettingsAgent, handler=AliasedSettingsAgent.ask
    ).tasks
    assert isinstance(tasks, DatasetTasks)
    assert tasks.init_data_fields == ["plain", "persona"]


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
    assert _types(events) == ["experiment_preparing"]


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
        _, start_data = await _agent_start(experiment_env, trial.outcome.agent)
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
    assert isinstance(request.tasks, DatasetTasks)
    request.tasks.init_data_fields.remove("sandbox")
    queue = "dataset-no-sandbox-field"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals):
        result = await _run_dataset(experiment_env, request, queue)

    [trial] = result.trials
    assert isinstance(trial.outcome, TrialScored)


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
async def test_a_task_the_agent_refuses_is_unsupported_without_stopping_the_others(
    experiment_env, tmp_path
):
    _write_dataset(
        tmp_path,
        {
            "refused-by-activity": ("alpha", "[environment]\ngpus = 1\n"),
            "refused-by-setup": ("alpha", "[environment]\nmemory_mb = 16384\n"),
            "valid": ("alpha", ""),
        },
    )
    (tmp_path / "refused-by-activity" / "environment").mkdir()
    (tmp_path / "refused-by-activity" / "environment" / "compose.yaml").write_text(
        "services:\n  app:\n    image: alpine\n", encoding="utf-8"
    )
    queue = "dataset-unsupported"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals):
        result = await _run_dataset(experiment_env, _dataset_request(tmp_path.as_uri()), queue)

    outcomes = {trial.trial.task_id: trial.outcome for trial in result.trials}
    by_activity = outcomes["refused-by-activity"]
    assert isinstance(by_activity, TrialUnsupported)
    assert by_activity.reason == "needs a GPU in a Compose service"
    by_setup = outcomes["refused-by-setup"]
    assert isinstance(by_setup, TrialUnsupported)
    assert by_setup.reason == "needs more than 8 GB of memory"
    assert isinstance(outcomes["valid"], TrialScored)


@pytest.mark.asyncio(loop_scope="module")
async def test_an_unsupported_trial_ends_without_a_trial_agent_ended_event(experiment_env, tmp_path):
    _write_dataset(tmp_path, {"memory": ("alpha", "[environment]\nmemory_mb = 16384\n")})
    queue = "dataset-unsupported-events"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals):
        await _run_dataset(experiment_env, _dataset_request(tmp_path.as_uri()), queue)
        events = await _read_events(experiment_env, queue)

    assert _types(events) == [
        "experiment_preparing",
        "experiment_started",
        "trial_agent_started",
        "trial_ended",
        "experiment_ended",
    ]


@pytest.mark.asyncio(loop_scope="module")
async def test_an_instruction_the_handler_rejects_fails_the_agent(experiment_env, tmp_path):
    # Prompt.text takes at least five characters.
    _write_dataset(tmp_path, {"short": ("no", "")})
    queue = "dataset-rejected-instruction"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals):
        result = await _run_dataset(experiment_env, _dataset_request(tmp_path.as_uri()), queue)

    [trial] = result.trials
    assert isinstance(trial.outcome, TrialAgentFailed)
    assert trial.outcome.error.startswith(
        "MalformedMessage: Payload for function 'reply_to_prompt'"
    )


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
    assert isinstance(outcomes["suite"], TrialEvalFailed)
    assert outcomes["suite"].error == "Eval suite exceeded its 4s timeout"


@pytest.mark.asyncio(loop_scope="module")
async def test_a_setup_activity_that_times_out_is_not_reported_as_the_agents_timeout(
    experiment_env, tmp_path
):
    _write_dataset(tmp_path, {"sandbox": ("alpha", '[environment]\ndocker_image = "stuck"\n')})
    queue = "dataset-stuck-sandbox"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals):
        result = await _run_dataset(experiment_env, _dataset_request(tmp_path.as_uri()), queue)

    [trial] = result.trials
    assert isinstance(trial.outcome, TrialAgentFailed)
    assert trial.outcome.error.startswith("TimeoutError: ")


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
    queue = "dataset-unused-queue"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals):
        message = await _preparation_failure(experiment_env, request, queue)

    assert message == "eval_task_queues names suites no task uses: RemoteQueueEvals"


@pytest.mark.asyncio(loop_scope="module")
async def test_an_unused_suite_queue_is_not_reported_when_a_task_failed_to_load(
    experiment_env, tmp_path
):
    # The broken task may be the one that uses the suite.
    _write_dataset(tmp_path, {"broken": ("alpha", "[eval]\nsuite = false\n")})
    request = _dataset_request(tmp_path.as_uri())
    request.eval_task_queues["RemoteQueueEvals"] = "remote-evals"
    queue = "dataset-broken-queue"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals):
        message = await _preparation_failure(experiment_env, request, queue)

    assert message.startswith("1 of 1 tasks cannot run\nTask 'broken': ")
    assert "eval_task_queues" not in message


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


@pytest.mark.asyncio(loop_scope="module")
async def test_a_worker_without_a_dataset_loader_says_how_to_give_it_one(experiment_env):
    queue = "dataset-no-loader"
    async with Worker(
        experiment_env,
        task_queue=queue,
        workflows=[AgentExperiment],
        workflow_runner=UnsandboxedWorkflowRunner(),
        plugins=[AgentKitPlugin()],
    ):
        message = await _preparation_failure(
            experiment_env, _dataset_request("file:///tasks"), queue
        )

    assert message == (
        "this worker has no dataset loader to read file:///tasks with: "
        "pass one to its plugin, AgentKitPlugin(dataset_loader=...)"
    )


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
        _suite: str, _params: dict[str, dict[str, JsonValue] | None]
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
        "experiment_preparing",
        "experiment_stopping",
        "experiment_ended",
    ]


@pytest.mark.asyncio(loop_scope="module")
async def test_the_result_and_memo_name_the_dataset_that_ran(experiment_env, tmp_path):
    _write_dataset(tmp_path, {"first": ("alpha", ""), "second": ("alpha", "")})
    (tmp_path / "dataset.toml").write_text(
        '[dataset]\nname = "support"\nversion = "1"\n', encoding="utf-8"
    )
    queue = "dataset-identity"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals):
        result = await _run_dataset(experiment_env, _dataset_request(tmp_path.as_uri()), queue)
        description = await experiment_env.get_workflow_handle(queue).describe()

    identity = DatasetIdentity(
        uri=tmp_path.as_uri(), name="support", version="1", source_revision=None
    )
    assert result.dataset == identity
    assert await description.memo_value(
        EXPERIMENT_MEMO, type_hint=ExperimentSummary
    ) == ExperimentSummary(
        agent="ExperimentTestAgent",
        dataset=identity,
        eval_suite="ExperimentTestEvals",
        tasks=2,
        variants=1,
        repetitions=1,
    )


@pytest.mark.asyncio(loop_scope="module")
async def test_a_tasks_own_suite_scores_it_instead_of_the_default(experiment_env, tmp_path):
    _write_dataset(tmp_path, {"own": ("alpha", '[eval]\nsuite = "ParameterizedEvals"\n')})
    queue = "dataset-own-suite"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals, ParameterizedEvals):
        result = await _run_dataset(
            experiment_env,
            _dataset_request(tmp_path.as_uri(), default_eval_suite=ExperimentTestEvals),
            queue,
        )

    [trial] = result.trials
    assert isinstance(trial.outcome, TrialScored)
    # Only ParameterizedEvals has params, and only ExperimentTestEvals observes the reply.
    assert trial.outcome.result.params == {"max_replies": 1}
    assert trial.outcome.result.observations == {}


@pytest.mark.asyncio(loop_scope="module")
async def test_an_agent_is_given_its_tasks_environment_as_its_sandbox(experiment_env, tmp_path):
    _write_dataset(
        tmp_path,
        {
            "sandboxed": (
                "alpha",
                '[environment]\ndocker_image = "alpine"\ncpus = 2\nnetwork = { mode = "none" }\n'
                'sandbox_id = "replaced"\n',
            )
        },
    )
    environment = tmp_path / "sandboxed" / "environment"
    environment.mkdir()
    queue = "dataset-sandbox"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals):
        result = await _run_dataset(experiment_env, _dataset_request(tmp_path.as_uri()), queue)

    [trial] = result.trials
    assert isinstance(trial.outcome, TrialScored)
    _, start_data = await _agent_start(experiment_env, trial.outcome.agent)
    assert start_data["sandbox"] == {
        "sandbox_id": trial.trial.trial_uuid,
        "docker_image": "alpine",
        "sandbox_files_uri": environment.resolve().as_uri(),
        "cpus": 2,
        "network": {"mode": "none"},
    }


@pytest.mark.asyncio(loop_scope="module")
async def test_an_agents_execution_timeout_covers_its_build_run_and_close(experiment_env, tmp_path):
    _write_dataset(
        tmp_path,
        {
            "limited": (
                "alpha",
                "[environment]\nbuild_timeout_sec = 20\n[agent]\ntimeout_sec = 30\n",
            )
        },
    )
    queue = "dataset-execution-timeout"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals):
        result = await _run_dataset(experiment_env, _dataset_request(tmp_path.as_uri()), queue)

    [trial] = result.trials
    assert isinstance(trial.outcome, TrialScored)
    execution_timeout, _ = await _agent_start(experiment_env, trial.outcome.agent)
    # 20s to build the sandbox, 30s to run, and 5s to close.
    assert execution_timeout == timedelta(seconds=55)


@pytest.mark.asyncio(loop_scope="module")
async def test_a_task_is_loaded_and_checked_once_before_all_its_trials(experiment_env, tmp_path):
    _write_dataset(tmp_path, {"only": ("alpha", "")})
    queue = "dataset-loaded-once"
    async with _dataset_worker(experiment_env, queue, ExperimentTestEvals):
        result = await _run_dataset(
            experiment_env, _dataset_request(tmp_path.as_uri(), repetitions=2), queue
        )
    assert len(result.trials) == 2

    # How often and in what order the steps ran is the behavior here, so the test reads history.
    steps = []
    async for event in experiment_env.get_workflow_handle(queue).fetch_history_events():
        if event.HasField("activity_task_scheduled_event_attributes"):
            steps.append(event.activity_task_scheduled_event_attributes.activity_type.name)
        elif event.HasField("start_child_workflow_execution_initiated_event_attributes"):
            steps.append("trial")
    assert steps[:4] == [
        READ_DATASET_ACTIVITY,
        LOAD_DATASET_TASK_ACTIVITY,
        VALIDATE_EVAL_SUITE_ACTIVITY,
        "trial",
    ]
    assert steps.count(LOAD_DATASET_TASK_ACTIVITY) == 1
    assert steps.count(VALIDATE_EVAL_SUITE_ACTIVITY) == 1
