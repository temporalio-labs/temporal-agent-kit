"""Tests for scoring dataset tasks with their own tests, in a stand-in for the agent's sandbox."""

from __future__ import annotations

import asyncio
import json
import os
import re
import shutil
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path

import pytest
import pytest_asyncio
from pydantic import BaseModel
from temporalio import workflow
from temporalio.client import WorkflowFailureError
from temporalio.contrib.workflow_streams import WorkflowStream
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment
from temporalio.worker import Worker

with workflow.unsafe.imports_passed_through():
    from temporal_agent_kit import AgentWorkflowRunner, agent
    from temporal_agent_kit.agent_protocol import AgentConfig, ToolApprovalPolicy
    from temporal_agent_kit.evals import (
        AgentExperiment,
        AgentVariant,
        DatasetExperimentBuilder,
        DatasetRef,
        EvalSuiteInput,
        FolderDatasetLoader,
        RunTaskTests,
        TrialScored,
    )
    from temporal_agent_kit.evals.agent_experiment import _TrialTimeouts
    from temporal_agent_kit.evals.datasets import Task, TaskRef, VerifierTaskSettings
    from temporal_agent_kit.evals.task_test_activities import TaskTestActivities
    from temporal_agent_kit.plugin import AgentKitPlugin
    from temporal_agent_kit.sandbox import SandboxConfig


class Ask(BaseModel):
    """An instruction."""

    text: str


class Answer(BaseModel):
    """A reply."""

    text: str


class StartData(BaseModel):
    sandbox: SandboxConfig | None = None


@agent.defn
class TaskTestsAgent:
    @agent.init
    def __init__(self, config: AgentConfig, data: StartData | None = None) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            stream=WorkflowStream(),
            approval_policy_default=ToolApprovalPolicy.allow_tools([]),
        )

    @agent.accepts
    async def ask(self, message: Ask) -> Answer:
        """Do the task."""
        return Answer(text="done")


class LocalSandbox:
    """Runs a sandbox's commands on this machine, with ``/tests`` and ``/logs`` under ``root``."""

    def __init__(self, root: Path) -> None:
        self.root = root

    async def run(self, command: str, *, env: dict[str, str], timeout: timedelta) -> int:
        process = await asyncio.create_subprocess_exec(
            "/bin/sh",
            "-c",
            re.sub(r"(?<![^\s])/(tests|logs)\b", rf"{self.root}/\1", command),
            env={"PATH": os.environ["PATH"], "ROOT": str(self.root), **env},
        )
        try:
            return await process.wait()
        finally:
            if process.returncode is None:
                process.kill()

    async def upload(self, folder: Path, to: str) -> None:
        shutil.copytree(folder, f"{self.root}{to}", dirs_exist_ok=True)

    async def read_file(self, path: str) -> bytes | None:
        file = Path(f"{self.root}{path}")
        return file.read_bytes() if file.exists() else None


class Sandboxes:
    """One local sandbox for each trial, under ``root``."""

    def __init__(self, root: Path) -> None:
        self.root = root
        # The task files each trial's tests were opened with.
        self.opened: dict[str, list[str]] = {}
        self.failures = 0

    @asynccontextmanager
    async def open(self, trial_uuid: str, task_folder: Path) -> AsyncIterator[LocalSandbox]:
        if self.failures:
            self.failures -= 1
            raise ConnectionError("the sandbox provider is down")
        self.opened[trial_uuid] = sorted(
            str(path.relative_to(task_folder)) for path in task_folder.rglob("*") if path.is_file()
        )
        sandbox = LocalSandbox(self.root / trial_uuid)
        # What an agent with root could leave to pass its own tests.
        reports = sandbox.root / "logs" / "verifier"
        reports.mkdir(parents=True, exist_ok=True)
        (reports / "reward.json").write_text('{"reward": 1}')
        yield sandbox


@pytest.fixture
def sandboxes(tmp_path):
    return Sandboxes(tmp_path / "sandboxes")


@pytest_asyncio.fixture(loop_scope="module", scope="module")
async def temporal_env():
    async with await WorkflowEnvironment.start_local(plugins=[AgentKitPlugin()]) as env:
        yield env.client


def _script(tests: dict[str, str], reward: float) -> str:
    report = {"results": {"tests": [{"name": n, "status": s} for n, s in tests.items()]}}
    return (
        'echo run >> "$ROOT/runs"\n'
        f"echo '{json.dumps(report)}' > \"$ROOT/logs/verifier/ctrf.json\"\n"
        f'echo {reward} > "$ROOT/logs/verifier/reward.txt"\n'
        "echo SECRET\n"
    )


def _write_task(root: Path, name: str, script: str | None, settings: str = "") -> TaskRef:
    folder = root / name
    (folder / "environment").mkdir(parents=True)
    (folder / "instruction.md").write_text(f"Do {name}.")
    (folder / "task.toml").write_text(settings)
    if script is not None:
        (folder / "tests").mkdir()
        (folder / "tests" / "test.sh").write_text(f"#!/bin/sh\n{script}")
    return TaskRef(id=name, uri=folder.as_uri())


def _worker(client, queue: str, sandboxes: Sandboxes) -> Worker:
    return Worker(
        client,
        task_queue=queue,
        workflows=[TaskTestsAgent, RunTaskTests],
        plugins=[
            AgentKitPlugin(
                evaluators=RunTaskTests.evaluators,
                dataset_loader=FolderDatasetLoader(),
                open_agent_sandbox=sandboxes.open,
            )
        ],
    )


async def _run_experiment(client, root: Path, queue: str):
    request = (
        DatasetExperimentBuilder(
            DatasetRef(uri=root.as_uri()),
            agent=TaskTestsAgent,
            handler=TaskTestsAgent.ask,
            agent_task_queue=queue,
            default_eval_suite=RunTaskTests,
        )
        .variant(AgentVariant(id="baseline"))
        .build()
    )
    async with asyncio.timeout(40):
        return await client.execute_workflow(
            AgentExperiment.run, request, id=queue, task_queue=queue
        )


def _checks(result) -> dict[str, tuple[str, object]]:
    return {
        name.removeprefix("task_test_score/"): (
            check.outcome.value,
            check.result.reasoning if check.result.value is None else check.result.value,
        )
        for name, check in result.checks.items()
    }


@pytest.mark.asyncio(loop_scope="module")
async def test_one_suite_scores_each_task_with_its_own_tests(temporal_env, tmp_path, sandboxes):
    client = temporal_env
    dataset = tmp_path / "dataset"
    _write_task(dataset, "passes", _script({"total": "passed", "windows": "skipped"}, 1))
    _write_task(dataset, "fails", _script({"total": "passed", "refund": "failed"}, 0))
    _write_task(dataset, "allows-a-failure", _script({"total": "passed", "extra": "failed"}, 1))
    _write_task(dataset, "breaks", "exit 3\n")
    _write_task(
        dataset,
        "reads-its-env",
        'echo "$REWARD" > "$ROOT/logs/verifier/reward.txt"\n',
        '[verifier]\ntimeout_sec = 30\n[verifier.env]\nREWARD = "0.5"\n',
    )

    async with _worker(client, "task-tests", sandboxes):
        experiment = await _run_experiment(client, dataset, "task-tests")

    results = {}
    for trial in experiment.trials:
        assert isinstance(trial.outcome, TrialScored), trial.outcome
        results[trial.trial.task_id] = trial.outcome.result
    assert {task_id: (result.verdict, _checks(result)) for task_id, result in results.items()} == {
        "passes": (
            "pass",
            {
                "reward": ("pass", 1),
                "total": ("pass", 1),
                "windows": ("skipped", "Skipped by the task's tests"),
            },
        ),
        "fails": ("fail", {"reward": ("fail", 0), "total": ("pass", 1), "refund": ("fail", 0)}),
        "allows-a-failure": (
            "fail",
            {"reward": ("pass", 1), "total": ("pass", 1), "extra": ("fail", 0)},
        ),
        "breaks": (
            "incomplete",
            {
                "task_test_score": (
                    "error", "TaskTestsFailed: test.sh left no reward (exit code 3)"
                )
            },
        ),
        "reads-its-env": ("fail", {"reward": ("fail", 0.5)}),
    }

    for trial in experiment.trials:
        trial_uuid, task_id = trial.trial.trial_uuid, trial.trial.task_id
        assert sandboxes.opened[trial_uuid] == ["task.toml", "tests/test.sh"]
        sandbox = sandboxes.root / trial_uuid
        if task_id in {"passes", "fails", "allows-a-failure"}:
            assert (sandbox / "runs").read_text() == "run\n"
            # What the tests print stays in the sandbox.
            assert (sandbox / "logs" / "verifier" / "output.txt").read_text() == "SECRET\n"
        assert "SECRET" not in trial.outcome.result.model_dump_json()
        history = await client.get_workflow_handle(trial.outcome.agent.workflow_id).fetch_history()
        start = history.events[0].workflow_execution_started_event_attributes.input
        text = b"".join(payload.data for payload in start.payloads).decode()
        assert trial_uuid in text
        assert "task_ref" not in text and "/tests" not in text


@pytest.mark.asyncio(loop_scope="module")
async def test_a_task_without_tests_fails_the_experiment_before_a_trial(
    temporal_env, tmp_path, sandboxes
):
    dataset = tmp_path / "dataset"
    _write_task(dataset, "has-tests", _script({"total": "passed"}, 1))
    _write_task(dataset, "no-tests", None, '[eval.params]\nlimit = 1\n')

    async with _worker(temporal_env, "no-task-tests", sandboxes):
        with pytest.raises(WorkflowFailureError) as error:
            await _run_experiment(temporal_env, dataset, "no-task-tests")

    assert isinstance(error.value.cause, ApplicationError)
    assert error.value.cause.message == (
        "1 of 2 tasks cannot run\n"
        "Task 'no-tests': eval suite 'RunTaskTests': runs the task's tests, and it has no "
        "tests/test.sh; limit: Extra inputs are not permitted"
    )
    assert sandboxes.opened == {}


@pytest.mark.asyncio(loop_scope="module")
async def test_opening_the_sandbox_is_retried_and_a_turn_without_a_task_is_an_error(
    temporal_env, tmp_path, sandboxes
):
    client = temporal_env
    dataset = tmp_path / "dataset"
    _write_task(dataset, "only", _script({"total": "passed"}, 1))
    sandboxes.failures = 1

    async with _worker(client, "retried-task-tests", sandboxes):
        experiment = await _run_experiment(client, dataset, "retried-task-tests")
        [trial] = experiment.trials
        assert trial.outcome.result.verdict == "pass"

        without_task = await client.execute_workflow(
            RunTaskTests.run,
            EvalSuiteInput(source=trial.outcome.result.source),
            id="task-tests-without-a-task",
            task_queue="retried-task-tests",
        )

    assert without_task.verdict == "incomplete"
    assert _checks(without_task) == {
        "task_test_score": ("error", "ValueError: this suite needs a dataset task")
    }


async def _run_activity(ref: TaskRef, open_sandbox):
    activities = TaskTestActivities(FolderDatasetLoader(), open_sandbox)
    return await ActivityEnvironment().run(activities.run, ref, "trial")


@pytest.mark.parametrize(
    ("script", "settings", "message"),
    [
        (None, "", "No such file or directory"),
        ("", '[verifier.env]\nTOKEN = "${API_KEY}"\n', r"\[verifier.env\] TOKEN takes its value"),
        ("", "[verifier.env]\nPORT = 80\n", "verifier.env.PORT: Input should be a valid string"),
    ],
)
async def test_a_task_whose_tests_cannot_run_never_opens_a_sandbox(
    tmp_path, sandboxes, script, settings, message
):
    ref = _write_task(tmp_path / "dataset", "task", script, settings)

    with pytest.raises(ApplicationError, match=message) as error:
        await _run_activity(ref, sandboxes.open)

    assert error.value.type == "InvalidTaskTests"
    assert error.value.non_retryable
    assert sandboxes.opened == {}


async def test_a_script_past_the_tasks_timeout_is_an_error(tmp_path, sandboxes):
    ref = _write_task(
        tmp_path / "dataset",
        "slow",
        f"{_script({'total': 'passed'}, 1)}exec sleep 30\n",
        "[verifier]\ntimeout_sec = 0.5\n",
    )

    with pytest.raises(ApplicationError) as error:
        await _run_activity(ref, sandboxes.open)

    assert error.value.message == "test.sh exceeded its 0.5s timeout"
    assert error.value.non_retryable


async def test_a_script_that_started_is_never_run_again(tmp_path, sandboxes):
    ref = _write_task(tmp_path / "dataset", "task", _script({"total": "passed"}, 1))
    lost = True

    class LosesItsWorker(LocalSandbox):
        async def read_file(self, path):
            if lost:
                raise asyncio.CancelledError
            return await super().read_file(path)

    @asynccontextmanager
    async def open_sandbox(trial_uuid, task_folder):
        async with sandboxes.open(trial_uuid, task_folder) as sandbox:
            yield LosesItsWorker(sandbox.root)

    with pytest.raises(asyncio.CancelledError):
        await _run_activity(ref, open_sandbox)
    lost = False
    with pytest.raises(ApplicationError, match="only run once") as error:
        await _run_activity(ref, open_sandbox)

    assert error.value.non_retryable
    assert (sandboxes.root / "trial" / "runs").read_text() == "run\n"


async def test_a_failure_is_retryable_only_until_the_script_starts(tmp_path, sandboxes):
    ref = _write_task(tmp_path / "dataset", "task", _script({"total": "passed"}, 1))

    class BreaksAt(LocalSandbox):
        async def upload(self, folder, to):
            if step == "upload":
                raise ConnectionError("lost the sandbox")
            await super().upload(folder, to)

        async def read_file(self, path):
            raise ConnectionError("lost the sandbox")

    @asynccontextmanager
    async def open_sandbox(trial_uuid, task_folder):
        async with sandboxes.open(trial_uuid, task_folder) as sandbox:
            yield BreaksAt(sandbox.root)

    step = "upload"
    with pytest.raises(ConnectionError):
        await _run_activity(ref, open_sandbox)
    step = "read"
    with pytest.raises(ApplicationError, match="ConnectionError: lost the sandbox") as error:
        await _run_activity(ref, open_sandbox)
    assert error.value.non_retryable


async def test_a_reward_kit_task_is_expected_to_list_its_tests(tmp_path, sandboxes):
    ref = _write_task(
        tmp_path / "dataset",
        "task",
        'uvx harbor-rewardkit@0.1 /tests 2>/dev/null || echo 0 > "$ROOT/logs/verifier/reward.txt"\n',
    )
    sandboxes_path = {"PATH": "/bin:/usr/bin"}

    class WithoutReward(LocalSandbox):
        async def run(self, command, *, env, timeout):
            return await super().run(command, env={**env, **sandboxes_path}, timeout=timeout)

    @asynccontextmanager
    async def open_sandbox(trial_uuid, task_folder):
        async with sandboxes.open(trial_uuid, task_folder) as sandbox:
            yield WithoutReward(sandbox.root)

    with pytest.raises(ApplicationError, match="left no list of its tests, and its reward is below"):
        await _run_activity(ref, open_sandbox)


def test_a_task_with_tests_gets_time_to_set_them_up():
    task = Task(id="t", instruction="Go.", verifier=VerifierTaskSettings(timeout_sec=60.0))

    assert _TrialTimeouts.of(100, task).eval == timedelta(seconds=60)
    with_tests = _TrialTimeouts.of(100, task.model_copy(update={"has_tests": True}))
    assert with_tests.eval == timedelta(seconds=360)
    assert with_tests.trial == timedelta(seconds=460)


def test_the_plugin_requires_what_running_tests_needs(sandboxes):
    class WithoutDownload:
        async def read_dataset(self, ref): ...

        async def load_task(self, ref): ...

    for loader in (None, WithoutDownload()):
        with pytest.raises(TypeError, match="requires a dataset_loader with a download_task"):
            AgentKitPlugin(dataset_loader=loader, open_agent_sandbox=sandboxes.open)
