import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

from examples.terminal_bench import modal_sandbox, run
from temporal_agent_kit.evals import TRIAL_UUID, DatasetRef, FolderDatasetLoader, TrialScored
from temporalio import activity
from temporalio.client import WorkflowExecutionStatus
from tests.ai_sdks.claude_agent_sdk._helpers import (
    MockAnthropic,
    call_tools_then_reply,
    tool_use,
)


def test_build_uses_the_pinned_task_and_infers_its_handler_input():
    experiment = run.build_experiment()
    assert experiment.tasks is None
    assert experiment.dataset is not None
    assert experiment.dataset.ref == run.CARGO_FLIGHT_DISPATCH
    assert experiment.dataset.handler == "solve"
    assert experiment.dataset.instruction_field == "instructions"
    assert set(experiment.dataset.payload_schema["properties"]) == {"instructions"}
    assert all(
        variant.start_data is not None
        and variant.start_data["sandbox_id"] == TRIAL_UUID
        for variant in experiment.variants
    )


async def test_model_tools_and_the_grader_share_one_sandbox_per_trial(
    tmp_path, monkeypatch
):
    task = tmp_path / "cargo-flight-dispatch"
    task.mkdir()
    (task / "instruction.md").write_text("Fix the flight plan.")
    environment = task / "environment"
    environment.mkdir()
    dockerfile = environment / "Dockerfile"
    dockerfile.write_text("FROM python:3.13-slim\n")
    (task / "task.toml").write_text(
        '[task]\nname = "terminal-bench/cargo-flight-dispatch"\n'
        '[environment]\ncpus = 2\nmemory_mb = 4096\nbuild_timeout_sec = 20\n'
        'workdir = "/app"\n[agent]\ntimeout_sec = 60\n[verifier]\ntimeout_sec = 30\n'
    )
    sandboxes = {}
    image = object()

    def from_dockerfile(path, *, context_dir):
        assert path == dockerfile
        assert context_dir == environment
        return image

    async def create(**kwargs):
        info = activity.info()
        name = kwargs["name"]
        assert UUID(name).version == 4
        assert name not in sandboxes
        assert kwargs["image"] is image
        assert kwargs["timeout"] >= 20 + 60 + 30
        assert kwargs["workdir"] == "/app"
        assert kwargs["cpu"] == 2
        assert kwargs["memory"] == 4096
        sandbox = SimpleNamespace(
            id=name,
            workflow_id=info.workflow_id,
            run_id=info.workflow_run_id,
            commands=[],
            terminate=SimpleNamespace(aio=AsyncMock()),
        )
        sandboxes[name] = sandbox
        return sandbox

    async def attach(name):
        return sandboxes[name]

    async def shell(sandbox, *args, timeout, stdin=None, workdir=None):
        if args[0] == "/bin/sh":
            assert timeout == 120
            assert workdir == "/app"
            sandbox.commands.append("tool")
            return 0, "submission wrote the file", ""

        assert args[:3] == ("python", "-I", "-c")
        assert stdin is not None
        data = json.loads(stdin)
        assert "test_optimal_route_order" in data["checks"]
        assert set(data["data"]) == {
            "aircraft.json",
            "airports.json",
            "manifest.json",
            "weather.json",
        }
        hub = activity.client().get_workflow_handle(
            sandbox.workflow_id, run_id=sandbox.run_id
        )
        assert (await hub.describe()).status == WorkflowExecutionStatus.COMPLETED
        assert sandbox.commands == ["tool"]
        sandbox.commands.append("grade")
        return (
            (0, "checks passed", "")
            if len(sandboxes) == 1
            else (1, "checks failed", "planner error")
        )

    monkeypatch.setattr(modal_sandbox.modal.Image, "from_dockerfile", from_dockerfile)
    monkeypatch.setattr(
        modal_sandbox.modal.App, "lookup", SimpleNamespace(aio=AsyncMock())
    )
    monkeypatch.setattr(
        modal_sandbox.modal.Sandbox, "create", SimpleNamespace(aio=create)
    )
    monkeypatch.setattr(modal_sandbox, "get_sandbox", attach)
    monkeypatch.setattr(modal_sandbox, "run_command", shell)

    models = ("claude-first", "claude-second")
    request = run.build_experiment(models, dataset=DatasetRef(task.as_uri()))
    respond = call_tools_then_reply(
        tool_use("toolu_cargo", "run_command", {"command": "python /app/dispatch.py"})
    )
    async with MockAnthropic(respond) as api:
        monkeypatch.setenv("ANTHROPIC_API_KEY", "test-key")
        monkeypatch.delenv("ANTHROPIC_AUTH_TOKEN", raising=False)
        monkeypatch.setenv("ANTHROPIC_BASE_URL", api.url)
        result = await asyncio.wait_for(
            run.run_experiment(request, loader=FolderDatasetLoader()), timeout=45
        )

    assert result.dataset is not None
    assert result.dataset.ref == DatasetRef(task.as_uri())
    assert {request["model"] for request in api.requests} == set(models)
    assert len(sandboxes) == 2
    for trial, verdict, reward, (sandbox_id, sandbox) in zip(
        result.trials, ("pass", "fail"), (1.0, 0.0), sandboxes.items(), strict=True
    ):
        assert isinstance(trial.outcome, TrialScored), trial.model_dump()
        assert trial.outcome.result.verdict == verdict, (
            trial.outcome.result.model_dump_json(indent=2)
        )
        check = trial.outcome.result.checks["grade_cargo_flight_dispatch"]
        assert check.result.value == reward
        assert check.criterion.value == 1
        if verdict == "fail":
            assert "planner error" in check.result.reasoning
        assert trial.trial.trial_uuid == sandbox_id
        assert sandbox.commands == ["tool", "grade"]
        sandbox.terminate.aio.assert_awaited_once()
