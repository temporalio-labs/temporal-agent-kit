"""Run a dataset task's own tests in the sandbox its trial's agent used."""

import asyncio
import tomllib
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Protocol

from pydantic import BaseModel, JsonValue
from temporalio import activity
from temporalio.exceptions import ApplicationError

from temporal_agent_kit.evals.dataset_activities import _INVALID, _task_ref_type
from temporal_agent_kit.evals.datasets import TaskRef, TaskTestsLoader, VerifierTaskSettings
from temporal_agent_kit.evals.eval_workflow import _error_message
from temporal_agent_kit.evals.task_test_reports import (
    TASK_TEST_REPORTS,
    TaskTestScore,
    read_task_test_reports,
)

__all__ = ["AgentSandbox", "OpenAgentSandbox"]

RUN_TASK_TESTS_ACTIVITY = "agentkit.eval.run_task_tests"
"""The Activity ``run_task_tests`` starts, on the suite's task queue, to run a task's ``test.sh`` in
the sandbox its trial's agent used."""

_TESTS = "/tests"
_REPORTS = "/logs/verifier"
_DEFAULT_TIMEOUT_SECONDS = 600  # Harbor's.
_HEARTBEAT_SECONDS = 10
# What a task that reports its tests has somewhere in ``tests/``. Reward Kit writes its report
# without the task naming the file.
_REPORT_MENTIONS = tuple(name.encode() for name in (*TASK_TEST_REPORTS, "rewardkit"))


class AgentSandbox(Protocol):
    """What ``RunTaskTests`` needs of the sandbox a trial's agent used."""

    async def run(self, command: str, *, env: dict[str, str], timeout: timedelta) -> int:
        """Run a shell command as root, in the sandbox's default working directory, and return its
        exit code. Raise ``TimeoutError`` past ``timeout``."""
        ...

    async def upload(self, folder: Path, to: str) -> None:
        """Copy what ``folder`` holds into the sandbox folder ``to``, which exists, with each file's
        permissions."""
        ...

    async def read_file(self, path: str) -> bytes | None:
        """A sandbox file's contents, or ``None`` when there is no such file."""
        ...


OpenAgentSandbox = Callable[[str, Path], AbstractAsyncContextManager[AgentSandbox]]
"""Opens the sandbox a trial's agent used, from the trial's UUID and a folder holding the task's
``task.toml`` and ``tests/``."""


class _Verifier(VerifierTaskSettings):
    env: dict[str, str] = {}


class _TaskToml(BaseModel):
    verifier: _Verifier = _Verifier()


class TaskTestActivities:
    """The Activity that runs tasks' tests, with one worker's loader and sandboxes."""

    def __init__(self, loader: TaskTestsLoader[Any], open_sandbox: OpenAgentSandbox) -> None:
        self._loader = loader
        self._open_sandbox = open_sandbox
        self._task_ref = _task_ref_type(loader.download_task)

    @activity.defn(name=RUN_TASK_TESTS_ACTIVITY)
    async def run(self, ref: TaskRef[JsonValue], trial_uuid: str) -> dict[str, TaskTestScore]:
        async def heartbeat() -> None:
            while True:
                activity.heartbeat()
                await asyncio.sleep(_HEARTBEAT_SECONDS)

        heartbeats = asyncio.create_task(heartbeat())
        try:
            with TemporaryDirectory(prefix="agent-kit-task-") as name:
                return await self._run(ref, trial_uuid, Path(name))
        finally:
            heartbeats.cancel()

    async def _run(
        self, ref: TaskRef[JsonValue], trial_uuid: str, folder: Path
    ) -> dict[str, TaskTestScore]:
        try:
            await self._loader.download_task(
                self._task_ref.validate_json(ref.model_dump_json()), folder
            )
            verifier, expects_tests = await asyncio.to_thread(_read_task, folder)
        except _INVALID as exc:
            raise ApplicationError(str(exc), type="InvalidTaskTests", non_retryable=True) from exc

        limit = verifier.timeout_sec or _DEFAULT_TIMEOUT_SECONDS
        info = activity.info()
        # Made in the sandbox as the script starts, so that a retry after a lost worker finds it.
        started_marker = f"/logs/.agent-kit-{info.workflow_run_id}-{info.activity_id}"
        started = False
        try:
            async with self._open_sandbox(trial_uuid, folder) as sandbox:

                async def run(command: str) -> int:
                    return await sandbox.run(command, env={}, timeout=timedelta(minutes=2))

                if await run(f"test -e {started_marker}") == 0:
                    raise ApplicationError(
                        "an earlier attempt started test.sh, which is only run once",
                        type="TaskTestsInterrupted",
                        non_retryable=True,
                    )
                # The agent may have left files of its own, such as a reward.
                exit_code = await run(
                    f"rm -rf {_TESTS} {_REPORTS} && mkdir -p {_TESTS} {_REPORTS}"
                )
                if exit_code != 0:
                    raise RuntimeError(
                        f"could not empty {_TESTS} and {_REPORTS} (exit code {exit_code})"
                    )
                await sandbox.upload(folder / "tests", _TESTS)

                started = True
                try:
                    async with asyncio.timeout(limit):
                        exit_code = await sandbox.run(
                            f"mkdir {started_marker} && chmod +x {_TESTS}/test.sh && "
                            f"{_TESTS}/test.sh > {_REPORTS}/output.txt 2>&1",
                            env=verifier.env,
                            timeout=timedelta(seconds=limit),
                        )
                except TimeoutError:
                    raise ValueError(f"test.sh exceeded its {limit:g}s timeout") from None
                files = {}
                for name in ("reward.json", "reward.txt", *TASK_TEST_REPORTS):
                    contents = await sandbox.read_file(f"{_REPORTS}/{name}")
                    if contents is not None:
                        files[name] = contents
                return read_task_test_reports(
                    files, exit_code=exit_code, expects_tests=expects_tests
                )
        except Exception as exc:
            # A second run could see what the first one changed.
            if not started:
                raise
            message = str(exc) if isinstance(exc, ValueError) else _error_message(exc)
            raise ApplicationError(message, type="TaskTestsFailed", non_retryable=True) from exc


def _read_task(folder: Path) -> tuple[_Verifier, bool]:
    """The task's ``[verifier]`` table, and whether its tests write a report that lists them."""
    if not (folder / "tests" / "test.sh").is_file():
        raise ValueError("tests/test.sh is missing")
    settings = folder / "task.toml"
    text = settings.read_text(encoding="utf-8") if settings.exists() else ""
    verifier = _TaskToml.model_validate(tomllib.loads(text)).verifier
    for name, value in verifier.env.items():
        # Harbor fills these from its host, which here would give a dataset the worker's secrets.
        if "${" in value:
            raise ValueError(f"[verifier.env] {name} takes its value from the host, which is not supported")
    expects_tests = any(
        mention in contents
        for path in (folder / "tests").rglob("*")
        if path.is_file()
        for contents in [path.read_bytes()]
        for mention in _REPORT_MENTIONS
    )
    return verifier, expects_tests
