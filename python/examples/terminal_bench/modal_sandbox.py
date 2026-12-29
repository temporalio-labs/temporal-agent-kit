"""Run a benchmark task's agent and its tests in one Modal sandbox, named by the trial's UUID."""

from __future__ import annotations

import asyncio
import base64
import json
import math
import os
import tarfile
import tomllib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import modal
from modal.exception import AlreadyExistsError
from modal.sandbox import SidecarContainer
from temporalio import activity
from temporalio.exceptions import ApplicationError

from temporal_agent_kit.sandbox import SandboxConfig, UnsupportedSandbox

DEFAULT_APP = "tak-terminal-bench"
DEFAULT_START_TIMEOUT = timedelta(minutes=20)
CREATED_SANDBOXES: dict[str, str] = {}


def _app_name() -> str:
    return os.getenv("TAK_TERMINAL_BENCH_MODAL_APP", DEFAULT_APP)


async def get_sandbox(sandbox_id: str) -> modal.Sandbox:
    return await modal.Sandbox.from_name.aio(_app_name(), sandbox_id)


async def run_command(
    sandbox: modal.Sandbox | SidecarContainer,
    *args: str,
    timeout: int,
    stdin: bytes | None = None,
) -> tuple[int, str, str]:
    info = activity.info()
    activity_type = info.activity_type
    print(json.dumps({
        "event": "sandbox_exec",
        "activity": activity_type,
        "task_queue": info.task_queue,
        "sandbox_object_id": sandbox.object_id,
    }), flush=True)
    process = await sandbox.exec.aio(*args, timeout=timeout)
    if stdin is not None:
        process.stdin.write(stdin)
        await process.stdin.drain.aio()
        process.stdin.write_eof()
        await process.stdin.drain.aio()
    status, stdout, stderr = await asyncio.gather(
        process.wait.aio(), process.stdout.read.aio(), process.stderr.read.aio()
    )
    print(json.dumps({
        "event": "sandbox_exec_finished",
        "activity": activity_type,
        "task_queue": info.task_queue,
        "sandbox_object_id": sandbox.object_id,
        "exit_code": status,
    }), flush=True)
    return status, stdout, stderr


class ModalAgentSandbox:
    def __init__(self, sandbox: modal.Sandbox | SidecarContainer) -> None:
        self._sandbox = sandbox

    async def run(self, command: str, *, env: dict[str, str], timeout: timedelta) -> int:
        async with asyncio.timeout(timeout.total_seconds()):
            status, _, _ = await run_command(
                self._sandbox,
                "env",
                *(f"{name}={value}" for name, value in env.items()),
                "/bin/sh",
                "-c",
                command,
                timeout=math.ceil(timeout.total_seconds()),
            )
        return status

    async def upload(self, folder: Path, to: str) -> None:
        contents = BytesIO()
        with tarfile.open(fileobj=contents, mode="w") as archive:
            archive.add(folder, arcname=".")
        status, _, stderr = await run_command(
            self._sandbox,
            "tar", "-xpf", "-", "--no-same-owner", "-C", to,
            timeout=120,
            stdin=contents.getvalue(),
        )
        if status:
            raise RuntimeError(f"Could not upload to {to}: {stderr.strip()}")

    async def read_file(self, path: str) -> bytes | None:
        status, contents, stderr = await run_command(
            self._sandbox,
            "/bin/sh", "-c", 'if [ ! -e "$1" ]; then exit 3; fi; base64 -w0 -- "$1"',
            "read_file", path,
            timeout=30,
        )
        if status == 3:
            return None
        if status:
            raise RuntimeError(f"Could not read {path}: {stderr.strip()}")
        return base64.b64decode(contents)


@asynccontextmanager
async def open_agent_sandbox(trial_uuid: str, task_folder: Path) -> AsyncIterator[ModalAgentSandbox]:
    """Open a second container in the agent's sandbox, built from the task's ``tests/Dockerfile``
    and holding the files the agent hands in, as ``environment_mode = "separate"`` asks."""
    settings = tomllib.loads((task_folder / "task.toml").read_text())
    artifacts = settings["artifacts"]
    if "collect" in settings["verifier"] or not all(isinstance(path, str) for path in artifacts):
        raise ValueError("[[verifier.collect]] and artifacts with options are not supported")

    sandbox = await get_sandbox(trial_uuid)
    tests = task_folder / "tests"
    image = modal.Image.from_dockerfile(tests / "Dockerfile", context_dir=tests)
    await image.build.aio(await modal.App.lookup.aio(_app_name()))
    container = await sandbox._experimental_sidecars.create.aio(
        "sleep", "infinity", name=f"tests-{uuid4()}", image=image
    )
    try:
        archive = "/tmp/artifacts.tar"
        # The agent may not have written every file.
        status, _, stderr = await run_command(
            sandbox,
            "/bin/sh",
            "-c",
            f'for path; do [ ! -e "$path" ] || echo "$path"; done | tar -cf {archive} -T -',
            "collect",
            "/logs/artifacts",
            *artifacts,
            timeout=120,
        )
        if status:
            raise RuntimeError(f"Could not collect the agent's files: {stderr.strip()}")
        await container.filesystem.write_bytes.aio(
            await sandbox.filesystem.read_bytes.aio(archive), archive
        )
        status, _, stderr = await run_command(
            container, "tar", "-xpf", archive, "--no-same-owner", "-C", "/", timeout=120
        )
        if status:
            raise RuntimeError(f"Could not copy the agent's files: {stderr.strip()}")
        yield ModalAgentSandbox(container)
    finally:
        await container.terminate.aio()


class SandboxActivities:
    @activity.defn
    async def create_trial_sandbox(self, setup: SandboxConfig) -> None:
        """Create the trial's sandbox from the task's ``environment/Dockerfile``."""
        sandbox_id = setup.sandbox_id
        assert sandbox_id is not None and setup.sandbox_files_uri is not None
        if setup.gpus:
            raise UnsupportedSandbox("This agent has no GPU")
        app = await modal.App.lookup.aio(_app_name(), create_if_missing=True)
        # github://owner/repo@revision/path
        repository, _, location = setup.sandbox_files_uri.removeprefix("github://").partition("@")
        revision, _, path = location.partition("/")
        with TemporaryDirectory(prefix="terminal-bench-") as folder:
            for args in (
                ("init", "-q"),
                ("fetch", "-q", "--depth=1", "--filter=blob:none", f"https://github.com/{repository}", revision),
                ("checkout", "-q", revision, "--", path),
            ):
                git = await asyncio.create_subprocess_exec("git", "-C", folder, *args)
                if await git.wait():
                    raise RuntimeError(f"Could not download {setup.sandbox_files_uri}")
            environment = Path(folder) / path
            if (environment / "docker-compose.yaml").exists():
                raise UnsupportedSandbox("This agent does not run Docker Compose")
            image = modal.Image.from_dockerfile(environment / "Dockerfile", context_dir=environment)
            await image.build.aio(app)
        try:
            sandbox = await modal.Sandbox.create.aio(
                app=app,
                name=sandbox_id,
                image=image,
                cpu=setup.cpus,
                memory=setup.memory_mb,
                timeout=2400,
            )
        except AlreadyExistsError:
            sandbox = await get_sandbox(sandbox_id)

        CREATED_SANDBOXES[sandbox_id] = sandbox.object_id
        print(json.dumps({
            "event": "sandbox_created",
            "trial_uuid": sandbox_id,
            "sandbox_object_id": sandbox.object_id,
        }), flush=True)
        if setup.storage_mb is not None:
            # Modal does not expose a sandbox disk quota. Check that its disk meets the task's minimum.
            status, output, _ = await run_command(
                sandbox, "/bin/sh", "-c", "df -Pm / | awk 'NR == 2 { print $4 }'", timeout=30
            )
            if status or int(output) < setup.storage_mb:
                await sandbox.terminate.aio()
                raise ApplicationError(
                    "Modal workspace has insufficient available disk",
                    non_retryable=True,
                )
