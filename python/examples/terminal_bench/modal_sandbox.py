"""Create and reopen the benchmark workspace by its trial UUID."""

from __future__ import annotations

import asyncio
import json
import os
from datetime import timedelta
from pathlib import Path
from urllib.parse import unquote, urlsplit

import modal
from modal.exception import AlreadyExistsError
from temporalio import activity
from temporalio.exceptions import ApplicationError

from temporal_agent_kit.sandbox import SandboxConfig

DEFAULT_APP = "tak-terminal-bench"
DEFAULT_START_TIMEOUT = timedelta(minutes=20)
CREATED_SANDBOXES: dict[str, str] = {}


def _app_name() -> str:
    return os.getenv("TAK_TERMINAL_BENCH_MODAL_APP", DEFAULT_APP)


async def get_sandbox(sandbox_id: str) -> modal.Sandbox:
    return await modal.Sandbox.from_name.aio(_app_name(), sandbox_id)


async def run_command(
    sandbox: modal.Sandbox,
    *args: str,
    timeout: int,
    stdin: str | None = None,
    workdir: str | None = None,
) -> tuple[int, str, str]:
    info = activity.info()
    activity_type = info.activity_type
    print(json.dumps({
        "event": "sandbox_exec",
        "activity": activity_type,
        "task_queue": info.task_queue,
        "sandbox_object_id": sandbox.object_id,
    }), flush=True)
    process = await sandbox.exec.aio(*args, timeout=timeout, workdir=workdir)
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


async def record_workspace_snapshot(sandbox: modal.Sandbox, phase: str) -> None:
    program = """import hashlib, json
from pathlib import Path
files = [Path('/app') / name for name in ('navigation.py', 'aircraft.py', 'dispatch.py')]
print(json.dumps({p.name: hashlib.sha256(p.read_bytes()).hexdigest() if p.is_file() else None
                  for p in files}))
"""
    status, stdout, _ = await run_command(sandbox, "python", "-I", "-c", program, timeout=30)
    if status == 0:
        print(json.dumps({
            "event": "workspace_snapshot",
            "phase": phase,
            "sandbox_object_id": sandbox.object_id,
            "files": json.loads(stdout),
        }), flush=True)


class SandboxActivities:
    @activity.defn
    async def create_trial_sandbox(self, setup: SandboxConfig) -> None:
        sandbox_id = setup.sandbox_id
        assert sandbox_id is not None
        if setup.docker_image:
            image = modal.Image.from_registry(setup.docker_image)
        elif setup.sandbox_files_uri:
            uri = urlsplit(setup.sandbox_files_uri)
            if uri.scheme != "file" or uri.netloc:
                raise ApplicationError("Expected local sandbox build files", non_retryable=True)
            context = Path(unquote(uri.path))
            image = modal.Image.from_dockerfile(context / "Dockerfile", context_dir=context)
        else:
            raise ApplicationError("Sandbox image is required", non_retryable=True)
        app = await modal.App.lookup.aio(_app_name(), create_if_missing=True)
        try:
            sandbox = await modal.Sandbox.create.aio(
                app=app,
                name=sandbox_id,
                image=image,
                cpu=setup.cpus,
                memory=setup.memory_mb,
                workdir="/app",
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
                sandbox,
                "python",
                "-I",
                "-c",
                "import os; disk = os.statvfs('/'); print(disk.f_bavail * disk.f_frsize)",
                timeout=30,
            )
            if status or int(output) < setup.storage_mb * 1024 * 1024:
                await sandbox.terminate.aio()
                raise ApplicationError(
                    "Modal workspace has insufficient available disk",
                    non_retryable=True,
                )

        await record_workspace_snapshot(sandbox, "before_agent")
