"""Read the task-folder format from a locally available dataset path."""

import asyncio
import hashlib
import math
import shutil
import stat
import tomllib
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractContextManager, asynccontextmanager
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from temporal_agent_kit.evals.datasets import DatasetManifest, Task
from temporal_agent_kit.sandbox import BuildContextRef, BuildFile, SandboxConfig


class _TaskEntry(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    name: str = Field(min_length=1)
    path: str | None = Field(default=None, min_length=1)
    digest: str | None = None


class _Manifest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    dataset: dict[str, Any] = Field(default_factory=dict)
    eval: dict[str, Any] = Field(default_factory=dict)
    tasks: list[_TaskEntry] | None = None


class _TaskSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    eval: dict[str, Any] = Field(default_factory=dict)
    environment: dict[str, Any] = Field(default_factory=dict)
    agent: dict[str, Any] = Field(default_factory=dict)
    verifier: dict[str, Any] = Field(default_factory=dict)


def read_dataset(
    path: Path, task_uri: Callable[[Path], str]
) -> tuple[DatasetManifest, list[Task]]:
    root, settings, folders = _read_layout(path)
    _check_fields(settings.eval, {"default_suite"}, "eval")
    manifest = DatasetManifest(
        name=settings.dataset.get("name", root.name),
        version=settings.dataset.get("version"),
        default_eval_suite=settings.eval.get("default_suite"),
    )
    tasks = [_read_task(folder, task_id, task_uri(folder)) for task_id, folder in folders.items()]
    return manifest, tasks


def _read_task(folder: Path, task_id: str, task_uri: str) -> Task:
    try:
        if (folder / "steps").exists():
            raise ValueError("multi-step tasks are unsupported")
        instruction = _file(folder, folder / "instruction.md").read_bytes().decode("utf-8")
        if not instruction.strip():
            raise ValueError("instruction.md must contain an instruction")
        raw = _read_toml(folder, folder / "task.toml")
        # Descriptive metadata and optional output collection do not set up or grade a trial.
        settings = _TaskSettings.model_validate(
            {
                key: value
                for key, value in raw.items()
                if key not in {"schema_version", "task", "metadata", "artifacts"}
            }
        )
        _check_fields(settings.eval, {"suite", "params"}, "eval")
        _check_fields(settings.agent, {"timeout_sec"}, "agent")
        _check_fields(settings.verifier, {"timeout_sec", "environment_mode"}, "verifier")
        return Task(
            id=task_id,
            instruction=instruction,
            eval_suite=settings.eval.get("suite"),
            eval_params=settings.eval.get("params"),
            sandbox=_sandbox_config(task_uri, folder / "environment", settings.environment),
            agent_timeout=_duration(settings.agent.get("timeout_sec"), "agent.timeout_sec"),
            verifier_timeout=_duration(settings.verifier.get("timeout_sec"), "verifier.timeout_sec"),
        )
    except (ValueError, OSError, OverflowError) as exc:
        raise ValueError(f"Task {task_id!r}: {exc}") from exc


@asynccontextmanager
async def stage_build_files(
    context: BuildContextRef, task_folder: AbstractContextManager[Path]
) -> AsyncIterator[Path]:
    with TemporaryDirectory(prefix="agent-kit-build-") as temporary:
        # The temporary directory may sit under a symlink such as /tmp on macOS.
        target = Path(temporary).resolve()
        copy = asyncio.create_task(asyncio.to_thread(_stage, context, task_folder, target))
        try:
            await asyncio.shield(copy)
            yield target
        finally:
            if not copy.done():
                await asyncio.gather(copy, return_exceptions=True)


def _read_layout(path: Path) -> tuple[Path, _Manifest, dict[str, Path]]:
    if path.is_file() and path.name == "dataset.toml":
        path = path.parent
    root = path.resolve(strict=True)
    if not root.is_dir():
        raise ValueError(f"{root} must be a dataset directory")

    try:
        settings = _Manifest.model_validate(_read_toml(root, root / "dataset.toml"))
    except (tomllib.TOMLDecodeError, ValidationError) as exc:
        raise ValueError(f"{root / 'dataset.toml'}: {exc}") from exc

    if settings.tasks is None:
        candidates = [root] if _is_task(root) else sorted(root.iterdir())
        entries = [
            (path.name, path)
            for path in candidates
            if path.is_dir() and not path.is_symlink() and _is_task(path)
        ]
    else:
        entries = []
        for entry in settings.tasks:
            task_id = entry.name.rsplit("/", 1)[-1]
            if task_id in {"", ".", ".."}:
                raise ValueError(f"Invalid task name {entry.name!r}")
            relative = Path(entry.path or task_id)
            if relative.is_absolute() or ".." in relative.parts:
                raise ValueError(f"Task {entry.name!r} must reference a path inside the dataset")
            entries.append((task_id, root / relative))

    folders: dict[str, Path] = {}
    seen_paths: set[Path] = set()
    for task_id, candidate in entries:
        folder = candidate.resolve()
        if not folder.is_relative_to(root) or folder != candidate:
            raise ValueError(f"Task {task_id!r} must use a folder inside the dataset without symlinks")
        if not folder.is_dir():
            raise ValueError(f"Task {task_id!r} has no folder at {candidate}")
        if task_id in folders or folder in seen_paths:
            raise ValueError(f"Duplicate task {task_id!r} in dataset")
        folders[task_id] = folder
        seen_paths.add(folder)
    if not folders:
        raise ValueError(f"No tasks found in {root}")
    return root, settings, folders


def _is_task(path: Path) -> bool:
    return (path / "instruction.md").exists() or (path / "task.toml").exists()


def _file(root: Path, path: Path) -> Path:
    if path.resolve() != path or not path.is_file():
        raise ValueError(f"{path.relative_to(root)} must be a regular file without symlinks")
    return path


def _read_toml(root: Path, path: Path) -> dict[str, Any]:
    if not path.exists() and not path.is_symlink():
        return {}
    with _file(root, path).open("rb") as source:
        return tomllib.load(source)


def _check_fields(settings: dict[str, Any], allowed: set[str], table: str) -> None:
    if unknown := settings.keys() - allowed:
        raise ValueError(f"Unsupported fields in [{table}]: {', '.join(sorted(unknown))}")


def _duration(seconds: Any, field: str) -> timedelta | None:
    if seconds is None:
        return None
    if type(seconds) in (float, int) and math.isfinite(seconds):
        duration = timedelta(seconds=seconds)
        if duration > timedelta(0):
            return duration
    raise ValueError(f"{field} must be a positive duration in seconds")


def _sandbox_config(
    task_uri: str, directory: Path, settings: dict[str, Any]
) -> SandboxConfig | None:
    build_context = None
    if directory.exists() or directory.is_symlink():
        if directory.is_symlink() or not directory.is_dir():
            raise ValueError("environment must be a directory without symlinks")
        build_context = BuildContextRef(task_uri=task_uri, files=_build_files(directory))
    if build_context is None and not settings:
        return None
    options = settings.copy()
    build_timeout = _duration(options.pop("build_timeout_sec", None), "environment.build_timeout_sec")
    return SandboxConfig(
        image=options.pop("docker_image", None),
        build_context=build_context,
        cpus=options.pop("cpus", None),
        gpus=options.pop("gpus", None),
        memory_mb=options.pop("memory_mb", None),
        storage_mb=options.pop("storage_mb", None),
        build_timeout=build_timeout,
        options=options,
    )


def _build_files(directory: Path) -> tuple[BuildFile, ...]:
    files = []
    for path in sorted(directory.rglob("*")):
        if not path.is_symlink() and path.is_dir():
            continue
        with _file(directory, path).open("rb") as source:
            files.append(
                BuildFile(
                    path=path.relative_to(directory).as_posix(),
                    sha256=hashlib.file_digest(source, "sha256").hexdigest(),
                    mode=stat.S_IMODE(path.stat().st_mode),
                )
            )
    return tuple(files)


def _stage(context: BuildContextRef, task_folder: AbstractContextManager[Path], target: Path) -> None:
    with task_folder as folder:
        source = folder / "environment"
        if source.resolve() != source or not source.is_dir() or _build_files(source) != context.files:
            raise ValueError(f"Build context for {context.task_uri!r} changed after preparation")
        shutil.copytree(source, target, dirs_exist_ok=True, symlinks=True)
    if _build_files(target) != context.files:
        raise ValueError(f"Build context for {context.task_uri!r} changed while staging")
