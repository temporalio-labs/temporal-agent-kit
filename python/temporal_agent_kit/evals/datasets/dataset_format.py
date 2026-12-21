"""Interpret dataset manifests and task definitions."""

import hashlib
import math
import stat
import tomllib
from datetime import timedelta
from pathlib import Path, PurePosixPath
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from temporal_agent_kit.evals.datasets.models import DatasetManifest, Task, TaskRef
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


def parse_manifest(
    raw: bytes, source: str, default_name: str
) -> tuple[DatasetManifest, dict[str, PurePosixPath] | None]:
    try:
        data = tomllib.loads(raw.decode("utf-8"))
        data.pop("metadata", None)
        settings = _Manifest.model_validate(data)
        _check_fields(settings.eval, {"default_suite"}, "eval")
        manifest = DatasetManifest(
            name=settings.dataset.get("name", default_name),
            version=settings.dataset.get("version"),
            default_eval_suite=settings.eval.get("default_suite"),
        )
    except ValueError as exc:
        raise ValueError(f"{source}: {exc}") from exc

    if settings.tasks is None:
        return manifest, None
    paths: dict[str, PurePosixPath] = {}
    seen_paths: set[PurePosixPath] = set()
    for entry in settings.tasks:
        task_id = entry.name.rsplit("/", 1)[-1]
        if task_id in {"", ".", ".."}:
            raise ValueError(f"Invalid task name {entry.name!r}")
        path = PurePosixPath(entry.path or task_id)
        if path.is_absolute() or ".." in path.parts:
            raise ValueError(f"Task {entry.name!r} must reference a path inside the dataset")
        if task_id in paths or path in seen_paths:
            raise ValueError(f"Duplicate task {task_id!r} in dataset")
        paths[task_id] = path
        seen_paths.add(path)
    return manifest, paths


def read_folder_dataset(path: Path) -> DatasetManifest:
    if path.name == "dataset.toml" and path.is_file():
        path = path.parent
    root = path.resolve(strict=True)
    if not root.is_dir():
        raise ValueError(f"{root} must be a dataset directory")

    manifest_path = root / "dataset.toml"
    manifest, paths = parse_manifest(_read_optional(manifest_path), str(manifest_path), root.name)
    if paths is None:
        if (root / "instruction.md").exists() or (root / "task.toml").exists():
            paths = {root.name: PurePosixPath()}
        else:
            paths = {
                folder.name: PurePosixPath(folder.name)
                for folder in sorted(root.iterdir())
                if folder.is_dir()
                and not folder.is_symlink()
                and ((folder / "instruction.md").exists() or (folder / "task.toml").exists())
            }
    tasks = tuple(TaskRef(id=task_id, uri=(root / folder).as_uri()) for task_id, folder in paths.items())
    return manifest.model_copy(update={"tasks": tasks})


def read_folder_task(ref: TaskRef, folder: Path) -> Task:
    if folder.resolve() != folder or not folder.is_dir():
        raise ValueError(f"{folder} must be a task directory without symlinks")
    if (folder / "steps").exists():
        raise ValueError("multi-step tasks are unsupported")
    instruction = folder / "instruction.md"
    if instruction.resolve() != instruction or not instruction.is_file():
        raise ValueError("instruction.md must be a regular file without symlinks")
    build_context = None
    environment = folder / "environment"
    if environment.exists() or environment.is_symlink():
        if environment.resolve() != environment or not environment.is_dir():
            raise ValueError("environment must be a directory without symlinks")
        build_context = BuildContextRef(task_uri=ref.uri, files=_build_files(environment))
    return parse_task(
        ref.id, instruction.read_bytes(), _read_optional(folder / "task.toml"), build_context
    )


def parse_task(
    task_id: str, instruction: bytes, settings_toml: bytes, build_context: BuildContextRef | None
) -> Task:
    text = instruction.decode("utf-8")
    if not text.strip():
        raise ValueError("instruction.md must contain an instruction")
    raw = tomllib.loads(settings_toml.decode("utf-8"))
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

    sandbox = None
    if build_context is not None or settings.environment:
        options = settings.environment.copy()
        sandbox = SandboxConfig(
            docker_image=options.pop("docker_image", None),
            build_context=build_context,
            cpus=options.pop("cpus", None),
            gpus=options.pop("gpus", None),
            memory_mb=options.pop("memory_mb", None),
            storage_mb=options.pop("storage_mb", None),
            build_timeout_sec=options.pop("build_timeout_sec", None),
            options=options,
        )
    return Task(
        id=task_id,
        instruction=text,
        eval_suite=settings.eval.get("suite"),
        eval_params=settings.eval.get("params"),
        sandbox=sandbox,
        agent_timeout=_duration(settings.agent.get("timeout_sec"), "agent.timeout_sec"),
        verifier_timeout=_duration(settings.verifier.get("timeout_sec"), "verifier.timeout_sec"),
    )


def _read_optional(path: Path) -> bytes:
    if not path.exists() and not path.is_symlink():
        return b""
    if path.resolve() != path or not path.is_file():
        raise ValueError(f"{path} must be a regular file without symlinks")
    return path.read_bytes()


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


def _build_files(directory: Path) -> tuple[BuildFile, ...]:
    files = []
    for path in sorted(directory.rglob("*")):
        if not path.is_symlink() and path.is_dir():
            continue
        relative_path = path.relative_to(directory).as_posix()
        if path.resolve() != path or not path.is_file():
            raise ValueError(f"{relative_path} must be a regular file without symlinks")
        with path.open("rb") as source:
            files.append(
                BuildFile(
                    path=relative_path,
                    digest="sha256:" + hashlib.file_digest(source, "sha256").hexdigest(),
                    mode=stat.S_IMODE(path.stat().st_mode),
                )
            )
    return tuple(files)
