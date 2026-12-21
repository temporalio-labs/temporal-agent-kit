"""Load experiment task folders from an absolute file URI."""

import asyncio
import hashlib
import shutil
import stat
import tomllib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated, Any, Literal
from urllib.parse import unquote, urlsplit

from pydantic import BaseModel, ConfigDict, Field, JsonValue, ValidationError

from temporal_agent_kit.evals.datasets import (
    BuildContextRef,
    BuildFile,
    DatasetManifest,
    DatasetRef,
    DatasetTask,
    WorkspaceRequirements,
)

_Seconds = Annotated[float, Field(ge=0.000001, allow_inf_nan=False)]


class _Settings(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class _Eval(_Settings):
    suite: str | None = Field(default=None, min_length=1)
    params: dict[str, JsonValue] | None = None


class _EvalDefaults(_Settings):
    default_suite: str | None = Field(default=None, min_length=1)


class _TaskEntry(_Settings):
    name: str = Field(min_length=1)
    path: str | None = Field(default=None, min_length=1)
    digest: str | None = None


class _DatasetMetadata(BaseModel):
    model_config = ConfigDict(strict=True)

    name: str | None = Field(default=None, min_length=1)
    version: str | None = Field(default=None, min_length=1)


class _Manifest(_Settings):
    dataset: _DatasetMetadata = Field(default_factory=_DatasetMetadata)
    eval: _EvalDefaults = Field(default_factory=_EvalDefaults)
    tasks: list[_TaskEntry] | None = None


class _Environment(_Settings):
    docker_image: str | None = Field(default=None, min_length=1)
    cpus: Annotated[float, Field(gt=0, allow_inf_nan=False)] | None = None
    memory_mb: int | None = Field(default=None, gt=0)
    storage_mb: int | None = Field(default=None, gt=0)
    build_timeout_sec: _Seconds | None = None
    gpus: Annotated[int, Field(ge=0, le=0)] = 0


class _Agent(_Settings):
    timeout_sec: _Seconds | None = None


class _Verifier(_Settings):
    timeout_sec: _Seconds | None = None
    # Verification shares the agent's workspace regardless of the task's declared mode.
    environment_mode: Literal["shared", "separate"] | None = None


class _TaskSettings(_Settings):
    eval: _Eval = Field(default_factory=_Eval)
    environment: _Environment = Field(default_factory=_Environment)
    agent: _Agent = Field(default_factory=_Agent)
    verifier: _Verifier = Field(default_factory=_Verifier)


class FolderDatasetLoader:
    """Read task folders on a worker that trusts callers to select local datasets."""

    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest:
        return await asyncio.to_thread(self._read_dataset, ref)

    async def load_task(self, ref: DatasetRef, task_id: str) -> DatasetTask:
        return await asyncio.to_thread(self._load_task, ref, task_id)

    @asynccontextmanager
    async def stage_build_context(self, context: BuildContextRef) -> AsyncIterator[Path]:
        with TemporaryDirectory(prefix="agent-kit-build-") as temporary:
            target = Path(temporary)
            copy = asyncio.create_task(asyncio.to_thread(_stage, context, target))
            try:
                await asyncio.shield(copy)
                yield target
            finally:
                if not copy.done():
                    await asyncio.gather(copy, return_exceptions=True)

    def _read_dataset(self, ref: DatasetRef) -> DatasetManifest:
        root, settings, folders = _read_layout(ref)
        return DatasetManifest(
            name=settings.dataset.name or root.name,
            version=settings.dataset.version,
            task_ids=tuple(folders),
            default_eval_suite=settings.eval.default_suite,
        )

    def _load_task(self, ref: DatasetRef, task_id: str) -> DatasetTask:
        _, _, folders = _read_layout(ref)
        if task_id not in folders:
            raise ValueError(f"Dataset does not declare task {task_id!r}")
        folder = folders[task_id]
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
            return DatasetTask(
                id=task_id,
                instruction=instruction,
                name=_DatasetMetadata.model_validate(raw.get("task", {})).name,
                eval_suite=settings.eval.suite,
                eval_params=settings.eval.params,
                workspace=_workspace(ref, task_id, folder, settings.environment),
                agent_timeout=_duration(settings.agent.timeout_sec),
                verifier_timeout=_duration(settings.verifier.timeout_sec),
            )
        except (ValueError, OSError, OverflowError) as exc:
            raise ValueError(f"Task {task_id!r}: {exc}") from exc


def _read_layout(ref: DatasetRef) -> tuple[Path, _Manifest, dict[str, Path]]:
    uri = urlsplit(ref.uri)
    path = Path(unquote(uri.path))
    if uri.scheme != "file" or uri.netloc or uri.query or uri.fragment or not path.is_absolute():
        raise ValueError("Dataset reference must be an absolute file URI")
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


def _duration(seconds: float | None) -> timedelta | None:
    return timedelta(seconds=seconds) if seconds is not None else None


def _workspace(
    ref: DatasetRef, task_id: str, folder: Path, settings: _Environment
) -> WorkspaceRequirements | None:
    directory = folder / "environment"
    build_context = None
    if directory.exists() or directory.is_symlink():
        if directory.is_symlink() or not directory.is_dir():
            raise ValueError("environment must be a directory without symlinks")
        compose_names = ("compose.yaml", "compose.yml", "docker-compose.yaml", "docker-compose.yml")
        if any((directory / name).exists() for name in compose_names):
            raise ValueError("Compose workspaces are unsupported")
        build_context = BuildContextRef(
            dataset=ref, task_id=task_id, files=_build_files(directory)
        )
    if build_context is None and not settings.model_fields_set:
        return None
    return WorkspaceRequirements(
        image=settings.docker_image,
        build_context=build_context,
        cpus=settings.cpus,
        memory_mb=settings.memory_mb,
        storage_mb=settings.storage_mb,
        build_timeout=_duration(settings.build_timeout_sec),
    )



def _build_files(directory: Path) -> tuple[BuildFile, ...]:
    _file(directory, directory / "Dockerfile")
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


def _stage(context: BuildContextRef, target: Path) -> None:
    _, _, folders = _read_layout(context.dataset)
    folder = folders.get(context.task_id)
    if folder is None:
        raise ValueError(f"Build context task {context.task_id!r} is no longer in the dataset")
    source = folder / "environment"
    if source.is_symlink() or _build_files(source) != context.files:
        raise ValueError(f"Build context for task {context.task_id!r} changed after preparation")
    shutil.copytree(source, target, dirs_exist_ok=True, symlinks=True)
    if _build_files(target) != context.files:
        raise ValueError(f"Build context for task {context.task_id!r} changed while staging")
