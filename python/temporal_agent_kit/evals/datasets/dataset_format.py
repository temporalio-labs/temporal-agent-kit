"""Read a dataset's ``dataset.toml`` and its tasks' ``instruction.md`` and ``task.toml``."""

import tomllib
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import PurePosixPath

from pydantic import BaseModel, Field

from temporal_agent_kit.evals.datasets.models import (
    DatasetManifest,
    Task,
    TaskRef,
)
from temporal_agent_kit.evals.eval_workflow import _value_error_message
from temporal_agent_kit.sandbox import SandboxConfig


class _DatasetInfo(BaseModel):
    name: str | None = Field(default=None, min_length=1)
    version: str | None = Field(default=None, min_length=1)


class _TaskEntry(BaseModel):
    name: str = Field(min_length=1)
    path: str | None = Field(default=None, min_length=1)


class _DatasetToml(BaseModel):
    """The tables of ``dataset.toml`` an experiment uses. The others are ignored."""

    dataset: _DatasetInfo = _DatasetInfo()
    tasks: list[_TaskEntry] = Field(default=[], min_length=1)


def parse_manifest(raw: bytes, source: str, default_name: str) -> DatasetManifest:
    """Read dataset metadata and task references relative to the dataset root."""
    with _prefix_errors(source):
        settings = _DatasetToml.model_validate(tomllib.loads(raw.decode("utf-8")))
        tasks = []
        for entry in settings.tasks:
            folder = entry.name.rsplit("/", 1)[-1]
            if folder in {"", ".", ".."}:
                raise ValueError(f"Invalid task name {entry.name!r}")
            path = PurePosixPath(entry.path or folder)
            if path.is_absolute() or ".." in path.parts:
                raise ValueError(f"Task {entry.name!r} must reference a path inside the dataset")
            tasks.append(TaskRef(id=entry.name, uri=path.as_posix()))
        return DatasetManifest(
            name=settings.dataset.name or default_name,
            version=settings.dataset.version,
            tasks=tuple(tasks),
        )


def parse_task(
    task_id: str,
    instruction: bytes,
    settings_toml: bytes,
    *,
    sandbox_files_uri: str | None,
    has_tests: bool,
) -> Task:
    """Read a task from its ``instruction.md`` and ``task.toml``. ``sandbox_files_uri`` names its
    ``environment`` folder, or is ``None`` without one, whatever ``task.toml`` says."""
    text = instruction.decode("utf-8")
    if not text.strip():
        raise ValueError("instruction.md must contain an instruction")
    with _prefix_errors("task.toml"):
        settings = tomllib.loads(settings_toml.decode("utf-8"))
        task = Task.model_validate(
            {**settings, "id": task_id, "instruction": text, "has_tests": has_tests}
        )
    if task.environment is None and sandbox_files_uri is None:
        return task
    environment = (task.environment or SandboxConfig()).model_copy(
        update={"sandbox_files_uri": sandbox_files_uri}
    )
    return task.model_copy(update={"environment": environment})


@contextmanager
def _prefix_errors(source: str) -> Iterator[None]:
    """Start the message of a ``ValueError`` with ``source``, the file it is about."""
    try:
        yield
    except ValueError as exc:
        raise ValueError(f"{source}: {_value_error_message(exc)}") from exc
