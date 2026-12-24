"""Read a dataset's ``dataset.toml`` and its tasks' ``instruction.md`` and ``task.toml``."""

import tomllib
from pathlib import PurePosixPath
from typing import Self

from pydantic import BaseModel, Field, ValidationError, model_validator

from temporal_agent_kit.evals.datasets.models import Task
from temporal_agent_kit.sandbox import SandboxConfig


class _DatasetInfo(BaseModel):
    name: str | None = Field(default=None, min_length=1)
    version: str | None = Field(default=None, min_length=1)


class _TaskEntry(BaseModel):
    name: str = Field(min_length=1)
    path: str | None = Field(default=None, min_length=1)

    @property
    def folder(self) -> PurePosixPath:
        """The task's folder, relative to the dataset's root."""
        return PurePosixPath(self.path or self.name.rsplit("/", 1)[-1])

    @model_validator(mode="after")
    def validate_folder(self) -> Self:
        if self.name.rsplit("/", 1)[-1] in {"", ".", ".."}:
            raise ValueError(f"Invalid task name {self.name!r}")
        if self.folder.is_absolute() or ".." in self.folder.parts:
            raise ValueError(f"Task {self.name!r} must reference a path inside the dataset")
        return self


class _DatasetToml(BaseModel):
    """The tables of ``dataset.toml`` an experiment uses. The others are ignored."""

    dataset: _DatasetInfo = _DatasetInfo()
    tasks: list[_TaskEntry] = Field(default=[], min_length=1)


def parse_dataset(raw: bytes, source: str) -> _DatasetToml:
    """Read a ``dataset.toml``. ``source`` names it in errors."""
    try:
        return _DatasetToml.model_validate(tomllib.loads(raw.decode("utf-8")))
    except ValidationError as exc:
        problems = [f"{'.'.join(map(str, error['loc']))}: {error['msg']}" for error in exc.errors()]
        raise ValueError(f"{source}: {'; '.join(problems)}") from exc
    except ValueError as exc:
        raise ValueError(f"{source}: {exc}") from exc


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
    try:
        settings = tomllib.loads(settings_toml.decode("utf-8"))
        task = Task.model_validate(
            {**settings, "id": task_id, "instruction": text, "has_tests": has_tests}
        )
    except ValidationError as exc:
        problems = [f"{'.'.join(map(str, error['loc']))}: {error['msg']}" for error in exc.errors()]
        raise ValueError(f"task.toml: {'; '.join(problems)}") from exc
    except ValueError as exc:
        raise ValueError(f"task.toml: {exc}") from exc
    if task.environment is None and sandbox_files_uri is None:
        return task
    environment = (task.environment or SandboxConfig()).model_copy(
        update={"sandbox_files_uri": sandbox_files_uri}
    )
    return task.model_copy(update={"environment": environment})
