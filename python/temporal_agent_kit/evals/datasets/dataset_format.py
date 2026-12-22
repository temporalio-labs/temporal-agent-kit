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
    UnsupportedTask,
)
from temporal_agent_kit.evals.eval_workflow import _value_error_message
from temporal_agent_kit.sandbox import SandboxConfig


class _DatasetInfo(BaseModel):
    name: str | None = Field(default=None, min_length=1)
    version: str | None = Field(default=None, min_length=1)


class _DatasetEval(BaseModel, extra="forbid"):
    default_suite: str | None = Field(default=None, min_length=1)


class _TaskEntry(BaseModel):
    name: str = Field(min_length=1)
    path: str | None = Field(default=None, min_length=1)


class _DatasetToml(BaseModel):
    """The tables of ``dataset.toml`` an experiment uses. The others are ignored."""

    dataset: _DatasetInfo = _DatasetInfo()
    eval: _DatasetEval = _DatasetEval()
    tasks: list[_TaskEntry] = Field(default=[], min_length=1)


def parse_manifest(raw: bytes, source: str, default_name: str) -> DatasetManifest:
    """Read dataset metadata and task references relative to the dataset root."""
    with _errors_name(source):
        settings = _DatasetToml.model_validate(tomllib.loads(raw.decode("utf-8")))
        return DatasetManifest(
            name=settings.dataset.name or default_name,
            version=settings.dataset.version,
            default_eval_suite=settings.eval.default_suite,
            tasks=tuple(map(_task_ref, settings.tasks)),
        )


def _task_ref(entry: _TaskEntry) -> TaskRef:
    task_id = entry.name.rsplit("/", 1)[-1]
    if task_id in {"", ".", ".."}:
        raise ValueError(f"Invalid task name {entry.name!r}")
    path = PurePosixPath(entry.path or task_id)
    if path.is_absolute() or ".." in path.parts:
        raise ValueError(f"Task {entry.name!r} must reference a path inside the dataset")
    return TaskRef(id=task_id, uri=path.as_posix())


def parse_task(
    task_id: str, instruction: bytes, settings_toml: bytes, *, sandbox_files_uri: str | None
) -> Task:
    """Read a task from its ``instruction.md`` and ``task.toml``. ``sandbox_files_uri`` names its
    ``environment`` folder, or is ``None`` without one."""
    text = instruction.decode("utf-8")
    if not text.strip():
        raise ValueError("instruction.md must contain an instruction")
    with _errors_name("task.toml"):
        settings = tomllib.loads(settings_toml.decode("utf-8"))
        task = Task.model_validate({**settings, "id": task_id, "instruction": text})
        environment = task.environment or SandboxConfig()
        if reserved := environment.model_fields_set & {"sandbox_id", "sandbox_files_uri"}:
            raise ValueError(f"environment: {', '.join(sorted(reserved))} cannot be set by a task")
    verifier = settings.get("verifier", {})
    if "environment" in verifier or verifier.get("environment_mode") == "separate":
        raise UnsupportedTask(
            "needs a separate verifier environment, but evaluators use the agent's sandbox"
        )
    if sandbox_files_uri is None:
        return task
    environment = environment.model_copy(update={"sandbox_files_uri": sandbox_files_uri})
    return task.model_copy(update={"environment": environment})


@contextmanager
def _errors_name(source: str) -> Iterator[None]:
    """Report a ``ValueError`` as ``source`` and, for a validation error, each invalid field."""
    try:
        yield
    except ValueError as exc:
        raise ValueError(f"{source}: {_value_error_message(exc)}") from exc
