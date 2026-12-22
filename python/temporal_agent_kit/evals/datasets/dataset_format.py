"""Interpret dataset manifests and task definitions."""

import tomllib
from datetime import timedelta
from pathlib import PurePosixPath
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter

from temporal_agent_kit.evals.datasets.models import (
    DatasetManifest,
    Task,
    TaskRef,
    UnsupportedTask,
)


class _TaskEntry(BaseModel):
    model_config = ConfigDict(strict=True)

    name: str = Field(min_length=1)
    path: str | None = Field(default=None, min_length=1)


_TASK_ENTRIES = TypeAdapter(Annotated[list[_TaskEntry], Field(min_length=1)])


def parse_manifest(raw: bytes, source: str, default_name: str) -> DatasetManifest:
    """Read dataset metadata and task references relative to the dataset root."""
    try:
        data: dict[str, object] = tomllib.loads(raw.decode("utf-8"))
        dataset = data.get("dataset", {})
        evaluation = data.get("eval", {})
        if not isinstance(dataset, dict) or not isinstance(evaluation, dict):
            raise ValueError("[dataset] and [eval] must be tables")
        _reject_unknown_eval_fields(evaluation, {"default_suite"})
        entries = _TASK_ENTRIES.validate_python(data["tasks"]) if "tasks" in data else ()
        tasks = []
        seen_ids: set[str] = set()
        seen_paths: set[PurePosixPath] = set()
        for entry in entries:
            task_id = entry.name.rsplit("/", 1)[-1]
            if task_id in {"", ".", ".."}:
                raise ValueError(f"Invalid task name {entry.name!r}")
            path = PurePosixPath(entry.path or task_id)
            if path.is_absolute() or ".." in path.parts:
                raise ValueError(f"Task {entry.name!r} must reference a path inside the dataset")
            if task_id in seen_ids or path in seen_paths:
                raise ValueError(f"Duplicate task {task_id!r} in dataset")
            tasks.append(TaskRef(id=task_id, uri=path.as_posix()))
            seen_ids.add(task_id)
            seen_paths.add(path)
        return DatasetManifest.model_validate(
            {
                "name": dataset.get("name", default_name),
                "version": dataset.get("version"),
                "default_eval_suite": evaluation.get("default_suite"),
                "tasks": tuple(tasks),
            }
        )
    except ValueError as exc:
        raise ValueError(f"{source}: {exc}") from exc


def parse_task(
    task_id: str, instruction: bytes, settings_toml: bytes, *, sandbox_files_uri: str | None
) -> Task:
    """Read a task from its ``instruction.md`` and ``task.toml``. ``sandbox_files_uri`` names its
    ``environment`` folder, or is ``None`` without one."""
    text = instruction.decode("utf-8")
    if not text.strip():
        raise ValueError("instruction.md must contain an instruction")
    data: dict[str, object] = tomllib.loads(settings_toml.decode("utf-8"))
    evaluation = data.get("eval", {})
    environment = data.get("environment", {})
    agent = data.get("agent", {})
    verifier = data.get("verifier", {})
    if (
        not isinstance(evaluation, dict)
        or not isinstance(environment, dict)
        or not isinstance(agent, dict)
        or not isinstance(verifier, dict)
    ):
        raise ValueError("[eval], [environment], [agent], and [verifier] must be tables")
    _reject_unknown_eval_fields(evaluation, {"suite", "params"})
    if reserved := environment.keys() & {"sandbox_id", "sandbox_files_uri"}:
        raise ValueError(f"Reserved fields in [environment]: {', '.join(sorted(reserved))}")
    sandbox = (
        environment | {"sandbox_files_uri": sandbox_files_uri}
        if environment or sandbox_files_uri is not None
        else None
    )
    task = Task.model_validate(
        {
            "id": task_id,
            "instruction": text,
            "eval_suite": evaluation.get("suite"),
            "eval_params": evaluation.get("params"),
            "sandbox": sandbox,
            "agent_timeout": _timeout(agent),
            "eval_timeout": _timeout(verifier),
        }
    )
    # Checked last, so a task that is also invalid is reported as invalid.
    if "environment" in verifier or verifier.get("environment_mode") == "separate":
        raise UnsupportedTask(
            "needs a separate verifier environment, but evaluators use the agent's sandbox"
        )
    return task


def _reject_unknown_eval_fields(evaluation: dict[str, object], known: set[str]) -> None:
    """Refuse a misspelled field in ``[eval]``, which would otherwise score a task with the wrong
    suite or params. Other tables carry fields for other tools, so theirs are ignored."""
    if unknown := evaluation.keys() - known:
        raise ValueError(f"Unknown fields in [eval]: {', '.join(sorted(unknown))}")


def _timeout(table: dict[str, object]) -> timedelta | None:
    seconds = table.get("timeout_sec")
    if seconds is None:
        return None
    if isinstance(seconds, bool) or not isinstance(seconds, int | float):
        raise ValueError(f"timeout_sec must be a number of seconds, not {seconds!r}")
    return timedelta(seconds=seconds)
