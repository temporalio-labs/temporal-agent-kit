"""Interpret dataset manifests and task definitions."""

import math
import tomllib
from datetime import timedelta
from pathlib import PurePosixPath
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter

from temporal_agent_kit.evals.datasets.models import DatasetManifest, Task, TaskRef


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
    if "environment" in verifier:
        raise ValueError("[verifier.environment] is unsupported")
    if reserved := environment.keys() & {"sandbox_id", "sandbox_files_uri"}:
        raise ValueError(f"Reserved fields in [environment]: {', '.join(sorted(reserved))}")
    sandbox = (
        environment | {"sandbox_files_uri": sandbox_files_uri}
        if environment or sandbox_files_uri is not None
        else None
    )
    return Task.model_validate(
        {
            "id": task_id,
            "instruction": text,
            "eval_suite": evaluation.get("suite"),
            "eval_params": evaluation.get("params"),
            "sandbox": sandbox,
            "agent_timeout": _duration(agent.get("timeout_sec"), "agent.timeout_sec"),
            "verifier_timeout": _duration(verifier.get("timeout_sec"), "verifier.timeout_sec"),
        }
    )


def _duration(seconds: object, field: str) -> timedelta | None:
    if seconds is None:
        return None
    if isinstance(seconds, (int, float)) and not isinstance(seconds, bool) and math.isfinite(seconds):
        duration = timedelta(seconds=seconds)
        if duration > timedelta(0):
            return duration
    raise ValueError(f"{field} must be a positive duration in seconds")
