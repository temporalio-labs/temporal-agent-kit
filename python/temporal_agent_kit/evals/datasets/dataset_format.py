"""Interpret dataset manifests and task definitions."""

import math
import tomllib
from datetime import timedelta
from pathlib import PurePosixPath

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter

from temporal_agent_kit.evals.datasets.models import DatasetManifest, Task


class _TaskEntry(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    name: str = Field(min_length=1)
    path: str | None = Field(default=None, min_length=1)
    digest: str | None = None


_TASK_ENTRIES = TypeAdapter(list[_TaskEntry])


def parse_manifest(
    raw: bytes, source: str, default_name: str
) -> tuple[DatasetManifest, dict[str, PurePosixPath] | None]:
    try:
        data: dict[str, object] = tomllib.loads(raw.decode("utf-8"))
        _check_fields(data, {"dataset", "eval", "tasks", "metadata"}, "dataset.toml")
        dataset = _table(data, "dataset")
        evaluation = _table(data, "eval", {"default_suite"})
        manifest = DatasetManifest.model_validate(
            {
                "name": dataset.get("name", default_name),
                "version": dataset.get("version"),
                "default_eval_suite": evaluation.get("default_suite"),
            }
        )
        entries = _TASK_ENTRIES.validate_python(data["tasks"]) if "tasks" in data else None
    except ValueError as exc:
        raise ValueError(f"{source}: {exc}") from exc

    if entries is None:
        return manifest, None
    paths: dict[str, PurePosixPath] = {}
    seen_paths: set[PurePosixPath] = set()
    for entry in entries:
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


def parse_task(
    task_id: str, instruction: bytes, settings_toml: bytes, *, sandbox_files_uri: str | None
) -> Task:
    text = instruction.decode("utf-8")
    if not text.strip():
        raise ValueError("instruction.md must contain an instruction")
    data: dict[str, object] = tomllib.loads(settings_toml.decode("utf-8"))
    _check_fields(
        data,
        {"eval", "environment", "agent", "verifier", "schema_version", "task", "metadata", "artifacts"},
        "task.toml",
    )
    evaluation = _table(data, "eval", {"suite", "params"})
    environment = _table(data, "environment")
    agent = _table(data, "agent", {"timeout_sec"})
    verifier = _table(data, "verifier", {"timeout_sec", "environment_mode"})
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


def _table(
    data: dict[str, object], name: str, fields: set[str] | None = None
) -> dict[str, object]:
    table = data.get(name, {})
    if not isinstance(table, dict):
        raise ValueError(f"[{name}] must be a table")
    if fields is not None:
        _check_fields(table, fields, f"[{name}]")
    return table


def _check_fields(data: dict[str, object], allowed: set[str], source: str) -> None:
    if unknown := data.keys() - allowed:
        raise ValueError(f"Unsupported fields in {source}: {', '.join(sorted(unknown))}")


def _duration(seconds: object, field: str) -> timedelta | None:
    if seconds is None:
        return None
    if isinstance(seconds, (int, float)) and not isinstance(seconds, bool) and math.isfinite(seconds):
        duration = timedelta(seconds=seconds)
        if duration > timedelta(0):
            return duration
    raise ValueError(f"{field} must be a positive duration in seconds")
