"""Interpret dataset manifests and task definitions."""

import tomllib
from datetime import timedelta
from pathlib import PurePosixPath

from pydantic import BaseModel, ConfigDict, Field, JsonValue

from temporal_agent_kit.evals.datasets.models import DatasetManifest, Task
from temporal_agent_kit.sandbox import SandboxConfig


class _Settings(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class _TaskEntry(_Settings):
    name: str = Field(min_length=1)
    path: str | None = Field(default=None, min_length=1)
    digest: str | None = None


class _DatasetMetadata(_Settings):
    model_config = ConfigDict(extra="ignore")

    name: str | None = Field(default=None, min_length=1)
    version: str | None = Field(default=None, min_length=1)


class _DatasetEval(_Settings):
    default_suite: str | None = Field(default=None, min_length=1)


class _Manifest(_Settings):
    dataset: _DatasetMetadata = Field(default_factory=_DatasetMetadata)
    eval: _DatasetEval = Field(default_factory=_DatasetEval)
    tasks: list[_TaskEntry] | None = None


class _TaskEval(_Settings):
    suite: str | None = Field(default=None, min_length=1)
    params: dict[str, JsonValue] | None = None


class _TimedSettings(_Settings):
    timeout_sec: float | None = Field(default=None, gt=0, allow_inf_nan=False)


class _VerifierSettings(_TimedSettings):
    environment_mode: str | None = None


class _TaskSettings(_Settings):
    eval: _TaskEval = Field(default_factory=_TaskEval)
    environment: SandboxConfig = Field(default_factory=SandboxConfig)
    agent: _TimedSettings = Field(default_factory=_TimedSettings)
    verifier: _VerifierSettings = Field(default_factory=_VerifierSettings)


def parse_manifest(
    raw: bytes, source: str, default_name: str
) -> tuple[DatasetManifest, dict[str, PurePosixPath] | None]:
    try:
        data = tomllib.loads(raw.decode("utf-8"))
        data.pop("metadata", None)
        settings = _Manifest.model_validate(data)
        manifest = DatasetManifest(
            name=settings.dataset.name or default_name,
            version=settings.dataset.version,
            default_eval_suite=settings.eval.default_suite,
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


def parse_task(
    task_id: str, instruction: bytes, settings_toml: bytes, *, sandbox_files_uri: str | None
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
    sandbox = settings.environment
    if reserved := sandbox.model_fields_set & {"sandbox_id", "sandbox_files_uri"}:
        raise ValueError(f"Reserved fields in [environment]: {', '.join(sorted(reserved))}")
    if sandbox_files_uri is not None:
        sandbox = sandbox.model_copy(update={"sandbox_files_uri": sandbox_files_uri})
    return Task(
        id=task_id,
        instruction=text,
        eval_suite=settings.eval.suite,
        eval_params=settings.eval.params,
        sandbox=sandbox if sandbox.model_fields_set else None,
        agent_timeout=_duration(settings.agent.timeout_sec, "agent.timeout_sec"),
        verifier_timeout=_duration(settings.verifier.timeout_sec, "verifier.timeout_sec"),
    )


def _duration(seconds: float | None, field: str) -> timedelta | None:
    if seconds is None:
        return None
    duration = timedelta(seconds=seconds)
    if duration == timedelta(0):
        raise ValueError(f"{field} must be a positive duration in seconds")
    return duration
