"""Dataset references, manifests, and tasks."""

from datetime import timedelta

from pydantic import BaseModel, ConfigDict, Field, JsonValue

from temporal_agent_kit.sandbox import BuildFile, SandboxConfig


class DatasetRef(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    uri: str = Field(min_length=1)


class TaskRef(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    id: str = Field(min_length=1)
    uri: str = Field(min_length=1)
    files: tuple[BuildFile, ...] = Field(default=(), strict=False)


class DatasetManifest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    name: str = Field(min_length=1)
    version: str | None = Field(default=None, min_length=1)
    source_revision: str | None = Field(default=None, min_length=1)
    default_eval_suite: str | None = Field(default=None, min_length=1)
    tasks: tuple[TaskRef, ...] = Field(default=(), strict=False)


class Task(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    id: str = Field(min_length=1)
    instruction: str = Field(min_length=1)
    eval_suite: str | None = Field(default=None, min_length=1)
    eval_params: dict[str, JsonValue] | None = None
    sandbox: SandboxConfig | None = None
    agent_timeout: timedelta | None = None
    verifier_timeout: timedelta | None = None
