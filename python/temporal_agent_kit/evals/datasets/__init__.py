"""Dataset loader protocol and normalized experiment task models."""

from datetime import timedelta
from typing import Protocol

from pydantic import BaseModel, ConfigDict, Field, JsonValue

from temporal_agent_kit.sandbox import SandboxConfig

PREPARE_DATASET_ACTIVITY = "agentkit.eval.prepare_dataset"


class DatasetRef(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    uri: str = Field(min_length=1)
    digest: str | None = None


class DatasetManifest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    name: str = Field(min_length=1)
    version: str | None = Field(default=None, min_length=1)
    source_revision: str | None = Field(default=None, min_length=1)
    default_eval_suite: str | None = Field(default=None, min_length=1)


class Task(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    id: str = Field(min_length=1)
    instruction: str = Field(min_length=1)
    eval_suite: str | None = Field(default=None, min_length=1)
    eval_params: dict[str, JsonValue] | None = None
    sandbox: SandboxConfig | None = None
    agent_timeout: timedelta | None = None
    verifier_timeout: timedelta | None = None


class DatasetLoader(Protocol):
    async def load_dataset(self, ref: DatasetRef) -> tuple[DatasetManifest, list[Task]]: ...
