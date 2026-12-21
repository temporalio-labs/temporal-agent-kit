"""Dataset loader protocol and normalized experiment task models."""

from contextlib import AbstractAsyncContextManager
from datetime import timedelta
from pathlib import Path
from typing import Annotated, Protocol

from pydantic import BaseModel, ConfigDict, Field, JsonValue

from temporal_agent_kit.sandbox import BuildContextRef, DatasetRef, SandboxConfig

PREPARE_DATASET_ACTIVITY = "agentkit.eval.prepare_dataset"


class _DatasetModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class DatasetManifest(_DatasetModel):
    """Dataset metadata and ordered, loader-local task IDs."""

    name: str = Field(min_length=1)
    task_ids: tuple[Annotated[str, Field(min_length=1)], ...]
    version: str | None = Field(default=None, min_length=1)
    source_revision: str | None = Field(default=None, min_length=1)
    default_eval_suite: str | None = Field(default=None, min_length=1)


class DatasetTask(_DatasetModel):
    """Normalized task data before handler and eval suite selection."""

    id: str = Field(min_length=1)
    instruction: str = Field(min_length=1)
    name: str | None = Field(default=None, min_length=1)
    eval_suite: str | None = Field(default=None, min_length=1)
    eval_params: dict[str, JsonValue] | None = None
    sandbox: SandboxConfig | None = None
    agent_timeout: timedelta | None = None
    verifier_timeout: timedelta | None = None


class DatasetLoader(Protocol):
    """Resolve a dataset and read its tasks on the worker."""

    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest: ...

    async def load_task(self, ref: DatasetRef, task_id: str) -> DatasetTask: ...

    def stage_build_context(self, context: BuildContextRef) -> AbstractAsyncContextManager[Path]:
        """Stage and verify the build files before creating the sandbox."""
        ...
