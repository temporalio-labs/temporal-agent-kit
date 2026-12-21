"""Source-independent inputs returned by experiment dataset loaders."""

from contextlib import AbstractAsyncContextManager
from datetime import timedelta
from pathlib import Path
from typing import Annotated, Protocol

from pydantic import BaseModel, ConfigDict, Field, JsonValue

PREPARE_DATASET_ACTIVITY = "agentkit.eval.prepare_dataset"


class _DatasetModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class DatasetRef(_DatasetModel):
    """Reference understood by the loader configured on the experiment worker."""

    uri: str = Field(min_length=1)
    digest: str | None = None


class DatasetManifest(_DatasetModel):
    """Dataset metadata and ordered, loader-local task IDs."""

    name: str = Field(min_length=1)
    task_ids: tuple[Annotated[str, Field(min_length=1)], ...]
    version: str | None = Field(default=None, min_length=1)
    source_revision: str | None = Field(default=None, min_length=1)
    default_eval_suite: str | None = Field(default=None, min_length=1)


class BuildFile(_DatasetModel):
    """A file relative to the build context, with its content hash and permissions."""

    path: str
    sha256: str
    mode: int


class BuildContextRef(_DatasetModel):
    """Reference to the build files observed while loading a task."""

    dataset: DatasetRef
    task_id: str
    files: tuple[BuildFile, ...] = Field(strict=False)


class WorkspaceRequirements(_DatasetModel):
    """Inputs a workspace integration can use to provision a task."""

    image: str | None = Field(default=None, min_length=1)
    build_context: BuildContextRef | None = None
    cpus: Annotated[float, Field(gt=0, allow_inf_nan=False)] | None = None
    memory_mb: int | None = Field(default=None, gt=0)
    storage_mb: int | None = Field(default=None, gt=0)
    build_timeout: timedelta | None = Field(default=None, strict=False)


class DatasetTask(_DatasetModel):
    """Normalized task data before handler and eval suite selection."""

    id: str = Field(min_length=1)
    instruction: str = Field(min_length=1)
    name: str | None = Field(default=None, min_length=1)
    eval_suite: str | None = Field(default=None, min_length=1)
    eval_params: dict[str, JsonValue] | None = None
    workspace: WorkspaceRequirements | None = None
    agent_timeout: timedelta | None = None
    verifier_timeout: timedelta | None = None


class DatasetLoader(Protocol):
    """Resolve a dataset and read its tasks on the worker."""

    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest: ...

    async def load_task(self, ref: DatasetRef, task_id: str) -> DatasetTask: ...

    def stage_build_context(self, context: BuildContextRef) -> AbstractAsyncContextManager[Path]:
        """Stage and verify the build bytes before creating the workspace."""
        ...
