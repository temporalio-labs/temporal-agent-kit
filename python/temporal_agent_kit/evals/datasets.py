"""Source-independent inputs returned by experiment dataset loaders."""

from contextlib import AbstractAsyncContextManager
from datetime import timedelta
from pathlib import Path
from typing import Annotated, Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field, JsonValue

PREPARE_DATASET_ACTIVITY = "agentkit.eval.prepare_dataset"

NonEmptyText = Annotated[str, Field(min_length=1)]
PositiveSize = Annotated[int, Field(gt=0)]


class _DatasetModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class DatasetRef(_DatasetModel):
    """Reference understood by the loader configured on the experiment worker."""

    uri: NonEmptyText
    digest: str | None = None


class DatasetManifest(_DatasetModel):
    """Dataset metadata and ordered, loader-local task IDs."""

    name: NonEmptyText
    task_ids: tuple[NonEmptyText, ...]
    version: NonEmptyText | None = None
    source_revision: NonEmptyText | None = None
    default_eval_suite: NonEmptyText | None = None


class BuildFile(_DatasetModel):
    """A file relative to the build context, with its content hash and permissions."""

    path: str
    sha256: str
    mode: int


class BuildContextRef(_DatasetModel):
    """Reference to the build files observed while loading a task."""

    dataset: DatasetRef
    task_id: str
    files: tuple[BuildFile, ...]


class WorkspaceRequirements(_DatasetModel):
    """Inputs a workspace integration can use to provision a task."""

    image: NonEmptyText | None = None
    build_context: BuildContextRef | None = None
    cpus: Annotated[float, Field(gt=0, allow_inf_nan=False)] | None = None
    memory_mb: PositiveSize | None = None
    storage_mb: PositiveSize | None = None
    build_timeout: timedelta | None = None


class DatasetTask(_DatasetModel):
    """Normalized task data before handler and eval suite selection."""

    id: NonEmptyText
    instruction: NonEmptyText
    name: NonEmptyText | None = None
    eval_suite: NonEmptyText | None = None
    eval_params: dict[str, JsonValue] | None = None
    workspace: WorkspaceRequirements | None = None
    agent_timeout: timedelta | None = None
    verifier_timeout: timedelta | None = None
    verifier_environment: Literal["shared", "separate"] | None = None


class DatasetAgentInput(_DatasetModel):
    """Typed data supplied to the agent startup field selected for a dataset."""

    sandbox_id: str
    workspace: WorkspaceRequirements | None = None
    agent_timeout: timedelta | None = None


class DatasetLoader(Protocol):
    """Resolve a dataset and read its tasks on the worker."""

    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest: ...

    async def load_task(self, ref: DatasetRef, task_id: str) -> DatasetTask: ...

    def stage_build_context(self, context: BuildContextRef) -> AbstractAsyncContextManager[Path]:
        """Stage and verify the build bytes before creating the workspace."""
        ...
