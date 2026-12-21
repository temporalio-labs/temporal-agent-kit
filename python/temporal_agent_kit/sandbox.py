"""Configuration for provisioning an agent sandbox."""

from datetime import timedelta
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, JsonValue


class _SandboxModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class DatasetRef(_SandboxModel):
    """Reference understood by a dataset loader."""

    uri: str = Field(min_length=1)
    digest: str | None = None


class BuildFile(_SandboxModel):
    """A file relative to the build context, with its content hash and permissions."""

    path: str
    sha256: str
    mode: int


class BuildContextRef(_SandboxModel):
    """Reference to the build files observed while loading a task."""

    dataset: DatasetRef
    task_id: str
    files: tuple[BuildFile, ...] = Field(strict=False)


class SandboxConfig(_SandboxModel):
    """Build inputs, resource settings, agent-specific options, and the sandbox ID."""

    sandbox_id: str | None = Field(default=None, min_length=1)
    image: str | None = Field(default=None, min_length=1)
    build_context: BuildContextRef | None = None
    cpus: Annotated[float, Field(gt=0, allow_inf_nan=False)] | None = None
    gpus: int | None = Field(default=None, ge=0)
    memory_mb: int | None = Field(default=None, gt=0)
    storage_mb: int | None = Field(default=None, gt=0)
    build_timeout: timedelta | None = Field(default=None, strict=False)
    options: dict[str, JsonValue] = Field(default_factory=dict)
