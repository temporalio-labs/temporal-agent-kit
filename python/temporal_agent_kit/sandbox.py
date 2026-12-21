"""Configuration for provisioning an agent sandbox."""

from datetime import timedelta
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, JsonValue


class BuildFile(BaseModel):
    """A file relative to the build context, with its content hash and permissions."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    path: str
    digest: str
    mode: int


class BuildContextRef(BaseModel):
    """Reference to the build files observed while loading a task."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    task_uri: str = Field(min_length=1)
    files: tuple[BuildFile, ...] = Field(strict=False)


class SandboxConfig(BaseModel):
    """Build inputs, resource settings, agent-specific options, and the sandbox ID."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    sandbox_id: str | None = Field(default=None, min_length=1)
    docker_image: str | None = Field(default=None, min_length=1)
    build_context: BuildContextRef | None = None
    cpus: Annotated[float, Field(gt=0, allow_inf_nan=False)] | None = None
    gpus: int | None = Field(default=None, ge=0)
    memory_mb: int | None = Field(default=None, gt=0)
    storage_mb: int | None = Field(default=None, gt=0)
    build_timeout_sec: float | None = Field(default=None, ge=1e-6, lt=timedelta.max.total_seconds())
    options: dict[str, JsonValue] = Field(default_factory=dict)
