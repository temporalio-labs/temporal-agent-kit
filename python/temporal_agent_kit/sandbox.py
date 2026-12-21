"""Configuration for provisioning an agent sandbox."""

from datetime import timedelta
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, JsonValue


class SandboxConfig(BaseModel):
    """Build inputs, resource settings, agent-specific options, and the sandbox ID."""

    model_config = ConfigDict(extra="allow", frozen=True, strict=True)
    __pydantic_extra__: dict[str, JsonValue] = Field(init=False)

    sandbox_id: str | None = Field(default=None, min_length=1)
    docker_image: str | None = Field(default=None, min_length=1)
    sandbox_files_uri: str | None = Field(default=None, min_length=1)
    cpus: Annotated[float, Field(gt=0, allow_inf_nan=False)] | None = None
    gpus: int | None = Field(default=None, ge=0)
    memory_mb: int | None = Field(default=None, gt=0)
    storage_mb: int | None = Field(default=None, gt=0)
    build_timeout_sec: float | None = Field(default=None, ge=1e-6, lt=timedelta.max.total_seconds())
