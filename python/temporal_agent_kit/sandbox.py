from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, JsonValue
from temporalio.exceptions import ApplicationError

UNSUPPORTED_SANDBOX_ERROR = "UnsupportedSandbox"


class SandboxConfig(BaseModel):
    """``None`` leaves a setting to the agent. Extra fields are kept, for options only some agents
    understand."""

    model_config = ConfigDict(extra="allow", frozen=True, strict=True)
    __pydantic_extra__: dict[str, JsonValue] = Field(init=False)

    # An experiment sets it to the trial's UUID, so evaluators can open the sandbox the agent used.
    sandbox_id: str | None = Field(default=None, min_length=1)
    docker_image: str | None = Field(default=None, min_length=1)
    # The folder of build inputs, such as a Dockerfile.
    sandbox_files_uri: str | None = Field(default=None, min_length=1)
    cpus: Annotated[float, Field(gt=0, allow_inf_nan=False)] | None = None
    gpus: int | None = Field(default=None, ge=0)
    memory_mb: int | None = Field(default=None, gt=0)
    storage_mb: int | None = Field(default=None, gt=0)
    build_timeout_sec: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    user: str | int | None = None
    # Harbor's modes: "public", "no-network", or "allowlist", which allows only ``allowed_hosts``.
    network_mode: str | None = None
    allowed_hosts: list[str] | None = None


class UnsupportedSandbox(ApplicationError):
    """Raise it from ``@agent.setup``, or an Activity setup calls, for an experiment to report the
    trial as ``unsupported`` instead of failed."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason, type=UNSUPPORTED_SANDBOX_ERROR, non_retryable=True)
