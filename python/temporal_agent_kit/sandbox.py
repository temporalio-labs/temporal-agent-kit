"""What an agent needs to provision its sandbox, and how it refuses one it cannot provide."""

from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, JsonValue
from temporalio.exceptions import ApplicationError

UNSUPPORTED_SANDBOX_ERROR = "UnsupportedSandbox"
"""The error type of :class:`UnsupportedSandbox`, which an experiment reads to mark a trial
``unsupported`` instead of failed."""


class SandboxConfig(BaseModel):
    """The sandbox an agent works in. ``None`` leaves a setting to the agent. Extra fields are
    kept as they are, for options only some agents understand."""

    model_config = ConfigDict(extra="allow", frozen=True, strict=True)
    __pydantic_extra__: dict[str, JsonValue] = Field(init=False)

    # Names the sandbox, so evaluators can open the one the agent used. An experiment sets it to
    # the trial's UUID for each dataset task.
    sandbox_id: str | None = Field(default=None, min_length=1)
    docker_image: str | None = Field(default=None, min_length=1)
    # The folder of build inputs, such as a Dockerfile. ``None`` when there are none.
    sandbox_files_uri: str | None = Field(default=None, min_length=1)
    cpus: Annotated[float, Field(gt=0, allow_inf_nan=False)] | None = None
    gpus: int | None = Field(default=None, ge=0)
    memory_mb: int | None = Field(default=None, gt=0)
    storage_mb: int | None = Field(default=None, gt=0)
    # Named as in a task's ``[environment]`` table, where it comes from.
    build_timeout_sec: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    # The user the agent's commands run as, by name or UID.
    user: str | int | None = None
    # The network access it has, such as "no-network", and the hosts an "allowlist" allows.
    network_mode: str | None = None
    allowed_hosts: list[str] | None = None


class UnsupportedSandbox(ApplicationError):
    """The agent cannot provide the sandbox it was asked for, such as one with GPUs.

    Raise it from ``@agent.setup``, or from an Activity that setup calls, before the agent does
    any work. An experiment then reports the trial as ``unsupported`` and leaves it out of its
    scores."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason, type=UNSUPPORTED_SANDBOX_ERROR, non_retryable=True)
