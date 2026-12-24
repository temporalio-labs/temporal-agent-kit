from typing import Any, Generic, Self, cast

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator
from typing_extensions import TypeVar

from temporal_agent_kit.sandbox import SandboxConfig

LoaderData = TypeVar("LoaderData", default=None)


class DatasetRef(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    uri: str = Field(min_length=1)


class TaskRef(BaseModel, Generic[LoaderData]):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    id: str = Field(min_length=1)
    uri: str = Field(min_length=1)
    # What the loader recorded while reading the dataset, given back to its ``load_task``. The
    # default is validated so that a loader using ``TaskRef[SomeType]`` can't leave it out.
    loader_data: LoaderData = Field(
        default=cast(Any, None), validate_default=True, exclude_if=lambda value: value is None
    )


class DatasetManifest(BaseModel, Generic[LoaderData]):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    name: str = Field(min_length=1)
    version: str | None = Field(default=None, min_length=1)
    source_revision: str | None = Field(default=None, min_length=1)
    tasks: tuple[TaskRef[LoaderData], ...] = Field(default=(), strict=False)


class TaskEval(BaseModel):
    # ``[eval]`` is ours, not Harbor's, so an unknown field is a mistake and not another tool's.
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    suite: str | None = Field(default=None, min_length=1)
    params: dict[str, JsonValue] | None = None


class AgentTaskSettings(BaseModel):
    # Each extra field fills the field of the same name in the agent's init data, if it has one.
    model_config = ConfigDict(extra="allow", frozen=True, strict=True)
    __pydantic_extra__: dict[str, JsonValue] = Field(init=False)

    timeout_sec: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    # These three go in the agent's ``SandboxConfig``, over the ones in ``[environment]``.
    user: str | int | None = None
    network_mode: str | None = None
    allowed_hosts: list[str] | None = None

    @model_validator(mode="after")
    def validate_network(self) -> Self:
        if self.allowed_hosts is not None and self.network_mode is None:
            raise ValueError("allowed_hosts requires a network_mode")
        return self


class VerifierTaskSettings(BaseModel):
    model_config = ConfigDict(frozen=True, strict=True)

    # Limits the eval suite, which does the work of Harbor's verifier.
    timeout_sec: float | None = Field(default=None, gt=0, allow_inf_nan=False)


class Task(BaseModel):
    """The tables of a Harbor ``task.toml``, plus the task's ID and instruction. Tables and fields
    we don't use are ignored."""

    model_config = ConfigDict(frozen=True, strict=True)

    id: str = Field(min_length=1)
    instruction: str = Field(min_length=1)
    eval: TaskEval = TaskEval()
    environment: SandboxConfig | None = None
    agent: AgentTaskSettings = AgentTaskSettings()
    verifier: VerifierTaskSettings = VerifierTaskSettings()
    # Whether the task's folder has a ``tests/test.sh`` for ``RunTaskTests`` to run.
    has_tests: bool = False
