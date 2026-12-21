"""Dataset references, manifests, and tasks."""

from datetime import timedelta
from typing import Any, Generic, cast

from pydantic import BaseModel, ConfigDict, Field, JsonValue
from typing_extensions import TypeVar

from temporal_agent_kit.sandbox import SandboxConfig

LoaderData = TypeVar("LoaderData", default=None)
"""What a loader records about each task, such as a Pydantic model; ``None`` for nothing."""


class DatasetRef(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    uri: str = Field(min_length=1)


class TaskRef(BaseModel, Generic[LoaderData]):
    """A task in a dataset, and what its loader recorded about it while reading the dataset.

    ``loader_data`` is kept in Workflow history and given back to ``load_task`` on any worker. A
    loader that records some names its type in ``TaskRef[...]``, and must then set it on every
    reference.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    id: str = Field(min_length=1)
    uri: str = Field(min_length=1)
    # The default is validated, so only a reference without a data type can leave it out.
    loader_data: LoaderData = Field(
        default=cast(Any, None), validate_default=True, exclude_if=lambda value: value is None
    )


class DatasetManifest(BaseModel, Generic[LoaderData]):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    name: str = Field(min_length=1)
    version: str | None = Field(default=None, min_length=1)
    source_revision: str | None = Field(default=None, min_length=1)
    default_eval_suite: str | None = Field(default=None, min_length=1)
    tasks: tuple[TaskRef[LoaderData], ...] = Field(default=(), strict=False)


class Task(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    id: str = Field(min_length=1)
    instruction: str = Field(min_length=1)
    eval_suite: str | None = Field(default=None, min_length=1)
    eval_params: dict[str, JsonValue] | None = None
    sandbox: SandboxConfig | None = None
    agent_timeout: timedelta | None = None
    verifier_timeout: timedelta | None = None
