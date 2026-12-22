"""Dataset references, manifests, and tasks. Nothing here depends on the agent that runs them."""

from datetime import timedelta
from typing import Any, Generic, cast

from pydantic import BaseModel, ConfigDict, Field, JsonValue
from temporalio.exceptions import ApplicationError
from typing_extensions import TypeVar

from temporal_agent_kit.sandbox import SandboxConfig

LoaderData = TypeVar("LoaderData", default=None)
"""What a loader records about each task, such as a Pydantic model; ``None`` for nothing."""

UNSUPPORTED_TASK_ERROR = "UnsupportedTask"
"""The error type of :class:`UnsupportedTask`, which an experiment reads to mark a task's trials
``unsupported`` instead of failing to prepare the dataset."""


class DatasetRef(BaseModel):
    """Where a dataset is, as the experiment worker's ``DatasetLoader`` reads it."""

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
    """What a dataset is and which tasks it holds, in the order an experiment runs them."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    name: str = Field(min_length=1)
    # The version the dataset's author gave it. ``None`` when it names none.
    version: str | None = Field(default=None, min_length=1)
    # The exact revision read, such as a commit SHA. ``None`` when the source has none.
    source_revision: str | None = Field(default=None, min_length=1)
    # The Workflow Type of the suite that scores tasks naming none. ``None`` when every task must
    # name its own.
    default_eval_suite: str | None = Field(default=None, min_length=1)
    tasks: tuple[TaskRef[LoaderData], ...] = Field(default=(), strict=False)


class Task(BaseModel):
    """One task: what to ask an agent, how to score it, and what running it takes."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    id: str = Field(min_length=1)
    instruction: str = Field(min_length=1)
    # The Workflow Type of the suite that scores it. ``None`` for the dataset's default.
    eval_suite: str | None = Field(default=None, min_length=1)
    # The suite's params, as JSON. ``None`` for the suite's own defaults.
    eval_params: dict[str, JsonValue] | None = None
    # ``None`` for a task that needs no sandbox.
    sandbox: SandboxConfig | None = None
    # How long the agent and the eval suite may each run. ``None`` for the experiment's trial
    # timeout.
    agent_timeout: timedelta | None = Field(default=None, gt=timedelta(0))
    eval_timeout: timedelta | None = Field(default=None, gt=timedelta(0))


class UnsupportedTask(ApplicationError):
    """A valid task that no agent can run here. Raise it from ``DatasetLoader.load_task``: the
    experiment reports the task's trials as ``unsupported`` and runs the others."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason, type=UNSUPPORTED_TASK_ERROR, non_retryable=True)
