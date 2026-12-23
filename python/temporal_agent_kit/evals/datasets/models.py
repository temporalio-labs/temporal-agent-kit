"""Dataset references, manifests, and tasks. Nothing here depends on the agent that runs them."""

from typing import Any, Generic, cast

from pydantic import BaseModel, ConfigDict, Field, JsonValue
from typing_extensions import TypeVar

from temporal_agent_kit.sandbox import SandboxConfig

LoaderData = TypeVar("LoaderData", default=None)
"""What a loader records about each task, such as a Pydantic model; ``None`` for nothing."""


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
    tasks: tuple[TaskRef[LoaderData], ...] = Field(default=(), strict=False)


class TaskEval(BaseModel):
    """How to score a task: ``[eval]`` in its ``task.toml``. Harbor has no such table, so an unknown
    field is a mistake here, not a setting for another tool."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    # The Workflow Type of the suite that scores it. ``None`` for the experiment's default.
    suite: str | None = Field(default=None, min_length=1)
    # The suite's params, as JSON. ``None`` for the suite's own defaults.
    params: dict[str, JsonValue] | None = None


class AgentTaskSettings(BaseModel):
    """How to run the agent on a task: ``[agent]`` in its ``task.toml``.

    The experiment enforces ``timeout_sec``, and puts the user and network settings in the sandbox it
    passes to the agent. Extra fields are the dataset's own: each fills the field of that name in the
    agent's init data, and is ignored by an agent that has none."""

    model_config = ConfigDict(extra="allow", frozen=True, strict=True)
    __pydantic_extra__: dict[str, JsonValue] = Field(init=False)

    # How long it may run. ``None`` for the experiment's trial timeout.
    timeout_sec: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    # The sandbox user its commands run as, by name or UID.
    user: str | int | None = None
    # The network access it has while it runs, such as "no-network", and the hosts an "allowlist"
    # allows. As in Harbor, a mode here replaces both settings in ``[environment]``.
    network_mode: str | None = None
    allowed_hosts: list[str] | None = None


class VerifierTaskSettings(BaseModel):
    """How to run a task's eval suite, which does the verifier's work here: ``[verifier]`` in its
    ``task.toml``. The suite's evaluators open the agent's sandbox, so a task's separate verifier
    environment is ignored."""

    model_config = ConfigDict(frozen=True, strict=True)

    # How long it may run. ``None`` for the experiment's trial timeout.
    timeout_sec: float | None = Field(default=None, gt=0, allow_inf_nan=False)


class Task(BaseModel):
    """One task: what to ask an agent, how to score it, and what running it takes.

    Its fields are the tables of a Harbor ``task.toml``, plus the task's ID and instruction. Harbor
    keeps settings for its other tools in the same file, so fields not named here are ignored."""

    model_config = ConfigDict(frozen=True, strict=True)

    id: str = Field(min_length=1)
    instruction: str = Field(min_length=1)
    eval: TaskEval = TaskEval()
    # The sandbox it needs, for the ``sandbox`` field of the agent's init data. ``None`` for a task
    # that needs none.
    environment: SandboxConfig | None = None
    agent: AgentTaskSettings = AgentTaskSettings()
    verifier: VerifierTaskSettings = VerifierTaskSettings()
