"""What crosses between an agent and its board's activities: their names, inputs and results.

Imported by workflow code, so it holds data types only. Results are what the model reads, except
where a docstring says the toolset keeps part of one back.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from temporal_agent_kit.boards.fold import TaskState
from temporal_agent_kit.boards.models import (
    BoardCaller,
    BoardEvent,
    BoardFilter,
    BoardId,
    CallbackSpec,
    Retention,
)

JOIN = "board.join"
COMMENT = "board.comment"
READ = "board.read"
LABEL = "board.label"
TASK_CREATE = "board.task_create"
TASK_UPDATE = "board.task_update"
TASK_CLAIM = "board.task_claim"
TASK_ASSIGN = "board.task_assign"
TASK_FINISH = "board.task_finish"
AGENT_CLOSE = "board.agent_close"
REGISTER_WAIT = "board.register_wait"
FINISH_WAIT = "board.finish_wait"
CLOSE = "board.close"
REOPEN = "board.reopen"
PROCESS_DUE = "board.process_due"
DELIVER = "board.deliver"

NOTIFIER_WORKFLOW = "BoardNotifierWorkflow"
NOTIFIER_SIGNAL = "look_again"

MAX_READ = 200

LabelText = Annotated[str, Field(min_length=1, max_length=200)]


def notifier_workflow_id(board_id: str) -> str:
    return f"agent-kit-board-notifier:{board_id}"


def _without_nul(value: Any) -> Any:
    if isinstance(value, str):
        return value.replace("\0", "")
    if isinstance(value, dict):
        return {_without_nul(key): _without_nul(item) for key, item in value.items()}
    return [_without_nul(item) for item in value] if isinstance(value, list) else value


class _Input(BaseModel):
    model_config = ConfigDict(frozen=True)

    @model_validator(mode="before")
    @classmethod
    def _drop_nul(cls, data: Any) -> Any:
        # Postgres can't store it, and a model can write it.
        return _without_nul(data)


class AgentCall(_Input):
    """An agent's operation on a board. How it joined goes with every one, so that an agent
    started on a closed board joins with its first operation after the board is reopened."""

    board_id: BoardId
    caller: BoardCaller
    identity: str | None = Field(description="The identity it asked for; None for its type's.")
    callback: CallbackSpec | None = None
    retention: Retention | None = Field(
        default=None, description="For the board, if this creates it. None for the store's own."
    )


class CommentInput(AgentCall):
    task_id: str
    text: str
    after: int | None = None


class ReadInput(AgentCall):
    show: Literal["events", "tasks", "full_history"] = "events"
    task_id: str | None = None
    labels: dict[str, str] = Field(default_factory=dict)
    after: int | None = None
    limit: int = Field(default=50, ge=1, le=MAX_READ)


class LabelInput(AgentCall):
    task_id: str
    set: dict[LabelText, LabelText] = Field(default_factory=dict)
    unset: tuple[str, ...] = ()
    only_if: dict[str, str | None] = Field(default_factory=dict)


class TaskCreateInput(AgentCall):
    title: str
    description: str = ""
    needs: tuple[str, ...] = ()
    labels: dict[str, str] = Field(default_factory=dict)
    claim: bool = False


class TaskChange(_Input):
    """What to change about a task: a field left ``None`` stays as it is."""

    task_id: str
    title: str | None = None
    description: str | None = None
    needs: tuple[str, ...] | None = None
    reason: str


class TaskUpdateInput(AgentCall):
    change: TaskChange


class TaskClaimInput(AgentCall):
    task_id: str | None = None
    labels: dict[str, str] = Field(default_factory=dict)


class TaskAssignInput(AgentCall):
    task_id: str
    to: str | None = Field(description="An identity on the board, or None for nobody.")


class TaskFinishInput(AgentCall):
    task_id: str
    action: Literal["complete", "fail"]
    summary: str
    after: int | None = None


class AgentCloseInput(AgentCall):
    reason: str | None = None


class RegisterWaitInput(AgentCall):
    filter: BoardFilter
    after: int
    timeout: timedelta = Field(description="How long the turn will hold the wait.")


class FinishWaitInput(AgentCall):
    """The turn has held the wait for long enough. With ``continues``, the agent's callback is to
    get its result, for up to ``remaining`` more, or for as long as it takes if ``None``."""

    wait_id: str
    continues: bool
    remaining: timedelta | None = None


class LifecycleInput(_Input):
    """Closing or reopening a board from the developer's own code."""

    board_id: BoardId
    reason: str | None = None


# ---------------------------------------------------------------------------
# Results
# ---------------------------------------------------------------------------


class Joined(BaseModel):
    """``identity`` is ``None`` on a closed board, which can be read but not joined."""

    identity: str | None
    last_seq: int


class _Mentions(BaseModel):
    mentions_not_on_board: list[str] = Field(
        default_factory=list,
        description="Mentioned names nobody on the board has. An agent that joins with one later "
        "will get the mention.",
    )
    on_board: list[str] = Field(
        default_factory=list, description="Who is on the board, when a mentioned name isn't."
    )


class Commented(_Mentions):
    """A comment was saved."""

    comment_id: str
    task_id: str
    seq: int
    your_identity: str
    note: str | None = None


class MemberView(BaseModel):
    identity: str
    agent_type: str


class TaskView(BaseModel):
    """A task as it is now. ``last_seq`` is the latest event on it, and ``comments`` how many
    comments it has: read them with ``board_read``."""

    task_id: str
    title: str
    description: str
    state: TaskState
    assignee: str | None = None
    waiting: list[str] = Field(default_factory=list, description="Agents waiting on this task.")
    comments: int
    needs: list[str] = Field(default_factory=list)
    labels: dict[str, str] = Field(default_factory=dict)
    blocked_by: str | None = None
    result: str | None = None
    last_seq: int


class BoardRead(BaseModel):
    """Part of a board. ``events`` are in order; pass ``next_after`` as ``after`` for more."""

    board_open: bool
    your_identity: str | None
    members: list[MemberView]
    events: list[BoardEvent] = Field(default_factory=list)
    tasks: list[TaskView] = Field(default_factory=list)
    earlier: bool = Field(default=False, description="Whether there is more before these events.")
    more: bool = Field(default=False, description="Whether there is more after these events.")
    next_after: int


class Labeled(BaseModel):
    task_id: str
    labels: dict[str, str]
    seq: int


class TaskSaved(_Mentions):
    task: TaskView
    your_identity: str


class NoTaskReady(BaseModel):
    """No ready task matched."""

    status: Literal["no_task_ready"] = "no_task_ready"


class ClaimResult(BaseModel):
    """``task`` is ``None`` if no ready one matched."""

    task: TaskView | None


class BoardClosedResult(BaseModel):
    seq: int
    canceled_tasks: int


class RegisteredWait(BaseModel):
    """``event`` is set if one already matched, so there is nothing to wait for."""

    wait_id: str | None
    event: BoardEvent | None = None


class FinishedWait(BaseModel):
    event: BoardEvent | None = None
    continued: bool = False


# ---------------------------------------------------------------------------
# The notifier
# ---------------------------------------------------------------------------


class ProcessDueInput(_Input):
    board_id: BoardId
    now: datetime


class DeliverInput(_Input):
    """One wake-up owed: a wait's result to its tool call, or a batch to an agent's handler."""

    board_id: BoardId
    kind: Literal["wait", "batch"]
    id: str


class Due(BaseModel):
    """What the notifier has to deliver now, and how long until something else falls due."""

    deliveries: list[DeliverInput]
    next_due_in: timedelta | None
