"""The Temporal Schedules that start this server's agents: list, read, create and change them.

A schedule here is one that starts an agent in the server's registry, on that agent's task queue,
whoever created it. Temporal holds everything about it, so nothing is kept in the server beyond a
few seconds' copy of the list that its viewers share.

Listing takes one call for the schedules and one visibility query for all their runs. Neither says
which task queue a schedule starts on, so the server saves it in the schedule's memo and describes
the schedules created elsewhere.
"""

from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import Awaitable, Callable
from datetime import date, datetime, timedelta, timezone
from itertools import islice
from time import monotonic
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, ValidationError
from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionExecutionStartWorkflow,
    ScheduleActionStartWorkflow,
    ScheduleAlreadyRunningError,
    ScheduleDescription,
    ScheduleHandle,
    ScheduleListActionStartWorkflow,
    ScheduleListDescription,
    ScheduleOverlapPolicy,
    SchedulePolicy,
    ScheduleSpec,
    ScheduleState,
    ScheduleUpdate,
    ScheduleUpdateInput,
    WorkflowExecution,
    WorkflowExecutionStatus,
)
from temporalio.common import SearchAttributeKey
from temporalio.service import RPCError, RPCStatusCode

from temporal_agent_kit.agent_protocol import AgentConfig, AgentMessage
from temporal_agent_kit.web.agent_starts import validated_start_data
from temporal_agent_kit.web.registry import AgentDescriptor, AgentRegistry
from temporal_agent_kit.web.registry_changes import UnknownAgent
from temporal_agent_kit.web.schedule_times import (
    FormTiming,
    InvalidTiming,
    Timing,
    due_times,
    end_of_day,
    timed_spec,
    timing_of,
    zone,
)
from temporal_agent_kit.web.sessions import quoted, sessions_query

# The most schedules one call returns. A namespace with more lists only its first page.
MAX_SCHEDULES = 1000
# How far the list draws runs, either side of now.
LIST_WINDOW = timedelta(days=7)
# Runs drawn one by one on each side of a schedule's row; more are too close together to tell apart.
MAX_MARKS = 100
# Visibility calls one list spends on runs, 1,000 runs each.
_MAX_RUN_PAGES = 5
_RUN_PAGE = 1000
RECENT_RUNS = 20
# Schedules described at once, for the ones whose list entry doesn't say enough.
_DESCRIBES_AT_ONCE = 10
# How far ahead to look for a limited schedule's last run.
_LAST_RUN_HORIZON = timedelta(days=400)
# The server's default for how long an ended schedule stays after its last activity.
_ENDED_KEPT_FOR = timedelta(days=7)
_MAX_MISSED = 1000

_MEMO = "agent_kit_schedule"
_PAUSED_NOTE = "Paused from the Agent Kit console."
_RESUMED_NOTE = "Resumed from the Agent Kit console."

_SCHEDULED_BY = SearchAttributeKey.for_keyword("TemporalScheduledById")
_SCHEDULED_AT = SearchAttributeKey.for_datetime("TemporalScheduledStartTime")

Overlap = Literal[
    "skip", "buffer_one", "buffer_all", "cancel_other", "terminate_other", "allow_all"
]


class UnknownSchedule(LookupError):
    """A schedule ID that names no schedule of this server's agents."""

    def __init__(self, schedule_id: str) -> None:
        super().__init__(f"No schedule {schedule_id!r} starts one of this server's agents.")


class ScheduleIdTaken(ValueError):
    def __init__(self, schedule_id: str) -> None:
        super().__init__(f"There is already a schedule {schedule_id!r}.")


class InvalidSchedule(ValueError):
    """A schedule that could not start its agent."""


class ScheduledAgentRetired(ValueError):
    def __init__(self, key: str) -> None:
        super().__init__(
            f"{key!r} is retired, so nothing new starts it. Register it again to schedule it."
        )


# --- What the console sends ---


class FirstMessage(BaseModel):
    """The message a run opens with: one of the agent's handlers, and its input."""

    model_config = ConfigDict(extra="forbid")

    handler: str
    payload: dict[str, JsonValue]


class EndsNever(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: Literal["never"] = "never"


class EndsOnDate(BaseModel):
    """At the end of ``last_day`` in the schedule's time zone."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["date"] = "date"
    last_day: date


class EndsAfterRuns(BaseModel):
    """Once ``runs`` more have started. Skipped runs and "Run now" don't count."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["runs"] = "runs"
    runs: int = Field(ge=1)


Ends = Annotated[EndsNever | EndsOnDate | EndsAfterRuns, Field(discriminator="kind")]


class SchedulePreviewRequest(BaseModel):
    """When a schedule being written would run."""

    model_config = ConfigDict(extra="forbid")

    timing: FormTiming
    time_zone: str
    ends: Ends = EndsNever()


class _ScheduledStart(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # The agent's registry key.
    agent: str
    init_data: dict[str, JsonValue] | None = None
    # ``None`` starts the agent with nothing to do.
    first_message: FirstMessage | None = None
    overlap: Overlap = "skip"
    # ``None`` leaves it to the agent, and 0 never closes an idle run.
    close_after_idle_seconds: float | None = Field(default=None, ge=0)


class CreateScheduleRequest(_ScheduledStart):
    schedule_id: str = Field(min_length=1, max_length=200, pattern=r"^\S(.*\S)?$")
    timing: FormTiming
    time_zone: str
    ends: Ends = EndsNever()


class NewTiming(BaseModel):
    """A schedule's timing and the time zone it is read in, which change together."""

    model_config = ConfigDict(extra="forbid")

    timing: FormTiming
    time_zone: str


class EditScheduleRequest(_ScheduledStart):
    """What a schedule starts from now on. ``when`` and ``ends`` are ``None`` to stay as they
    are, which also keeps what the form can't show."""

    when: NewTiming | None = None
    ends: Ends | None = None


class PauseScheduleRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    note: str | None = None


# --- What the console reads ---


class ScheduledRun(BaseModel):
    """One session a schedule started."""

    session_id: str
    # When it was due, or when someone pressed "Run now". Seconds since the epoch.
    due_at: float
    # ``None`` while it is open.
    closed_at: float | None
    outcome: Literal["open", "finished", "failed", "stopped"]


class Scheduled(BaseModel):
    kind: Literal["scheduled"] = "scheduled"


class Running(BaseModel):
    kind: Literal["running"] = "running"


class Skipping(BaseModel):
    """An open run is keeping later ones from starting."""

    kind: Literal["skipping"] = "skipping"
    open_run: ScheduledRun
    missed: int


class LastFailed(BaseModel):
    kind: Literal["failed"] = "failed"


class Paused(BaseModel):
    kind: Literal["paused"] = "paused"
    note: str | None


class Ended(BaseModel):
    """No run is left. Temporal removes the schedule after a while."""

    kind: Literal["ended"] = "ended"


ScheduleStatus = Annotated[
    Scheduled | Running | Skipping | LastFailed | Paused | Ended, Field(discriminator="kind")
]


class PastRuns(BaseModel):
    """A schedule's runs in the list's window, newest first."""

    # At most ``MAX_MARKS``, the newest.
    runs: list[ScheduledRun]
    # When the oldest one was due, listed or not.
    since: float | None


class UpcomingRuns(BaseModel):
    """When a schedule falls due in the list's window, soonest first."""

    # At most ``MAX_MARKS``, the soonest.
    times: list[float]
    # The last one, listed or not.
    until: float | None


class ScheduleSummary(BaseModel):
    """One schedule, as the list shows it."""

    schedule_id: str
    agent: str
    agent_label: str
    timing: Timing
    time_zone: str
    status: ScheduleStatus
    # ``None`` while paused, or once ended.
    next_run_at: float | None
    past: PastRuns
    upcoming: UpcomingRuns


class ScheduleList(BaseModel):
    schedules: list[ScheduleSummary]
    # When it was read. The runs either side are measured from here.
    read_at: float
    # The namespace holds more schedules than one call returns, so some may be missing.
    truncated: bool
    # Set when there were too many runs to read them all: earlier ones aren't listed.
    runs_since: float | None


class ReadableStart(BaseModel):
    """What each run is sent."""

    kind: Literal["readable"] = "readable"
    init_data: dict[str, JsonValue] | None
    first_message: FirstMessage | None
    # ``None`` leaves it to the agent, and 0 never closes an idle run.
    close_after_idle_seconds: float | None


class UnreadableStart(BaseModel):
    """The schedule sends something other than an agent's config and init data."""

    kind: Literal["unreadable"] = "unreadable"


class ScheduleDetail(ScheduleSummary):
    """One schedule, as its pane shows it."""

    task_queue: str
    start: Annotated[ReadableStart | UnreadableStart, Field(discriminator="kind")]
    overlap: Overlap
    created_at: float
    changed_at: float | None
    # When its end date passes.
    ends_at: float | None
    # Set when it ends after a number of runs, with about when it starts the last one.
    runs_left: int | None
    last_run_at: float | None
    # About when Temporal removes it. ``None`` until it has ended.
    removed_at: float | None
    # The next few times, whatever the window.
    next_runs: list[float]
    recent_runs: list[ScheduledRun]


class SchedulePreview(BaseModel):
    # The first few times.
    next_runs: list[float]
    # Whether ``next_runs`` is all of them.
    complete: bool
    # Times a week, not counting an end.
    runs_a_week: int


# --- Reading ---


class ScheduleListCache:
    """The list its viewers share, read at most once every few seconds: listing schedules and runs
    counts toward the namespace's visibility limit."""

    def __init__(self, keep_for: timedelta = timedelta(seconds=5)) -> None:
        self._keep_for = keep_for.total_seconds()
        self._reading = asyncio.Lock()
        self._changes = 0
        self._kept: tuple[float, ScheduleList] | None = None

    async def read(self, load: Callable[[], Awaitable[ScheduleList]]) -> ScheduleList:
        async with self._reading:
            if self._kept is not None and monotonic() - self._kept[0] < self._keep_for:
                return self._kept[1]
            changes = self._changes
            loaded = await load()
            # A list read across a change may be from before it.
            self._kept = (monotonic(), loaded) if changes == self._changes else None
            return loaded

    def invalidate(self) -> None:
        self._changes += 1
        self._kept = None


async def list_schedules(
    temporal: Client, registry: AgentRegistry, *, now: datetime | None = None
) -> ScheduleList:
    """The schedules that start ``registry``'s agents, with their runs either side of now."""
    now = now or datetime.now(timezone.utc)
    if not registry.agents:
        return ScheduleList(schedules=[], read_at=now.timestamp(), truncated=False, runs_since=None)
    pages = await temporal.list_schedules(page_size=MAX_SCHEDULES)
    _, (runs, runs_since) = await asyncio.gather(
        pages.fetch_next_page(), _runs_by_schedule(temporal, registry, now)
    )
    describing = asyncio.Semaphore(_DESCRIBES_AT_ONCE)

    async def described(schedule_id: str) -> ScheduleDescription | None:
        async with describing:
            return await _described(temporal, schedule_id)

    async def summarized(entry: ScheduleListDescription) -> ScheduleSummary | None:
        if entry.schedule is None or entry.info is None:
            return None
        action = entry.schedule.action
        if not isinstance(action, ScheduleListActionStartWorkflow):
            return None
        agent = registry.by_workflow_type(action.workflow)
        if agent is None:
            return None
        task_queue = await _remembered_queue(entry, action.workflow)
        description = None
        if task_queue is None:
            description = await described(entry.id)
            started = None if description is None else _start_of(description)
            task_queue = None if started is None else started.task_queue
        if task_queue != agent.task_queue:
            return None
        spec, past = entry.schedule.spec, runs.get(entry.id, [])
        missed = _missed(spec, past, now)
        if missed and description is None:
            # Only a schedule set to skip is held up by its open run, and the list doesn't say.
            description = await described(entry.id)
        overlap = None if description is None else description.schedule.policy.overlap
        return _summary(
            entry.id,
            agent,
            spec,
            past,
            now,
            paused=Paused(note=entry.schedule.state.note) if entry.schedule.state.paused else None,
            next_times=entry.info.next_action_times,
            missed=missed if overlap == ScheduleOverlapPolicy.SKIP else 0,
        )

    summaries = await asyncio.gather(*(summarized(entry) for entry in pages.current_page or []))
    return ScheduleList(
        schedules=[summary for summary in summaries if summary is not None],
        read_at=now.timestamp(),
        truncated=pages.next_page_token is not None,
        runs_since=runs_since,
    )


async def get_schedule(
    temporal: Client, registry: AgentRegistry, schedule_id: str, *, now: datetime | None = None
) -> ScheduleDetail:
    """One schedule. Raises :class:`UnknownSchedule` when it starts none of ``registry``'s agents."""
    now = now or datetime.now(timezone.utc)
    (description, action, agent), runs = await asyncio.gather(
        _owned(temporal, registry, schedule_id), _recent_runs(temporal, schedule_id)
    )
    schedule, info = description.schedule, description.info
    spec, state = schedule.spec, schedule.state
    skips = schedule.policy.overlap == ScheduleOverlapPolicy.SKIP
    summary = _summary(
        schedule_id,
        agent,
        spec,
        [run for run in runs if run.closed_at is None or run.due_at >= (now - LIST_WINDOW).timestamp()],
        now,
        paused=Paused(note=state.note) if state.paused else None,
        next_times=info.next_action_times,
        missed=_missed(spec, runs, now) if skips else 0,
        last_run=runs[0] if runs else None,
    )
    runs_left = state.remaining_actions if state.limited_actions else None
    removed_at = None
    if isinstance(summary.status, Ended):
        activity = [info.created_at, info.last_updated_at or info.created_at]
        activity += [
            result.started_at
            for result in info.recent_actions
            if isinstance(result.action, ScheduleActionExecutionStartWorkflow)
        ]
        removed_at = (max(activity) + _ENDED_KEPT_FOR).timestamp()
    return ScheduleDetail(
        **{name: getattr(summary, name) for name in ScheduleSummary.model_fields},
        task_queue=action.task_queue,
        start=await _read_start(temporal, action),
        overlap=_overlap_name(schedule.policy.overlap),
        created_at=info.created_at.timestamp(),
        changed_at=None if info.last_updated_at is None else info.last_updated_at.timestamp(),
        ends_at=None if spec.end_at is None else spec.end_at.timestamp(),
        runs_left=runs_left,
        last_run_at=_last_of(spec, runs_left, now) if runs_left and not state.paused else None,
        removed_at=removed_at,
        next_runs=[] if state.paused else [due.timestamp() for due in info.next_action_times],
        recent_runs=runs,
    )


def preview_schedule(
    request: SchedulePreviewRequest, *, now: datetime | None = None
) -> SchedulePreview:
    """When the schedule would run. Asks Temporal nothing."""
    now = now or datetime.now(timezone.utc)
    spec = timed_spec(request.timing, request.time_zone)
    runs_a_week = sum(1 for _ in due_times(spec, now, now + timedelta(days=7)))
    shown = 5
    if isinstance(request.ends, EndsOnDate):
        spec.end_at = end_of_day(request.ends.last_day, request.time_zone)
    if isinstance(request.ends, EndsAfterRuns):
        shown = min(shown, request.ends.runs)
    times = list(islice(due_times(spec, now, now + _LAST_RUN_HORIZON), shown + 1))
    limited = isinstance(request.ends, EndsAfterRuns) and request.ends.runs <= shown
    return SchedulePreview(
        next_runs=[due.timestamp() for due in times[:shown]],
        complete=limited or (spec.end_at is not None and len(times) <= shown),
        runs_a_week=runs_a_week,
    )


# --- Changing ---


async def create_schedule(
    temporal: Client, registry: AgentRegistry, request: CreateScheduleRequest
) -> ScheduleDetail:
    agent = _schedulable(registry, request)
    if agent.retired:
        raise ScheduledAgentRetired(agent.key)
    spec = timed_spec(request.timing, request.time_zone)
    state = ScheduleState()
    _set_end(spec, state, request.ends)
    action = ScheduleActionStartWorkflow(
        agent.workflow_type,
        args=_start_args(AgentConfig(), request, agent),
        id=request.schedule_id,
        task_queue=agent.task_queue,
    )
    policy = SchedulePolicy(overlap=ScheduleOverlapPolicy[request.overlap.upper()])
    try:
        await temporal.create_schedule(
            request.schedule_id,
            Schedule(action=action, spec=spec, policy=policy, state=state),
            memo={_MEMO: {"workflow_type": agent.workflow_type, "task_queue": agent.task_queue}},
        )
    except ScheduleAlreadyRunningError as exc:
        raise ScheduleIdTaken(request.schedule_id) from exc
    except RPCError as exc:
        raise _refused(exc) from exc
    return await get_schedule(temporal, registry, request.schedule_id)


async def edit_schedule(
    temporal: Client, registry: AgentRegistry, schedule_id: str, request: EditScheduleRequest
) -> ScheduleDetail:
    """Change what ``schedule_id`` starts and when. A run already open keeps its old settings, and
    so does everything about the schedule that the request can't name."""
    _, action, was = await _owned(temporal, registry, schedule_id)
    agent = _schedulable(registry, request)
    if agent.retired and agent.key != was.key:
        raise ScheduledAgentRetired(agent.key)
    sent = await _decoded(temporal, action)
    if sent is None:
        raise InvalidSchedule(
            f"{schedule_id!r} starts its agent with something this server can't read, so it can "
            "only be edited where it was created."
        )
    args = _start_args(sent[0], request, agent)

    def changed(latest: ScheduleUpdateInput) -> ScheduleUpdate:
        schedule = latest.description.schedule
        started = _start_of(latest.description)
        if started is None:
            raise UnknownSchedule(schedule_id)
        started.workflow = agent.workflow_type
        started.task_queue = agent.task_queue
        started.args = args
        schedule.policy.overlap = ScheduleOverlapPolicy[request.overlap.upper()]
        if request.when is not None:
            schedule.spec = _retimed(schedule.spec, request.when)
        if request.ends is not None:
            _set_end(schedule.spec, schedule.state, request.ends)
        return ScheduleUpdate(schedule=schedule)

    try:
        await temporal.get_schedule_handle(schedule_id).update(changed)
    except RPCError as exc:
        raise _refused(exc, schedule_id) from exc
    return await get_schedule(temporal, registry, schedule_id)


async def pause_schedule(
    temporal: Client, registry: AgentRegistry, schedule_id: str, note: str | None
) -> ScheduleDetail:
    said = (note or "").strip() or _PAUSED_NOTE
    return await _act(temporal, registry, schedule_id, lambda handle: handle.pause(note=said))


async def resume_schedule(
    temporal: Client, registry: AgentRegistry, schedule_id: str
) -> ScheduleDetail:
    return await _act(
        temporal, registry, schedule_id, lambda handle: handle.unpause(note=_RESUMED_NOTE)
    )


async def run_schedule_now(
    temporal: Client, registry: AgentRegistry, schedule_id: str
) -> ScheduleDetail:
    """Start a run now, under the schedule's own overlap setting. Works on a paused or ended one."""
    return await _act(temporal, registry, schedule_id, lambda handle: handle.trigger())


async def delete_schedule(temporal: Client, registry: AgentRegistry, schedule_id: str) -> None:
    """Delete it. Its open run carries on, and its sessions stay."""
    await _owned(temporal, registry, schedule_id)
    try:
        await temporal.get_schedule_handle(schedule_id).delete()
    except RPCError as exc:
        raise _refused(exc, schedule_id) from exc


async def _act(
    temporal: Client,
    registry: AgentRegistry,
    schedule_id: str,
    act: Callable[[ScheduleHandle], Awaitable[None]],
) -> ScheduleDetail:
    await _owned(temporal, registry, schedule_id)
    try:
        await act(temporal.get_schedule_handle(schedule_id))
    except RPCError as exc:
        raise _refused(exc, schedule_id) from exc
    return await get_schedule(temporal, registry, schedule_id)


# --- What a schedule starts ---


def _start_of(description: ScheduleDescription) -> ScheduleActionStartWorkflow | None:
    action = description.schedule.action
    return action if isinstance(action, ScheduleActionStartWorkflow) else None


async def _described(temporal: Client, schedule_id: str) -> ScheduleDescription | None:
    try:
        return await temporal.get_schedule_handle(schedule_id).describe()
    except RPCError as exc:
        if exc.status == RPCStatusCode.NOT_FOUND:
            return None
        raise


async def _owned(
    temporal: Client, registry: AgentRegistry, schedule_id: str
) -> tuple[ScheduleDescription, ScheduleActionStartWorkflow, AgentDescriptor]:
    description = await _described(temporal, schedule_id)
    action = None if description is None else _start_of(description)
    if description is None or action is None:
        raise UnknownSchedule(schedule_id)
    agent = registry.by_workflow_type(action.workflow)
    if agent is None or agent.task_queue != action.task_queue:
        raise UnknownSchedule(schedule_id)
    return description, action, agent


async def _remembered_queue(entry: ScheduleListDescription, workflow_type: str) -> str | None:
    """The task queue saved when the schedule was created. An edit can't change a memo, so one
    saved for another agent is out of date."""
    saved = await entry.memo_value(_MEMO, None, type_hint=dict[str, str])
    if saved is None or saved.get("workflow_type") != workflow_type:
        return None
    return saved.get("task_queue")


def _schedulable(registry: AgentRegistry, request: _ScheduledStart) -> AgentDescriptor:
    agent = registry.by_key(request.agent)
    if agent is None:
        raise UnknownAgent(request.agent)
    message = request.first_message
    if message is not None and agent.handlers is not None:
        names = [handler.name for handler in agent.handlers]
        if message.handler not in names:
            raise InvalidSchedule(
                f"{agent.key!r} has no message handler {message.handler!r}. It has: {names}"
            )
    return agent


def _start_args(
    config: AgentConfig, request: _ScheduledStart, agent: AgentDescriptor
) -> list[AgentConfig | dict[str, JsonValue]]:
    """``config`` and init data as the request sets them, keeping the rest of ``config``."""
    message, idle = request.first_message, request.close_after_idle_seconds
    config = config.model_copy(
        update={
            "initial_message": None
            if message is None
            else AgentMessage(type=message.handler, payload=message.payload),
            "close_after_idle": None if idle is None else timedelta(seconds=idle),
        }
    )
    data = validated_start_data(agent.workflow_type, agent.start, request.init_data)
    return [config] if data is None else [config, data]


async def _decoded(
    temporal: Client, action: ScheduleActionStartWorkflow
) -> tuple[AgentConfig, dict[str, JsonValue] | None] | None:
    """What the action sends, or ``None`` when it isn't a config and init data."""
    if not action.args:
        return AgentConfig(), None
    if len(action.args) > 2:
        return None
    hints: list[type] = [AgentConfig, dict]
    try:
        # A described action's arguments are the payloads Temporal holds.
        values = await temporal.data_converter.decode(action.args, hints[: len(action.args)])
    except (ValidationError, ValueError, TypeError, RuntimeError, KeyError):
        return None
    config, data = values[0], values[1] if len(values) > 1 else None
    if not isinstance(config, AgentConfig) or not (data is None or isinstance(data, dict)):
        return None
    return config, data


async def _read_start(
    temporal: Client, action: ScheduleActionStartWorkflow
) -> ReadableStart | UnreadableStart:
    decoded = await _decoded(temporal, action)
    if decoded is None:
        return UnreadableStart()
    config, data = decoded
    message, idle = config.initial_message, config.close_after_idle
    return ReadableStart(
        init_data=data,
        first_message=None
        if message is None
        else FirstMessage(handler=message.type, payload=message.payload),
        close_after_idle_seconds=None if idle is None else idle.total_seconds(),
    )


def _set_end(spec: ScheduleSpec, state: ScheduleState, ends: Ends) -> None:
    spec.end_at, state.limited_actions, state.remaining_actions = None, False, 0
    match ends:
        case EndsOnDate():
            spec.end_at = end_of_day(ends.last_day, spec.time_zone_name or "UTC")
        case EndsAfterRuns():
            state.limited_actions, state.remaining_actions = True, ends.runs


def _retimed(spec: ScheduleSpec, when: NewTiming) -> ScheduleSpec:
    """``spec`` at another timing, from the same start, with the same jitter and last day."""
    retimed = timed_spec(when.timing, when.time_zone)
    retimed.start_at, retimed.jitter, retimed.end_at = spec.start_at, spec.jitter, spec.end_at
    if spec.end_at is not None and (spec.time_zone_name or "UTC") != when.time_zone:
        try:
            last_day = spec.end_at.astimezone(zone(spec.time_zone_name)).date()
        except InvalidTiming:
            last_day = spec.end_at.date()
        retimed.end_at = end_of_day(last_day, when.time_zone)
    return retimed


def _overlap_name(policy: ScheduleOverlapPolicy) -> Overlap:
    match policy:
        case ScheduleOverlapPolicy.SKIP:
            return "skip"
        case ScheduleOverlapPolicy.BUFFER_ONE:
            return "buffer_one"
        case ScheduleOverlapPolicy.BUFFER_ALL:
            return "buffer_all"
        case ScheduleOverlapPolicy.CANCEL_OTHER:
            return "cancel_other"
        case ScheduleOverlapPolicy.TERMINATE_OTHER:
            return "terminate_other"
        case ScheduleOverlapPolicy.ALLOW_ALL:
            return "allow_all"


def _refused(exc: RPCError, schedule_id: str | None = None) -> Exception:
    """What a failed change means to the caller, or ``exc`` itself."""
    if exc.status == RPCStatusCode.INVALID_ARGUMENT:
        return InvalidSchedule(exc.message)
    if exc.status == RPCStatusCode.NOT_FOUND and schedule_id is not None:
        return UnknownSchedule(schedule_id)
    return exc


# --- Runs ---


async def _runs_by_schedule(
    temporal: Client, registry: AgentRegistry, now: datetime
) -> tuple[dict[str, list[ScheduledRun]], float | None]:
    """Every schedule's open runs and those of the list's window, newest first; and, when there
    are too many to read, how far back the ones read go."""
    since = (now - LIST_WINDOW).strftime("%Y-%m-%dT%H:%M:%SZ")
    executions = temporal.list_workflows(
        f"{sessions_query(registry)} AND TemporalScheduledById IS NOT NULL"
        " AND ExecutionStatus != 'ContinuedAsNew'"
        f" AND (StartTime >= '{since}' OR ExecutionStatus = 'Running')",
        page_size=_RUN_PAGE,
    )
    runs: dict[str, list[ScheduledRun]] = defaultdict(list)
    oldest = None
    for _ in range(_MAX_RUN_PAGES):
        await executions.fetch_next_page()
        for execution in executions.current_page or []:
            schedule_id = execution.typed_search_attributes.get(_SCHEDULED_BY)
            if schedule_id is not None:
                runs[schedule_id].append(_run(execution))
                oldest = execution.start_time.timestamp()
        if executions.next_page_token is None:
            oldest = None
            break
    for started in runs.values():
        started.sort(key=lambda run: run.due_at, reverse=True)
    return runs, oldest


async def _recent_runs(temporal: Client, schedule_id: str) -> list[ScheduledRun]:
    executions = temporal.list_workflows(
        f"TemporalScheduledById = {quoted(schedule_id)} AND ExecutionStatus != 'ContinuedAsNew'",
        page_size=RECENT_RUNS,
    )
    await executions.fetch_next_page()
    runs = [_run(execution) for execution in executions.current_page or []]
    return sorted(runs, key=lambda run: run.due_at, reverse=True)


def _run(execution: WorkflowExecution) -> ScheduledRun:
    due_at = execution.typed_search_attributes.get(_SCHEDULED_AT) or execution.start_time
    match execution.status:
        case WorkflowExecutionStatus.RUNNING:
            outcome = "open"
        case WorkflowExecutionStatus.FAILED | WorkflowExecutionStatus.TIMED_OUT:
            outcome = "failed"
        case WorkflowExecutionStatus.CANCELED | WorkflowExecutionStatus.TERMINATED:
            outcome = "stopped"
        case _:
            outcome = "finished"
    return ScheduledRun(
        session_id=execution.id,
        due_at=due_at.timestamp(),
        closed_at=None if execution.close_time is None else execution.close_time.timestamp(),
        outcome=outcome,
    )


def _open_run(runs: list[ScheduledRun]) -> ScheduledRun | None:
    return next((run for run in runs if run.closed_at is None), None)


def _missed(spec: ScheduleSpec, runs: list[ScheduledRun], now: datetime) -> int:
    """How many times have come and gone since the open run was due; 0 when none is open."""
    run = _open_run(runs)
    if run is None:
        return 0
    since = datetime.fromtimestamp(run.due_at, timezone.utc)
    try:
        return sum(1 for _ in islice(due_times(spec, since, now), _MAX_MISSED))
    except InvalidTiming:
        return 0


def _last_of(spec: ScheduleSpec, runs_left: int, now: datetime) -> float | None:
    """About when the last of ``runs_left`` starts, or ``None`` when that is too far off."""
    try:
        times = due_times(spec, now, now + _LAST_RUN_HORIZON)
        last = next(islice(times, runs_left - 1, None), None)
    except InvalidTiming:
        return None
    return None if last is None else last.timestamp()


def _summary(
    schedule_id: str,
    agent: AgentDescriptor,
    spec: ScheduleSpec,
    runs: list[ScheduledRun],
    now: datetime,
    *,
    paused: Paused | None,
    next_times: list[datetime] | tuple[datetime, ...],
    missed: int,
    last_run: ScheduledRun | None = None,
) -> ScheduleSummary:
    next_run = None if paused is not None else next(iter(next_times), None)
    open_run = _open_run(runs)
    last_run = last_run or (runs[0] if runs else None)
    status: ScheduleStatus
    if paused is not None:
        status = paused
    elif open_run is not None and missed and next_run is not None:
        status = Skipping(open_run=open_run, missed=missed)
    elif open_run is not None:
        status = Running()
    elif next_run is None:
        status = Ended()
    elif last_run is not None and last_run.outcome == "failed":
        status = LastFailed()
    else:
        status = Scheduled()
    return ScheduleSummary(
        schedule_id=schedule_id,
        agent=agent.key,
        agent_label=agent.label,
        timing=timing_of(spec),
        time_zone=spec.time_zone_name or "UTC",
        status=status,
        next_run_at=None if next_run is None else next_run.timestamp(),
        past=PastRuns(runs=runs[:MAX_MARKS], since=runs[-1].due_at if runs else None),
        upcoming=_upcoming(spec, now) if next_run is not None else UpcomingRuns(times=[], until=None),
    )


def _upcoming(spec: ScheduleSpec, now: datetime) -> UpcomingRuns:
    end = now + LIST_WINDOW
    try:
        times = list(islice(due_times(spec, now, end), MAX_MARKS + 1))
        until = times[-1] if times else None
        if len(times) > MAX_MARKS:
            # The last one, looked for a day at a time back from the end.
            for back in range(LIST_WINDOW.days):
                latest = end - timedelta(days=back)
                last_day = list(due_times(spec, latest - timedelta(days=1), latest))
                if last_day:
                    until = last_day[-1]
                    break
    except InvalidTiming:
        return UpcomingRuns(times=[], until=None)
    return UpcomingRuns(
        times=[due.timestamp() for due in times[:MAX_MARKS]],
        until=None if until is None else until.timestamp(),
    )
