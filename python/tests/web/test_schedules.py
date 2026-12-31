"""Schedules through the web API, on a local dev server: they are Temporal's own, so what matters
is what Temporal keeps and gives back.

Every test gets its own task queue, so the schedules other tests leave are never in its list.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, TypeVar
from urllib.parse import quote

import httpx
import pytest
import pytest_asyncio
from pydantic import BaseModel
from temporalio.client import (
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleIntervalSpec,
    ScheduleSpec,
    ScheduleState,
)
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.contrib.workflow_streams import WorkflowStream
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import UnsandboxedWorkflowRunner, Worker

from temporal_agent_kit import AgentWorkflowRunner, agent
from temporal_agent_kit.agent_protocol import (
    AgentConfig,
    TextMessage,
    TextReply,
    ToolApprovalPolicy,
)
from temporal_agent_kit.event_export import NullEventSink
from temporal_agent_kit.event_export.activity import EventExportActivities
from temporal_agent_kit.web import create_agent_kit_app
from temporal_agent_kit.web.memory_registry_store import (
    InMemoryRegistryStore,
    in_memory_registry_store,
)
from temporal_agent_kit.web.registry_store import RegisteredAgent, RegistrySnapshot
from temporal_agent_kit.web.schedules import ScheduleList, ScheduleListCache

T = TypeVar("T")


class Beat(BaseModel):
    place: str


@agent.defn(name="ScheduledAgent")
class ScheduledAgent:
    @agent.init
    def __init__(self, config: AgentConfig, beat: Beat | None = None) -> None:
        self._runner = AgentWorkflowRunner(
            config,
            stream=WorkflowStream(),
            approval_policy_default=ToolApprovalPolicy.dangerously_skip_all(),
        )

    @agent.accepts
    async def ask(self, message: TextMessage) -> TextReply:
        """Ask."""
        return TextReply(text=message.text)


@dataclass
class Server:
    http: httpx.AsyncClient
    task_queue: str
    env: WorkflowEnvironment

    async def create(self, **changes: Any) -> dict[str, Any]:
        response = await self.http.post("/api/schedules", json=_request(**changes))
        assert response.status_code == 200, response.text
        return response.json()

    async def listed(self) -> dict[str, dict[str, Any]]:
        response = await self.http.get("/api/schedules")
        assert response.status_code == 200, response.text
        return {schedule["schedule_id"]: schedule for schedule in response.json()["schedules"]}

    async def detail(self, schedule_id: str) -> dict[str, Any]:
        response = await self.http.get(f"/api/schedules/{quote(schedule_id, safe='')}")
        assert response.status_code == 200, response.text
        return response.json()


def _request(**changes: Any) -> dict[str, Any]:
    return {
        "schedule_id": f"rounds-{uuid.uuid4()}",
        "agent": "scheduled",
        "init_data": {"place": "harbor"},
        "first_message": {"handler": "ask", "payload": {"text": "All well?"}},
        "timing": {"kind": "days", "days": [1, 2, 3, 4, 5], "time": "09:10"},
        "time_zone": "America/New_York",
        **changes,
    }


def _edit(**changes: Any) -> dict[str, Any]:
    request = _request(**changes)
    for name in ("schedule_id", "timing", "time_zone"):
        request.pop(name, None)
    return request


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    env = await WorkflowEnvironment.start_local(data_converter=pydantic_data_converter)
    yield env
    await env.shutdown()


@pytest_asyncio.fixture(loop_scope="module")
async def server(env: WorkflowEnvironment) -> AsyncIterator[Server]:
    task_queue = f"scheduled-{uuid.uuid4()}"
    store = InMemoryRegistryStore(
        RegistrySnapshot.of(
            RegisteredAgent(
                key=key,
                workflow_type=workflow_type,
                task_queue=task_queue,
                label=key.title(),
                description="Makes its rounds.",
                retired=key == "retired",
            )
            for key, workflow_type in {
                "scheduled": "ScheduledAgent",
                "other": "OtherAgent",
                "retired": "RetiredAgent",
            }.items()
        )
    )
    app = create_agent_kit_app(registry_store=in_memory_registry_store(store))
    app.state.temporal = env.client
    app.state.registry_store = store
    async with (
        Worker(
            env.client,
            task_queue=task_queue,
            workflows=[ScheduledAgent],
            activities=[EventExportActivities(env.client, NullEventSink()).export_events],
            workflow_runner=UnsandboxedWorkflowRunner(),
        ),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http,
    ):
        yield Server(http, task_queue, env)


pytestmark = pytest.mark.asyncio(loop_scope="module")


async def _eventually(check: Callable[[], Awaitable[T | None]], timeout: float = 15) -> T:
    """``check``'s first truthy result. The list trails a change, and is kept for a few seconds."""
    async with asyncio.timeout(timeout):
        while not (result := await check()):
            await asyncio.sleep(0.1)
        return result


async def test_a_created_schedule_reads_back_as_it_was_written(server: Server) -> None:
    created = await server.create(overlap="buffer_one", close_after_idle_seconds=300)

    assert created["start"] == {
        "kind": "readable",
        "init_data": {"place": "harbor"},
        "first_message": {"handler": "ask", "payload": {"text": "All well?"}},
        "close_after_idle_seconds": 300,
    }
    assert created["timing"] == {"kind": "days", "days": [1, 2, 3, 4, 5], "time": "09:10"}
    assert created["time_zone"] == "America/New_York"
    assert created["overlap"] == "buffer_one"
    assert created["task_queue"] == server.task_queue
    assert (created["agent"], created["agent_label"]) == ("scheduled", "Scheduled")
    assert created["status"] == {"kind": "scheduled"}
    assert (created["ends_at"], created["runs_left"], created["changed_at"]) == (None, None, None)


async def test_the_times_drawn_are_the_ones_temporal_will_run(server: Server) -> None:
    for timing in [
        {"kind": "days", "days": [0, 2, 6], "time": "23:45"},
        {"kind": "cron", "expression": "*/20 8-17 * * 1-5"},
        {"kind": "interval", "every_seconds": 5400, "offset_seconds": 0},
    ]:
        created = await server.create(timing=timing)
        within = [at for at in created["next_runs"] if at <= created["upcoming"]["until"]]
        assert within, timing
        assert created["upcoming"]["times"][: len(within)] == within, timing

        previewed = await server.http.post(
            "/api/schedules/preview", json={"timing": timing, "time_zone": "America/New_York"}
        )
        assert previewed.json()["next_runs"] == created["next_runs"][:5], timing


async def test_only_schedules_that_start_this_servers_agents_are_listed(server: Server) -> None:
    ours = (await server.create())["schedule_id"]
    client = server.env.client

    async def elsewhere(name: str, workflow: str, task_queue: str) -> str:
        """Created outside Agent Kit, so nothing in its memo says its queue."""
        schedule_id = f"{name}-{uuid.uuid4()}"
        action = ScheduleActionStartWorkflow(
            workflow, AgentConfig(), id=schedule_id, task_queue=task_queue
        )
        spec = ScheduleSpec(intervals=[ScheduleIntervalSpec(every=timedelta(days=1))])
        await client.create_schedule(schedule_id, Schedule(action=action, spec=spec))
        return schedule_id

    foreign = await elsewhere("foreign", "ScheduledAgent", server.task_queue)
    other_queue = await elsewhere("other-queue", "ScheduledAgent", "another-deployment")
    other_type = await elsewhere("other-type", "NotAnAgent", server.task_queue)

    async def both() -> dict[str, dict[str, Any]] | None:
        listed = await server.listed()
        return listed if {ours, foreign} <= listed.keys() else None

    assert (await _eventually(both)).keys() == {ours, foreign}
    for schedule_id in (other_queue, other_type):
        for method, path in [("GET", ""), ("DELETE", ""), ("POST", "/run")]:
            refused = await server.http.request(method, f"/api/schedules/{schedule_id}{path}")
            assert (refused.status_code, refused.json()["error"]) == (404, "unknown_schedule")
    assert (await server.detail(foreign))["start"]["first_message"] is None


async def test_a_run_opens_with_the_first_message_and_holds_up_the_next(server: Server) -> None:
    created = await server.create(timing={"kind": "interval", "every_seconds": 1})
    schedule_id = created["schedule_id"]

    async def skipping() -> dict[str, Any] | None:
        listed = (await server.listed()).get(schedule_id)
        return listed if listed and listed["status"]["kind"] == "skipping" else None

    held = await _eventually(skipping)
    run = held["status"]["open_run"]
    assert run["outcome"] == "open"
    assert held["status"]["missed"] >= 1
    assert held["past"]["runs"] == [run]
    detail = await server.detail(schedule_id)
    assert detail["status"]["kind"] == "skipping"
    assert detail["recent_runs"] == [run]

    async def answered() -> str | None:
        return (await server.http.get(f"/api/sessions/{quote(run['session_id'], safe='')}")).json()["title"]

    assert await _eventually(answered) == "All well?"

    # Closing it lets the schedule go on.
    await server.http.post(f"/api/sessions/{quote(run['session_id'], safe='')}/close")

    async def another() -> bool:
        runs = (await server.detail(schedule_id))["recent_runs"]
        return len(runs) > 1 and runs[-1]["outcome"] == "finished"

    await _eventually(another)
    await server.http.delete(f"/api/schedules/{schedule_id}")


async def test_a_run_whose_first_message_is_refused_shows_as_failed(server: Server) -> None:
    created = await server.create(first_message={"handler": "ask", "payload": {"wrong": 1}})
    schedule_id = created["schedule_id"]
    await server.http.post(f"/api/schedules/{schedule_id}/run")

    async def failed() -> bool:
        return (await server.detail(schedule_id))["status"] == {"kind": "failed"}

    await _eventually(failed)


async def test_pausing_keeps_a_note_and_run_now_still_works(server: Server) -> None:
    schedule_id = (await server.create())["schedule_id"]
    path = f"/api/schedules/{schedule_id}"

    paused = (await server.http.post(f"{path}/pause", json={"note": " Off for the holidays. "})).json()
    assert paused["status"] == {"kind": "paused", "note": "Off for the holidays."}
    assert (paused["next_run_at"], paused["next_runs"], paused["upcoming"]["times"]) == (None, [], [])

    await server.http.post(f"{path}/run")

    async def ran() -> bool:
        return bool((await server.detail(schedule_id))["recent_runs"])

    await _eventually(ran)

    resumed = (await server.http.post(f"{path}/resume")).json()
    assert resumed["status"]["kind"] == "running"
    assert resumed["next_run_at"] is not None

    unexplained = (await server.http.post(f"{path}/pause")).json()
    assert unexplained["status"]["note"] == "Paused from the Agent Kit console."


async def test_an_edit_changes_only_what_it_names(server: Server) -> None:
    client = server.env.client
    schedule_id = f"kept-{uuid.uuid4()}"
    start_at = datetime(2026, 1, 1, tzinfo=timezone.utc)
    await client.create_schedule(
        schedule_id,
        Schedule(
            action=ScheduleActionStartWorkflow(
                "ScheduledAgent",
                AgentConfig(stream_model_deltas=False, close_after_idle=timedelta(minutes=5)),
                id="named-elsewhere",
                task_queue=server.task_queue,
                execution_timeout=timedelta(hours=2),
            ),
            spec=ScheduleSpec(
                intervals=[ScheduleIntervalSpec(every=timedelta(days=1))],
                start_at=start_at,
                jitter=timedelta(seconds=30),
            ),
            state=ScheduleState(limited_actions=True, remaining_actions=4),
        ),
    )

    edited = await server.http.put(
        f"/api/schedules/{schedule_id}",
        json=_edit(
            overlap="allow_all",
            when={"timing": {"kind": "interval", "every_seconds": 7200}, "time_zone": "UTC"},
        ),
    )
    assert edited.status_code == 200, edited.text
    body = edited.json()
    assert body["timing"] == {"kind": "interval", "every_seconds": 7200, "offset_seconds": 0}
    assert (body["overlap"], body["runs_left"]) == ("allow_all", 4)
    # Temporal's own times have the jitter in them.
    assert 0 <= body["next_runs"][3] - body["last_run_at"] <= 30
    assert body["start"]["close_after_idle_seconds"] is None
    assert body["start"]["init_data"] == {"place": "harbor"}

    schedule = (await client.get_schedule_handle(schedule_id).describe()).schedule
    action = schedule.action
    assert isinstance(action, ScheduleActionStartWorkflow)
    assert (action.id, action.execution_timeout) == ("named-elsewhere", timedelta(hours=2))
    assert (schedule.spec.start_at, schedule.spec.jitter) == (start_at, timedelta(seconds=30))
    (config, _) = await client.data_converter.decode(list(action.args), [AgentConfig, dict])
    assert config.stream_model_deltas is False


async def test_a_schedule_moved_to_another_agent_is_still_listed(server: Server) -> None:
    schedule_id = (await server.create())["schedule_id"]
    moved = await server.http.put(
        f"/api/schedules/{schedule_id}", json=_edit(agent="other", init_data=None)
    )
    assert moved.json()["agent"] == "other", moved.text

    async def listed() -> bool:
        entry = (await server.listed()).get(schedule_id)
        return entry is not None and entry["agent"] == "other"

    await _eventually(listed)


async def test_a_schedule_ends_on_a_day_or_after_its_runs(server: Server) -> None:
    dated = await server.create(ends={"kind": "date", "last_day": "2099-06-30"})
    # The end of that day in New York.
    assert dated["ends_at"] == datetime(2099, 7, 1, 3, 59, 59, tzinfo=timezone.utc).timestamp()

    moved = await server.http.put(
        f"/api/schedules/{dated['schedule_id']}",
        json=_edit(when={"timing": dated["timing"], "time_zone": "UTC"}),
    )
    assert moved.json()["ends_at"] == datetime(2099, 6, 30, 23, 59, 59, tzinfo=timezone.utc).timestamp()

    counted = await server.create(
        timing={"kind": "interval", "every_seconds": 1},
        overlap="allow_all",
        ends={"kind": "runs", "runs": 2},
        close_after_idle_seconds=1,
    )

    async def ended() -> dict[str, Any] | None:
        detail = await server.detail(counted["schedule_id"])
        return detail if detail["status"]["kind"] == "ended" else None

    detail = await _eventually(ended)
    assert (detail["runs_left"], detail["next_runs"], len(detail["recent_runs"])) == (0, [], 2)
    week = timedelta(days=7).total_seconds()
    assert abs(detail["removed_at"] - week - detail["recent_runs"][0]["due_at"]) < 5


async def test_deleting_leaves_its_open_run(server: Server) -> None:
    schedule_id = (await server.create())["schedule_id"]
    await server.http.post(f"/api/schedules/{schedule_id}/run")

    async def ran() -> str | None:
        runs = (await server.detail(schedule_id))["recent_runs"]
        return runs[0]["session_id"] if runs else None

    session_id = await _eventually(ran)
    assert (await server.http.delete(f"/api/schedules/{schedule_id}")).json() == {"ok": True}
    assert (await server.http.get(f"/api/schedules/{schedule_id}")).status_code == 404
    session = (await server.http.get(f"/api/sessions/{quote(session_id, safe='')}")).json()
    assert session["closed"] is False


async def test_a_schedule_that_could_not_work_is_refused(server: Server) -> None:
    taken = (await server.create())["schedule_id"]
    for changes, status, error in [
        ({"schedule_id": taken}, 409, "schedule_id_taken"),
        ({"agent": "retired"}, 409, "agent_retired"),
        ({"agent": "nobody"}, 404, "unknown_agent"),
        ({"timing": {"kind": "cron", "expression": "every day"}}, 422, "invalid_schedule"),
        ({"time_zone": "Mars/Olympus"}, 422, "invalid_schedule"),
    ]:
        refused = await server.http.post("/api/schedules", json=_request(**changes))
        assert (refused.status_code, refused.json().get("error")) == (status, error), changes


async def test_a_schedule_id_with_slashes_can_be_opened(server: Server) -> None:
    schedule_id = f"team/{uuid.uuid4()}/rounds"
    await server.create(schedule_id=schedule_id)
    assert (await server.detail(schedule_id))["schedule_id"] == schedule_id


async def test_a_preview_says_when_the_runs_stop(server: Server) -> None:
    async def preview(ends: dict[str, Any]) -> dict[str, Any]:
        body = {"timing": {"kind": "interval", "every_seconds": 3600}, "time_zone": "UTC", "ends": ends}
        return (await server.http.post("/api/schedules/preview", json=body)).json()

    never = await preview({"kind": "never"})
    assert (len(never["next_runs"]), never["complete"], never["runs_a_week"]) == (5, False, 168)
    two = await preview({"kind": "runs", "runs": 2})
    assert (len(two["next_runs"]), two["complete"]) == (2, True)
    assert (await preview({"kind": "runs", "runs": 9}))["complete"] is False
    over = await preview({"kind": "date", "last_day": "2020-01-01"})
    assert (over["next_runs"], over["complete"], over["runs_a_week"]) == ([], True, 168)


async def test_viewers_share_one_list_until_something_changes() -> None:
    cache, loads = ScheduleListCache(), 0

    async def load() -> ScheduleList:
        nonlocal loads
        loads += 1
        await asyncio.sleep(0)
        return ScheduleList(schedules=[], read_at=loads, truncated=False, runs_since=None)

    assert {one.read_at for one in await asyncio.gather(*(cache.read(load) for _ in range(5)))} == {1}
    cache.invalidate()
    assert (await cache.read(load)).read_at == 2

    async def changed_while_loading() -> ScheduleList:
        cache.invalidate()
        return await load()

    cache.invalidate()
    await cache.read(changed_while_loading)
    assert (await cache.read(load)).read_at == 4, "a list read across a change is not kept"
