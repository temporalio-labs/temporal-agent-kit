"""``GET /api/boards``: the server runs the plugin's ``board.view_*`` activities as standalone
activities on a real local dev server (the time-skipping one can't run them), so the worker's own
store answers; and what it says when there is nothing to read."""

from __future__ import annotations

import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Any

import httpx
import pytest
import pytest_asyncio
from temporalio.client import Client
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.converter import DataConverter
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from temporal_agent_kit.ai_sdks.openai_agents import OpenAIPayloadConverter
from temporal_agent_kit.boards import MemoryBoardStore, views
from temporal_agent_kit.boards.core import CODE, Boards
from temporal_agent_kit.boards.models import BoardCaller, BoardFilter
from temporal_agent_kit.boards.operations import (
    CommentInput,
    RegisterWaitInput,
    TaskAssignInput,
    TaskClaimInput,
    TaskCreateInput,
)
from temporal_agent_kit.boards.store import BoardStore
from temporal_agent_kit.event_export import NullEventSink
from temporal_agent_kit.plugin import AgentKitPlugin
from temporal_agent_kit.web import board_view
from temporal_agent_kit.web.app import create_agent_kit_app
from temporal_agent_kit.web.memory_registry_store import (
    InMemoryRegistryStore,
    in_memory_registry_store,
)
from temporal_agent_kit.web.registry_store import RegisteredBoards, RegistrySnapshot


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def env() -> AsyncGenerator[WorkflowEnvironment, None]:
    env = await WorkflowEnvironment.start_local(data_converter=pydantic_data_converter)
    yield env
    await env.shutdown()


@asynccontextmanager
async def board_worker(
    env: WorkflowEnvironment,
    store: BoardStore | None,
    converter: DataConverter = pydantic_data_converter,
) -> AsyncGenerator[str, None]:
    queue = f"boards-{uuid.uuid4()}"
    client = Client(
        env.client.service_client, namespace=env.client.namespace, data_converter=converter
    )
    async with Worker(
        client,
        task_queue=queue,
        plugins=[AgentKitPlugin(event_sink=NullEventSink(), boards=store)],
    ):
        yield queue


async def get(env: WorkflowEnvironment, boards_queue: str | None, path: str = "") -> dict:
    """GET /api/boards from a server whose registry names ``boards_queue`` for boards."""
    snapshot = RegistrySnapshot(
        boards=None if boards_queue is None else RegisteredBoards(task_queue=boards_queue)
    )
    store = InMemoryRegistryStore(snapshot)
    app = create_agent_kit_app(registry_store=in_memory_registry_store(store))
    app.state.temporal = env.client
    app.state.registry_store = store
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", timeout=30
    ) as http:
        response = await http.get(f"/api/boards{path}")
        assert response.status_code == 200, response.text
        assert response.headers["cache-control"] == "no-store"
        return response.json()


class Team:
    """Agents writing to one board, as their activities would."""

    def __init__(self, store: BoardStore, board_id: str) -> None:
        self.boards = Boards(store, self._signal)
        self.board_id = board_id

    async def _signal(self, board_id: str) -> None:
        return None

    def call(self, name: str) -> dict:
        caller = BoardCaller(
            namespace="default",
            workflow_id=f"wf-{name}",
            first_execution_run_id=f"run-{name}",
            agent_id=name,
            agent_type="Member",
            tool_id=uuid.uuid4().hex,
        )
        return {"board_id": self.board_id, "caller": caller, "identity": name}

    async def create(self, name: str, title: str, *needs: str, **more: Any) -> str:
        call = TaskCreateInput(**self.call(name), title=title, needs=needs, **more)
        return (await self.boards.create_task(call, uuid.uuid4().hex)).task.task_id

    async def claim(self, name: str, task_id: str) -> None:
        call = TaskClaimInput(**self.call(name), task_id=task_id)
        assert (await self.boards.claim_task(call, uuid.uuid4().hex)).task is not None

    async def assign(self, name: str, task_id: str, to: str | None) -> None:
        call = TaskAssignInput(**self.call(name), task_id=task_id, to=to)
        await self.boards.assign_task(call, uuid.uuid4().hex)

    async def comment(self, name: str, task_id: str, text: str) -> None:
        call = CommentInput(**self.call(name), task_id=task_id, text=text)
        await self.boards.comment(call, uuid.uuid4().hex)


@pytest.mark.parametrize(
    "converter",
    [
        pydantic_data_converter,
        # Leaves out every field that was not set explicitly.
        DataConverter(payload_converter_class=OpenAIPayloadConverter),
    ],
    ids=["pydantic", "openai"],
)
async def test_a_board_is_its_log_with_who_made_each_change(env, converter: DataConverter):
    store = MemoryBoardStore()
    team = Team(store, "launch/plan 1")
    first = await team.create("ana", "Fix it", labels={"area": "api"})
    await team.create("ana", "Ship it", first)
    await team.claim("ben", first)
    await team.assign("ben", first, "ana")
    await team.boards.register_wait(
        RegisterWaitInput(
            **team.call("ben"),
            filter=BoardFilter(task_id=first),
            after=1000,
            timeout=timedelta(minutes=5),
        ),
        uuid.uuid4().hex,
    )

    async with board_worker(env, store, converter) as queue:
        listed = await get(env, queue)
        body = await get(env, queue, "/launch%2Fplan%201/events")
        new = await get(env, queue, f"/launch%2Fplan%201/events?after={len(body['events']) - 1}")

    assert (listed["status"], listed["more"]) == ("ready", False)
    [item] = listed["boards"]
    assert (item["board_id"], item["open"], item["open_tasks"], item["members"]) == (
        "launch/plan 1",
        True,
        2,
        2,
    )

    assert (body["status"], body["board_id"], body["more"]) == ("ready", "launch/plan 1", False)
    events = body["events"]
    assert [event["seq"] for event in events] == list(range(1, len(events) + 1))
    assert [(event["body"]["type"], event["identity"]) for event in events] == [
        ("board_created", "ana"),
        ("member_joined", "ana"),
        ("task_created", "ana"),
        ("task_ready", "ana"),
        ("task_created", "ana"),
        ("member_joined", "ben"),
        ("task_assigned", "ben"),
        ("task_assigned", "ben"),
        ("wait_started", "ben"),
    ]
    assert events[5]["agent"] == {
        "agent_type": "Member",
        "workflow_id": "wf-ben",
        "parent_workflow_id": None,
    }
    assert events[2]["body"]["labels"] == {"area": "api"}
    assert events[8]["body"]["filter"]["kinds"] is None
    times = [body["created_at"], *(event["ts"] for event in events), body["as_of"]]
    assert times == sorted(times, key=datetime.fromisoformat)
    assert new["events"] == events[-1:]


async def test_a_long_log_comes_in_pages_that_fit_in_an_activity_result(env, monkeypatch):
    monkeypatch.setattr(views, "MAX_EVENTS", 4)
    monkeypatch.setattr(views, "MAX_PAGE_BYTES", 2_000)
    store = MemoryBoardStore()
    team = Team(store, "busy")
    task = await team.create("ana", "Talk")
    for text in ("short", "é" * 900, "é" * 900, "é" * 3000):
        await team.comment("ana", task, text)
    pages: list[list[int]] = []
    async with board_worker(env, store) as queue:
        more = True
        while more:
            after = pages[-1][-1] if pages else 0
            body = await get(env, queue, f"/busy/events?after={after}")
            pages.append([event["seq"] for event in body["events"]])
            more = body["more"]
    assert pages == [[1, 2, 3, 4], [5], [6], [7], [8]]


async def test_looking_at_a_board_changes_nothing_and_shows_a_closed_one(env):
    store = MemoryBoardStore()
    team = Team(store, "done")
    await team.create("ana", "Never started")
    await team.boards.close("done", CODE, "Shipped", uuid.uuid4().hex)
    async with store.reader("done") as reader:
        before = await reader.board()
    async with board_worker(env, store) as queue:
        body = await get(env, queue, "/done/events")
        assert await get(env, queue, "/nope/events") == {"status": "not_found", "board_id": "nope"}
    async with store.reader("done") as reader:
        assert await reader.board() == before
        assert len(await reader.members()) == 1
    async with store.reader("nope") as reader:
        assert await reader.board() is None
    assert {event["body"]["type"] for event in body["events"]} >= {"task_canceled", "board_closed"}


async def test_it_says_why_there_are_no_boards_to_show(env, monkeypatch):
    monkeypatch.setattr(board_view, "_START_TIMEOUT", timedelta(milliseconds=500))
    assert await get(env, None) == {"status": "not_configured"}
    assert await get(env, "nobody-polls-this", "/any/events") == {
        "status": "no_worker",
        "task_queue": "nobody-polls-this",
    }
    async with board_worker(env, None) as queue:
        assert await get(env, queue) == {"status": "no_store", "task_queue": queue}
