# ABOUTME: Tests for GET /api/metrics: the server runs the plugin's read_metrics as a standalone
# Activity on a real local dev server (the time-skipping one can't run them), so the worker's own
# sink answers; that only the queue the registry names is asked; and what it says otherwise.

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from temporalio.client import Client
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.converter import DataConverter
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from temporal_agent_kit.ai_sdks.openai_agents import OpenAIPayloadConverter
from temporal_agent_kit.event_export import (
    DuckLakeEventSink,
    EventSink,
    ExportedStream,
    NullEventSink,
    StreamItem,
)
from temporal_agent_kit.event_export.metrics import MetricsNoEvents, MetricsReport, MetricsWindow
from temporal_agent_kit.plugin import AgentKitPlugin
from temporal_agent_kit.web import metrics as web_metrics
from temporal_agent_kit.web.app import create_agent_kit_app
from temporal_agent_kit.web.memory_registry_store import (
    InMemoryRegistryStore,
    in_memory_registry_store,
)
from temporal_agent_kit.web.registry_store import (
    RegisteredAgent,
    RegisteredMetrics,
    RegistrySnapshot,
)
from tests.web.metrics_lake import seed_metrics_lake

NOW = 1_800_000_000.0


class BrokenSink(EventSink):
    async def append(
        self, stream: ExportedStream, first_seq: int, items: Sequence[StreamItem]
    ) -> None:
        return None

    async def read_metrics(self, window: MetricsWindow) -> MetricsReport:
        raise RuntimeError("warehouse is down")


class SlowSink(EventSink):
    """Counts its reports, and finishes none until ``ready``."""

    def __init__(self) -> None:
        self.reads = 0
        self.ready = asyncio.Event()

    async def append(
        self, stream: ExportedStream, first_seq: int, items: Sequence[StreamItem]
    ) -> None:
        return None

    async def read_metrics(self, window: MetricsWindow) -> MetricsReport:
        self.reads += 1
        await self.ready.wait()
        return MetricsNoEvents(source=f"{window} report {self.reads}")


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def env() -> AsyncGenerator[WorkflowEnvironment, None]:
    env = await WorkflowEnvironment.start_local(data_converter=pydantic_data_converter)
    yield env
    await env.shutdown()


@asynccontextmanager
async def agent_worker(
    env: WorkflowEnvironment, sink: EventSink, converter: DataConverter = pydantic_data_converter
) -> AsyncGenerator[str, None]:
    queue = f"metrics-{uuid.uuid4()}"
    client = Client(
        env.client.service_client, namespace=env.client.namespace, data_converter=converter
    )
    async with Worker(
        client,
        task_queue=queue,
        plugins=[AgentKitPlugin(event_sink=sink)],
    ):
        yield queue


async def get(
    env: WorkflowEnvironment, metrics_queue: str | None, window: str = "30d", agent_queue: str = "a"
) -> dict:
    """GET /api/metrics from a server whose registry names ``metrics_queue`` for metrics and has an
    agent on ``agent_queue``."""
    agent = RegisteredAgent(
        key="a", workflow_type="A", task_queue=agent_queue, label="A", description=""
    )
    snapshot = RegistrySnapshot(
        agents={"a": agent},
        metrics=None if metrics_queue is None else RegisteredMetrics(task_queue=metrics_queue),
    )
    store = InMemoryRegistryStore(snapshot)
    app = create_agent_kit_app(registry_store=in_memory_registry_store(store))
    app.state.temporal = env.client
    app.state.registry_store = store
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", timeout=30
    ) as http:
        response = await http.get("/api/metrics", params={"window": window})
        if response.status_code != 200:
            return {"http": response.status_code}
        assert response.headers["cache-control"] == "no-store"
        return response.json()


@pytest.mark.parametrize(
    "converter",
    [
        pydantic_data_converter,
        # Leaves out every field that was not set explicitly.
        DataConverter(payload_converter_class=OpenAIPayloadConverter),
    ],
    ids=["pydantic", "openai"],
)
async def test_the_metrics_queues_worker_reads_the_report_from_its_own_sink(
    env, tmp_path: Path, converter: DataConverter
):
    await asyncio.to_thread(
        seed_metrics_lake, tmp_path / "lake", now=NOW, sessions=6, recent=2, seed=3
    )
    async with agent_worker(env, DuckLakeEventSink.local(tmp_path / "lake"), converter) as queue:
        body = await get(env, queue)
        assert (body["status"], body["window"]) == ("ready", "30d")
        assert body["totals"]["sessions"] == 8
        assert await get(env, queue, window="1y") == {"http": 422}
        # The longest window is 30 days.
        assert await get(env, queue, window="all") == {"http": 422}
    async with agent_worker(env, NullEventSink(), converter) as silent:
        assert (await get(env, silent))["status"] == "unsupported"


async def test_a_sink_that_cannot_report_or_fails_says_so(env):
    async with (
        agent_worker(env, NullEventSink()) as silent,
        agent_worker(env, BrokenSink()) as broken,
    ):
        assert await get(env, silent) == {"status": "unsupported", "source": "NullEventSink"}
        assert await get(env, broken) == {
            "status": "unreadable",
            "source": f"task queue {broken}",
            "error": "warehouse is down",
        }


async def test_people_asking_for_a_window_at_once_share_one_report(env):
    sink = SlowSink()
    async with agent_worker(env, sink) as queue:
        week = [asyncio.create_task(get(env, queue, window="7d")) for _ in range(10)]
        async with asyncio.timeout(10):
            while sink.reads == 0:
                await asyncio.sleep(0.01)
            # Time for any request that didn't join the report to have started its own.
            await asyncio.sleep(0.5)
        assert sink.reads == 1
        sink.ready.set()
        assert {body["source"] for body in await asyncio.gather(*week)} == {"7d report 1"}

        assert (await get(env, queue, window="7d"))["source"] == "7d report 2"
        assert (await get(env, queue, window="1h"))["source"] == "1h report 3"


async def test_an_agents_worker_is_never_asked_instead_of_the_metrics_queue(env, monkeypatch):
    monkeypatch.setattr(web_metrics, "_START_TIMEOUT", timedelta(milliseconds=500))
    async with agent_worker(env, NullEventSink()) as agent_queue:
        assert await get(env, None, agent_queue=agent_queue) == {"status": "not_configured"}
        assert await get(env, "nobody-polls-this", agent_queue=agent_queue) == {
            "status": "no_worker",
            "task_queue": "nobody-polls-this",
        }
