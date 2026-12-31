"""The city map crew with a scripted model behind a local Gemini API: the planner starts them, two
artists agree on the edge between their tiles and then draw them, and the critic looks at the result."""

from __future__ import annotations

import asyncio
import json
import re
import threading
import uuid
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import httpx
import pytest
from google.genai import Client as GeminiClient
from google.genai.types import HttpOptions
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from examples.city_map.art import PALETTES, City, Crossing, Tile
from examples.city_map.gallery import Drawing, Gallery
from examples.city_map.page import create_app
from examples.city_map.tools import TOOLS, _look, read_picture
from examples.city_map.workflow import CityMapArtistWorkflow, CityMapPlannerWorkflow
from temporal_agent_kit.agent_client import AgentClient
from temporal_agent_kit.agent_protocol import AgentConfig, AgentEvent
from temporal_agent_kit.ai_sdks.google_genai_plugin import GoogleGenAIPlugin
from temporal_agent_kit.boards import MemoryBoardStore
from temporal_agent_kit.boards.fold import TaskState
from temporal_agent_kit.boards.store import EventQuery
from temporal_agent_kit.event_export import NullEventSink
from temporal_agent_kit.plugin import AgentKitPlugin

Move = tuple[str, dict[str, Any]] | str
ROAD = PALETTES["daylight"]["road"]
OWNERS = [("r0c0", "water"), ("r0c1", "town")]


def _task_id(result: str) -> str:
    found = re.search(r'"task_id":\s*"(\w+)"', result)
    assert found is not None, result
    return found[1]


def _plan(results: list[str]) -> Move:
    ids = [_task_id(r) for r in results[2:5]] + [""] * 3
    artists = [{"name": name, "role": f"the {name}"} for name in ("water", "town")]
    tiles = [{"title": tile, "labels": [f"tile={tile}", f"artist={name}"]} for tile, name in OWNERS]
    moves: list[Move] = [
        ("plan_city", {"title": "Testville", "mood": "daylight", "rows": 1, "cols": 2}),
        ("start_crew", {"artists": artists}),
        ("board_task_create", tiles[0]),
        ("board_task_create", tiles[1]),
        ("board_task_create", {"title": "Review", "needs": ids[:2]}),
        ("board_comment", {"task_id": ids[2], "text": "@water @town @critic Make it cozy."}),
        ("board_notify_me", {"kinds": ["task_finished"], "task_id": ids[2]}),
        "They are drawing.",
    ]
    return moves[len(results)] if len(results) < len(moves) else "Here it is."


def _draw(name: str, steps: list[dict[str, Any]]) -> Move:
    """What an artist does next: the first of these that it hasn't done and has what it needs for."""
    done = [(s["name"], _text(s)) for s in steps if s["type"] == "function_result"]
    assert not any(s.get("is_error") for s in steps), steps
    names = [tool for tool, _ in done]
    heard = " ".join(_text(s) for s in steps if s["type"] != "function_call")
    reads = [text for tool, text in done if tool == "board_read"]
    if not reads:
        return ("board_read", {"show": "tasks", "labels": [f"artist={name}"]})
    mine = {"task_id": _task_id(reads[0])}
    if "board_task_claim" not in names:
        return ("board_task_claim", mine)
    if name == "water":
        if len(reads) == 1:
            return ("board_read", {"show": "tasks", "labels": ["tile=r0c1"]})
        if "board_comment" not in names:
            theirs = _task_id(reads[1])
            return ("board_comment", {"task_id": theirs, "text": "@town Road at 200, 40 wide?"})
        if "Yes, with a tram" not in heard:
            return "Waiting for town."
    else:
        if "Road at 200" not in heard:
            return "Waiting for water."
        if "board_comment" not in names:
            return ("board_comment", {**mine, "text": "@water Yes, with a tram on it."})
    if "draw_tile" not in names:
        col, side = (0, "east") if name == "water" else (1, "west")
        road = {"side": side, "kind": "road", "at": 200, "width": 40}
        svg = f'<rect y="180" width="400" height="40" fill="{ROAD}"/>'
        return ("draw_tile", {"row": 0, "col": col, "svg": svg, "crossings": [road]})
    if "board_task_finish" not in names:
        return ("board_task_finish", {**mine, "action": "complete", "summary": "Drawn."})
    return "Done."


def _review(steps: list[dict[str, Any]]) -> Move:
    task = re.search(r"\bt\d+\b", next(_text(s) for s in steps if s["type"] == "user_input"))
    assert task is not None
    on = {"task_id": task[0]}
    last = steps[-1]
    if last["type"] == "user_input":
        return ("board_task_claim", on)
    match last["name"], last.get("is_error", False):
        case "board_task_claim", True:
            return ("board_notify_me", {"kinds": ["task_ready"], **on})
        case "board_task_claim", False:
            return ("look_at_map", {})
        case "look_at_map", False:
            return ("board_task_finish", {**on, "action": "complete", "summary": "Cozy."})
        case _, False:
            return "Done."
        case tool, _:
            raise AssertionError(f"the critic's {tool} failed: {_text(last)}")


def _text(step: dict[str, Any]) -> str:
    content = step.get("content") or step.get("result")
    return content if isinstance(content, str) else content[0]["text"]


class _Gemini(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.asked.append(body)  # type: ignore[attr-defined]
        who = re.match(r"You are (\w+)", body["system_instruction"])
        assert who is not None
        steps = body["input"]
        if who[1] == "planner":
            move = _plan([_text(s) for s in steps if s["type"] == "function_result"])
        else:
            move = _review(steps) if who[1] == "critic" else _draw(who[1], steps)
        if isinstance(move, str):
            step: dict[str, Any] = {
                "type": "model_output",
                "content": [{"type": "text", "text": move}],
            }
        else:
            call_id = f"call-{uuid.uuid4().hex[:8]}"
            step = {"type": "function_call", "id": call_id, "name": move[0], "arguments": move[1]}
        done = {"id": uuid.uuid4().hex, "status": "completed"}
        events = [
            {"event_type": "step.start", "index": 0, "step": step},
            {"event_type": "step.stop", "index": 0},
            {"event_type": "interaction.completed", "interaction": done},
        ]
        data = "".join(f"data: {json.dumps(event)}\n\n" for event in events).encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, format: str, *args: Any) -> None:
        pass


@pytest.fixture
def gemini() -> Iterator[ThreadingHTTPServer]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Gemini)
    server.asked = []  # type: ignore[attr-defined]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


async def test_a_crew_draws_a_map_whose_tiles_join(
    gemini: ThreadingHTTPServer, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv("CITY_MAP_DIR", str(tmp_path))
    options = HttpOptions(base_url=f"http://127.0.0.1:{gemini.server_port}")
    boards = MemoryBoardStore()
    kit = AgentKitPlugin(
        tools=TOOLS, boards=boards, event_sink=NullEventSink(), large_payload_offload=None
    )
    plugins = [GoogleGenAIPlugin(GeminiClient(api_key="test", http_options=options)), kit]
    queue, city_id = f"city-map-{uuid.uuid4()}", f"city-{uuid.uuid4()}"
    async with asyncio.timeout(40):
        env = await WorkflowEnvironment.start_time_skipping(plugins=plugins)
        try:
            async with Worker(
                env.client,
                task_queue=queue,
                workflows=[CityMapPlannerWorkflow, CityMapArtistWorkflow],
                activities=[read_picture],
            ):
                await env.client.start_workflow(
                    "CityMapPlanner", AgentConfig(), id=city_id, task_queue=queue
                )
                assert await _ask(AgentClient(env.client, city_id), "Draw Testville.") == (
                    "They are drawing."
                )
                while True:
                    async with boards.reader(city_id) as reader:
                        tasks = await reader.tasks()
                        log = await reader.events(EventQuery())
                    if tasks and all(task.state is TaskState.DONE for task in tasks):
                        break
                    await asyncio.sleep(0.05)
        finally:
            await env.shutdown()
    assert [task.title for task in tasks] == ["r0c0", "r0c1", "Review"]

    drawings = Gallery(tmp_path).drawings(city_id)
    assert sorted((d.artist, d.col) for d in drawings) == [("town", 1), ("water", 0)]
    said = [event for event in log if event.body.type == "comment_posted"]
    assert [event.author.identity for event in said] == ["planner", "water", "town"]
    asked = gemini.asked  # type: ignore[attr-defined]
    shown = [s for body in asked for s in body["input"] if isinstance(s.get("result"), list)]
    drew = [s for s in shown if s["name"] == "draw_tile"]
    assert drew and all(json.loads(_text(s))["seams"] == [] for s in drew)
    assert drew[0]["result"][1]["mime_type"] == "image/png"
    models = {body["system_instruction"].split()[2].strip(",."): body["model"] for body in asked}
    assert models == {
        "planner": "gemini-4-neon",
        "water": "gemini-helium",
        "town": "gemini-helium",
        "critic": "gemini-helium",
    }
    assert all({"type": "google_search"} in body["tools"] for body in asked)

    page = httpx.ASGITransport(app=create_app(Gallery(tmp_path)))
    async with httpx.AsyncClient(transport=page, base_url="http://test") as http:
        assert (await http.get("/")).status_code == 200
        assert (await http.get("/api/cities")).json() == [{"id": city_id, "title": "Testville"}]
        city = (await http.get(f"/api/cities/{city_id}")).json()
        assert [d["key"] for d in city["drawings"]] == [d.key for d in drawings]
        tile = await http.get(f"/api/cities/{city_id}/{drawings[0].key}.svg")
        assert tile.headers["content-type"] == "image/svg+xml" and ROAD in tile.text
        assert (await http.get("/api/cities/..%2Fother")).status_code == 404


async def test_the_page_can_be_served_under_a_path_prefix(tmp_path: Path):
    Gallery(tmp_path).plan("small", City(title="Small", mood="daylight", rows=2, cols=2))
    page = httpx.ASGITransport(app=create_app(Gallery(tmp_path), base_path="/city-map"))
    async with httpx.AsyncClient(transport=page, base_url="http://test") as http:
        bare = await http.get("/city-map")
        assert (bare.status_code, bare.headers["location"]) == (307, "/city-map/")
        assert (await http.get("/city-map/")).status_code == 200
        cities = await http.get("/city-map/api/cities")
        assert cities.json() == [{"id": "small", "title": "Small"}]
        assert (await http.get("/api/cities")).status_code == 404


def test_a_large_map_is_looked_at_whole_or_a_part_at_a_time(tmp_path: Path):
    gallery = Gallery(tmp_path)
    city = City(title="Big", mood="night", rows=12, cols=12)
    gallery.plan("big", city)
    road = Crossing(side="east", kind="road", at=200, width=40)
    for row in range(5):
        for col in range(5):
            tile = Tile(row=row, col=col, artist="a", svg="<g/>", crossings=[road])
            gallery.draw("big", Drawing(**tile.model_dump(), key=f"k{row}-{col}", at=1))
    whole = _look(gallery, "big", city, None, "whole")
    assert (len(whole.tiles), whole.crossings) == (25, {})
    part = _look(gallery, "big", city, (4, 1), "part")
    shown = ["r3c0", "r3c1", "r3c2", "r4c0", "r4c1", "r4c2"]
    assert list(part.tiles) == list(part.crossings) == shown
    assert gallery.picture("big", "part").startswith(b"\x89PNG")


async def _ask(agent: AgentClient, text: str) -> str:
    turn = await agent.send_message("ask", {"text": text}, on_item=lambda item, _offset: item)
    async for item in turn:
        assert isinstance(item, AgentEvent), item
        if item.event.type == "message_handler_error":
            raise AssertionError(item.event.message)
        if item.event.type == "message_handler_end":
            return item.event.output["text"]
    raise AssertionError("the turn ended without a reply")
