"""What the agents draw the map with. Each tool is an Activity on the worker's disk.

Which city, and who is drawing, come from the agent and not its model: see ``Injected``.
"""

# No `from __future__ import annotations`: Gemini's SDK reads the tools' types from their
# signatures.
import asyncio
import base64
import hashlib
import time
from datetime import timedelta
from typing import Literal

from pydantic import BaseModel, Field
from temporalio import activity
from temporalio.common import WorkflowIDConflictPolicy
from temporalio.exceptions import ApplicationError
from temporalio.workflow import ActivityConfig

from examples.city_map.art import BadDrawing, City, Crossing, Mood, Tile, clean, picture, seams
from examples.city_map.gallery import Drawing, Gallery
from temporal_agent_kit import agent
from temporal_agent_kit.agent_protocol import TITLE_MEMO, AgentConfig
from temporal_agent_kit.boards.models import valid_identity

_CONFIG = ActivityConfig(start_to_close_timeout=timedelta(minutes=1))
# A picture of a whole map lists what crosses every edge up to this many tiles.
_LISTED = 16


class CrewMember(BaseModel):
    """Which map an agent works on, as whom, and in what part."""

    city_id: str = Field(description="The map, and the board its agents share.")
    name: str = Field(description="What the others call it: letters, digits, '-' and '_'.")
    role: str = Field(description="What it is good at.")
    part: Literal["artist", "critic"] = "artist"


class NewArtist(BaseModel):
    name: str = Field(description="A short name that says what it draws best, such as 'river'.")
    role: str = Field(
        description="To follow 'You are <name>,': 'an artist who loves water and boats'."
    )


class Planned(BaseModel):
    tiles: list[str]
    palette: dict[str, str]


class Picture(BaseModel):
    """A picture of the map, which the model is shown beside this."""

    picture: str
    tiles: dict[str, str] = Field(description="Who last drew each tile that has been drawn.")
    crossings: dict[str, list[Crossing]] = Field(
        description="What crosses the edges of each tile in the picture. Left out of a picture of a "
        "whole large map: look at a part of it for them."
    )


class Drawn(Picture):
    seams: list[str] = Field(description="Where the tile doesn't join those next to it.")


@agent.activity_tool_defn(activity_config=_CONFIG)
async def plan_city(
    city_id: agent.Injected[str], title: str, mood: Mood, rows: int = 2, cols: int = 2
) -> Planned:
    """Lay out the map: its title, its colors, and how many tiles it has, up to 12 by 12. Tile r0c0
    is its north-west corner."""
    gallery = Gallery.local()
    try:
        city = City(title=title, mood=mood, rows=rows, cols=cols)
    except ValueError as e:
        raise _refused(str(e)) from e
    if gallery.latest(city_id) and city != gallery.city(city_id):
        raise _refused("Artists have started drawing, so the plan can't change")
    gallery.plan(city_id, city)
    return Planned(
        tiles=[f"r{row}c{col}" for row in range(rows) for col in range(cols)],
        palette=city.palette,
    )


@agent.activity_tool_defn(activity_config=_CONFIG)
async def start_crew(city_id: agent.Injected[str], artists: list[NewArtist]) -> list[str]:
    """Start the artists, and a critic called 'critic' who checks the whole map. Each joins this
    board, and starts on a task when one mentions it. Returns their names."""
    crew = [CrewMember(city_id=city_id, name=a.name, role=a.role) for a in artists]
    crew.append(
        CrewMember(
            city_id=city_id,
            name="critic",
            role="a kind art director with a sharp eye for a map that doesn't join up",
            part="critic",
        )
    )
    names = [member.name.casefold() for member in crew]
    if len(set(names)) < len(names) or "planner" in names or not artists:
        raise _refused("Name at least one artist, each differently, and none 'critic' or 'planner'")
    try:
        for member in crew:
            valid_identity(member.name)
    except ValueError as e:
        raise _refused(str(e)) from e
    handles = []
    for member in crew:
        handle = await activity.client().start_workflow(
            "CityMapArtist",
            args=[AgentConfig(), member],
            id=f"{city_id}-{member.name.casefold()}",
            task_queue=activity.info().task_queue,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
            memo={TITLE_MEMO: member.name},
        )
        handles.append(handle)
    # A mention only reaches an agent that has joined the board.
    for handle in handles:
        while not await handle.query("has_joined"):
            await asyncio.sleep(0.2)
    return [member.name for member in crew]


@agent.activity_tool_defn(activity_config=_CONFIG)
async def draw_tile(
    city_id: agent.Injected[str],
    artist: agent.Injected[str],
    row: int,
    col: int,
    svg: str,
    crossings: list[Crossing],
) -> Drawn:
    """Draw a tile, or draw it again: the whole tile each time.

    `svg` is what goes inside an <svg viewBox="0 0 400 400">. `crossings` is everything that runs
    off its edges. You get a picture of the tile among those next to it, and what doesn't join.
    """
    gallery, city = _city(city_id)
    _require_tile(city, row, col)
    try:
        tile = Tile(row=row, col=col, artist=artist, svg=clean(svg, city), crossings=crossings)
    except BadDrawing as e:
        raise _refused(str(e)) from e
    gallery.draw(city_id, Drawing(**tile.model_dump(), key=_key(), at=time.time_ns() // 10**6))
    tiles = gallery.latest(city_id)
    seen = await asyncio.to_thread(_look, gallery, city_id, city, (row, col), _key())
    return Drawn(**seen.model_dump(), seams=seams(tiles[row, col], tiles))


@agent.activity_tool_defn(activity_config=_CONFIG, inherently_safe=True)
async def look_at_map(
    city_id: agent.Injected[str], row: int | None = None, col: int | None = None
) -> Picture:
    """See the map as it is now, who drew each tile, and what crosses their edges.

    You get the whole map, or with `row` and `col` only that tile and the ones around it, close up.
    """
    gallery, city = _city(city_id)
    around = None if row is None or col is None else (row, col)
    if around is not None:
        _require_tile(city, *around)
    return await asyncio.to_thread(_look, gallery, city_id, city, around, _key())


@activity.defn
async def read_picture(city_id: str, key: str) -> str:
    """A saved picture, as base64, to show a model."""
    return base64.b64encode(Gallery.local().picture(city_id, key)).decode()


PLANNER_TOOLS = [plan_city, start_crew, look_at_map]
ARTIST_TOOLS = [draw_tile, look_at_map]
TOOLS = [plan_city, start_crew, draw_tile, look_at_map]


def _look(
    gallery: Gallery, city_id: str, city: City, around: tuple[int, int] | None, key: str
) -> Picture:
    tiles = sorted(gallery.latest(city_id).items())
    if around is not None:
        # The ones in the picture.
        tiles = [(at, t) for at, t in tiles if max(abs(at[0] - around[0]), abs(at[1] - around[1])) < 2]
    listed = tiles if around is not None or city.rows * city.cols <= _LISTED else []
    png = picture(city, [tile for _, tile in tiles], around=around)
    return Picture(
        picture=gallery.save_picture(city_id, key, png),
        tiles={f"r{row}c{col}": tile.artist for (row, col), tile in tiles},
        crossings={f"r{row}c{col}": tile.crossings for (row, col), tile in listed},
    )


def _city(city_id: str) -> tuple[Gallery, City]:
    gallery = Gallery.local()
    city = gallery.city(city_id)
    if city is None:
        raise _refused("The planner hasn't laid out the map yet")
    return gallery, city


def _require_tile(city: City, row: int, col: int) -> None:
    if not (0 <= row < city.rows and 0 <= col < city.cols):
        raise _refused(f"There is no tile r{row}c{col}")


def _key() -> str:
    """The same on every attempt of this Activity."""
    info = activity.info()
    call = f"{info.workflow_id}/{info.workflow_run_id}/{info.activity_id}"
    return hashlib.sha256(call.encode()).hexdigest()[:20]


def _refused(message: str) -> ApplicationError:
    return ApplicationError(message, type="Refused", non_retryable=True)
