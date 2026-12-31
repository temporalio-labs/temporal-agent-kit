"""The map's art: the palettes and stamps all agents draw with, and turning tiles into one picture.

A tile is the inside of an SVG drawing on a 400 by 400 square. Everything that makes separate
artists' tiles look like one map is here: any color becomes the nearest of the plan's, they share a
set of stamps, and what crosses a tile's edge is declared, so that both sides of it can be compared.
"""

from __future__ import annotations

import base64
import re
from collections.abc import Iterable, Mapping
from typing import Literal, get_args
from xml.etree import ElementTree

import resvg_py
from pydantic import BaseModel, Field

TILE = 400
MAX_SVG_BYTES = 60_000
# Tiles along a side of the largest map.
MAX_SIDE = 12
# How far apart two sides of an edge can be and still look joined.
TOLERANCE = 3

Side = Literal["north", "east", "south", "west"]
Mood = Literal["daylight", "golden_hour", "night"]

_COLORS = (
    "ground ground_shade water water_light park park_shade road road_line "
    "wall wall_shade stone roof roof_shade roof_alt accent glow ink"
).split()
PALETTES: dict[Mood, dict[str, str]] = {
    mood: dict(zip(_COLORS, colors.split(), strict=True))
    for mood, colors in {
        "daylight": "#f3ead7 #e2d3b5 #7cc0cf #a9dbe2 #a3c586 #7ea667 #fffaf0 #d9c9a8 "
        "#fff4df #dcc4a0 #b9b3a6 #d9694a #b04f36 #4f8a8b #f2b134 #ffe9a8 #3b3a4a",
        "golden_hour": "#f7d9b0 #e8bd8d #5b8fa8 #8fb8c4 #a7a862 #7f8449 #fdeed3 #d8a978 "
        "#fbe3c0 #d99e78 #b08f86 #c4523f #943a35 #6b5b84 #f29f3d #ffd98a #40304a",
        "night": "#2b3158 #222747 #1b4a6b #2f6f90 #2f6157 #234a45 #474e80 #6e76a8 "
        "#596099 #3f4577 #7a7fa6 #b0506f #84395a #4a6fa5 #ff9e4a #ffe08a #12142b",
    }.items()
}

# Drawn on a 100 by 100 square, standing on its bottom edge. `currentColor` is the color an artist
# passes, and {name} is a color of the palette.
_STAMPS = {
    "tree": '<ellipse cx="50" cy="96" rx="26" ry="5" fill="{ink}" opacity=".18"/>'
    '<rect x="45" y="62" width="10" height="34" rx="3" fill="{roof_shade}"/>'
    '<circle cx="34" cy="50" r="21" fill="currentColor"/><circle cx="66" cy="50" r="21" fill="currentColor"/>'
    '<circle cx="50" cy="31" r="25" fill="currentColor"/>'
    '<path d="M50 6a25 25 0 0 1 24 31 21 21 0 0 1-8 34 50 50 0 0 0-16-65z" fill="{ink}" opacity=".14"/>',
    "pine": '<ellipse cx="50" cy="96" rx="22" ry="4" fill="{ink}" opacity=".18"/>'
    '<rect x="46" y="76" width="8" height="20" fill="{roof_shade}"/>'
    '<path d="M50 4 76 44H64L84 80H16L36 44H24z" fill="currentColor"/>'
    '<path d="M50 4 76 44H64L84 80H50z" fill="{ink}" opacity=".16"/>',
    "house": '<path d="M12 96V52h46v44z" fill="{wall}"/><path d="M58 96V52h30v44z" fill="{wall_shade}"/>'
    '<path d="M6 54 24 24h48L58 54z" fill="currentColor"/><path d="M58 54 72 24 94 54z" fill="{ink}" opacity=".35"/>'
    '<path d="M58 54 72 24 94 54z" fill="currentColor" opacity=".7"/>'
    '<path d="M28 96V72h14v24z" fill="{roof_shade}"/><path d="M68 64h10v12H68z" fill="{glow}"/>',
    "block": '<path d="M10 96V22h50v74z" fill="{wall}"/><path d="M60 96V22l28-10v84z" fill="{wall_shade}"/>'
    '<path d="M10 22 38 12h50L60 22z" fill="currentColor"/>'
    '<path d="M18 32h9v10h-9zM31 32h9v10h-9zM44 32h9v10h-9zM18 50h9v10h-9zM44 50h9v10h-9zM31 68h9v10h-9zM44 68h9v10h-9z" fill="{roof_alt}"/>'
    '<path d="M31 50h9v10h-9zM18 68h9v10h-9z" fill="{glow}"/>'
    '<path d="m67 32 6-2v10l-6 2zM78 28l6-2v10l-6 2zM67 52l6-1v10l-6 1zM78 70h6v10h-6z" fill="{glow}" opacity=".8"/>',
    "tower": '<path d="M30 96V18h26v78z" fill="currentColor"/><path d="M56 96V18l16-7v85z" fill="currentColor"/>'
    '<path d="M56 96V18l16-7v85z" fill="{ink}" opacity=".3"/><path d="M30 18 46 11h26l-16 7z" fill="{wall}"/>'
    '<path d="M50 14V0" stroke="{ink}" stroke-width="2"/>'
    '<path d="M34 26h18M34 36h18M34 46h18M34 56h18M34 66h18M34 76h18" stroke="{glow}" stroke-width="4" stroke-dasharray="5 2"/>',
    "boat": '<path d="M46 66V10l34 48z" fill="{wall}"/><path d="M42 62V20L18 58z" fill="{wall_shade}"/>'
    '<path d="M8 68h84L78 90H22z" fill="currentColor"/><path d="M4 94q12-6 24 0t24 0 24 0 20 0" fill="none" stroke="{water_light}" stroke-width="4"/>',
    "car": '<ellipse cx="50" cy="78" rx="44" ry="6" fill="{ink}" opacity=".2"/><path d="M24 44 34 28h32l12 16z" fill="{water_light}"/>'
    '<rect x="6" y="42" width="88" height="28" rx="10" fill="currentColor"/>'
    '<circle cx="28" cy="72" r="10" fill="{ink}"/><circle cx="72" cy="72" r="10" fill="{ink}"/>',
    "lamp": '<circle cx="50" cy="22" r="22" fill="{glow}" opacity=".35"/><path d="M50 96V26" stroke="{ink}" stroke-width="5"/>'
    '<circle cx="50" cy="22" r="10" fill="{glow}"/>',
    "cloud": '<g fill="{wall}" opacity=".85"><circle cx="30" cy="62" r="18"/><circle cx="52" cy="48" r="24"/>'
    '<circle cx="74" cy="60" r="18"/><rect x="28" y="58" width="48" height="22" rx="11"/></g>',
}
STAMPS = tuple(_STAMPS)

_ELEMENTS = frozenset(
    "g defs use path rect circle ellipse line polyline polygon linearGradient radialGradient stop "
    "clipPath mask".split()
)
_COLOR_ATTRIBUTES = ("fill", "stroke", "color", "stop-color")
_NO_COLOR = frozenset({"none", "currentColor", "inherit", "transparent"})
_NAMED = {"white": "#ffffff", "black": "#000000"}
_HEX = re.compile(r"#(?:[0-9a-f]{3,4}|[0-9a-f]{6}|[0-9a-f]{8})")
_RGB = re.compile(r"rgba?\(\s*(\d+)[\s,]+(\d+)[\s,]+(\d+)[^)]*\)")
_LOCAL = re.compile(r"url\(\s*#([\w.-]+)\s*\)")
_SVG = "http://www.w3.org/2000/svg"
_XLINK = "{http://www.w3.org/1999/xlink}href"


class BadDrawing(ValueError):
    """What is wrong with a drawing, for the artist to fix."""


class Crossing(BaseModel):
    """Something that runs across one edge of a tile into the next one."""

    side: Side = Field(description="The tile's edge that it crosses.")
    kind: Literal["water", "road", "rail", "path", "park", "wall"]
    at: int = Field(
        ge=0,
        le=TILE,
        description="Where its middle meets the edge: x from the left on north and south edges, "
        "y from the top on east and west ones.",
    )
    width: int = Field(gt=0, le=TILE, description="How wide it is there.")


class Tile(BaseModel):
    """One drawing of one tile."""

    row: int
    col: int
    artist: str
    svg: str
    crossings: list[Crossing]


class City(BaseModel):
    """What the artists agree on before they draw."""

    title: str
    mood: Mood
    rows: int = Field(ge=1, le=MAX_SIDE)
    cols: int = Field(ge=1, le=MAX_SIDE)

    @property
    def palette(self) -> dict[str, str]:
        return PALETTES[self.mood]


def _channels(color: str) -> tuple[int, ...] | None:
    """Red, green and blue of a color as an artist may write it, without its opacity."""
    color = color.strip().lower()
    color = _NAMED.get(color, color)
    if found := _RGB.fullmatch(color):
        return tuple(min(int(part), 255) for part in found.groups())
    if not _HEX.fullmatch(color):
        return None
    digits = color[1:]
    if len(digits) <= 4:
        digits = "".join(digit * 2 for digit in digits)
    return tuple(int(digits[i : i + 2], 16) for i in (0, 2, 4))


def nearest(color: str, palette: Mapping[str, str]) -> str | None:
    """The palette's color that looks most like ``color``, or ``None`` if that isn't a color."""
    wanted = _channels(color)
    if wanted is None:
        return None

    def distance(candidate: str) -> float:
        # "Redmean", which is close to how different two colors look.
        given = _channels(candidate)
        assert given is not None
        red = (wanted[0] + given[0]) / 2
        r, g, b = (x - y for x, y in zip(wanted, given, strict=True))
        return (2 + red / 256) * r * r + 4 * g * g + (2 + (255 - red) / 256) * b * b

    return min(palette.values(), key=distance)


def clean(svg: str, city: City) -> str:
    """The drawing as it is kept, in the map's colors, or :class:`BadDrawing` with what is wrong."""
    if len(svg.encode()) > MAX_SVG_BYTES:
        raise BadDrawing(f"The drawing is over {MAX_SVG_BYTES} bytes. Draw it with fewer shapes.")
    if "<!" in svg or "<?" in svg:
        raise BadDrawing("Leave out comments, declarations and doctypes.")
    inside = re.sub(r"^\s*<svg\b[^>]*>|</svg>\s*$", "", svg)
    try:
        root = ElementTree.fromstring(
            f'<svg xmlns="{_SVG}" xmlns:xlink="http://www.w3.org/1999/xlink">{inside}</svg>'
        )
    except ElementTree.ParseError as e:
        raise BadDrawing(f"The drawing is not well-formed XML: {e}") from e
    own = {node.get("id") for node in root.iter()} - {None}
    problems: list[str] = []
    for node in list(root.iter())[1:]:
        name = node.tag.removeprefix(f"{{{_SVG}}}")
        if name not in _ELEMENTS:
            problems.append(f"<{name}> is not allowed; use {', '.join(sorted(_ELEMENTS))}")
            continue
        if node.get("style") is not None:
            problems.append(f"write <{name}>'s style as attributes")
        if _XLINK in node.attrib:
            node.set("href", node.attrib.pop(_XLINK))
        for key, value in list(node.attrib.items()):
            if key.lower().startswith("on"):
                problems.append(f"{key} is not allowed")
            if key == "href" and value.removeprefix("#") not in {*own, *STAMPS}:
                problems.append(f"{value} is neither a stamp nor an id in this drawing")
            if "url(" in value:
                local = _LOCAL.fullmatch(value.strip())
                if local is None or local[1] not in own:
                    problems.append(f"{value} is not an id in this drawing")
            elif key in _COLOR_ATTRIBUTES and value not in _NO_COLOR:
                color = nearest(value, city.palette)
                if color is None:
                    problems.append(f"write {key}={value} as a hex color of the palette")
                else:
                    node.set(key, color)
        if node.get("id") in STAMPS:
            problems.append(f"id={node.get('id')} is a stamp's name")
    if problems:
        found = list(dict.fromkeys(problems))
        raise BadDrawing("; ".join(found[:8]) + ("; and more" if len(found) > 8 else ""))
    if len(root) == 0:
        raise BadDrawing("The drawing is empty.")
    ElementTree.register_namespace("", _SVG)
    return "".join(ElementTree.tostring(child, encoding="unicode") for child in root)


def tile_svg(tile: Tile, city: City) -> str:
    """A tile as a picture of its own, on the map's ground."""
    colors = city.palette
    stamps = "".join(
        f'<symbol id="{name}" viewBox="0 0 100 100">{art.format_map(colors)}</symbol>'
        for name, art in _STAMPS.items()
    )
    return (
        f'<svg xmlns="{_SVG}" viewBox="0 0 {TILE} {TILE}" width="{TILE}" height="{TILE}">'
        f'<defs>{stamps}</defs><rect width="{TILE}" height="{TILE}" fill="{colors["ground"]}"/>'
        f"{tile.svg}</svg>"
    )


def picture(
    city: City,
    tiles: Iterable[Tile],
    *,
    around: tuple[int, int] | None = None,
    size: int | None = None,
) -> bytes:
    """The map as a PNG, or only a tile and those next to it. A tile nobody has drawn is hatched."""
    rows, cols = range(city.rows), range(city.cols)
    if around is not None:
        rows = range(max(0, around[0] - 1), min(city.rows, around[0] + 2))
        cols = range(max(0, around[1] - 1), min(city.cols, around[1] + 2))
    width, height = len(cols) * TILE, len(rows) * TILE
    parts = [
        f'<svg xmlns="{_SVG}" viewBox="0 0 {width} {height}">',
        '<defs><pattern id="none" width="20" height="20" patternUnits="userSpaceOnUse">'
        '<rect width="20" height="20" fill="#d8d4cc"/><path d="M0 20 20 0" stroke="#b9b4aa"/></pattern></defs>',
        f'<rect width="{width}" height="{height}" fill="url(#none)"/>',
    ]
    for tile in tiles:
        if tile.row in rows and tile.col in cols:
            data = base64.b64encode(tile_svg(tile, city).encode()).decode()
            parts.append(
                f'<image x="{(tile.col - cols[0]) * TILE}" y="{(tile.row - rows[0]) * TILE}" '
                f'width="{TILE}" height="{TILE}" href="data:image/svg+xml;base64,{data}"/>'
            )
    if size is None:
        # Enough to make out each tile of a large map.
        size = min(1600, max(900, 150 * max(len(rows), len(cols))))
    scale = size / max(width, height)
    return resvg_py.svg_to_bytes(
        svg_string="".join([*parts, "</svg>"]), width=round(width * scale), skip_system_fonts=True
    )


_STEPS: dict[Side, tuple[int, int, Side]] = {
    "north": (-1, 0, "south"),
    "east": (0, 1, "west"),
    "south": (1, 0, "north"),
    "west": (0, -1, "east"),
}


def seams(tile: Tile, tiles: Mapping[tuple[int, int], Tile]) -> list[str]:
    """Where the tile doesn't join the ones drawn next to it, a sentence for each place."""
    found: list[str] = []
    for side in get_args(Side):
        down, right, opposite = _STEPS[side]
        other = tiles.get((tile.row + down, tile.col + right))
        if other is None:
            continue
        mine = [c for c in tile.crossings if c.side == side]
        theirs = [c for c in other.crossings if c.side == opposite]
        where = f"r{other.row}c{other.col}, drawn by {other.artist}"
        for crossing in mine:
            match = next((c for c in theirs if _joins(crossing, c)), None)
            if match is not None:
                theirs.remove(match)
                continue
            found.append(
                f"Your {_words(crossing)} on your {side} edge has nothing to join in {where}."
            )
        found += [
            f"The {_words(crossing)} of {where} stops at your {side} edge." for crossing in theirs
        ]
    return found


def _joins(a: Crossing, b: Crossing) -> bool:
    return a.kind == b.kind and abs(a.at - b.at) <= TOLERANCE and abs(a.width - b.width) <= TOLERANCE


def _words(crossing: Crossing) -> str:
    return f"{crossing.kind} (at {crossing.at}, {crossing.width} wide)"
