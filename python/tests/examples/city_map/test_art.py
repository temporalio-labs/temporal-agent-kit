"""What an artist may draw, and how two tiles' edges are compared."""

from __future__ import annotations

import pytest

from examples.city_map.art import (
    PALETTES,
    STAMPS,
    BadDrawing,
    City,
    Crossing,
    Tile,
    clean,
    nearest,
    picture,
    seams,
    tile_svg,
)

CITY = City(title="Test", mood="daylight", rows=2, cols=2)
WATER = CITY.palette["water"]


@pytest.mark.parametrize(
    ("svg", "says"),
    [
        ("<script>alert(1)</script>", "<script> is not allowed"),
        (f'<rect onclick="x()" fill="{WATER}"/>', "onclick is not allowed"),
        ('<rect fill="reddish"/>', "as a hex color"),
        ('<use href="https://example.com/a.svg"/>', "neither a stamp nor an id"),
        ('<rect fill="url(https://example.com/a)"/>', "is not an id"),
        ('<rect style="fill:red"/>', "style as attributes"),
        ("<rect>", "not well-formed"),
        ("<!-- a --><g/>", "Leave out comments"),
        ("  ", "empty"),
    ],
)
def test_a_drawing_that_breaks_the_rules_is_refused_with_the_reason(svg: str, says: str):
    with pytest.raises(BadDrawing, match="(?s).*") as refused:
        clean(svg, CITY)
    assert says in str(refused.value)


def test_a_drawing_is_kept_without_the_svg_element_around_it():
    svg = f'<svg viewBox="0 0 400 400"><use href="#tree" color="{WATER.upper()}"/></svg>'
    kept = clean(svg, CITY)
    assert "<svg" not in kept and "#tree" in kept


def test_a_color_that_is_not_in_the_palette_becomes_the_nearest_one_that_is():
    colors = CITY.palette
    for written, kept in {
        "#7cc0ce": "water",
        "#e4c298": "wall_shade",
        "#FFF": "road",
        "rgb(60, 58, 74)": "ink",
        "#d9694acc": "roof",
        "black": "ink",
    }.items():
        assert nearest(written, colors) == colors[kept], written
    svg = clean('<g fill="none" stroke="#7cc0ce"><path fill="currentColor"/></g>', CITY)
    assert f'stroke="{WATER}"' in svg and 'fill="none"' in svg and 'fill="currentColor"' in svg


def _tile(row: int, col: int, *crossings: Crossing) -> Tile:
    return Tile(row=row, col=col, artist=f"a{row}{col}", svg="<g/>", crossings=list(crossings))


def test_a_seam_is_named_from_whichever_side_it_is_missing():
    road = Crossing(side="east", kind="road", at=120, width=40)
    left = _tile(0, 0, road)
    close = _tile(0, 1, Crossing(side="west", kind="road", at=122, width=40))
    assert seams(close, {(0, 0): left, (0, 1): close}) == []
    off = _tile(0, 1, Crossing(side="west", kind="road", at=160, width=40))
    found = seams(off, {(0, 0): left, (0, 1): off})
    assert len(found) == 2
    assert "Your road (at 160, 40 wide) on your west edge" in found[0]
    assert "The road (at 120, 40 wide) of r0c0, drawn by a00 stops at your west edge" in found[1]
    # An edge nobody has drawn the other side of yet is not a problem.
    assert seams(left, {(0, 0): left}) == []


@pytest.mark.parametrize("mood", list(PALETTES))
def test_the_stamps_draw_in_every_palette(mood):
    city = City(title="Test", mood=mood, rows=1, cols=1)
    bare = _tile(0, 0)
    for stamp in STAMPS:
        svg = clean(f'<use href="#{stamp}" width="400" height="400"/>', city)
        stamped = bare.model_copy(update={"svg": svg})
        assert "{" not in tile_svg(stamped, city)
        png = picture(city, [stamped], size=100)
        assert png.startswith(b"\x89PNG") and png != picture(city, [bare], size=100), stamp
