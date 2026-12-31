"""The page the map appears on, tile by tile, and where its drawing can be replayed.

It only reads the maps the worker keeps.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, RedirectResponse, Response

from examples.city_map.art import tile_svg
from examples.city_map.gallery import Gallery


def create_app(gallery: Gallery, *, base_path: str = "") -> FastAPI:
    """The page and its API, under ``base_path`` (e.g. ``/city-map``) if one is given."""
    app = FastAPI()

    @app.get("/")
    def index() -> FileResponse:
        return FileResponse(Path(__file__).with_name("page.html"))

    @app.get("/api/cities")
    def cities() -> list[dict[str, str]]:
        found = [(city_id, gallery.city(city_id)) for city_id in gallery.cities()]
        return [{"id": city_id, "title": city.title} for city_id, city in found if city]

    @app.get("/api/cities/{city_id}")
    def city(city_id: str) -> dict[str, Any]:
        """The plan, and every drawing without its SVG, oldest first."""
        plan = gallery.city(city_id) if city_id in gallery.cities() else None
        if plan is None:
            raise HTTPException(404)
        drawings = gallery.drawings(city_id)
        kept = {"key", "at", "row", "col", "artist"}
        return {**plan.model_dump(), "drawings": [d.model_dump(include=kept) for d in drawings]}

    @app.get("/api/cities/{city_id}/{key}.svg")
    def tile(city_id: str, key: str) -> Response:
        plan = gallery.city(city_id) if city_id in gallery.cities() else None
        drawings = gallery.drawings(city_id) if plan else []
        drawing = next((d for d in drawings if d.key == key), None)
        if plan is None or drawing is None:
            raise HTTPException(404)
        # A drawing never changes: drawing the tile again makes another.
        headers = {"Cache-Control": "public, max-age=31536000, immutable"}
        return Response(tile_svg(drawing, plan), media_type="image/svg+xml", headers=headers)

    if not base_path:
        return app
    prefixed = FastAPI()

    # The page's own URLs are relative, so it has to be opened with the trailing slash.
    @prefixed.get(base_path)
    def add_slash() -> RedirectResponse:
        return RedirectResponse(f"{base_path}/")

    prefixed.mount(base_path, app)
    return prefixed
