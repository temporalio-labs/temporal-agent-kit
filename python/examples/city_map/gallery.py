"""Where the maps are kept: a folder for each city, with every drawing ever made of each tile.

Nothing is overwritten, so the page can replay how a map was drawn. The worker writes the files and
the page reads them, so both run on one machine.
"""

from __future__ import annotations

import os
import re
from functools import lru_cache
from pathlib import Path

from pydantic import BaseModel

from examples.city_map.art import City, Tile

_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,150}")


class Drawing(Tile):
    """A tile as somebody drew it, and when, in milliseconds since the epoch."""

    key: str
    at: int


class Gallery:
    def __init__(self, root: Path) -> None:
        self.root = root

    @classmethod
    def local(cls) -> Gallery:
        """``CITY_MAP_DIR``, or a folder in this user's home."""
        kept = os.environ.get("CITY_MAP_DIR") or "~/.temporal-agent-kit/city-map"
        return cls(Path(kept).expanduser())

    def _folder(self, city_id: str) -> Path:
        if not _NAME.fullmatch(city_id):
            raise ValueError(f"{city_id!r} can't name a folder")
        return self.root / city_id

    def cities(self) -> list[str]:
        """The cities, the latest planned first."""
        planned = sorted(self.root.glob("*/city.json"), key=lambda p: p.stat().st_mtime)
        return [path.parent.name for path in reversed(planned)]

    def city(self, city_id: str) -> City | None:
        path = self._folder(city_id) / "city.json"
        return City.model_validate_json(path.read_text()) if path.exists() else None

    def plan(self, city_id: str, city: City) -> None:
        _write(self._folder(city_id) / "city.json", city.model_dump_json().encode())

    def drawings(self, city_id: str) -> list[Drawing]:
        """Every drawing, oldest first."""
        found = (self._folder(city_id) / "tiles").glob("*.json")
        drawings = [_read(path) for path in found]
        return sorted(drawings, key=lambda drawing: (drawing.at, drawing.key))

    def latest(self, city_id: str) -> dict[tuple[int, int], Drawing]:
        """Each tile as it was last drawn."""
        return {(drawing.row, drawing.col): drawing for drawing in self.drawings(city_id)}

    def draw(self, city_id: str, drawing: Drawing) -> None:
        """Keep a drawing. The same ``key`` again, as when an Activity is retried, does nothing."""
        path = self._folder(city_id) / "tiles" / f"{drawing.key}.json"
        if not path.exists():
            _write(path, drawing.model_dump_json().encode())

    def save_picture(self, city_id: str, key: str, png: bytes) -> str:
        _write(self._folder(city_id) / "pictures" / f"{key}.png", png)
        return key

    def picture(self, city_id: str, key: str) -> bytes:
        if not _NAME.fullmatch(key):
            raise ValueError(f"{key!r} can't name a picture")
        return (self._folder(city_id) / "pictures" / f"{key}.png").read_bytes()


@lru_cache(maxsize=2048)
def _read(path: Path) -> Drawing:
    # Kept, since a drawing's file never changes.
    return Drawing.model_validate_json(path.read_text())


def _write(path: Path, data: bytes) -> None:
    # Moved into place, so that the page never reads half a file.
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(f".{path.name}.{os.getpid()}")
    partial.write_bytes(data)
    partial.replace(path)
