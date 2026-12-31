"""Serves the page the map appears on.

    bazel run //python/examples/city_map:serve_page          # http://127.0.0.1:5175
    bazel run //python/examples/city_map:serve_page -- 5180

It reads the maps the worker keeps, so run both on one machine, with the same CITY_MAP_DIR if that
is set. Env vars:
    HOST        the address to listen on (default: 127.0.0.1)
    BASE_PATH   serve the page under this path prefix of a shared host, e.g. /city-map
"""

from __future__ import annotations

import os
import sys

import uvicorn

from examples.city_map.gallery import Gallery
from examples.city_map.page import create_app

PORT = 5175


def main() -> None:
    port = int(sys.argv[1]) if len(sys.argv) > 1 else PORT
    host = os.environ.get("HOST") or "127.0.0.1"
    base_path = os.environ.get("BASE_PATH", "").rstrip("/")
    print(f"City map: http://{host}:{port}{base_path}", flush=True)
    app = create_app(Gallery.local(), base_path=base_path)
    uvicorn.run(app, host=host, port=port, log_level="warning")


if __name__ == "__main__":
    main()
