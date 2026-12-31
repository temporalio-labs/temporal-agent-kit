"""Serves the page the map appears on.

    bazel run //python/examples/city_map:serve_page          # http://127.0.0.1:5175
    bazel run //python/examples/city_map:serve_page -- 5180

It reads the maps the worker keeps, so run both on one machine, with the same CITY_MAP_DIR if that
is set.
"""

from __future__ import annotations

import sys

import uvicorn

from examples.city_map.gallery import Gallery
from examples.city_map.page import create_app

PORT = 5175


def main() -> None:
    port = int(sys.argv[1]) if len(sys.argv) > 1 else PORT
    print(f"City map: http://127.0.0.1:{port}", flush=True)
    uvicorn.run(create_app(Gallery.local()), host="127.0.0.1", port=port, log_level="warning")


if __name__ == "__main__":
    main()
