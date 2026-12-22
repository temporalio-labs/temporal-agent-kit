# ABOUTME: Installs the DuckDB extensions pinned in MODULE.bazel, which DUCKDB_EXTENSIONS names,
# into DuckDB's extension directory, so an event sink loads them without downloading anything.

from __future__ import annotations

import os

ENV = "DUCKDB_EXTENSIONS"


def install_pinned_duckdb_extensions() -> None:
    """Install every extension file ``$DUCKDB_EXTENSIONS`` names; nothing when it is unset."""
    paths = os.environ.get(ENV, "").split()
    if not paths:
        return
    import duckdb

    with duckdb.connect() as con:
        for path in paths:
            quoted = os.path.abspath(path).replace("'", "''")
            con.execute(f"INSTALL '{quoted}'")
