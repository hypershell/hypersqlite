# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Shared by E29-E33: a store of versions under a stable id, with the library's map.

The shapes are E26-E28's (`e27_map_lookups.Shape`): churn (four things, two versions of each in
every chunk), archive (every version a new thing, but one in sixteen a version of one from the
last hundred chunks) and mixed (a quarter of each chunk from four hot things, the rest written
once or twice).
"""

from __future__ import annotations

import sqlite3
import statistics
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from e27_map_lookups import Shape  # noqa: F401 - re-exported for E29-E33

from hypersqlite import Col, Hyper, Indexed, Mapped, Store
from hypersqlite import maps as maps_module
from hypersqlite.catalog import immediate
from hypersqlite.chunk import chunk_path, chunk_uri
from hypersqlite.ids import format_time, new_id

START = datetime(2026, 1, 5, 0, 0, tzinfo=UTC)
ALL = 1 << 40
MAP = '_map_version_thing'


class Version(Hyper, rotate='* * * * *', grace='0s', map_rotate='1G'):
    """Mapped, its map rotated only when an experiment says so."""

    thing: Mapped[uuid.UUID]
    body: Col[bytes]


class Plain(Hyper, table='version', rotate='* * * * *', grace='0s'):
    """The same table with no map: the column indexed, as before maps."""

    thing: Indexed[uuid.UUID]
    body: Col[bytes]


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


class Asked:
    """Counts the map chunks a read asks (every ask goes through maps._ask)."""

    def __init__(self) -> None:
        self.count = 0
        self._real = maps_module._ask

        def counted(*args: Any) -> Any:
            self.count += 1
            return self._real(*args)

        maps_module._ask = counted  # type: ignore[assignment]


def reset_map(db: Store) -> None:
    """An experiment's own reset, not a library call: the map emptied to one new active chunk,
    and every mark cleared, so the passes write every chunk's pairs again."""
    site = db.engine.site
    db.executor.close()
    site._chunks.close()
    folder = db.engine.path / MAP
    with immediate(site.index):
        site.index.execute(f'DELETE FROM "{MAP}"')
        site.index.execute('UPDATE version SET thing_map = NULL')
        site.index.execute(
            f'INSERT INTO "{MAP}" (id, state, created) VALUES (?, \'active\', ?)',
            (new_id(site.clock()).bytes, format_time(site.clock())),
        )
    for path in folder.iterdir():
        path.unlink()


def build_map(db: Store, map_chunks: int) -> dict[str, Any]:
    """Every sealed chunk's pairs, in `map_chunks` map chunks of about equal pairs: the pass
    run over a share of the chunks at a time, the map rotated and sealed between."""
    site = db.engine.site
    sealed = site.index.execute(
        "SELECT count(*) FROM version WHERE state = 'sealed' AND thing_map IS NOT version"
    ).fetchone()[0]
    per = -(-sealed // map_chunks)
    start = time.perf_counter()
    while site.map_due('version', limit=per):
        site.rotate(MAP)
        site.seal_due(MAP)
    count = site.index.execute(f'SELECT count(*) FROM "{MAP}" WHERE rows > 0').fetchone()[0]
    return {'seconds': time.perf_counter() - start, 'map chunks': count}


def map_pairs(db: Store) -> dict[tuple[bytes, bytes], int]:
    """Every pair the map holds, with how many times."""
    site = db.engine.site
    found: dict[tuple[bytes, bytes], int] = {}
    for (chunk,) in site.index.execute(f'SELECT id FROM "{MAP}"').fetchall():
        path = chunk_path(db.engine.path, MAP, uuid.UUID(bytes=chunk))
        if not path.exists():
            continue
        conn = sqlite3.connect(chunk_uri(path, 'ro'), uri=True)
        try:
            for key in conn.execute(f'SELECT value, chunk FROM "{MAP}"'):
                found[key] = found.get(key, 0) + 1
        finally:
            conn.close()
    return found


def folder_bytes(path: Path) -> int:
    return sum(p.stat().st_size for p in path.rglob('*') if p.is_file())


def runs(fn: Callable[[], Any], db: Store, reps: int, slow: float) -> tuple[Any, dict]:
    """The answer and median seconds of `fn`, cold (every read connection closed first) and
    warm (the same read just before). A read whose cold run takes over `slow` seconds runs
    once, with no warm time."""
    db.executor.close()
    start = time.perf_counter()
    answer = fn()
    cold = [time.perf_counter() - start]
    if cold[0] > slow:
        return answer, {'cold': cold[0], 'warm': None, 'runs': 1}
    for _ in range(reps - 1):
        db.executor.close()
        start = time.perf_counter()
        fn()
        cold.append(time.perf_counter() - start)
    warm = []
    for _ in range(reps):
        start = time.perf_counter()
        fn()
        warm.append(time.perf_counter() - start)
    return answer, {
        'cold': statistics.median(cold),
        'warm': statistics.median(warm),
        'runs': 2 * reps,
    }
