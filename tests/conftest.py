# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Shared fixtures: an injectable clock, sites, and an example table."""

from __future__ import annotations

import os
import sqlite3
from collections.abc import Callable, Iterator, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from hypersqlite.ids import new_id
from hypersqlite.site import Site

# Automatic maintenance would start passes in threads under every test that inserts: off for
# the suite (subprocesses it starts too), on in the tests of it (test_auto_maintain.py).
os.environ['HYPERSQLITE_AUTO_MAINTAIN'] = '0'

START = datetime(2026, 1, 1, 0, 10, tzinfo=UTC)

EVENTS = (
    'CREATE TABLE events (id BLOB PRIMARY KEY, x INTEGER, y TEXT, z REAL) STRICT',
    'CREATE INDEX events_x ON events (x)',
)


class Clock:
    """A clock that moves only when told to."""

    def __init__(self, now: datetime = START) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **delta: float) -> datetime:
        self.now += timedelta(**delta)
        return self.now

    def set(self, now: datetime) -> datetime:
        self.now = now
        return now


_connections: list[sqlite3.Connection] = []


def connect(path: str | Path) -> sqlite3.Connection:
    """A plain SQLite connection, closed when the test ends."""
    conn = sqlite3.connect(path)
    _connections.append(conn)
    return conn


@pytest.fixture(autouse=True)
def close_connections() -> Iterator[None]:
    yield
    while _connections:
        _connections.pop().close()


def extension_directory() -> str | None:
    """A DuckDB extension directory holding the sqlite extension, if one is set.

    With it, replicas convert through the extension; without it, rows stream through Python.
    Tests that need one route or the other say so.
    """
    return os.environ.get('HYPERSQLITE_DUCKDB_EXTENSIONS')


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def site(tmp_path: Path, clock: Clock) -> Iterator[Site]:
    with Site.open(
        tmp_path / 'site', clock=clock, extension_directory=extension_directory()
    ) as opened:
        yield opened


def create_events(site: Site, rows: Sequence[tuple[Any, ...]] = ()) -> None:
    """Create the example table in index.db with some (x, y, z) rows."""
    for statement in EVENTS:
        site.index.execute(statement)
    site.index.executemany(
        'INSERT INTO events (id, x, y, z) VALUES (?, ?, ?, ?)',
        [(new_id().bytes, *row) for row in rows],
    )


def insert(site: Site, writer: Any, rows: Sequence[tuple[Any, ...]]) -> list[bytes]:
    """Insert (x, y, z) rows through a writer, keyed at the site's clock; returns their keys."""
    keys = [new_id(site.clock()).bytes for _ in rows]
    with writer.insert() as conn:
        conn.executemany(
            'INSERT INTO events (id, x, y, z) VALUES (?, ?, ?, ?)',
            [(key, *row) for key, row in zip(keys, rows, strict=True)],
        )
    return keys


def tracking(site: Site, table: str = 'events') -> list[dict[str, Any]]:
    """Every tracking row, as dicts, ordered by chunk id."""
    cursor = site.index.execute(f'SELECT * FROM "{table}" ORDER BY id')
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]


@pytest.fixture
def events(site: Site) -> Callable[..., None]:
    """Make the example table a hyper table with the given options."""

    def make(
        rotation: str = '1G',
        stats: Sequence[str] = ('x', 'y'),
        rows: Sequence[tuple[Any, ...]] = (),
        **options: Any,
    ) -> None:
        create_events(site, rows)
        site.make_hyper('events', rotation=rotation, stats=stats, **options)

    return make
