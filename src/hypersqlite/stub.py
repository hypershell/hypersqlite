# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The stub: the small SQLite file under an offloaded chunk's name, in its file's place.

It holds no rows. It says what the chunk is and where its rows are, so that rebuild_index can
register the chunk again from the site folder alone, and it makes every other read fail loudly.
0.1.0a1 and 0.1.0a2 take a chunk with no file for an empty one, and make a table that is missing
from a file they open to write; so there is always a file, and under the table's name it holds a
view over a table that does not exist, whose name is the message:

    no such table: main.chunk 0198... is offloaded: ...

- `_meta`: what a chunk's `_meta` holds (`state` is `offloaded`, `format` 2), and `rows`, `bytes`
  and `version` as index.db recorded them, `offloaded` (the record of the objects that hold the
  chunk: `remote.Offloaded`) and `target` (the address of the target, never a key).
- `_bounds`: the chunk's recorded bounds, as a sealed chunk holds them.

Beside it, in the place of the chunk's local Parquet replica, is a **marker**: a line of text under
the replica's name, which its row goes on recording. 0.1.0a1 and 0.1.0a2, asked for replicas alone
(`duckdb(live=False)`), leave out a chunk that has none; one that is no Parquet file they refuse.
"""

from __future__ import annotations

import json
import os
import sqlite3
import uuid
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from hypersqlite.catalog import OFFLOADED, HyperInfo, bound_columns, quote, registration
from hypersqlite.chunk import Bounds, chunk_uri, read_bounds, sync_folder

__all__ = [
    'Stub',
    'STATE',
    'is_marker',
    'is_stub',
    'read_stub',
    'replace_file',
    'stub_of',
    'write_marker',
    'write_stub',
]

STATE = 'offloaded'  # a stub's `state` in _meta
MARKER = b'This is no Parquet file: chunk '  # how a marker begins


@dataclass(frozen=True)
class Stub:
    """What a stub says of its chunk."""

    table: str
    chunk: uuid.UUID
    rows: int
    bytes: int | None
    version: int
    bounds: Bounds
    record: str  # remote.Offloaded, as JSON
    target: str  # the target's address, as JSON


def stub_of(
    index: sqlite3.Connection, info: HyperInfo, chunk_id: uuid.UUID, address: dict[str, Any]
) -> Stub | None:
    """The stub an offloaded chunk's tracking row makes, or None if it is not offloaded."""
    labels = [label for column in info.stats for label in bound_columns(column)]
    row = index.execute(
        f'SELECT offloaded, rows, bytes, version, {", ".join(quote(n) for n in labels)} '
        f'FROM {quote(info.name)} WHERE id = ?',
        (chunk_id.bytes,),
    ).fetchone()
    if row is None or row[0] is None:
        return None
    bounds = {
        column: (row[4 + 3 * i], row[5 + 3 * i], row[6 + 3 * i] or 0)
        for i, column in enumerate(info.stats)
    }
    target = json.dumps(address, sort_keys=True)
    return Stub(info.name, chunk_id, row[1] or 0, row[2], row[3], bounds, row[0], target)


def _ddl(table: str, chunk_id: uuid.UUID) -> str:
    missing = (
        f'chunk {chunk_id} is offloaded: its rows are in the backup target, and this read '
        'cannot reach them there (see restore_chunk)'
    )
    return f'CREATE VIEW {quote(table)} AS SELECT * FROM main.{quote(missing)}'


def write_stub(path: Path, info: HyperInfo, stub: Stub) -> None:
    """Write a stub whole at `path` (a name of the caller's own, for it to rename into place),
    and flush it to disk."""
    for suffix in ('', '-journal', '-wal', '-shm'):
        Path(f'{path}{suffix}').unlink(missing_ok=True)
    with closing(sqlite3.connect(path, isolation_level=None)) as conn:
        conn.execute('PRAGMA synchronous = FULL')
        conn.execute('BEGIN')
        conn.execute('CREATE TABLE _meta (key TEXT PRIMARY KEY, value ANY) STRICT')
        conn.executemany(
            'INSERT INTO _meta (key, value) VALUES (?, ?)',
            [
                ('table', stub.table),
                ('chunk', str(stub.chunk)),
                ('schema_version', info.schema_version),
                ('state', STATE),
                ('registration', registration(info)),
                ('format', OFFLOADED),
                ('rows', stub.rows),
                ('bytes', stub.bytes),
                ('version', stub.version),
                ('offloaded', stub.record),
                ('target', stub.target),
            ],
        )
        conn.execute('CREATE TABLE _bounds (col TEXT PRIMARY KEY, lo, hi, nulls INTEGER NOT NULL)')
        conn.executemany(
            'INSERT INTO _bounds (col, lo, hi, nulls) VALUES (?, ?, ?, ?)',
            [(column, *values) for column, values in stub.bounds.items()],
        )
        conn.execute(_ddl(stub.table, stub.chunk))
        conn.execute('COMMIT')
    with path.open('rb') as file:
        os.fsync(file.fileno())
    sync_folder(path.parent)


def _meta(conn: sqlite3.Connection) -> dict[str, Any]:
    try:
        return dict(conn.execute('SELECT key, value FROM _meta').fetchall())
    except sqlite3.OperationalError:  # no _meta: not a chunk's file at all
        return {}


def is_stub(path: Path, *, busy_timeout: float = 30.0) -> bool:
    """Whether the file under a chunk's name is a stub (False when there is no file)."""
    if not path.exists():
        return False
    with closing(sqlite3.connect(chunk_uri(path, 'ro'), uri=True, timeout=busy_timeout)) as conn:
        return _meta(conn).get('state') == STATE


def read_stub(conn: sqlite3.Connection) -> Stub | None:
    """What a connection's file says, if it is a stub."""
    meta = _meta(conn)
    if meta.get('state') != STATE:
        return None
    return Stub(
        meta['table'],
        uuid.UUID(meta['chunk']),
        meta['rows'],
        meta['bytes'],
        meta['version'],
        read_bounds(conn) or {},
        meta['offloaded'],
        meta['target'],
    )


def write_marker(path: Path, chunk_id: uuid.UUID) -> None:
    """Put the marker under an offloaded chunk's replica's name, in one step."""
    new = path.with_name(f'.{path.name}.{uuid.uuid4().hex[:12]}.staged')
    try:
        with new.open('wb') as file:
            rest = f'{chunk_id} is offloaded, its rows are in the backup target\n'
            file.write(MARKER + rest.encode())
            file.flush()
            os.fsync(file.fileno())
        os.replace(new, path)
    finally:
        new.unlink(missing_ok=True)
    sync_folder(path.parent)


def is_marker(path: Path) -> bool:
    """Whether the file under a replica's name is a marker (False when there is no file)."""
    try:
        with path.open('rb') as file:
            return file.read(len(MARKER)) == MARKER
    except FileNotFoundError:
        return False


def replace_file(new: Path, path: Path) -> None:
    """Put `new` under a chunk's name, in place of the file there, in one step: there is never a
    moment with no file. The caller made sure that file's WAL holds nothing (or that it is a
    stub): its side files go first, so none is ever read with the new file.

    A connection still open on the old file keeps that file until it closes, and SQLite sees
    that it lost its name: it checkpoints nothing and deletes no side file when it does.
    """
    for suffix in ('-wal', '-shm', '-journal'):
        Path(f'{path}{suffix}').unlink(missing_ok=True)
    os.replace(new, path)
    sync_folder(path.parent)
