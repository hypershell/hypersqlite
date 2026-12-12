# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Chunk files: creating, sizing, bounds, and sealing."""

from __future__ import annotations

import sqlite3
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from hypersqlite.catalog import HyperInfo, immediate, quote
from hypersqlite.ids import register_functions

__all__ = [
    'chunk_path',
    'chunk_uri',
    'open_chunk',
    'ensure_schema',
    'live_size',
    'compute_bounds',
    'seal',
    'read_bounds',
    'meta_state',
    'Bounds',
]

EXTENSIONS = {'sqlite': '.db', 'parquet': '.pq'}

type Bounds = dict[str, tuple[Any, Any, int]]  # column -> (lo, hi, nulls)


def chunk_path(site: Path, table: str, chunk_id: uuid.UUID, fmt: str = 'sqlite') -> Path:
    """Where a chunk's file lives: {site}/{table}/{uuid}.db or .pq."""
    return site / table / f'{chunk_id}{EXTENSIONS[fmt]}'


def chunk_uri(path: Path, mode: str = 'ro') -> str:
    """A SQLite URI for a file, with an open mode."""
    return f'{path.resolve().as_uri()}?mode={mode}'


def open_chunk(
    path: Path, info: HyperInfo, chunk_id: uuid.UUID, *, busy_timeout: float = 30.0
) -> sqlite3.Connection:
    """Open a chunk for writing, creating the file and its schema if absent."""
    conn = sqlite3.connect(
        str(path), timeout=busy_timeout, isolation_level=None, check_same_thread=False
    )
    conn.execute(f'PRAGMA busy_timeout = {int(busy_timeout * 1000)}')
    if conn.execute('PRAGMA page_count').fetchone()[0] == 0:
        # Only takes effect before any table. On an existing file the pragma writes the
        # header and so waits for the chunk's write lock, which would stall a rotation.
        conn.execute('PRAGMA auto_vacuum = INCREMENTAL')
    conn.execute('PRAGMA journal_mode = WAL')
    register_functions(conn)
    ensure_schema(conn, info, chunk_id)
    return conn


def _has_table(conn: sqlite3.Connection, name: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?", (name,)
        ).fetchone()
        is not None
    )


def ensure_schema(conn: sqlite3.Connection, info: HyperInfo, chunk_id: uuid.UUID) -> None:
    """Create the table, its indexes, and _meta from the stored DDL, if absent."""
    if _has_table(conn, info.name) and _has_table(conn, '_meta'):
        return
    with immediate(conn):  # two processes may race to create the same chunk
        if not _has_table(conn, info.name):
            for statement in info.ddl:
                conn.execute(statement)
        conn.execute('CREATE TABLE IF NOT EXISTS _meta (key TEXT PRIMARY KEY, value ANY) STRICT')
        conn.executemany(
            'INSERT OR IGNORE INTO _meta (key, value) VALUES (?, ?)',
            [
                ('table', info.name),
                ('chunk', str(chunk_id)),
                ('schema_version', info.schema_version),
                ('state', 'active'),
            ],
        )


def meta_state(conn: sqlite3.Connection) -> str | None:
    """The state recorded inside a chunk file ('active' or 'sealed')."""
    row = conn.execute("SELECT value FROM _meta WHERE key = 'state'").fetchone()
    return None if row is None else row[0]


def live_size(conn: sqlite3.Connection) -> int:
    """Bytes in use: (page_count - freelist_count) * page_size."""
    pages = conn.execute('PRAGMA page_count').fetchone()[0]
    free = conn.execute('PRAGMA freelist_count').fetchone()[0]
    size = conn.execute('PRAGMA page_size').fetchone()[0]
    return (pages - free) * size


def compute_bounds(
    conn: sqlite3.Connection, table: str, columns: Sequence[str]
) -> tuple[Bounds, int]:
    """Exact min, max, and NULL count per column, plus the row count."""
    name = quote(table)
    bounds: Bounds = {}
    for column in columns:
        col = quote(column)
        low = conn.execute(f'SELECT min({col}) FROM {name}').fetchone()[0]
        high = conn.execute(f'SELECT max({col}) FROM {name}').fetchone()[0]
        nulls = conn.execute(f'SELECT count(*) FROM {name} WHERE {col} IS NULL').fetchone()[0]
        bounds[column] = (low, high, nulls)
    rows = conn.execute(f'SELECT count(*) FROM {name}').fetchone()[0]
    return bounds, rows


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _widen(column: str, nulls: str) -> str:
    """The UPDATE that widens one column's row of _bounds from NEW (and OLD)."""
    new = f'NEW.{quote(column)}'
    return (
        f'UPDATE _bounds SET '
        f'lo = CASE WHEN {new} IS NULL THEN lo WHEN lo IS NULL OR {new} < lo '
        f'THEN {new} ELSE lo END, '
        f'hi = CASE WHEN {new} IS NULL THEN hi WHEN hi IS NULL OR {new} > hi '
        f'THEN {new} ELSE hi END, '
        f'nulls = nulls + ({nulls}) '
        f'WHERE col = {_literal(column)};'
    )


def trigger_ddl(table: str, columns: Sequence[str]) -> list[str]:
    """Triggers that widen _bounds in the same transaction as a row change."""
    statements = []
    for column in columns:
        col = quote(column)
        statements.append(
            f'CREATE TRIGGER IF NOT EXISTS {quote(f"_bounds_insert_{column}")} '
            f'AFTER INSERT ON {quote(table)} BEGIN '
            f'{_widen(column, f"NEW.{col} IS NULL")} END'
        )
        statements.append(
            f'CREATE TRIGGER IF NOT EXISTS {quote(f"_bounds_update_{column}")} '
            f'AFTER UPDATE OF {col} ON {quote(table)} BEGIN '
            f'{_widen(column, f"NEW.{col} IS NULL AND OLD.{col} IS NOT NULL")} END'
        )
    return statements


def seal(conn: sqlite3.Connection, info: HyperInfo) -> int:
    """Seal a chunk in one transaction: fill _bounds, install triggers. Returns the row count."""
    with immediate(conn):
        conn.execute(
            'CREATE TABLE IF NOT EXISTS _bounds '
            '(col TEXT PRIMARY KEY, lo, hi, nulls INTEGER NOT NULL)'
        )
        bounds, rows = compute_bounds(conn, info.name, info.stats)
        conn.executemany(
            'INSERT OR REPLACE INTO _bounds (col, lo, hi, nulls) VALUES (?, ?, ?, ?)',
            [(column, *values) for column, values in bounds.items()],
        )
        for statement in trigger_ddl(info.name, info.stats):
            conn.execute(statement)
        conn.execute("UPDATE _meta SET value = 'sealed' WHERE key = 'state'")
    return rows


def rebound(conn: sqlite3.Connection, info: HyperInfo) -> None:
    """Recompute _bounds exactly (a repair); the chunk must already be sealed."""
    with immediate(conn):
        bounds, _ = compute_bounds(conn, info.name, info.stats)
        conn.executemany(
            'INSERT OR REPLACE INTO _bounds (col, lo, hi, nulls) VALUES (?, ?, ?, ?)',
            [(column, *values) for column, values in bounds.items()],
        )


def read_bounds(conn: sqlite3.Connection) -> Bounds | None:
    """The contents of _bounds, or None if the chunk is not sealed."""
    if not _has_table(conn, '_bounds'):
        return None
    return {
        row[0]: (row[1], row[2], row[3])
        for row in conn.execute('SELECT col, lo, hi, nulls FROM _bounds')
    }
