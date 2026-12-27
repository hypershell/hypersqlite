# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Parquet replicas of chunks: a snapshot by stdlib backup, then DuckDB writes the file.

A chunk's .db is the copy of record; a replica is an optimization for analytics. Building one
takes two steps (E10):

1. **Snapshot.** Stdlib sqlite3 copies the chunk with the backup API in one step: one read
   transaction, so the copy is one point in time, held only as long as the copy takes.
2. **Convert.** DuckDB's sqlite extension attaches the private copy read-only and writes zstd
   Parquet sorted by key. No stdlib connection holds the copy while DuckDB has it open, so the
   two SQLite libraries never share a file in this process (E2), and since the copy does not
   change DuckDB may scan it in parallel. Without the extension, stdlib streams the copy's rows
   into DuckDB instead, about 13 times slower (E10).

Column types come from the recorded STRICT schema, never from inference (E8); the key is a UUID.
"""

from __future__ import annotations

import os
import sqlite3
import uuid
from contextlib import closing
from pathlib import Path
from typing import Any

import duckdb

from hypersqlite.catalog import Column, HyperInfo, quote, table_columns
from hypersqlite.chunk import chunk_uri
from hypersqlite.errors import HyperError

__all__ = [
    'duckdb_connect',
    'install_extensions',
    'duck_type',
    'snapshot',
    'convert',
    'write_parquet',
    'remove_database',
    'BATCH',
]

BATCH = 65536

# DuckDB type for each concrete STRICT type. ANY has no faithful column type (E8).
DUCK_TYPES = {
    'INT': 'BIGINT',
    'INTEGER': 'BIGINT',
    'REAL': 'DOUBLE',
    'TEXT': 'VARCHAR',
    'BLOB': 'BLOB',
}


def duckdb_connect(
    extension_directory: str | os.PathLike[str] | None = None,
    temp_directory: str | os.PathLike[str] | None = None,
    threads: int | None = None,
) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB connection that never installs or autoloads an extension.

    `threads` caps DuckDB's own threads (None: DuckDB's default, one per core).
    """
    config: dict[str, Any] = {
        'autoinstall_known_extensions': False,
        'autoload_known_extensions': False,
    }
    if threads is not None:
        if threads < 1:
            raise ValueError(f'threads must be at least 1, not {threads}')
        config['threads'] = threads
    if extension_directory is not None:
        config['extension_directory'] = str(extension_directory)
    if temp_directory is not None:
        config['temp_directory'] = str(temp_directory)
    return duckdb.connect(config=config)


EXTENSIONS = ('sqlite', 'httpfs')  # builds replicas; reads offloaded chunks in an S3 target


def install_extensions(
    directory: str | os.PathLike[str], repository: str | None = None
) -> list[str]:
    """Install the DuckDB extensions this library uses into a directory, for a store to load
    from (`extension_directory`). The one place anything is installed, and only when called: it
    needs the network, or `repository`, another address or folder of DuckDB's own layout.
    Each is loaded once from there. They are for this platform and this version of DuckDB."""
    folder = Path(directory).expanduser()
    folder.mkdir(parents=True, exist_ok=True)
    with closing(duckdb_connect(folder)) as conn:
        for name in EXTENSIONS:
            try:
                if repository is None:
                    conn.install_extension(name)
                else:
                    conn.install_extension(name, repository_url=repository)
                conn.execute(f'LOAD {name}')
            except duckdb.Error as error:
                raise HyperError(f'DuckDB could not put {name} into {folder}: {error}') from None
    return list(EXTENSIONS)


def _literal(text: str | Path) -> str:
    """A quoted SQL string literal (for DuckDB statements that cannot take parameters)."""
    return "'" + str(text).replace("'", "''") + "'"


def duck_type(column: Column, key: str) -> str:
    """The DuckDB type of a recorded column in a replica (the key is a UUID)."""
    if column.name == key:
        return 'UUID'
    if column.type not in DUCK_TYPES:
        raise HyperError(
            f'column {column.name!r} is declared {column.type}; a Parquet replica needs a '
            f'concrete type (INTEGER, REAL, TEXT or BLOB)'
        )
    return DUCK_TYPES[column.type]


def remove_database(path: Path) -> None:
    """Remove a private SQLite file and its sidecars, if present."""
    for suffix in ('', '-journal', '-wal', '-shm'):
        Path(f'{path}{suffix}').unlink(missing_ok=True)


def snapshot(source: Path, target: Path, *, busy_timeout: float = 30.0) -> None:
    """Copy a chunk to a private file in one backup step (one read transaction).

    The copy is left in rollback-journal mode with every connection to it closed, ready for
    DuckDB to attach.
    """
    remove_database(target)
    src = sqlite3.connect(chunk_uri(source, 'ro'), uri=True, timeout=busy_timeout)
    try:
        dst = sqlite3.connect(str(target), isolation_level=None)
        try:
            src.backup(dst)
            dst.execute('PRAGMA journal_mode = DELETE')
        finally:
            dst.close()
    except BaseException:
        remove_database(target)
        raise
    finally:
        src.close()


def _metadata(metadata: dict[str, Any]) -> str:
    pairs = ', '.join(f'{_literal(key)}: {_literal(value)}' for key, value in metadata.items())
    return f'KV_METADATA {{{pairs}}}'


def _has_extension(duck: duckdb.DuckDBPyConnection) -> bool:
    """Load DuckDB's sqlite extension from its extension directory; False if it is absent."""
    try:
        duck.execute('LOAD sqlite')
    except duckdb.Error:
        return False
    return True


def convert(
    duck: duckdb.DuckDBPyConnection,
    copy: Path,
    info: HyperInfo,
    target: Path,
    metadata: dict[str, Any],
    *,
    extension: bool = True,
) -> tuple[int, str]:
    """Write a private snapshot's rows to Parquet; returns the rows and the route used.

    `copy` must be a file no stdlib connection in this process holds. The file is written to a
    temporary name beside `target` and renamed, so a reader never sees half a file.
    """
    columns = table_columns(info.ddl[0])
    types = [duck_type(column, info.key) for column in columns]
    staged = target.with_name(f'{target.name}.{os.getpid()}-{uuid.uuid4().hex[:8]}.tmp')
    try:
        if extension and _has_extension(duck):
            alias = quote(f's_{uuid.uuid4().hex}')
            select = ', '.join(
                f'CAST({quote(column.name)} AS {kind}) AS {quote(column.name)}'
                for column, kind in zip(columns, types, strict=True)
            )
            duck.execute(f'ATTACH {_literal(copy)} AS {alias} (TYPE sqlite, READ_ONLY)')
            try:
                (rows,) = duck.execute(
                    f'COPY (SELECT {select} FROM {alias}.{quote(info.name)} '
                    f'ORDER BY {quote(info.key)}) TO {_literal(staged)} '
                    f'(FORMAT parquet, COMPRESSION zstd, {_metadata(metadata)})'
                ).fetchone()
            finally:
                duck.execute(f'DETACH {alias}')
            route = 'extension'
        else:
            src = sqlite3.connect(chunk_uri(copy, 'ro'), uri=True)
            try:
                rows = write_parquet(duck, src, info, staged, metadata)
            finally:
                src.close()
            route = 'stream'
        os.replace(staged, target)
    finally:
        staged.unlink(missing_ok=True)
    return rows, route


def write_parquet(
    duck: duckdb.DuckDBPyConnection,
    source: sqlite3.Connection,
    info: HyperInfo,
    target: Path,
    metadata: dict[str, Any],
) -> int:
    """Write the rows a stdlib connection sees to a Parquet file, sorted by key, zstd.

    Rows go in batches from sqlite3 into a private DuckDB temporary table, as one list per
    column, and DuckDB writes the file from there. Returns the row count. The fallback route:
    DuckDB binding Python lists costs about 0.5 µs a value (E10).
    """
    columns = table_columns(info.ddl[0])
    types = [duck_type(column, info.key) for column in columns]
    names = ', '.join(quote(column.name) for column in columns)
    stage = quote(f'_stage_{uuid.uuid4().hex}')
    definition = ', '.join(
        f'{quote(column.name)} {kind}' for column, kind in zip(columns, types, strict=True)
    )
    unnest = ', '.join(
        'unnest(?::BLOB[])::UUID' if kind == 'UUID' else f'unnest(?::{kind}[])' for kind in types
    )
    duck.execute(f'CREATE TEMP TABLE {stage} ({definition})')
    try:
        rows = 0
        cursor = source.execute(f'SELECT {names} FROM {quote(info.name)}')
        while batch := cursor.fetchmany(BATCH):
            duck.execute(
                f'INSERT INTO {stage} SELECT {unnest}',
                [list(values) for values in zip(*batch, strict=True)],
            )
            rows += len(batch)
        duck.execute(
            f'COPY (SELECT * FROM {stage} ORDER BY {quote(info.key)}) TO {_literal(target)} '
            f'(FORMAT parquet, COMPRESSION zstd, {_metadata(metadata)})'
        )
    finally:
        duck.execute(f'DROP TABLE IF EXISTS {stage}')
    return rows
