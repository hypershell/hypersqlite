# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Parquet chunks, through DuckDB, which never opens a SQLite file.

Rows travel between SQLite and DuckDB through Python only: stdlib sqlite3 reads or writes
the SQLite side, DuckDB reads or writes the Parquet file. Column types come from the
recorded STRICT schema, never from inference (E8). The key is stored as UUID (E3).
"""

from __future__ import annotations

import os
import sqlite3
import uuid
from pathlib import Path
from typing import Any

import duckdb

from hypersqlite.catalog import Column, HyperInfo, quote, table_columns
from hypersqlite.chunk import Bounds
from hypersqlite.errors import HyperError
from hypersqlite.predicate import Pred, parquet_sql

__all__ = [
    'duckdb_connect',
    'write_parquet',
    'load_parquet',
    'parquet_columns',
    'parquet_bounds',
    'parquet_metadata',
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
) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB connection that never installs or autoloads an extension."""
    config: dict[str, Any] = {
        'autoinstall_known_extensions': False,
        'autoload_known_extensions': False,
    }
    if extension_directory is not None:
        config['extension_directory'] = str(extension_directory)
    if temp_directory is not None:
        config['temp_directory'] = str(temp_directory)
    return duckdb.connect(config=config)


def _literal(text: str | Path) -> str:
    """A quoted SQL string literal (for DuckDB statements that cannot take parameters)."""
    return "'" + str(text).replace("'", "''") + "'"


def _duck_type(column: Column, key: str) -> str:
    if column.name == key:
        return 'UUID'
    if column.type not in DUCK_TYPES:
        raise HyperError(
            f'column {column.name!r} is declared {column.type}; a Parquet chunk needs a '
            f'concrete type (INTEGER, REAL, TEXT or BLOB)'
        )
    return DUCK_TYPES[column.type]


def write_parquet(
    duck: duckdb.DuckDBPyConnection,
    source: sqlite3.Connection,
    info: HyperInfo,
    chunk_id: uuid.UUID,
    target: Path,
) -> int:
    """Write the rows a stdlib connection sees to a Parquet file, sorted by key, zstd.

    Rows go in batches from sqlite3 into a private DuckDB temporary table, as one list per
    column, and DuckDB writes the file from there. Returns the row count.
    """
    columns = table_columns(info.ddl[0])
    types = [_duck_type(column, info.key) for column in columns]
    names = ', '.join(quote(column.name) for column in columns)
    stage = quote(f'_stage_{uuid.uuid4().hex}')
    definition = ', '.join(
        f'{quote(column.name)} {kind}' for column, kind in zip(columns, types, strict=True)
    )
    unnest = ', '.join(
        'unnest(?::BLOB[])::UUID' if kind == 'UUID' else f'unnest(?::{kind}[])' for kind in types
    )
    metadata = {'table': info.name, 'chunk': str(chunk_id), 'schema_version': info.schema_version}
    kv = ', '.join(f'{_literal(key)}: {_literal(value)}' for key, value in metadata.items())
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
            f'(FORMAT parquet, COMPRESSION zstd, KV_METADATA {{{kv}}})'
        )
    finally:
        duck.execute(f'DROP TABLE IF EXISTS {stage}')
    return rows


def parquet_columns(duck: duckdb.DuckDBPyConnection, path: Path) -> set[str]:
    """The column names a Parquet file holds."""
    return {
        row[0]
        for row in duck.execute(f'DESCRIBE SELECT * FROM read_parquet({_literal(path)})').fetchall()
    }


def parquet_metadata(duck: duckdb.DuckDBPyConnection, path: Path) -> dict[str, str]:
    """The key-value metadata written with a chunk (table, chunk, schema_version)."""
    return {
        key: value
        for key, value in duck.execute(
            'SELECT key::VARCHAR, value::VARCHAR FROM parquet_kv_metadata(?)', [str(path)]
        ).fetchall()
    }


def load_parquet(
    duck: duckdb.DuckDBPyConnection,
    path: Path,
    info: HyperInfo,
    out: sqlite3.Connection,
    where: Pred | None = None,
) -> int:
    """Insert a Parquet chunk's rows into the table of a stdlib connection; returns the count.

    The table must already exist (from the recorded DDL). With a predicate, DuckDB pushes the
    part it can evaluate exactly into the scan, so only (a superset of) matching rows load.
    Key values come back as 16-byte blobs; a column the file lacks (an older schema) is NULL.
    """
    columns = table_columns(info.ddl[0])
    present = parquet_columns(duck, path)
    select = ', '.join(
        f'{quote(column.name)}::BLOB'
        if column.name == info.key
        else (quote(column.name) if column.name in present else 'NULL')
        for column in columns
    )
    types = {column.name: column.type for column in columns if column.name in present}
    sql, params = parquet_sql(
        where, key=info.key, types=types, collated='COLLATE' in info.ddl[0].upper()
    )
    result = duck.execute(
        f'SELECT {select} FROM read_parquet({_literal(path)}) WHERE {sql}', params
    )
    marks = ', '.join('?' * len(columns))
    insert = f'INSERT INTO {quote(info.name)} VALUES ({marks})'
    rows = 0
    out.execute('BEGIN')
    try:
        while batch := result.fetchmany(BATCH):
            out.executemany(insert, batch)
            rows += len(batch)
    except BaseException:
        out.execute('ROLLBACK')
        raise
    out.execute('COMMIT')
    return rows


def parquet_bounds(
    duck: duckdb.DuckDBPyConnection, path: Path, info: HyperInfo
) -> tuple[Bounds, int]:
    """Exact min, max, and NULL count per stats column of a Parquet chunk, and its rows."""
    present = parquet_columns(duck, path)
    parts = ['count(*)']
    for column in info.stats:
        if column not in present:
            continue
        col = quote(column)
        cast = '::BLOB' if column == info.key else ''
        parts += [f'min({col}){cast}', f'max({col}){cast}', f'count(*) - count({col})']
    values = iter(
        duck.execute(f'SELECT {", ".join(parts)} FROM read_parquet({_literal(path)})').fetchone()
        or ()
    )
    rows = next(values)
    bounds: Bounds = {}
    for column in info.stats:
        if column in present:
            bounds[column] = (next(values), next(values), next(values))
        else:
            bounds[column] = (None, None, rows)
    return bounds, rows
