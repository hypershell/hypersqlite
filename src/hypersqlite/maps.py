# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0
# The engine beneath the typed surface: whether this layer is public is not ruled, so every
#   name and signature here may change.

"""Maps: for a mapped column of a hyper table, the sealed chunks that hold each value.

The use: an append-only store of versions under a stable id. Each version is a row carrying the
thing's stable id, so the versions of one thing are spread over the table's time, and the key's
bounds cannot prune a lookup by the id: without a map it reads back through the chunks, newest
first, until it has its rows.

A map is a hyper table of the library's own, `_map_{table}_{column}`: one row a pair, `value` (a
value of the column, indexed in every map chunk), `chunk` (a sealed chunk of the table that holds
it) and `top` (that chunk's largest key, a Stat: each map chunk records the newest chunk it may
name). Its chunks rotate, seal, back up, restore and check as any hyper table's.

The mark: a column of the table's tracking row in index.db, `{column}_map`, holding the version
of the chunk its pairs were written from (NULL until then), with a partial index on the sealed,
clean chunks whose mark is not their version, so finding them reads only them.

The pass (`map_due`, a step of maintain after the seal), for each such chunk: list the distinct
values from the chunk's own index, commit them as pairs in the map's active chunk with the
connection syncing every commit (synchronous FULL, and fullfsync where the platform has it), then
set the mark by compare-and-set: only if the chunk is still sealed, clean and at the version the
values were read from. So a mark is never set before its pairs are safe on disk. The pass takes
the chunks in batches (up to 256 chunks or 10,000 pairs a commit), since a synced commit costs a
few milliseconds where the sync reaches the drive.

The read (`walk` for newest N, `chunks` for every other read of rows), for one value or a list of
them (`==` or `isin`; each map chunk is asked once for the whole list): in one read of index.db,
the chunks the map cannot vouch for (active, closing, dirty, and sealed ones whose mark is not
their version) and the map's own chunks with their bounds. The first are always read. The map's
chunks are asked newest bound first, and the chunks they name are read only while the table still
tracks them (a dropped chunk's file stays until grace has passed, and still holds its rows).
Before each map chunk, newest N meets a stand-in: a reach with no file, so it stops without
asking a map chunk that can name nothing newer than the rows it holds.
"""

from __future__ import annotations

import heapq
import sqlite3
import uuid
from collections.abc import Iterator
from contextlib import closing
from dataclasses import dataclass
from operator import itemgetter
from typing import TYPE_CHECKING, Any

from hypersqlite.catalog import (
    ABOVE_EVERY_KEY,
    DIRTY_WHERE,
    LIVE_WHERE,
    bound_columns,
    immediate,
    quote,
)
from hypersqlite.chunk import chunk_path, chunk_uri
from hypersqlite.execute import Executor, Fragment, StandIn
from hypersqlite.ids import as_uuid

if TYPE_CHECKING:
    from hypersqlite.site import ChunkRef, Site

__all__ = [
    'MapInfo',
    'MAP_PREFIX',
    'MAP_ROTATE',
    'MAP_GRACE',
    'map_name',
    'mark_name',
    'map_ddl',
    'mark_ddl',
    'maps_of',
    'map_of',
    'map_due',
    'longest',
    'deepest',
    'report_name',
    'walk',
    'chunks',
]

MAP_PREFIX = '_map_'
MAP_ROTATE = '64M'  # a map's rotation unless its table sets one
MAP_GRACE = '0s'  # only the maintenance pass writes a map, one writer under its lease
TOP = 'top'
_BATCH = 500  # chunk ids per tracking-table search
_PAIRS = 10_000  # a pass commits its pairs once this many are read (or _CHUNKS chunks)
_CHUNKS = 256  # each commit is synced, which costs milliseconds where fsync reaches the disk
LIST_MAX = 10_000  # the most values a condition read through a map holds, in all
_SPARE = 16  # values the search of index.db binds beyond its condition's (a page, a key range)
_AROUND = 8  # levels the search of index.db puts above its condition on bounds


@dataclass(frozen=True)
class MapInfo:
    """One map: a mapped column of a hyper table, its map table, and the mark's column."""

    map: str
    table: str
    column: str
    mark: str


def map_name(table: str, column: str) -> str:
    """The library's name for the map of a column."""
    return f'{MAP_PREFIX}{table}_{column}'


def mark_name(column: str) -> str:
    """The name of the mark's column on the tracking row."""
    return f'{column}_map'


def unmarked_where(mark: str) -> str:
    """The sealed, clean chunks whose mark is not their version (the partial index's WHERE,
    repeated by every query that means it to be used)."""
    return f"state = 'sealed' AND dirty = 0 AND {quote(mark)} IS NOT version"


def map_ddl(name: str, sql_type: str) -> list[str]:
    """The map's table in index.db (made hyper by the caller) and its index on `value`."""
    table = quote(name)
    return [
        f'CREATE TABLE {table} ("id" BLOB PRIMARY KEY, "value" {sql_type} NOT NULL, '
        f'"chunk" BLOB NOT NULL, "{TOP}" BLOB NOT NULL) STRICT',
        f'CREATE INDEX {quote(name + "_value")} ON {table} ("value")',
    ]


def mark_ddl(index: sqlite3.Connection, table: str, mark: str) -> list[str]:
    """The mark's column on the tracking table, and its partial index; a column already there
    (a map started again) is cleared instead, since no pair vouches for its marks."""
    names = {row[1] for row in index.execute(f'PRAGMA table_info({quote(table)})')}
    column = (
        f'UPDATE {quote(table)} SET {quote(mark)} = NULL'
        if mark in names
        else f'ALTER TABLE {quote(table)} ADD COLUMN {quote(mark)} INTEGER'
    )
    return [
        column,
        f'CREATE INDEX IF NOT EXISTS {quote(table + "_" + mark)} ON {quote(table)}(id) '
        f'WHERE {unmarked_where(mark)}',
    ]


def maps_of(index: sqlite3.Connection, table: str | None = None) -> list[MapInfo]:
    """The maps registered in index.db (of one table, or all), by map name."""
    sql = 'SELECT map, tbl, col, mark FROM "_map"'
    if table is None:
        found = index.execute(f'{sql} ORDER BY map')
    else:
        found = index.execute(f'{sql} WHERE tbl = ? ORDER BY map', (table,))
    return [MapInfo(*row) for row in found]


def map_of(index: sqlite3.Connection, name: str) -> MapInfo | None:
    """A map by its table's name, or None if that is not a map."""
    row = index.execute('SELECT map, tbl, col, mark FROM "_map" WHERE map = ?', (name,)).fetchone()
    return None if row is None else MapInfo(*row)


def report_name(index: sqlite3.Connection, name: str) -> str:
    """A hyper table's name as reports give it: a map's as its table and column,
    `task (map of thing)`, never by the name of its own table; any other table's as is."""
    found = map_of(index, name)
    return name if found is None else f'{found.table} (map of {found.column})'


# ---------------------------------------------------------------- the pass


def map_due(site: Site, table: str, *, limit: int | None = None) -> list[uuid.UUID]:
    """Write the pairs of every sealed, clean chunk of `table` whose mark is not its version,
    then mark it; returns the chunks marked. Pairs first, synced, then the mark by
    compare-and-set: a chunk written, dropped or reopened meanwhile is left unmarked, and the
    next pass takes it again. `limit`: at most that many chunks for each map, oldest first."""
    marked: list[uuid.UUID] = []
    for found in maps_of(site.index, table):
        marked += _map_one(site, found, limit)
    return marked


def _map_one(site: Site, m: MapInfo, limit: int | None = None) -> list[uuid.UUID]:
    name = quote(m.table)
    pending = site.index.execute(
        f'SELECT id, version, {quote(bound_columns(site.info(m.table).key)[1])} FROM {name} '
        f'WHERE {unmarked_where(m.mark)} AND offloaded IS NULL ORDER BY id LIMIT ?',
        (-1 if limit is None else limit,),
    ).fetchall()
    if not pending:
        return []
    column = quote(m.column)
    distinct = f'SELECT DISTINCT {column} FROM main.{name} WHERE {column} IS NOT NULL'
    insert = f'INSERT INTO {quote(m.map)} (id, value, chunk, {TOP}) VALUES (new_id(), ?, ?, ?)'
    mark = (
        f'UPDATE {name} SET {quote(m.mark)} = ? WHERE id = ? AND version = ? '
        "AND state = 'sealed' AND dirty = 0"
    )
    writer = site.writer(m.map)
    writer.durable = True
    done: list[uuid.UUID] = []
    rows: list[tuple[Any, bytes, bytes]] = []
    batch: list[tuple[bytes, int]] = []

    def flush() -> None:
        """One synced commit of the batch's pairs, then each chunk marked by compare-and-set."""
        if rows:
            with writer.insert() as conn:
                conn.executemany(insert, rows)
        with immediate(site.index):
            for chunk_bytes, version in batch:
                if site.index.execute(mark, (version, chunk_bytes, version)).rowcount:
                    done.append(as_uuid(chunk_bytes))
        rows.clear()
        batch.clear()

    try:
        for chunk_bytes, version, top in pending:
            site._beat()
            path = chunk_path(site.path, m.table, as_uuid(chunk_bytes))
            values: list[Any] = []
            if path.exists():  # a sealed chunk with no file holds no rows
                try:
                    with closing(
                        sqlite3.connect(chunk_uri(path, 'ro'), uri=True, timeout=site.busy_timeout)
                    ) as conn:
                        values = [row[0] for row in conn.execute(distinct)]
                except sqlite3.OperationalError:
                    if path.exists():
                        raise
                    continue  # dropped and collected meanwhile: no longer the table's
            rows += [(v, chunk_bytes, top) for v in values]
            batch.append((chunk_bytes, version))
            if len(rows) >= _PAIRS or len(batch) >= _CHUNKS:
                flush()
        flush()
    finally:
        writer.close()
    return done


# ---------------------------------------------------------------- the read


def longest(index: sqlite3.Connection) -> int:
    """The most values a condition read through a map may hold, in all: `LIST_MAX`, or less where
    SQLite binds fewer values in one statement (a build older than 3.32 binds 999). The read
    without the map binds up to two of each value, and a few more, in its search of index.db, so
    under this it stays within the limit too: a read through the map never succeeds where the
    read without it fails."""
    return min(LIST_MAX, (index.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER) - _SPARE) // 2)


def deepest(index: sqlite3.Connection) -> int:
    """The deepest condition a read through a map may hold, as `planner` estimates its search of
    index.db without the map: SQLite's limit on the depth of an expression (1000 by default),
    less `_AROUND` for the terms that search puts around it. Lists and runs of `|` or `&` are
    rendered as trees of short chains (`predicate.join_depth`), so only a condition nested
    hundreds of levels deep comes near it; under it, the read without the map does not fail."""
    return index.getlimit(sqlite3.SQLITE_LIMIT_EXPR_DEPTH) - _AROUND


@dataclass
class _Snapshot:
    """What one read of index.db found: the chunks every read keeps, and the map's chunks."""

    live: list[ChunkRef]  # active, closing and dirty: always read, newest id first
    unmarked: list[ChunkRef]  # sealed and clean, mark not their version: always read
    sources: list[tuple[bytes, uuid.UUID]]  # (bound, map chunk), newest bound first


def _snapshot(site: Site, m: MapInfo) -> _Snapshot:
    """The chunks the map cannot vouch for, and the map's chunks, in one read of index.db: a
    chunk marked after this read is not in the blind spot of either list, since it was
    unmarked (so read) when the read began, and every pair a mark vouches for was committed
    before it, in a map chunk this read lists."""
    index = site.index
    info = site.info(m.table)
    columns = site._ref_columns(info)
    name = quote(m.table)
    top_max = quote(bound_columns(TOP)[1])
    index.execute('BEGIN')
    try:
        live = index.execute(
            f'SELECT {columns} FROM {name} {LIVE_WHERE} '
            f'UNION ALL SELECT {columns} FROM {name} {DIRTY_WHERE}'
        ).fetchall()
        unmarked = index.execute(
            f'SELECT {columns} FROM {name} WHERE {unmarked_where(m.mark)}'
        ).fetchall()
        listed = index.execute(
            f"SELECT id, state = 'sealed' AND dirty = 0, {top_max} FROM {quote(m.map)}"
        ).fetchall()
    finally:
        index.execute('COMMIT')
    seen: set[bytes] = set()
    kept = []
    for row in sorted(live, key=itemgetter(0), reverse=True):
        if row[0] not in seen:
            seen.add(row[0])
            kept.append(site._ref(m.table, row))
    refs = [site._ref(m.table, row) for row in unmarked if row[0] not in seen]
    sources = [
        (bound if known and bound is not None else ABOVE_EVERY_KEY, as_uuid(chunk))
        for chunk, known, bound in listed
    ]
    sources.sort(reverse=True)
    return _Snapshot(kept, refs, sources)


def _ask(
    site: Site, executor: Executor, m: MapInfo, chunk: uuid.UUID, values: tuple[Any, ...]
) -> list[tuple[bytes, bytes]]:
    """One map chunk's pairs for any of the values, (chunk, top), each once, newest top first:
    one statement, a search of the index for each value."""
    marks = ', '.join('?' * len(values))
    sql = f'SELECT DISTINCT chunk, {TOP} FROM main.{quote(m.map)} WHERE value IN ({marks})'
    rows = executor.fetch(Fragment(chunk, chunk_path(site.path, m.map, chunk), sql, values))
    rows.sort(key=itemgetter(1), reverse=True)
    return rows


def _tracked(site: Site, table: str, ids: list[bytes]) -> dict[bytes, ChunkRef]:
    """Of these chunk ids, the ones the table still tracks, as plan entries."""
    columns = site._ref_columns(site.info(table))
    found: dict[bytes, ChunkRef] = {}
    for start in range(0, len(ids), _BATCH):
        part = ids[start : start + _BATCH]
        marks = ', '.join('?' * len(part))
        for row in site.index.execute(
            f'SELECT {columns} FROM {quote(table)} WHERE id IN ({marks})', part
        ):
            found[row[0]] = site._ref(table, row)
    return found


def chunks(site: Site, executor: Executor, m: MapInfo, values: tuple[Any, ...]) -> list[ChunkRef]:
    """Every chunk a read of rows with the column equal to one of `values` must read, by id: the
    chunks the map cannot vouch for, and every chunk the map names that the table tracks."""
    snap = _snapshot(site, m)
    refs = {ref.id.bytes: ref for ref in [*snap.live, *snap.unmarked]}
    named = {
        chunk
        for _, source in snap.sources
        for chunk, _ in _ask(site, executor, m, source, values)
        if chunk not in refs
    }
    refs.update(_tracked(site, m.table, sorted(named)))
    return [refs[key] for key in sorted(refs)]


def walk(
    site: Site, executor: Executor, m: MapInfo, values: tuple[Any, ...]
) -> Iterator[ChunkRef | StandIn]:
    """The chunks newest N reads for the column equal to one of `values`, in an order it may stop
    on.

    First the live and dirty chunks (no reach: their rows may lie anywhere), then sealed chunks
    by largest key descending, each carrying it as its reach. One max-heap on a key holds three
    kinds of entry: a map chunk not yet asked (its bound), the next pair of one being read (its
    top), and a data chunk ready to read (its largest key). Every pair not yet taken is no newer
    than some entry in the heap, so a data chunk on top of the heap is the newest still to read.
    On a tie a map chunk or a stream goes first, so a chunk is never read before a pair as new
    as it. Before a map chunk with bounds is asked, a stand-in with its bound as reach.
    """
    snap = _snapshot(site, m)
    seen: set[bytes] = set()
    for ref in snap.live:
        seen.add(ref.id.bytes)
        yield ref
    heap: list[tuple[bytes, int, int, Any]] = []
    count = 0

    def push(key: bytes, priority: int, item: Any) -> None:
        nonlocal count
        count += 1
        heapq.heappush(heap, (_invert(key), priority, count, item))

    for ref in snap.unmarked:
        if ref.key_max is not None:  # a sealed chunk with no largest key holds no rows
            push(ref.key_max, 1, ('ref', ref))
    for bound, source in snap.sources:
        push(bound, 0, ('source', source, bound))
    while heap:
        item = heapq.heappop(heap)[3]
        kind = item[0]
        if kind == 'ref':
            ref = item[1]
            if ref.id.bytes not in seen:
                seen.add(ref.id.bytes)
                ref.reach = ref.key_max
                yield ref
            continue
        if kind == 'named':
            chunk, top = item[1], item[2]
            if chunk not in seen:
                seen.add(chunk)
                found = _tracked(site, m.table, [chunk]).get(chunk)
                if found is not None:  # still the table's: read it
                    found.reach = top
                    yield found
            continue
        if kind == 'source':
            bound = item[2]
            if bound != ABOVE_EVERY_KEY:
                yield StandIn(bound)
            stream: Iterator[tuple[bytes, bytes]] = iter(_ask(site, executor, m, item[1], values))
        else:
            stream = item[1]
        pair = next(stream, None)
        if pair is None:
            continue
        chunk, top = pair
        push(top, 1, ('named', chunk, top))
        push(top, 0, ('stream', stream))


def _invert(key: bytes) -> bytes:
    """A key whose order is the reverse of `key`'s (padded to a fixed length): a max-heap from
    heapq's min-heap."""
    return bytes(255 - b for b in key.ljust(len(ABOVE_EVERY_KEY), b'\x00'))
