# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A prototype chunk map, for E26-E28: not the library, and no part of its interface.

The use: an append-only store of versions under a stable id. An update adds a row that carries
the thing's stable id, so the versions of one thing are spread over the hyper table's time. The
key's bounds cannot prune a lookup by the stable id: today it reads back through the chunks,
newest first, until it has its rows.

The map keeps one pair for each distinct (value, chunk) of the marked column, written after the
chunk seals. A lookup reads only the chunks the map names, and every chunk the map cannot vouch
for. Two places for the pairs, behind one reader:

- `HyperPairs`: a hyper table of the store's own, one row a pair (`value` indexed in every map
  chunk, `chunk` the data chunk, `top` that chunk's largest key, with bounds). A lookup asks
  every map chunk that may name a newer chunk than the rows it holds, newest first.
- `IndexPairs`: one table in index.db, WITHOUT ROWID, keyed (value, top, chunk): one search.

The mark: a column added at run time to the data table's tracking row in index.db, holding the
version the chunk's pairs were written from, with a partial index on the chunks whose mark is not
their version (sealed and clean), so finding them reads only them. The library has no such
column; this prototype adds it with ALTER TABLE.

The gate:

1. Pairs before the mark: a chunk is marked only after its pairs are committed.
2. The mark is a compare-and-set: set only if the chunk is still sealed, clean and at the version
   the pairs were read from.
3. No mark, no pruning: the active, closing, dirty, unmarked and stale chunks are always read.
4. An extra pair costs at most one read (a dropped chunk has no file, and reads as no rows).
"""

from __future__ import annotations

import heapq
import sqlite3
import time
import uuid
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from operator import itemgetter
from typing import Any

from hypersqlite import Col, Hyper, Indexed, Stat, Store
from hypersqlite.catalog import immediate
from hypersqlite.chunk import chunk_path
from hypersqlite.execute import Fragment
from hypersqlite.model import info_of
from hypersqlite.planner import decoder

__all__ = ['ChunkMap', 'HyperPairs', 'IndexPairs', 'Pairs', 'pair_model']

TOP_EVERY = b'\xff' * 17  # sorts after every key: a map chunk with no bounds may name any chunk


def pair_model(table: str, rotate: str = '1G') -> type:
    """The map's own hyper table: one row a pair."""

    class Pair(Hyper, table=table, rotate=rotate, grace='0s'):
        value: Indexed[uuid.UUID]
        chunk: Col[uuid.UUID]
        top: Stat[uuid.UUID]

    return Pair


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


class Pairs:
    """Where the pairs live."""

    name: str

    def write(self, chunk: uuid.UUID, top: bytes, values: list[bytes]) -> float:
        """Commit the pairs of one data chunk; returns the seconds the write held its lock."""
        raise NotImplementedError

    def mark_in(self, db: Store, run: Any) -> None:
        """Hook: called inside the index.db transaction that sets the mark (IndexPairs writes
        its pairs there, so pairs and mark commit together)."""

    def sources(self, db: Store, value: bytes) -> Iterable[tuple[bytes, Any]]:
        """Pair sources: (the newest top any pair in it may carry, a callable that asks it and
        returns its pairs as (chunk, top), newest top first)."""
        raise NotImplementedError

    probes: int = 0  # map chunks asked (or index searches), for the experiments


class HyperPairs(Pairs):
    """The pairs in a hyper table of the store's own."""

    def __init__(self, db: Store, table: str, *, rotate: str = '1G') -> None:
        self.db, self.name = db, table
        self.model = pair_model(table, rotate)
        db.create(self.model)
        self.sql = f'SELECT chunk, top FROM main.{_q(table)} WHERE value = ?'
        self.probes = 0

    def write(self, chunk: uuid.UUID, top: bytes, values: list[bytes]) -> float:
        rows = [
            self.model(value=uuid.UUID(bytes=v), chunk=chunk, top=uuid.UUID(bytes=top))
            for v in values
        ]
        start = time.perf_counter()
        for i in range(0, len(rows), 10_000):
            self.db.insert_many(rows[i : i + 10_000])
        return time.perf_counter() - start

    def rotate(self) -> None:
        site = self.db.engine.site
        site.rotate(self.name)
        site.seal_due(self.name)

    def chunks(self) -> list[tuple[bytes, bytes]]:
        """(map chunk id, newest top it may name), newest first; live and dirty ones first."""
        site = self.db.engine.site
        rows = site.index.execute(
            f"SELECT id, state = 'sealed' AND dirty = 0, top_max FROM {_q(self.name)}"
        ).fetchall()
        out = [(r[0], r[2] if r[1] and r[2] is not None else TOP_EVERY) for r in rows]
        out.sort(key=itemgetter(1, 0), reverse=True)
        return out

    def sources(self, db: Store, value: bytes) -> Iterable[tuple[bytes, Any]]:
        root = db.engine.path
        return [
            (bound, (lambda c=chunk_id: self._ask(db, root, c, value)))
            for chunk_id, bound in self.chunks()
        ]

    def _ask(
        self, db: Store, root: Any, chunk_id: bytes, value: bytes
    ) -> Iterator[tuple[bytes, bytes]]:
        self.probes += 1
        path = chunk_path(root, self.name, uuid.UUID(bytes=chunk_id))
        rows = db.executor.fetch(Fragment(uuid.UUID(bytes=chunk_id), path, self.sql, (value,)))
        rows.sort(key=itemgetter(1), reverse=True)
        return iter(rows)


class IndexPairs(Pairs):
    """The pairs in one table in index.db, written in the transaction that sets the mark."""

    def __init__(self, db: Store, table: str) -> None:
        self.db, self.name = db, table
        db.engine.site.index.execute(
            f'CREATE TABLE IF NOT EXISTS {_q(table)} (value BLOB NOT NULL, top BLOB NOT NULL, '
            'chunk BLOB NOT NULL, PRIMARY KEY (value, top, chunk)) WITHOUT ROWID, STRICT'
        )
        self.sql = f'SELECT chunk, top FROM {_q(table)} WHERE value = ? ORDER BY top DESC'
        self.pending: list[tuple[bytes, bytes, bytes]] = []
        self.probes = 0

    def write(self, chunk: uuid.UUID, top: bytes, values: list[bytes]) -> float:
        self.pending = [(v, top, chunk.bytes) for v in values]
        return 0.0  # written by mark_in, under the index.db lock the mark takes

    def mark_in(self, db: Store, run: Any) -> None:
        db.engine.site.index.executemany(
            f'INSERT OR IGNORE INTO {_q(self.name)} VALUES (?, ?, ?)', self.pending
        )
        self.pending = []

    def sources(self, db: Store, value: bytes) -> Iterable[tuple[bytes, Any]]:
        def ask() -> Iterator[tuple[bytes, bytes]]:
            self.probes += 1
            return iter(db.engine.site.index.execute(self.sql, (value,)))

        return [(TOP_EVERY, ask)]


@dataclass
class Due:
    """What one map_due pass did."""

    chunks: int = 0
    marked: int = 0
    pairs: int = 0
    distinct: float = 0.0  # seconds listing distinct values
    write: float = 0.0  # seconds writing pairs
    held: float = 0.0  # seconds the pairs' own writes took (the map's active chunk)
    mark: float = 0.0  # seconds in the index.db transaction that sets the mark (and, for
    #                    IndexPairs, writes the pairs): how long index.db's write lock is held
    per_chunk: list[tuple[int, int, float, float]] = field(default_factory=list)


class ChunkMap:
    """One marked column of one hyper table, with its pairs in `pairs`."""

    def __init__(
        self, db: Store, model: type, column: str, pairs: Pairs, *, mark: str | None = None
    ) -> None:
        self.db, self.model, self.column, self.pairs = db, model, column, pairs
        self.info = info_of(model)
        self.table = self.info.table
        self.key = self.info.key
        self.mark = mark or f'mark_{pairs.name}'
        self.columns = list(self.info.columns.values())
        self.select = ', '.join(_q(c.name) for c in self.columns)
        self.key_pos = [c.name for c in self.columns].index(self.key)
        self.decode = decoder(model, self.columns)
        self.confirm = True  # read a named chunk only while the table tracks it
        self.stops = 0  # stand-in chunks fetched (no file, no rows): not chunks read
        self.ensure_mark()

    # -- the mark

    def ensure_mark(self) -> None:
        """Add the mark column and its partial index if missing (index.db lost them, say)."""
        index = self.db.engine.site.index
        names = {row[1] for row in index.execute(f'PRAGMA table_info({_q(self.table)})')}
        if self.mark not in names:
            with immediate(index):
                index.execute(f'ALTER TABLE {_q(self.table)} ADD COLUMN {_q(self.mark)} INTEGER')
        index.execute(
            f'CREATE INDEX IF NOT EXISTS {_q(self.table + "_" + self.mark)} '
            f'ON {_q(self.table)}(id) WHERE {self._unmarked}'
        )

    @property
    def _unmarked(self) -> str:
        return f"state = 'sealed' AND dirty = 0 AND {_q(self.mark)} IS NOT version"

    def pending(self) -> list[tuple[bytes, int, bytes]]:
        """Sealed, clean chunks whose mark is not their version: (id, version, largest key)."""
        return self.db.engine.site.index.execute(
            f'SELECT id, version, id_max FROM {_q(self.table)} WHERE {self._unmarked} ORDER BY id'
        ).fetchall()

    def drop_mark(self) -> None:
        """Remove the mark column and its index (an experiment done with this map)."""
        index = self.db.engine.site.index
        with immediate(index):
            index.execute(f'DROP INDEX IF EXISTS {_q(self.table + "_" + self.mark)}')
            index.execute(f'ALTER TABLE {_q(self.table)} DROP COLUMN {_q(self.mark)}')

    def due(
        self,
        *,
        stop_before_mark: bool = False,
        limit: int | None = None,
        listing: dict[bytes, tuple[int, list[bytes]]] | None = None,
    ) -> Due:
        """map_due: write the pairs of each pending chunk, then mark it by compare-and-set.

        `limit`: at most this many chunks. `listing`: distinct values already taken, by chunk
        and version, reused and filled (an experiment writing the same pairs to several maps).
        `stop_before_mark`: write the pairs and stop, as a run killed before the mark would."""
        run = Due()
        site = self.db.engine.site
        column = _q(self.column)
        sql = f'SELECT DISTINCT {column} FROM main.{_q(self.table)} WHERE {column} IS NOT NULL'
        for chunk_id, version, top in self.pending()[:limit]:
            run.chunks += 1
            path = chunk_path(self.db.engine.path, self.table, uuid.UUID(bytes=chunk_id))
            start = time.perf_counter()
            cached = listing.get(chunk_id) if listing is not None else None
            if cached is not None and cached[0] == version:
                values = cached[1]
            else:
                conn = sqlite3.connect(f'file:{path}?mode=ro', uri=True)
                try:
                    values = [row[0] for row in conn.execute(sql)]
                finally:
                    conn.close()
                if listing is not None:
                    listing[chunk_id] = (version, values)
            listed = time.perf_counter()
            held = self.pairs.write(uuid.UUID(bytes=chunk_id), top, values)
            wrote = time.perf_counter()
            run.distinct += listed - start
            run.write += wrote - listed
            run.held += held
            run.pairs += len(values)
            run.per_chunk.append((len(values), 0, listed - start, wrote - listed))
            if stop_before_mark:
                continue
            begun = time.perf_counter()
            with immediate(site.index):
                self.pairs.mark_in(self.db, run)
                found = site.index.execute(
                    f'UPDATE {_q(self.table)} SET {_q(self.mark)} = ? WHERE id = ? AND version = ? '
                    "AND state = 'sealed' AND dirty = 0",
                    (version, chunk_id, version),
                )
                run.marked += found.rowcount
            run.mark += time.perf_counter() - begun
        if isinstance(self.pairs, HyperPairs):
            site.seal_due(self.pairs.name)  # as maintain() would: rotated map chunks seal
        return run

    # -- reads

    def _sql(self, n: int | None) -> str:
        limit = f' LIMIT {n}' if n is not None else ''
        return (
            f'SELECT {self.select} FROM main.{_q(self.table)} WHERE {_q(self.column)} = ? '
            f'ORDER BY {_q(self.key)} DESC{limit}'
        )

    def _must(self) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]:
        """The chunks the map cannot vouch for: (live and dirty ones, sealed unmarked ones)."""
        conn = self.db.engine.site.index  # as the engine's own plans read tracking rows
        t = _q(self.table)
        cols = 'id, id_max, state, dirty'
        live = conn.execute(
            f"SELECT {cols} FROM {t} WHERE state IN ('active','closing') "
            f'UNION ALL SELECT {cols} FROM {t} WHERE dirty > 0'
        ).fetchall()
        unmarked = conn.execute(f'SELECT {cols} FROM {t} WHERE {self._unmarked}').fetchall()
        return live, unmarked

    def fragments(self, value: bytes, n: int | None) -> Iterator[Fragment]:
        """Data chunks to read, in an order newest N may stop on: live and dirty ones first
        (no bound), then sealed ones by largest key descending, each carrying it as its reach.
        A sealed chunk is yielded only once no map source still to ask may name a newer one."""
        sql, params = self._sql(n), (value,)
        root = self.db.engine.path
        seen: set[bytes] = set()

        def frag(chunk_id: bytes, top: bytes | None) -> Fragment:
            u = uuid.UUID(bytes=chunk_id)
            return Fragment(u, chunk_path(root, self.table, u), sql, params, top, reach=top)

        # The chunks the map cannot vouch for, and the map's own chunks, in one read of
        # index.db: a chunk marked after this read is in neither list's blind spot, since it
        # was unmarked (so read) when the read began.
        index = self.db.engine.site.index
        index.execute('BEGIN')
        try:
            live, unmarked = self._must()
            sources = self.pairs.sources(self.db, value)
        finally:
            index.execute('COMMIT')
        find = f'SELECT 1 FROM {_q(self.table)} WHERE id = ?'

        def tracked(chunk_id: bytes) -> bool:
            """A named chunk is read only while the table still tracks it: a dropped chunk's
            file stays until grace has passed, and still holds its rows."""
            return index.execute(find, (chunk_id,)).fetchone() is not None

        for row in sorted(live, key=itemgetter(0), reverse=True):
            if row[0] not in seen:
                seen.add(row[0])
                yield frag(row[0], None)
        # One max-heap on a key, of three kinds of entry: a map source not yet asked (its
        # bound), the next pair of a source being read (its top), and a data chunk ready to
        # read (its top). Every pair not yet taken is no newer than some entry in the heap, so
        # a data chunk on top of the heap is the newest still to read. On a tie a source or a
        # stream goes first (priority 0), so a chunk is never read before a pair as new as it.
        heap: list[tuple[bytes, int, int, Any]] = []
        count = 0

        def push(key: bytes, priority: int, item: Any) -> None:
            nonlocal count
            count += 1
            heapq.heappush(heap, (_invert(key), priority, count, item))

        for row in unmarked:
            push(row[1], 1, ('chunk', row[0], True))
        for bound, pairs in sources:
            push(bound, 0, ('source', pairs))
        while heap:
            inverted, _, _, item = heapq.heappop(heap)
            kind = item[0]
            if kind == 'chunk':
                chunk_id = item[1]
                if chunk_id not in seen:
                    seen.add(chunk_id)
                    if item[2] or not self.confirm or tracked(chunk_id):
                        yield frag(chunk_id, _invert(inverted))
                continue
            if kind == 'source':
                # Before asking a map source, a stand-in chunk with no file whose reach is the
                # source's bound: newest N stops on it once it holds n rows newer than anything
                # the source could name, so the source is never asked.
                bound = _invert(inverted)
                self.stops += 1
                try:
                    yield Fragment(None, root / '.no-chunk', sql, params, bound, reach=bound)
                except GeneratorExit:
                    self.stops -= 1  # the read stopped on it: never fetched
                    raise
            stream = iter(item[1]()) if kind == 'source' else item[1]
            pair = next(stream, None)
            if pair is None:
                continue
            chunk_id, top = pair
            push(top, 1, ('chunk', chunk_id, False))
            push(top, 0, ('stream', stream))

    def newest(self, value: uuid.UUID, n: int | None) -> list[Any]:
        """The n newest versions of a value (n None: every version), newest first."""
        rows = self.db.executor.newest(
            self.fragments(value.bytes, n),
            n if n is not None else 1 << 62,
            key=itemgetter(self.key_pos),
        )
        return self.decode(rows)


def _invert(key: bytes) -> bytes:
    """A key whose order is the reverse of `key`'s (fixed length, padded), for a max-heap."""
    return bytes(255 - b for b in key.ljust(17, b'\x00'))
