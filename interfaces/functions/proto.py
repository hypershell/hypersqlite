# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The "functions" proposal: module-level functions over a connection to index.db. A prototype.

`connect(path)` returns `Connection`, a `sqlite3.Connection` subclass on the site's index.db.
Every other call is a function that takes that connection first. The connection is also where
the per-process state lives (the engine site, its writers and chunk caches), so it is opened,
used and closed exactly like a stdlib connection: one per thread.

Thin over the engine in src/hypersqlite, enough to run the examples, written to read like the
real API. Where the engine lacks a piece this file builds it (marked "engine gap") or reaches
into the engine's private methods (marked "private"); cost.md lists both.
"""

from __future__ import annotations

import bisect
import os
import sqlite3
import sys
import threading
import uuid
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, overload

from cmdkit.types import TimeDelta

from hypersqlite.catalog import HyperInfo, bound_columns, immediate, quote, table_columns
from hypersqlite.errors import ArchivedChunkError, ChunkBusyError, HyperError
from hypersqlite.ids import as_blob, as_uuid, format_time, id_floor, id_time
from hypersqlite.ids import new_id as _mint
from hypersqlite.predicate import Col, Pred
from hypersqlite.site import CheckReport, ChunkRef, DropReport, Site, Writer

# The shared .duckdb() prototype lives one folder up.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from duck_session import DuckSession, NotExactError  # noqa: E402, F401 (re-exported)

__all__ = [
    'connect',
    'Connection',
    'make_hyper',
    'new_id',
    'id_floor',
    'id_time',
    'col',
    'inserting',
    'updating',
    'writing',
    'route',
    'rewrite',
    'chunk_of',
    'plan',
    'explain',
    'duckdb',
    'newest',
    'Plan',
    'Chunk',
    'Span',
    'tables',
    'rotate',
    'seal',
    'archive',
    'gc',
    'check',
    'drop_before',
    'rebuild',
    'info',
    'maintain',
    'Maintenance',
    'CheckReport',
    'DropReport',
    'HyperError',
    'ArchivedChunkError',
    'ChunkBusyError',
    'IdRangeError',
]

INDEX = 'index.db'
PROBE = 500  # ids per IN (...) when looking rows up in a chunk
type Id = uuid.UUID | bytes | str


class IdRangeError(HyperError):
    """A row's id is more than grace ahead of the clock, or outside its chunk's id range."""


# ------------------------------------------------------------------------- the connection


class Connection(sqlite3.Connection):
    """A site's index.db, holding the site's per-process state for this connection.

    Made by `connect`, or by `sqlite3.connect('<site>/index.db', factory=Connection)` for code
    that only takes a factory. Transactions behave as in stdlib (`with conn:` commits).
    """

    def __init__(self, database: str | os.PathLike[str], *args: Any, **kwargs: Any) -> None:
        super().__init__(database, *args, **kwargs)
        self.site_path = Path(database).parent
        self.timeout = float(kwargs.get('timeout', args[0] if args else 5.0))
        self.clock: Callable[[], datetime] | None = None  # None: the real clock
        self.prune = os.environ.get('HYPERSQLITE_PRUNE', 'on').lower() not in {'off', 'no', '0'}
        self.extension_directory: Path | None = None
        self._site: Site | None = None
        self._writers: dict[str, Writer] = {}
        self._reading = threading.Lock()  # engine gap: see Chunk.__enter__
        self.execute(f'PRAGMA busy_timeout = {int(self.timeout * 1000)}')
        self.execute('PRAGMA journal_mode = WAL')
        self.create_function('ts', 1, _ts, deterministic=True)

    def close(self) -> None:
        """Close the chunk connections, writers and DuckDB this connection opened, then it."""
        if self._site is not None:
            self._site.close()
            self._site = None
            self._writers.clear()
        super().close()


def _ts(value: bytes | None) -> str | None:
    return None if value is None else format_time(id_time(value))


def _now(conn: Connection) -> datetime:
    return conn.clock() if conn.clock is not None else datetime.now(UTC)


def _site(conn: Connection) -> Site:
    """The engine site behind a connection, opened on first use. Refuses mid-transaction."""
    if not isinstance(conn, Connection):
        raise TypeError('open the site with hypersqlite.connect(path), not sqlite3.connect')
    if conn.in_transaction:
        raise HyperError('commit or roll back the open transaction on this connection first')
    if conn._site is None:
        conn._site = Site.open(
            conn.site_path,
            create=False,
            busy_timeout=conn.timeout,
            extension_directory=conn.extension_directory,
            clock=lambda: _now(conn),
        )
    return conn._site


def _idle(conn: Connection) -> None:
    """At the end of a chunk block: refuse an index.db transaction left open inside it."""
    if conn.in_transaction:
        conn.rollback()
        raise HyperError(
            'a write to index.db inside a chunk block was rolled back, and so was the block'
        )


def _writer(conn: Connection, site: Site, table: str) -> Writer:
    if table not in conn._writers:
        conn._writers[table] = site.writer(table)
    return conn._writers[table]


def connect(
    path: str | os.PathLike[str],
    *,
    create: bool = True,
    clock: Callable[[], datetime] | None = None,
    prune: bool | None = None,
    timeout: float = 30.0,
    extension_directory: str | os.PathLike[str] | None = None,
) -> Connection:
    """Open the site in directory `path` (created if `create`) and return its index.db."""
    folder = Path(path)
    if create:
        folder.mkdir(parents=True, exist_ok=True)
    elif not (folder / INDEX).exists():
        raise FileNotFoundError(f'no site at {folder}')
    conn = sqlite3.connect(folder / INDEX, timeout=timeout, factory=Connection)
    conn.clock = clock
    if prune is not None:
        conn.prune = prune
    if extension_directory is not None:
        conn.extension_directory = Path(extension_directory)
    _site(conn)  # creates the library tables
    return conn


# ------------------------------------------------------------------------- tables and ids


def make_hyper(
    conn: Connection,
    table: str,
    *,
    rotation: str | int,
    stats: Iterable[str] = (),
    archive_after: str | float | timedelta | None = None,
    grace: str | float | timedelta = '60s',
) -> HyperInfo:
    """Turn an ordinary STRICT table in index.db into a hyper table.

    `archive_after` is an age of data: a sealed chunk is archived once every id its range can
    hold is older than this. The engine stores it in the same column as its own archive_after
    (age since seal); this layer reads it its own way (see `archive`).
    """
    return _site(conn).make_hyper(
        table, rotation=rotation, stats=stats, archive_after=archive_after, grace=grace
    )


def new_id(conn: Connection, when: datetime | None = None) -> uuid.UUID:
    """A fresh uuid7 at the connection's clock (or at `when`)."""
    if when is None and conn.clock is None:
        return uuid.uuid7()
    return _mint(when or _now(conn))


def col(name: str) -> Col:
    """A column, for predicates: col('exit_code') > 0, col('id').time_between(a, b)."""
    return Col(name)


@dataclass(frozen=True)
class Span:
    """One chunk and the id range it owns: from `id` up to `end` (the next chunk's id)."""

    id: uuid.UUID
    state: str
    format: str
    dirty: int
    end: uuid.UUID | None  # None: the newest (active) chunk, open-ended


def _spans(site: Site, table: str) -> list[Span]:
    rows = site.index.execute(
        f'SELECT id, state, format, dirty FROM {quote(table)} ORDER BY id'
    ).fetchall()
    ends = [as_uuid(row[0]) for row in rows[1:]] + [None]
    return [
        Span(as_uuid(row[0]), row[1], row[2], row[3], end)
        for row, end in zip(rows, ends, strict=True)
    ]


def _owner(spans: Sequence[Span], key: bytes) -> int:
    """Index of the chunk whose range names a key; the oldest chunk takes anything older."""
    starts = [span.id.bytes for span in spans]
    return max(bisect.bisect_right(starts, key) - 1, 0)


def chunk_of(conn: Connection, table: str, row_id: Id) -> Span:
    """The chunk whose id range names an id (a row's id, or a chunk's own id)."""
    site = _site(conn)
    spans = _spans(site, table)
    return spans[_owner(spans, as_blob(row_id))]


# ------------------------------------------------------------------------- writing


def _archived(message: str, chunks: list[uuid.UUID], ids: list[uuid.UUID]) -> ArchivedChunkError:
    error = ArchivedChunkError(message)
    # Engine gap: ArchivedChunkError carries no fields.
    error.chunks, error.ids = chunks, ids  # type: ignore[attr-defined]
    return error


def _settle(conn: Connection, site: Site, info: HyperInfo, chunk_id: uuid.UUID, chunk: Any) -> None:
    """Before an insert commits: refuse ids too far ahead, move older ids to their chunks.

    Route by id. A row whose id is older than the active chunk goes to the chunk whose range
    names it, through that chunk's write path (the dirty cycle for a closing or sealed chunk).
    If any such chunk is archived, nothing is written. Rows below the active chunk's id can
    only be this block's own rows, so moving them never duplicates a committed row.
    """
    name, key = quote(info.name), quote(info.key)
    ahead = id_floor(_now(conn) + timedelta(seconds=info.grace)).bytes
    row = chunk.execute(f'SELECT {key} FROM {name} WHERE {key} >= ? LIMIT 1', (ahead,)).fetchone()
    if row:
        raise IdRangeError(f'id {as_uuid(row[0])} is more than grace ahead of the clock')
    spans = _spans(site, info.name)
    if spans[0].id == chunk_id:
        return  # the oldest chunk owns everything older
    low = chunk_id.bytes
    late = chunk.execute(f'SELECT * FROM {name} WHERE {key} < ? ORDER BY {key}', (low,)).fetchall()
    if not late:
        return
    columns = [column.name for column in table_columns(info.ddl[0])]
    at = columns.index(info.key)
    groups: dict[int, list[tuple[Any, ...]]] = {}
    for values in late:
        groups.setdefault(_owner(spans, values[at]), []).append(values)
    if archived := [index for index in groups if spans[index].format == 'parquet']:
        raise _archived(
            f'ids older than the active chunk fall in archived chunks of {info.name!r}; '
            'nothing was written (use rewrite)',
            [spans[index].id for index in archived],
            [as_uuid(values[at]) for index in archived for values in groups[index]],
        )
    insert = (
        f'INSERT INTO {name} ({", ".join(map(quote, columns))}) '
        f'VALUES ({", ".join("?" * len(columns))})'
    )
    for index, rows in sorted(groups.items()):
        with site.write_chunk(info.name, spans[index].id) as target:
            target.executemany(insert, rows)
    chunk.execute(f'DELETE FROM {name} WHERE {key} < ?', (low,))


def _check_range(
    conn: Connection, site: Site, info: HyperInfo, chunk: Any, chunk_id: uuid.UUID
) -> None:
    """Before a write to a chosen chunk commits: every row must lie in the chunk's range."""
    spans = _spans(site, info.name)
    index = next(i for i, span in enumerate(spans) if span.id == chunk_id)
    end = spans[index].end
    edge = _now(conn) if end is None else id_time(end)
    tests = [f'{quote(info.key)} >= ?']
    params = [id_floor(edge + timedelta(seconds=info.grace)).bytes]
    if index:
        tests.append(f'{quote(info.key)} < ?')
        params.append(chunk_id.bytes)
    row = chunk.execute(
        f'SELECT {quote(info.key)} FROM {quote(info.name)} WHERE {" OR ".join(tests)} LIMIT 1',
        params,
    ).fetchone()
    if row:
        raise IdRangeError(f'id {as_uuid(row[0])} is outside the id range of chunk {chunk_id}')


@contextmanager
def inserting(conn: Connection, table: str) -> Iterator[sqlite3.Connection]:
    """The active chunk inside BEGIN IMMEDIATE; commits on exit, routing older ids by id."""
    site = _site(conn)
    writer = _writer(conn, site, table)
    with writer.insert() as chunk:
        yield chunk
        _idle(conn)
        assert writer.info is not None and writer.active is not None
        _settle(conn, site, writer.info, writer.active, chunk)


@contextmanager
def updating(conn: Connection, table: str, row_id: Id) -> Iterator[sqlite3.Connection]:
    """A write connection on the chunk holding a row, inside a transaction."""
    site = _site(conn)
    info = site.info(table)
    with site.update(table, row_id) as chunk:
        yield chunk
        _idle(conn)
        # Engine gap: Site.update does not say which chunk it chose; the file records it.
        meta = chunk.execute("SELECT value FROM _meta WHERE key = 'chunk'").fetchone()[0]
        _check_range(conn, site, info, chunk, as_uuid(meta))


@contextmanager
def writing(conn: Connection, table: str, some_id: Id) -> Iterator[sqlite3.Connection]:
    """A write connection on the chunk whose range names `some_id` (row id or chunk id)."""
    site = _site(conn)
    info = site.info(table)
    spans = _spans(site, table)
    span = spans[_owner(spans, as_blob(some_id))]
    with site.write_chunk(table, span.id) as chunk:
        yield chunk
        _idle(conn)
        _check_range(conn, site, info, chunk, span.id)


@contextmanager
def rewrite(conn: Connection, table: str, some_id: Id) -> Iterator[sqlite3.Connection]:
    """Thaw, edit and freeze the archived chunk whose range names `some_id`. Slow by design."""
    site = _site(conn)
    info = site.info(table)
    spans = _spans(site, table)
    span = spans[_owner(spans, as_blob(some_id))]
    with site.rewrite(table, span.id) as chunk:
        yield chunk
        _idle(conn)
        _check_range(conn, site, info, chunk, span.id)


def _probe(site: Site, table: str, key: str, span: Span, keys: list[bytes]) -> set[bytes]:
    """Which of some keys a live chunk holds (read-only, by primary key)."""
    ref = ChunkRef(site, table, span.id, span.state, span.format, span.dirty)
    found: set[bytes] = set()
    with closing(ref.read()) as chunk:
        for start in range(0, len(keys), PROBE):
            part = keys[start : start + PROBE]
            marks = ', '.join('?' * len(part))
            sql = f'SELECT {quote(key)} FROM {quote(table)} WHERE {quote(key)} IN ({marks})'
            found.update(row[0] for row in chunk.execute(sql, part))
    return found


def route(conn: Connection, table: str, ids: Iterable[Id]) -> dict[uuid.UUID, list[bytes]]:
    """Existing rows grouped by the chunk that holds them, oldest chunk first.

    Read-only: one index query for the ranges, then one primary-key probe per chunk. A row
    from the millisecond of a rotation may sit in the chunk before the one its id names; it
    is looked for there too. Raises ArchivedChunkError (ids in archived chunks) or KeyError
    (ids in no chunk) before anything is written.
    """
    site = _site(conn)
    key = site.info(table).key
    spans = _spans(site, table)
    groups: dict[int, list[bytes]] = {}
    for some_id in ids:
        blob = as_blob(some_id)
        groups.setdefault(_owner(spans, blob), []).append(blob)
    found: dict[int, list[bytes]] = {}
    archived: list[bytes] = []
    missing: list[bytes] = []
    for index, keys in sorted(groups.items()):
        if spans[index].format == 'parquet':
            archived += keys
            continue
        hit = _probe(site, table, key, spans[index], keys)
        found.setdefault(index, []).extend(k for k in keys if k in hit)
        for blob in (k for k in keys if k not in hit):
            before = index - 1
            if before >= 0 and spans[before].format == 'sqlite':
                if _probe(site, table, key, spans[before], [blob]):
                    found.setdefault(before, []).append(blob)
                    continue
            missing.append(blob)
    if archived:
        chunks = sorted({spans[_owner(spans, blob)].id for blob in archived})
        raise _archived(
            f'{len(archived)} ids of {table!r} are in archived chunks (use rewrite)',
            chunks,
            [as_uuid(blob) for blob in archived],
        )
    if missing:
        raise KeyError(f'no rows {[str(as_uuid(blob)) for blob in missing[:5]]} in {table!r}')
    return {spans[index].id: keys for index, keys in sorted(found.items()) if keys}


# ------------------------------------------------------------------------- reading


class Chunk:
    """One chunk of a plan: `with chunk as c:` gives a read-only connection to its rows."""

    def __init__(
        self,
        ref: ChunkRef,
        predicate: Pred | None,
        where: str,
        params: list[Any],
        lock: threading.Lock,
    ) -> None:
        self.id, self.state = ref.id, ref.state
        self.where, self.params = where, params
        self._ref, self._predicate, self._lock = ref, predicate, lock
        self._conn: sqlite3.Connection | None = None

    def __enter__(self) -> sqlite3.Connection:
        # Engine gap: ChunkRef.read looks the table up on the site's one index.db connection,
        # and two threads doing that at once break each other's statements. So opening (and,
        # for an archived chunk, loading) is one thread at a time; queries then run in parallel.
        with self._lock:
            self._conn = self._ref.read(self._predicate)
        return self._conn

    def __exit__(self, *exc: object) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def __repr__(self) -> str:
        return f'<Chunk {self.id} {self.state}>'


class Plan(Sequence[Chunk]):
    """The chunks a predicate may match, oldest first. Chunk order is key order (see docs)."""

    def __init__(self, table: str, predicate: Pred | None, chunks: list[Chunk], considered: int):
        self.table, self.predicate = table, predicate
        self.chunks, self.considered = chunks, considered

    @overload
    def __getitem__(self, index: int) -> Chunk: ...
    @overload
    def __getitem__(self, index: slice) -> Sequence[Chunk]: ...
    def __getitem__(self, index: int | slice) -> Chunk | Sequence[Chunk]:
        return self.chunks[index]

    def __len__(self) -> int:
        return len(self.chunks)


def plan(
    conn: Connection, table: str, predicate: Pred | None = None, *, prune: bool | None = None
) -> Plan:
    """The chunks of `table` that may hold rows matching `predicate`, oldest first."""
    site = _site(conn)
    raw = site.plan(table, predicate, prune=conn.prune if prune is None else prune)
    where, params = raw.where()
    chunks = [Chunk(ref, predicate, where, params, conn._reading) for ref in raw.chunks]
    return Plan(table, predicate, chunks, raw.considered)


def explain(
    conn: Connection, table: str, predicate: Pred | None = None, *, prune: bool | None = None
) -> str:
    """How `plan` chooses chunks: the predicate, the pruning SQL, every chunk and its verdict."""
    site = _site(conn)
    raw = site.plan(table, predicate, prune=conn.prune if prune is None else prune)
    where, params = raw.where()
    return '\n'.join(
        [
            raw.explain(),
            f'chunk.where: {where}',
            f'chunk.params: {params!r}',
            'ranges: each chunk holds the ids from its own id up to the next chunk id',
            f'tracking table: SELECT * FROM {table} on this connection (one row per chunk)',
        ]
    )


def duckdb(
    conn: Connection, *sources: str | Plan, live: bool = True, tables: Iterable[str] = ()
) -> DuckSession:
    """A DuckDB session: a view per table name (every row) or plan (exactly its rows).

    The session's SQL is DuckDB's, not SQLite's. Close it (or use `with`) when done.
    """
    plans = [plan(conn, source) if isinstance(source, str) else source for source in sources]
    return DuckSession(
        _site(conn),
        [(p.table, p.predicate, [chunk._ref for chunk in p.chunks]) for p in plans],
        live=live,
        tables=tables,
    )


def newest(
    conn: Connection,
    table: str,
    n: int,
    fetch: Callable[[sqlite3.Connection, Chunk], Iterable[Sequence[Any]]],
    predicate: Pred | None = None,
) -> list[Sequence[Any]]:
    """The n rows with the largest key, newest first, reading as few chunks as it can.

    `fetch(c, chunk)` returns a chunk's newest rows, key first, newest first (`ORDER BY id
    DESC LIMIT n`). Live and dirty chunks are read first, then sealed and archived ones by
    their recorded key maximum; it stops once that maximum is below the n-th key found.
    """
    site = _site(conn)
    found = plan(conn, table, predicate)
    high = quote(bound_columns(site.info(table).key)[1])
    # Engine gap: a plan carries no bounds; read the key maxima from the tracking table.
    maxima = dict(site.index.execute(f'SELECT id, {high} FROM {quote(table)}').fetchall())
    live = [c for c in found if c.state in ('active', 'closing') or maxima[c.id.bytes] is None]
    done = sorted(
        (c for c in found if c not in live), key=lambda c: maxima[c.id.bytes], reverse=True
    )
    rows: list[Sequence[Any]] = []
    for chunk in reversed(live):
        with chunk as c:
            rows = sorted([*rows, *fetch(c, chunk)], key=lambda row: row[0], reverse=True)[:n]
    for chunk in done:
        if len(rows) >= n and maxima[chunk.id.bytes] < rows[n - 1][0]:
            break
        with chunk as c:
            rows = sorted([*rows, *fetch(c, chunk)], key=lambda row: row[0], reverse=True)[:n]
    return rows


# ------------------------------------------------------------------------- operations


def tables(conn: Connection) -> list[str]:
    """The hyper tables of the site."""
    site = _site(conn)
    return [row[0] for row in site.index.execute('SELECT name FROM "_hyper" ORDER BY name')]


def _chosen(conn: Connection, table: str | None) -> list[str]:
    return [table] if table is not None else tables(conn)


def rotate(conn: Connection, table: str) -> uuid.UUID:
    """Close the active chunk now, whatever the policy; returns the new chunk's id."""
    return _site(conn).rotate(table)


def seal(conn: Connection, table: str | None = None) -> dict[str, list[uuid.UUID]]:
    """Seal every closing chunk whose grace has passed."""
    site = _site(conn)
    return {name: site.seal_due(name) for name in _chosen(conn, table)}


def _archive_due(site: Site, table: str) -> list[uuid.UUID]:
    """Archive clean sealed chunks whose whole id range is older than archive_after."""
    # Engine gap: the engine reads archive_after as an age since seal (Site.archive_due).
    after = site.info(table).archive_after
    if after is None:
        return []
    cutoff = site.clock() - timedelta(seconds=after)
    done = []
    for span in _spans(site, table):
        if span.state != 'sealed' or span.dirty or span.end is None or id_time(span.end) > cutoff:
            continue
        try:
            site.archive(table, span.id)
        except HyperError:  # written to meanwhile: the next pass tries again
            continue
        done.append(span.id)
    return done


def archive(conn: Connection, table: str | None = None) -> dict[str, list[uuid.UUID]]:
    """Archive what the archive policy says is due. Not safe beside another archiver."""
    site = _site(conn)
    return {name: _archive_due(site, name) for name in _chosen(conn, table)}


def gc(conn: Connection) -> list[Path]:
    """Delete files queued for deletion whose grace has passed."""
    return _site(conn).gc()


def check(
    conn: Connection, table: str | None = None, *, repair: bool = False
) -> dict[str, CheckReport]:
    """Verify sealed bounds; report orphans, missing files, dirty chunks.

    `repair=True` recomputes bounds and clears every dirty count: run it only when no writer
    is live anywhere (it cannot tell a crashed writer's count from a live one's).
    """
    site = _site(conn)
    return {name: site.check(name, repair=repair) for name in _chosen(conn, table)}


def drop_before(conn: Connection, table: str, when: datetime) -> DropReport:
    """Remove every row whose id is older than `when`."""
    return _site(conn).drop_before(table, when)


def rebuild(conn: Connection, table: str) -> list[uuid.UUID]:
    """Register chunk files the tracking table has lost, from the files themselves."""
    return _site(conn).rebuild_index(table)


@dataclass
class Maintenance:
    """What one `maintain` pass did."""

    rotated: dict[str, uuid.UUID] = field(default_factory=dict)
    sealed: dict[str, list[uuid.UUID]] = field(default_factory=dict)
    archived: dict[str, list[uuid.UUID]] = field(default_factory=dict)
    removed: list[Path] = field(default_factory=list)

    def __str__(self) -> str:
        parts = [f'rotated {len(self.rotated)}']
        parts += [
            f'{what} {sum(map(len, getattr(self, what).values()))}'
            for what in ('sealed', 'archived')
        ]
        return ', '.join([*parts, f'removed {len(self.removed)} files'])


@contextmanager
def _lease(site: Site, name: str, ttl: float) -> Iterator[bool]:
    """Hold a named lease in index.db's _lease table, if no one else holds it.

    Engine gap: the engine creates _lease but has no code that uses it.
    """
    owner, now = uuid.uuid4().hex, site.clock()
    with immediate(site.index):
        row = site.index.execute('SELECT expires FROM "_lease" WHERE name = ?', (name,)).fetchone()
        held = row is None or row[0] <= format_time(now)
        if held:
            site.index.execute(
                'INSERT OR REPLACE INTO "_lease" (name, owner, expires) VALUES (?, ?, ?)',
                (name, owner, format_time(now + timedelta(seconds=ttl))),
            )
    try:
        yield held
    finally:
        if held:
            with immediate(site.index):
                site.index.execute(
                    'DELETE FROM "_lease" WHERE name = ? AND owner = ?', (name, owner)
                )


def maintain(conn: Connection, *, lease: str | float = '10m') -> Maintenance | None:
    """One maintenance pass, under a lease; None if another maintainer holds it.

    Rotates idle chunks whose policy is due, seals, archives, and deletes queued files. It
    never clears a dirty count. Call it from the scheduler the application already has.
    """
    site = _site(conn)
    with _lease(site, 'maintain', TimeDelta(lease).total_seconds()) as held:
        if not held:
            return None
        done = Maintenance()
        for table in tables(conn):
            writer = _writer(conn, site, table)
            writer._refresh()  # private: engine gap, no public rotate_due
            before = writer.active
            if writer._due(site.clock()):
                writer._rotate()
            if writer.active != before:
                assert writer.active is not None
                done.rotated[table] = writer.active
            done.sealed[table] = site.seal_due(table)
            done.archived[table] = _archive_due(site, table)
        done.removed = site.gc()
    return done


def info(conn: Connection) -> str:
    """Every hyper table: policy, chunks by state, rows, bytes on disk, id span."""
    site = _site(conn)
    lines = []
    for table in tables(conn):
        hyper = site.info(table)
        after = 'never' if hyper.archive_after is None else f'{hyper.archive_after:g}s'
        lines.append(
            f'{table}: rotation {hyper.rotation}, stats {", ".join(hyper.stats)}, '
            f'archive after {after}, grace {hyper.grace:g}s'
        )
        counts = dict.fromkeys(('active', 'closing', 'sealed', 'archived'), 0)
        counts |= dict(
            site.index.execute(f'SELECT state, count(*) FROM {quote(table)} GROUP BY state')
        )
        dirty, rows, first = site.index.execute(
            f'SELECT sum(dirty > 0), sum(rows), min(id) FROM {quote(table)}'
        ).fetchone()
        folder = site.path / table
        size = sum(p.stat().st_size for p in folder.iterdir()) if folder.exists() else 0
        lines.append('  chunks: ' + ', '.join(f'{n} {state}' for state, n in counts.items()))
        lines.append(
            f'  dirty: {dirty or 0}; rows in sealed and archived chunks: {rows or 0}; '
            f'on disk: {size / 1024:.0f} KiB; ids from {format_time(id_time(first))}'
        )
    return '\n'.join(lines)
