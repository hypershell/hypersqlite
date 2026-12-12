# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The "store" proposal: a store object, record classes, and contexts. A prototype.

Thin over the engine in src/hypersqlite, enough to run the examples, written to read like the
real API. Where the engine lacks a piece, this file builds it (marked "engine gap") or reaches
into the engine's private methods (marked "private"); cost.md lists both.
"""

from __future__ import annotations

import dataclasses
import heapq
import itertools
import os
import sqlite3
import sys
import threading
import uuid
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager, ExitStack, closing, contextmanager, nullcontext
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, ClassVar, dataclass_transform

from cmdkit.types import TimeDelta

from hypersqlite.catalog import HyperInfo, bound_columns, connect, immediate, quote
from hypersqlite.chunk import chunk_path, open_chunk, read_bounds, rebound
from hypersqlite.errors import ArchivedChunkError, ChunkBusyError, HyperError
from hypersqlite.ids import as_blob, as_uuid, format_time, id_floor, id_time, new_id
from hypersqlite.parquet import parquet_bounds
from hypersqlite.predicate import Col, Pred
from hypersqlite.site import CheckReport, ChunkRef, DropReport, Site

# The shared .duckdb() prototype lives one folder up.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from duck_session import DuckSession, NotExactError  # noqa: E402, F401 (re-exported)

__all__ = [
    'open',
    'Store',
    'Record',
    'Column',
    'values',
    'records',
    'id_floor',
    'id_time',
    'Plan',
    'Chunk',
    'Batch',
    'Maintenance',
    'HyperError',
    'ArchivedChunkError',
    'ChunkBusyError',
    'IdRangeError',
    'LeaseHeldError',
]

INDEX = 'index.db'
LIBRARY = frozenset({'_hyper', '_deferred', '_lease', '_dirty_seen'})
PROBE = 500  # ids per IN (...) when looking rows up in a chunk
type Of = type[Record] | Record | str


class IdRangeError(HyperError):
    """A supplied id is not a uuid7, or its time is too far from the active chunk's start."""


class LeaseHeldError(HyperError):
    """Another maintainer holds the lease."""


# ------------------------------------------------------------------------------ records


class Column(Col):
    """A record field at class level: `Task.exit_code == 1` is a predicate, not a bool.

    A non-data descriptor, installed after the dataclass is built: the class sees the column,
    an instance sees its own value (which lives in the instance dict and so takes precedence).
    """

    def __init__(self, record: type, name: str) -> None:
        super().__init__(name)
        self.record = record

    def __get__(self, obj: object, owner: type | None = None) -> Any:
        if obj is None:
            return self
        raise AttributeError(self.name)

    def __repr__(self) -> str:
        return f'{self.record.__name__}.{self.name}'


@dataclass_transform(kw_only_default=True)
class Record:
    """Base for a record: a keyword-only dataclass that knows its table and key.

    class Task(Record, table='task'):
        id: uuid.UUID | None = None
        ...
    """

    __table__: ClassVar[str]
    __key__: ClassVar[str]

    def __init_subclass__(cls, *, table: str | None = None, key: str = 'id', **kwargs: Any):
        super().__init_subclass__(**kwargs)
        dataclasses.dataclass(cls, kw_only=True)
        fields = {field.name: field for field in dataclasses.fields(cls)}
        if key not in fields or fields[key].default is not None:
            raise TypeError(f'{cls.__name__} needs a key field {key!r} that defaults to None')
        cls.__table__ = table or cls.__dict__.get('__table__') or cls.__name__.lower()
        cls.__key__ = key
        for name in fields:
            setattr(cls, name, Column(cls, name))


def values(record: Record) -> dict[str, Any]:
    """A record's fields by name, for named parameters (:name); a UUID becomes 16 bytes."""
    return {
        field.name: (value.bytes if isinstance(value, uuid.UUID) else value)
        for field in dataclasses.fields(record)
        for value in [record.__dict__[field.name]]
    }


def records[R: Record](kind: type[R], cursor: Iterable[Any], names: Sequence[str] = ()) -> list[R]:
    """Records from rows whose columns are named for the fields (a cursor names its own)."""
    names = names or [column[0] for column in cursor.description]  # type: ignore[attr-defined]
    found = []
    for row in cursor:
        data = dict(zip(names, row, strict=True))
        if data.get(kind.__key__) is not None:
            data[kind.__key__] = as_uuid(data[kind.__key__])
        found.append(kind(**data))
    return found


# ------------------------------------------------------------------------------ the store


def open(  # hypersqlite.open(path), as the package spells it
    path: str | os.PathLike[str],
    *,
    create: bool = True,
    clock: Callable[[], datetime] | None = None,
    prune: bool | None = None,
    busy_timeout: float = 30.0,
    extension_directory: str | os.PathLike[str] | None = None,
) -> Store:
    """Open (or create) a site. `prune=None` reads HYPERSQLITE_PRUNE (off means test mode)."""
    site = Site.open(
        path,
        create=create,
        clock=clock,
        busy_timeout=busy_timeout,
        extension_directory=extension_directory,
    )
    if prune is None:
        prune = os.environ.get('HYPERSQLITE_PRUNE', 'on').lower() not in ('0', 'off', 'no')
    return Store(site, prune=prune, minted_clock=clock is not None)


def _guard_index(protected: frozenset[str], action: int, one: Any, two: Any, *_: Any) -> int:
    """Authorizer for the handed-out index connection: no writes to library-owned tables."""
    if action in (sqlite3.SQLITE_INSERT, sqlite3.SQLITE_UPDATE, sqlite3.SQLITE_DELETE):
        target = one
    elif action in (sqlite3.SQLITE_DROP_TABLE,):
        target = one
    elif action in (
        sqlite3.SQLITE_ALTER_TABLE,
        sqlite3.SQLITE_CREATE_INDEX,
        sqlite3.SQLITE_DROP_INDEX,
        sqlite3.SQLITE_CREATE_TRIGGER,
        sqlite3.SQLITE_DROP_TRIGGER,
    ):
        target = two
    else:
        return sqlite3.SQLITE_OK
    return sqlite3.SQLITE_DENY if target in protected else sqlite3.SQLITE_OK


class Store:
    """A site: index.db and the chunk files of its hyper tables."""

    def __init__(self, site: Site, *, prune: bool, minted_clock: bool) -> None:
        self.site = site
        self.prune = prune
        self.owner = f'{os.getpid()}-{uuid.uuid4().hex[:12]}'  # this store, for leases
        self._minted_clock = minted_clock
        self._local = threading.local()
        self._leases: Counter[str] = Counter()
        with immediate(site.index):  # engine gap: the engine records no dirty_since
            site.index.execute(
                'CREATE TABLE IF NOT EXISTS "_dirty_seen" '
                '(tbl TEXT, chunk BLOB, since TEXT NOT NULL, PRIMARY KEY (tbl, chunk))'
            )

    @property
    def path(self) -> Path:
        return self.site.path

    def close(self) -> None:
        self.site.close()

    def __enter__(self) -> Store:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _of(self, of: Of) -> tuple[str, str]:
        """(table, key) for a record class, a record, or a table name."""
        if isinstance(of, str):
            return of, self.site.info(of).key
        return of.__table__, of.__key__

    def tables(self) -> list[str]:
        """Every hyper table, by name."""
        return [row[0] for row in self.site.index.execute('SELECT name FROM "_hyper" ORDER BY 1')]

    def _chosen(self, of: Of | None) -> list[str]:
        return self.tables() if of is None else [self._of(of)[0]]

    # -------------------------------------------------------------------------- index.db

    @contextmanager
    def index(self, *, write: bool = True) -> Iterator[sqlite3.Connection]:
        """A transaction on index.db, for ordinary tables. Writes to tracking tables refused."""
        conn = self._local.__dict__.get('index')
        if conn is None:
            conn = self._local.index = connect(self.path / INDEX, busy_timeout=60.0)
        protected = LIBRARY | set(self.tables())
        conn.set_authorizer(lambda *args: _guard_index(protected, *args))
        with immediate(conn) if write else _read(conn):
            yield conn

    def make_hyper(
        self,
        of: Of,
        *,
        rotation: str | int,
        stats: Iterable[str | Col] = (),
        archive_after: str | float | timedelta | None = None,
        grace: str | float | timedelta = '60s',
    ) -> HyperInfo:
        """Turn an ordinary STRICT table into a hyper table; the record must match it."""
        table, key = self._of(of)
        if not isinstance(of, str):
            columns = {row[1] for row in self.site.index.execute(f'PRAGMA table_info({table})')}
            fields = {field.name for field in dataclasses.fields(of)}  # type: ignore[arg-type]
            if columns != fields:
                raise ValueError(f'{table!r} columns {sorted(columns)} != fields {sorted(fields)}')
        names = [item.name if isinstance(item, Col) else item for item in stats]
        return self.site.make_hyper(
            table, rotation=rotation, stats=names, key=key, grace=grace, archive_after=archive_after
        )

    # -------------------------------------------------------------------------- writing

    def _writer(self, table: str) -> Any:
        writers = self._local.__dict__.setdefault('writers', {})
        if table not in writers:
            writers[table] = self.site.writer(table)
        return writers[table]

    @contextmanager
    def _guarded(self, cm: AbstractContextManager[sqlite3.Connection], table: str, key: str):
        """A chunk write connection that refuses UPDATE of the key column."""

        def deny(action: int, one: Any, two: Any, *_: Any) -> int:
            if action == sqlite3.SQLITE_UPDATE and one == table and two == key:
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        with cm as conn:
            conn.set_authorizer(deny)
            try:
                yield conn
            finally:
                conn.set_authorizer(None)

    @contextmanager
    def write(self, record: Record) -> Iterator[sqlite3.Connection]:
        """No id: mint one, set it, route to the active chunk. An id: the chunk holding it."""
        table, key = self._of(record)
        row_id = record.__dict__[key]
        if row_id is None:
            with self.insert([record]) as conn:
                yield conn
            return
        with self._guarded(self.site.update(table, row_id), table, key) as conn:
            yield conn

    @contextmanager
    def insert(self, batch: Sequence[Record]) -> Iterator[sqlite3.Connection]:
        """One transaction on the active chunk for new records: ids minted where missing."""
        kinds = {type(record) for record in batch}
        if len(kinds) != 1:
            raise TypeError('insert() takes a non-empty batch of one record class')
        table, key = self._of(next(iter(kinds)))
        info = self.site.info(table)
        when = self.site.clock() if self._minted_clock else None
        minted = [record for record in batch if record.__dict__[key] is None]
        supplied = [as_uuid(r.__dict__[key]) for r in batch if r.__dict__[key] is not None]
        for record in minted:
            setattr(record, key, new_id(when))
        try:
            writer = self._writer(table)
            with writer.insert() as conn:
                if supplied:
                    self._accept(info, writer.active, supplied)
                with self._guarded(nullcontext(conn), table, key) as guarded:
                    yield guarded
        except BaseException:
            for record in minted:  # nothing was written: the record is new again
                setattr(record, key, None)
            raise

    def _accept(self, info: HyperInfo, active: uuid.UUID, ids: list[uuid.UUID]) -> None:
        """Route by arrival: a supplied id lands here if within grace of [chunk start, now]."""
        slack = timedelta(seconds=info.grace)
        low, high = id_time(active) - slack, self.site.clock() + slack
        for row_id in ids:
            if row_id.version != 7:
                raise IdRangeError(f'{row_id} is not a uuid7')
            if not low <= id_time(row_id) <= high:
                raise IdRangeError(
                    f'{row_id} ({id_time(row_id):%Y-%m-%d %H:%M:%S}) is outside '
                    f'{low:%Y-%m-%d %H:%M:%S} .. {high:%Y-%m-%d %H:%M:%S}: the active chunk '
                    f'start to now, widened by the grace of {info.name!r} ({slack})'
                )
        # The active chunk's primary key catches a repeat there; look in the other live chunks.
        for ref in self.site.plan(info.name, Col(info.key).isin(ids)).chunks:
            if ref.id != active and (found := self._probe(ref, info.key, ids)):
                raise sqlite3.IntegrityError(
                    f'UNIQUE constraint failed: {info.name}.{info.key} '
                    f'({as_uuid(found[0])} is in chunk {ref.id})'
                )

    def _probe(self, ref: ChunkRef, key: str, ids: Sequence[Any]) -> list[bytes]:
        """Which of these ids one chunk holds."""
        blobs = [as_blob(row_id) for row_id in ids]
        found: list[bytes] = []
        with closing(ref.read(Col(key).isin([as_uuid(b) for b in blobs]))) as conn:
            for part in itertools.batched(blobs, PROBE, strict=False):
                marks = ', '.join('?' * len(part))
                sql = f'SELECT {quote(key)} FROM {quote(ref.table)} WHERE {quote(key)} IN ({marks})'
                found += [row[0] for row in conn.execute(sql, part)]
        return found

    def update(self, batch: Sequence[Record]) -> list[Batch]:
        """Existing records grouped by the chunk holding them, one write context per chunk.

        Every id is located before anything is written: an id in no chunk raises KeyError, one
        in an archived chunk raises ArchivedChunkError. The writes are one transaction per chunk.
        """
        if not batch:
            return []
        table, key = self._of(type(batch[0]))
        left = {as_blob(record.__dict__[key]): record for record in batch}
        bounds = Col(key).between(as_uuid(min(left)), as_uuid(max(left)))
        batches, archived = [], []
        for ref in reversed(self.site.plan(table, bounds).chunks):
            if not left:
                break
            found = self._probe(ref, key, list(left))
            if found and ref.format == 'parquet':
                archived += [as_uuid(row_id) for row_id in found]
                for row_id in found:
                    left.pop(row_id)
            elif found:
                batches.append(Batch(self, table, key, ref.id, [left.pop(i) for i in found]))
        if archived:
            raise ArchivedChunkError(f'{len(archived)} rows are archived, e.g. {archived[0]}')
        if left:
            raise KeyError(f'no row {as_uuid(next(iter(left)))} in {table!r}')
        return batches

    @contextmanager
    def rewrite(self, record: Record) -> Iterator[sqlite3.Connection]:
        """Thaw the archived chunk holding a record, edit it, freeze it again. Slow by design."""
        table, key = self._of(record)
        row_id = as_uuid(record.__dict__[key])
        for ref in reversed(self.site.plan(table, Col(key) == row_id).chunks):
            if ref.format == 'parquet' and self._probe(ref, key, [row_id]):
                with self._guarded(self.site.rewrite(table, ref.id), table, key) as conn:
                    yield conn
                return
        raise KeyError(f'no archived row {row_id} in {table!r}')

    # -------------------------------------------------------------------------- reading

    def plan(self, of: Of, predicate: Pred | None = None, *, prune: bool | None = None) -> Plan:
        """The chunks that may hold rows matching a predicate, oldest chunk first."""
        table, _key = self._of(of)
        prune = self.prune if prune is None else prune
        return Plan(self, self.site.plan(table, predicate, prune=prune))

    def duckdb(self, *of: Plan | Of, live: bool = True, tables: Iterable[str] = ()) -> DuckSession:
        """A DuckDB session: a view per record type (every row) or plan (its rows)."""
        raws = [(item if isinstance(item, Plan) else self.plan(item)).raw for item in of]
        return DuckSession(
            self.site, [(r.table, r.predicate, r.chunks) for r in raws], live=live, tables=tables
        )

    @contextmanager
    def test_mode(self) -> Iterator[None]:
        """Plans made inside keep every chunk (no pruning): compare results with and without."""
        saved, self.prune = self.prune, False
        try:
            yield
        finally:
            self.prune = saved

    # -------------------------------------------------------------------------- operations

    def rotate(self, of: Of) -> uuid.UUID:
        """Close the active chunk now, whatever the policy; returns the new chunk's id."""
        return self.site.rotate(self._of(of)[0])

    def seal(self, of: Of | None = None) -> dict[str, list[uuid.UUID]]:
        """Seal every closing chunk whose grace has passed."""
        return {table: self.site.seal_due(table) for table in self._chosen(of)}

    def archive(self, of: Of | None = None) -> dict[str, list[uuid.UUID]]:
        """Convert to Parquet every clean sealed chunk sealed longer ago than archive_after."""
        return {table: self.site.archive_due(table) for table in self._chosen(of)}

    def gc(self) -> list[Path]:
        """Delete files queued for deletion whose grace has passed."""
        return self.site.gc()

    def drop_before(self, of: Of, when: datetime) -> DropReport:
        """Remove every row older than `when`: whole chunks unlinked, a straddler trimmed."""
        return self.site.drop_before(self._of(of)[0], when)

    def rebuild(self, of: Of) -> list[uuid.UUID]:
        """Register chunk files the tracking table has lost."""
        return self.site.rebuild_index(self._of(of)[0])

    def check(
        self, of: Of | None = None, *, repair: bool = False, stale_after: Any = '1h'
    ) -> dict[str, CheckReport]:
        """Verify sealed bounds; with repair, fix them, and clear dirty only when stale."""
        reports = {}
        with self.lease() if repair else nullcontext():
            for table in self._chosen(of):
                report = self.site.check(table)
                stale = self._stale(table, report.dirty, stale_after)
                if repair:
                    broken = {chunk_id for chunk_id, _column, _why in report.bad_bounds}
                    for chunk_id in sorted(broken | stale):
                        self._repair(table, chunk_id, clear=chunk_id in stale)
                        report.repaired.append(chunk_id)
                reports[table] = report
        return reports

    def _stale(self, table: str, dirty: list[uuid.UUID], stale_after: Any) -> set[uuid.UUID]:
        """Chunks seen dirty at every look for longer than stale_after (engine gap)."""
        now = self.site.clock()
        index, ids = self.site.index, [chunk_id.bytes for chunk_id in dirty]
        with immediate(index):
            found = index.execute('SELECT chunk, since FROM _dirty_seen WHERE tbl = ?', [table])
            seen = dict(found.fetchall())
            index.execute('DELETE FROM _dirty_seen WHERE tbl = ?', [table])
            index.executemany(
                'INSERT INTO _dirty_seen VALUES (?, ?, ?)',
                [(table, i, seen.get(i, format_time(now))) for i in ids],
            )
        cutoff = format_time(now - TimeDelta(stale_after))
        return {as_uuid(i) for i in ids if seen.get(i, format_time(now)) <= cutoff}

    def _repair(self, table: str, chunk_id: uuid.UUID, *, clear: bool) -> None:
        """Recompute one chunk's bounds into its tracking row (engine gap: check repairs all)."""
        info = self.site.info(table)
        state = self.site._chunk_row(table, chunk_id)[0]  # private
        if state == 'archived':
            with closing(self.site._duckdb()) as duck:  # private
                path = chunk_path(self.path, table, chunk_id, 'parquet')
                bounds, _rows = parquet_bounds(duck, path, info)
        else:
            path = chunk_path(self.path, table, chunk_id)
            with closing(open_chunk(path, info, chunk_id, busy_timeout=60.0)) as conn:
                rebound(conn, info)
                bounds = read_bounds(conn) or {}
        sets, params = [], []
        for column, triple in bounds.items():
            for name, value in zip(bound_columns(column), triple, strict=True):
                sets.append(f'{quote(name)} = ?')
                params.append(value)
        if clear:
            sets.append('dirty = 0')
        with immediate(self.site.index):
            self.site.index.execute(
                f'UPDATE {quote(table)} SET {", ".join(sets)} WHERE id = ?',
                [*params, chunk_id.bytes],
            )

    @contextmanager
    def lease(self, name: str = 'maintain', ttl: Any = '10m') -> Iterator[None]:
        """Hold a named lease in index.db (one maintainer at a time); re-entrant per store."""
        if not self._leases[name]:
            now = self.site.clock()
            with immediate(self.site.index):
                row = self.site.index.execute(
                    'SELECT owner, expires FROM "_lease" WHERE name = ?', [name]
                ).fetchone()
                if row and row[0] != self.owner and row[1] > format_time(now):
                    raise LeaseHeldError(f'lease {name!r} is held by {row[0]} until {row[1]}')
                self.site.index.execute(
                    'INSERT OR REPLACE INTO "_lease" VALUES (?, ?, ?)',
                    [name, self.owner, format_time(now + TimeDelta(ttl))],
                )
        self._leases[name] += 1
        try:
            yield
        finally:
            self._leases[name] -= 1
            if not self._leases[name]:
                with immediate(self.site.index):
                    self.site.index.execute(
                        'DELETE FROM "_lease" WHERE name = ? AND owner = ?', [name, self.owner]
                    )

    def maintain(self, *, lease: Any = '10m', stale_after: Any = '1h') -> Maintenance | None:
        """One maintenance pass over every hyper table; None if another maintainer is running."""
        done = Maintenance()
        try:
            with self.lease('maintain', lease):
                for table in self.tables():
                    writer = self._writer(table)  # private: the engine has no rotate_due()
                    writer._refresh(force=True)
                    if writer._due(self.site.clock()):
                        writer._rotate()
                        done.rotated.append(table)
                    done.sealed += self.site.seal_due(table)
                    done.archived += self.site.archive_due(table)
                    dirty = self.site.index.execute(
                        f'SELECT id FROM {quote(table)} WHERE dirty > 0'
                    ).fetchall()
                    for chunk_id in self._stale(table, [as_uuid(r[0]) for r in dirty], stale_after):
                        self._repair(table, chunk_id, clear=True)
                        done.repaired.append(chunk_id)
                done.removed = self.site.gc()
        except LeaseHeldError:
            return None
        return done

    def info(self) -> str:
        """Every hyper table: its policy, its chunks by state, rows and bytes on disk."""
        lines = [f'site: {self.path}']
        for table in self.tables():
            info = self.site.info(table)
            rows = self.site.index.execute(
                f'SELECT id, state, format, rows FROM {quote(table)} ORDER BY id'
            ).fetchall()
            states = Counter(row[1] for row in rows)
            count = disk = 0
            for chunk_id, _state, fmt, recorded in rows:
                path = chunk_path(self.path, table, as_uuid(chunk_id), fmt)
                disk += path.stat().st_size if path.exists() else 0
                if recorded is None and path.exists():  # live: count it
                    uri = f'{path.resolve().as_uri()}?mode=ro'
                    with closing(sqlite3.connect(uri, uri=True)) as conn:
                        sql = f'SELECT count(*) FROM {quote(table)}'
                        (recorded,) = conn.execute(sql).fetchone()
                count += recorded or 0
            span = f'{id_time(rows[0][0]):%Y-%m-%d %H:%M} .. {id_time(rows[-1][0]):%Y-%m-%d %H:%M}'
            lines += [
                f'{table}: rotation {info.rotation}, stats {", ".join(info.stats)}, '
                f'archive after {_age(info.archive_after)}, grace {_age(info.grace)}',
                f'  chunks {len(rows)} ({", ".join(f"{n} {s}" for s, n in sorted(states.items()))})'
                f', rows {count}, {disk / 1024:.0f} KiB on disk, chunk starts {span} UTC',
            ]
        return '\n'.join(lines)


@contextmanager
def _read(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    conn.execute('BEGIN')
    try:
        yield conn
    finally:
        conn.execute('COMMIT')


def _age(seconds: float | None) -> str:
    return 'never' if seconds is None else str(TimeDelta(seconds))


class Batch:
    """Records held by one chunk; `with batch as conn:` is a write transaction on it."""

    def __init__(self, store: Store, table: str, key: str, chunk: uuid.UUID, held: list[Record]):
        self.store, self.table, self.key, self.chunk, self.records = store, table, key, chunk, held

    def __enter__(self) -> sqlite3.Connection:
        cm = self.store.site.write_chunk(self.table, self.chunk)
        self._cm = self.store._guarded(cm, self.table, self.key)
        return self._cm.__enter__()

    def __exit__(self, *exc: Any) -> bool | None:
        return self._cm.__exit__(*exc)


@dataclasses.dataclass
class Maintenance:
    """What one maintenance pass did."""

    rotated: list[str] = dataclasses.field(default_factory=list)
    sealed: list[uuid.UUID] = dataclasses.field(default_factory=list)
    archived: list[uuid.UUID] = dataclasses.field(default_factory=list)
    repaired: list[uuid.UUID] = dataclasses.field(default_factory=list)
    removed: list[Path] = dataclasses.field(default_factory=list)

    def __str__(self) -> str:
        parts = [f'{len(getattr(self, name))} {name}' for name in self.__dataclass_fields__]
        return ', '.join(parts)


# ------------------------------------------------------------------------------ plans


class Chunk:
    """One chunk of a plan. `with chunk as conn:` is a read-only SQLite connection to it."""

    def __init__(self, plan: Plan, ref: ChunkRef, where: str, params: list[Any]) -> None:
        self.plan, self.ref, self.where, self.params = plan, ref, where, params
        self.id, self.state = ref.id, ref.state

    def __enter__(self) -> sqlite3.Connection:
        self.plan.opened += 1
        self._conn = self.ref.read(self.plan.raw.predicate)
        return self._conn

    def __exit__(self, *exc: Any) -> None:
        self._conn.close()

    def __repr__(self) -> str:
        return f'Chunk({self.ref.table}, {self.id}, {self.state})'


class Plan:
    """The chunks a predicate may match. Iterate it; or use map, merged, latest."""

    def __init__(self, store: Store, raw: Any) -> None:
        self.store, self.raw, self.opened = store, raw, 0
        where, params = raw.where('sqlite')
        self.chunks = [Chunk(self, ref, where, params) for ref in raw.chunks]

    def __iter__(self) -> Iterator[Chunk]:
        return iter(self.chunks)

    def __len__(self) -> int:
        return len(self.chunks)

    def explain(self) -> str:
        """The predicate, the pruning SQL, and every chunk with its verdict."""
        return self.raw.explain()

    def duckdb(self, *, live: bool = True, tables: Iterable[str] = ()) -> DuckSession:
        """A DuckDB session whose view holds exactly this plan's rows. Its SQL is DuckDB's."""
        raw = self.raw
        return DuckSession(
            self.store.site, [(raw.table, raw.predicate, raw.chunks)], live=live, tables=tables
        )

    def map[T](
        self, fn: Callable[[sqlite3.Connection, Chunk], T], *, workers: int | None = None
    ) -> list[T]:
        """fn(conn, chunk) on every chunk, in threads; results in chunk order."""

        def one(chunk: Chunk) -> T:
            with chunk as conn:
                return fn(conn, chunk)

        with ThreadPoolExecutor(workers) as pool:
            return list(pool.map(one, self.chunks))

    def merged(
        self,
        fetch: Callable[[sqlite3.Connection, Chunk], Iterable[Any]],
        *,
        key: Callable[[Any], Any] = lambda row: row[0],
        reverse: bool = False,
    ) -> Iterator[Any]:
        """Merge rows that fetch returns already ordered by `key` in each chunk.

        Chunk id ranges overlap (rows route by arrival), so concatenating chunks in plan order is
        not key order. Every chunk stays open until the merge is done.
        """
        with ExitStack() as stack:
            streams = [fetch(stack.enter_context(chunk), chunk) for chunk in self.chunks]
            yield from heapq.merge(*streams, key=key, reverse=reverse)

    def latest(
        self,
        n: int,
        fetch: Callable[[sqlite3.Connection, Chunk], Iterable[Any]],
        *,
        key: Callable[[Any], bytes] = lambda row: row[0],
    ) -> list[Any]:
        """The n rows with the largest key, newest first, reading as few chunks as it can.

        fetch returns a chunk's newest rows (ORDER BY key DESC LIMIT n). Live and dirty chunks
        are read first; then sealed ones by their recorded key maximum, stopping once that
        maximum is below the n-th key found.
        """
        table, high = self.raw.table, quote(bound_columns(self.raw.key)[1])
        tops = {
            as_uuid(row[0]): row[3] if row[1] in ('sealed', 'archived') and not row[2] else None
            for row in self.store.site.index.execute(
                f'SELECT id, state, dirty, {high} FROM {quote(table)}'
            )
        }
        unknown = [chunk for chunk in self.chunks if tops.get(chunk.id) is None]
        known = sorted(
            (chunk for chunk in self.chunks if tops.get(chunk.id) is not None),
            key=lambda chunk: tops[chunk.id],
            reverse=True,
        )
        best: list[Any] = []
        for chunk in unknown + known:
            top = tops.get(chunk.id)
            if len(best) >= n and top is not None and top < key(best[n - 1]):
                break
            with chunk as conn:
                best = sorted([*best, *fetch(conn, chunk)], key=key, reverse=True)[:n]
        return best
