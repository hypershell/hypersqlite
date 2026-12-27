# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0
# The engine beneath the typed surface: whether this layer is public is
#   not ruled, so every name and signature here may change.

"""The tables interface: table handles that carry their own plans.

A `Store` is a site directory. `store.table(name)` is a handle on one table in index.db,
ordinary or hyper. A hyper table's handle writes to the active chunk (or, for an update, the
chunk holding the row), and plans reads: `table.plan(predicate)` picks the chunks that may hold
matching rows, and runs the application's SQL on each with the plan's predicate in `{where}`.
DuckDB appears only behind `.duckdb()`.
"""

from __future__ import annotations

import heapq
import os
import re
import sqlite3
import threading
import uuid
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from operator import itemgetter
from pathlib import Path
from typing import Any

from cmdkit.logging import Rotation

from hypersqlite.auto import Auto
from hypersqlite.backup import BackupReport, Target, run_backup
from hypersqlite.catalog import connect, immediate, quote, table_columns
from hypersqlite.chunk import chunk_uri, reads_only
from hypersqlite.duck import DuckSession
from hypersqlite.errors import PlanMismatchError
from hypersqlite.guard import ReadConnection, set_view, view_of
from hypersqlite.ids import as_blob, as_uuid
from hypersqlite.keep import Keep
from hypersqlite.maps import MAP_PREFIX, report_name
from hypersqlite.offload import (
    OffloadReport,
    RetargetReport,
    offload,
    restore_chunk,
    retarget,
)
from hypersqlite.predicate import And, Atom, Col, Not, Or, Pred, row_sql
from hypersqlite.site import (
    CheckReport,
    Credentials,
    DropReport,
    Site,
    _seconds,
    offloaded_error,
)
from hypersqlite.site import Plan as EnginePlan

__all__ = ['Store', 'Table', 'Column', 'Columns', 'Plan', 'Chunk', 'Policy', 'describe', 'render']

INDEX = 'index.db'
LIBRARY_TABLES = frozenset(
    {
        '_hyper',
        '_deferred',
        '_lease',
        '_claim',
        '_member',
        '_backup',
        '_map',
        '_format',
        '_setting',
        '_stub',
    }  # fmt: skip
)
_WRITES = {sqlite3.SQLITE_INSERT, sqlite3.SQLITE_UPDATE, sqlite3.SQLITE_DELETE}
_DDL_ON_TABLE = {  # action -> position of the table name among the authorizer's arguments
    sqlite3.SQLITE_DROP_TABLE: 1,
    sqlite3.SQLITE_ALTER_TABLE: 2,
    sqlite3.SQLITE_CREATE_INDEX: 2,
    sqlite3.SQLITE_DROP_INDEX: 2,
    sqlite3.SQLITE_CREATE_TRIGGER: 2,
    sqlite3.SQLITE_DROP_TRIGGER: 2,
}
_SLOT = re.compile(r'\{where(?::([A-Za-z_][A-Za-z0-9_]*))?\}')
_TOKEN = re.compile(r'"(?:[^"]|"")*"|\?')
_LITERALS = re.compile(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"")

type Duration = str | float | timedelta


def _columns_of(pred: Pred) -> set[str]:
    match pred:
        case Atom(column, _, _):
            return {column}
        case Not(item):
            return _columns_of(item)
        case And(items) | Or(items):
            return set().union(*(_columns_of(item) for item in items))
    raise TypeError(f'not a predicate: {pred!r}')


def _named(sql: str, params: list[Any]) -> tuple[str, dict[str, Any]]:
    """Positional ? in rendered predicate SQL become :_w0, :_w1, ... (identifiers untouched)."""
    named: dict[str, Any] = {}

    def swap(match: re.Match[str]) -> str:
        if match.group(0) != '?':
            return match.group(0)
        slot = f'_w{len(named)}'
        named[slot] = params[len(named)]
        return f':{slot}'

    return _TOKEN.sub(swap, sql), named


def _qualify(sql: str, alias: str | None) -> str:
    """Prefix every quoted column in rendered predicate SQL with a table alias."""
    if alias is None:
        return sql
    return _TOKEN.sub(lambda m: f'{quote(alias)}.{m.group(0)}' if m.group(0) != '?' else '?', sql)


def render(
    template: str, where: str, where_params: Mapping[str, Any], params: Mapping[str, Any] | None
) -> tuple[str, dict[str, Any]]:
    """A template with {where} (or {where:alias}) filled in, and the merged parameters.

    A template without {where} is refused: rows in pruned chunks would go missing silently.
    """
    if not _SLOT.search(template):
        raise ValueError('a plan template must contain {where}, ANDed into its WHERE clause')
    if '?' in _LITERALS.sub('', template):
        raise ValueError('use named parameters (:name) in a plan template, not ?')
    given = dict(params or {})
    if clash := [name for name in given if name.startswith('_w')]:
        raise ValueError(f"parameter names starting with _w are the plan's: {clash}")
    text = _SLOT.sub(lambda m: f'({_qualify(where, m.group(1))})', template)
    return text, {**given, **where_params}


@dataclass(frozen=True)
class Policy:
    """A hyper table's policies, as recorded."""

    rotation: Rotation
    stats: tuple[str, ...]  # columns whose bounds sealed chunks record, the key first
    grace: float  # seconds a closing chunk waits before it is sealed
    columnar_after: float | None  # seconds; warm a chunk's replica once its newest row is this old
    id_tolerance: float  # seconds an inserted id may lie from now
    offload_after: str | None = None  # which sealed chunks offload() may take (hypersqlite.keep)


class Column(Col):
    """A column of one table, for building predicates: tasks.c.exit_code > 0."""

    def __init__(self, table: Table, name: str) -> None:
        super().__init__(name)
        self.table = table

    @property
    def stats(self) -> bool:
        """Whether sealed chunks record this column's bounds (so it can prune)."""
        policy = self.table.policy
        return policy is not None and self.name in policy.stats


class Columns:
    """The columns of a table by name: tasks.c.status, or tasks.c['status']."""

    def __init__(self, table: Table, names: tuple[str, ...]) -> None:
        self._table, self._names = table, names

    def __getattr__(self, name: str) -> Column:
        if name.startswith('_') or name not in self._names:
            raise AttributeError(f'{self._table.name!r} has no column {name!r}: {self._names}')
        return Column(self._table, name)

    def __getitem__(self, name: str) -> Column:
        if name not in self._names:
            raise KeyError(f'{self._table.name!r} has no column {name!r}: {self._names}')
        return Column(self._table, name)

    def __iter__(self) -> Iterator[Column]:
        return (Column(self._table, name) for name in self._names)

    def __dir__(self) -> list[str]:
        return list(self._names)


class Chunk:
    """One chunk of a plan. `with chunk as conn:` gives a read-only connection to its rows."""

    def __init__(self, plan: Plan, ref: Any) -> None:
        self.plan, self.ref = plan, ref
        self.id: uuid.UUID | None = None if ref is None else ref.id
        self.state = 'ordinary' if ref is None else ref.state
        self.upper: bytes | None = None if ref is None else ref.key_max  # newest id, if known
        self._conn: sqlite3.Connection | None = None

    @property
    def where(self) -> str:
        return self.plan.where()[0]

    @property
    def params(self) -> dict[str, Any]:
        return self.plan.where()[1]

    def render(
        self, template: str, params: Mapping[str, Any] | None = None
    ) -> tuple[str, dict[str, Any]]:
        """The template with this plan's predicate in {where}, and the merged parameters."""
        return render(template, self.where, self.params, params)

    def open(self) -> sqlite3.Connection:
        """A new read-only connection to this chunk, index.db attached as idx; close it.

        It carries a TEMP view named like the table holding the plan's rows, so SQL naming the
        table without a schema reads only them; `main.<table>` is the table itself.
        """
        if self.ref is None:  # an ordinary table: index.db itself, attached as idx too
            uri = chunk_uri(self.plan.table.store.path / INDEX, 'ro')
            conn = sqlite3.connect(
                uri,
                uri=True,
                isolation_level=None,
                check_same_thread=False,
                factory=ReadConnection,
            )
            try:
                reads_only(conn, self.plan.table.store.path / INDEX)
                conn.execute('ATTACH DATABASE ? AS idx', (uri,))
            except BaseException:
                conn.close()
                raise
        else:
            conn = self.ref.read()
        try:
            set_view(conn, self.plan.view)  # type: ignore[arg-type]
        except BaseException:
            conn.close()
            raise
        return conn

    def __enter__(self) -> sqlite3.Connection:
        self._conn = self.open()
        return self._conn

    def __exit__(self, *exc: object) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def __repr__(self) -> str:
        return f'Chunk({self.id}, {self.state})'


class Plan:
    """The chunks a predicate may match, with the ways to run the application's SQL on them.

    Every way takes a template whose WHERE clause holds {where}, where the plan's predicate
    goes: the chunk's SQL must imply the plan's predicate, or rows in pruned chunks would be
    missed. `verify` runs a template with and without pruning and compares.
    """

    def __init__(self, table: Table, predicate: Pred | None, prune: bool) -> None:
        self.table, self.predicate, self.prune = table, predicate, prune
        self.chunks_read = 0  # set by the helpers, for explain and tests
        self.engine: EnginePlan | None = None
        self.view = view_of(table.name, predicate, key=table.key)  # seeded on every chunk
        if not table.is_hyper:
            self.chunks = [Chunk(self, None)]
            return
        self.engine = table.store.site.plan(table.name, predicate, prune=prune)
        self.chunks = [Chunk(self, ref) for ref in self.engine.chunks]

    @property
    def considered(self) -> int:
        """Every chunk of the table (counted when first asked)."""
        return 1 if self.engine is None else self.engine.considered

    def __iter__(self) -> Iterator[Chunk]:
        return iter(self.chunks)

    def __len__(self) -> int:
        return len(self.chunks)

    @property
    def pruned(self) -> int:
        return self.considered - len(self.chunks)

    def where(self, alias: str | None = None) -> tuple[str, dict[str, Any]]:
        """The predicate on one chunk's rows, SQLite dialect, with named parameters."""
        sql, params = row_sql(self.predicate, key=self.table.key)
        sql, named = _named(sql, params)
        return _qualify(sql, alias), named

    def _render(self, template: str, params: Mapping[str, Any] | None) -> tuple:
        sql, named = self.where()
        return render(template, sql, named, params)

    def query(
        self, template: str, params: Mapping[str, Any] | None = None, *, newest_first: bool = False
    ) -> Iterator[tuple]:
        """Run the template on every chunk in turn, rows chained (oldest chunk first)."""
        sql, values = self._render(template, params)
        for chunk in reversed(self.chunks) if newest_first else self.chunks:
            with chunk as conn:
                self.chunks_read += 1
                yield from conn.execute(sql, values)

    def merge(
        self,
        template: str,
        params: Mapping[str, Any] | None = None,
        *,
        key: Callable[[tuple], Any] = itemgetter(0),
        reverse: bool = False,
    ) -> Iterator[tuple]:
        """Rows in one order across chunks: the template must ORDER BY that key in each chunk.

        Holds every kept chunk open at once.
        """
        sql, values = self._render(template, params)

        def ordered(rows: Iterable[tuple]) -> Iterator[tuple]:
            previous = None
            for row in rows:
                found = key(row)
                if previous is not None and (found < previous if not reverse else found > previous):
                    raise ValueError("merge() needs each chunk's rows in key order: ORDER BY it")
                previous = found
                yield row

        with ExitStack() as stack:
            cursors = []
            for chunk in self.chunks:
                conn = stack.enter_context(chunk)
                cursors.append(ordered(conn.execute(sql, values)))
            self.chunks_read += len(cursors)
            yield from heapq.merge(*cursors, key=key, reverse=reverse)

    def latest(
        self,
        n: int,
        template: str,
        params: Mapping[str, Any] | None = None,
        *,
        key: Callable[[tuple], Any] = itemgetter(0),
    ) -> list[tuple]:
        """The n rows with the newest keys. The template must ORDER BY the key DESC.

        Chunks are read newest first; a chunk whose recorded newest id is older than the n-th
        row found so far is skipped, so ranges that overlap (routing by arrival) stay correct.
        Without pruning (test mode) every chunk is read.
        """
        sql, values = self._render(template, params)
        if n < 0:
            raise ValueError(f'latest() needs n >= 0, not {n}')
        if n == 0:
            return []
        best: list[tuple[bytes, int, tuple]] = []
        for chunk in sorted(self.chunks, key=lambda c: c.id or uuid.UUID(int=0), reverse=True):
            if self.prune and len(best) >= n and chunk.upper is not None:
                if chunk.upper < best[0][0]:
                    continue
            with chunk as conn:
                self.chunks_read += 1
                previous = None
                for row in conn.execute(sql, values):
                    found = as_blob(key(row))
                    if previous is not None and found > previous:
                        raise ValueError('latest() needs rows newest first: ORDER BY the key DESC')
                    previous = found
                    if len(best) < n:
                        heapq.heappush(best, (found, len(best), row))
                    elif found > best[0][0]:
                        heapq.heapreplace(best, (found, best[0][1], row))
                    else:
                        break  # this chunk has nothing newer
        return [row for _, _, row in sorted(best, key=itemgetter(0), reverse=True)]

    def map(
        self, fn: Callable[[sqlite3.Connection, Chunk], Any], *, workers: int | None = None
    ) -> list[Any]:
        """fn(conn, chunk) on every chunk, in threads; results in chunk order."""

        def run(chunk: Chunk) -> Any:
            with closing(chunk.open()) as conn:
                return fn(conn, chunk)

        with ThreadPoolExecutor(workers) as pool:
            results = list(pool.map(run, self.chunks))
        self.chunks_read += len(self.chunks)
        return results

    def verify(self, template: str, params: Mapping[str, Any] | None = None) -> int:
        """Run the template pruned and unpruned; raise PlanMismatchError if the rows differ.

        Returns the number of rows. A mismatch means the template does not imply the plan's
        predicate, so pruning drops rows it would have matched.
        """
        pruned = Counter(self.query(template, params))
        full = Counter(self.table.plan(self.predicate, prune=False).query(template, params))
        if pruned != full:
            missing, extra = full - pruned, pruned - full
            raise PlanMismatchError(
                f'{sum(missing.values())} rows only without pruning, {sum(extra.values())} only '
                f'with it: the template must imply the plan predicate {self.predicate}'
            )
        return sum(full.values())

    def duckdb(self, *, live: bool = True, tables: Iterable[str] = ()) -> DuckSession:
        """A DuckDB session whose view holds exactly this plan's rows. Its SQL is DuckDB's.

        On an ordinary table the session holds a copy of it instead.
        """
        site = self.table.store.site
        if self.engine is None:
            return DuckSession(site, [], tables=[self.table.name, *tables])
        return DuckSession(site, [self.engine], live=live, tables=tables)

    def explain(self) -> str:
        """The predicate, the pruning SQL, and each chunk with its verdict."""
        if self.engine is None:
            return f'table: {self.table.name} (ordinary, in index.db): one chunk, no pruning'
        lines = [self.engine.explain()]
        if self.predicate is not None:
            policy = self.table.policy
            assert policy is not None
            blind = sorted(c for c in _columns_of(self.predicate) if c not in policy.stats)
            if blind:
                lines.append(f'columns without stats (prune nothing): {", ".join(blind)}')
        return '\n'.join(lines)


class Table:
    """A handle on one table in index.db: ordinary, or hyper with its chunks."""

    def __init__(self, store: Store, name: str) -> None:
        self.store, self.name = store, name
        self._local = threading.local()  # one writer per thread: a Writer is not thread-safe
        self._columns: tuple[str, ...] | None = None

    # ------------------------------------------------------------ description

    @property
    def is_hyper(self) -> bool:
        found = self.store.site.index.execute('SELECT 1 FROM "_hyper" WHERE name = ?', (self.name,))
        return found.fetchone() is not None

    @property
    def columns(self) -> tuple[str, ...]:
        if self._columns is None:
            if self.is_hyper:
                ddl = self.store.site.info(self.name).ddl[0]
                self._columns = tuple(column.name for column in table_columns(ddl))
            else:
                rows = self.store.site.index.execute(f'PRAGMA table_info({quote(self.name)})')
                self._columns = tuple(row[1] for row in rows)
            if not self._columns:
                raise KeyError(f'no table {self.name!r} in index.db')
        return self._columns

    @property
    def c(self) -> Columns:
        return Columns(self, self.columns)

    @property
    def key(self) -> str | None:
        if self.is_hyper:
            return self.store.site.info(self.name).key
        rows = self.store.site.index.execute(f'PRAGMA table_info({quote(self.name)})')
        keys = [row[1] for row in rows if row[5] == 1]
        return keys[0] if keys else None

    @property
    def policy(self) -> Policy | None:
        if not self.is_hyper:
            return None
        info = self.store.site.info(self.name)
        return Policy(
            info.rotation, info.stats, info.grace, info.columnar_after, info.id_tolerance,
            info.offload_after,
        )  # fmt: skip

    # ------------------------------------------------------------ marking hyper

    def make_hyper(
        self,
        rotation: Rotation | str | int,
        *,
        stats: Iterable[str] = (),
        columnar_after: Duration | None = None,
        offload_after: Duration | None = None,
        id_tolerance: Duration = '5m',
        grace: Duration = '60s',
        maps: Mapping[str, Rotation | str | int] | None = None,
    ) -> Policy:
        """Make this STRICT table hyper: its rows move into the first chunk.

        `rotation` is a size ('1G') or a schedule ('@daily'), never both. `stats` names the
        columns whose bounds sealed chunks record, so predicates on them prune; the key always
        has them. `columnar_after` builds a chunk's Parquet replica ahead of time once its
        newest row is that old. `offload_after` lets `offload` move a sealed chunk to the backup
        target once its newest row is that old, or with '24 chunks' all but the newest 24
        (hypersqlite.offload). `id_tolerance` is how far from now an inserted id may lie.
        `maps` names columns, each with an index of its own, to keep a map for, with the map's
        rotation (hypersqlite.maps).
        """
        self.store.site.make_hyper(
            self.name,
            rotation=rotation,
            stats=stats,
            grace=grace,
            columnar_after=columnar_after,
            offload_after=offload_after,
            id_tolerance=id_tolerance,
            maps=maps,
        )
        self._columns = None
        policy = self.policy
        assert policy is not None
        return policy

    def set_policy(
        self,
        *,
        rotation: Rotation | str | None = None,
        columnar_after: Duration | None | bool = False,
        id_tolerance: Duration | None = None,
        offload_after: Duration | None | bool = False,
    ) -> Policy:
        """Change policies; each governs only what happens next. columnar_after=None: never;
        offload_after=None: no chunk may be offloaded."""
        if rotation is not None:
            self.store.site.set_rotation(self.name, rotation)
        if columnar_after is not False:
            self.store.site.set_columnar_after(self.name, columnar_after)  # type: ignore[arg-type]
        if offload_after is not False:
            self.store.site.set_offload_after(self.name, offload_after)  # type: ignore[arg-type]
        if id_tolerance is not None:
            self.store.site.set_id_tolerance(self.name, id_tolerance)
        policy = self.policy
        assert policy is not None
        return policy

    # ------------------------------------------------------------ writing

    def new_id(self) -> uuid.UUID:
        """A fresh uuid7 key at the store's clock, after any minted before it in this process.

        A key minted here, outside a write, is not in commit order: a row inserted with it can
        commit after a row with a higher key. Leave the key out of `insert`, or call the SQL
        function new_id() inside `batch()`, for a key minted under the write lock."""
        return self.store.new_id()

    def _writer_for(self) -> Any:
        writer = getattr(self._local, 'writer', None)
        if writer is None:
            writer = self._local.writer = self.store.site.writer(self.name)
        return writer

    @contextmanager
    def batch(self) -> Iterator[sqlite3.Connection]:
        """A write transaction: the active chunk for a hyper table, index.db otherwise.

        On a hyper table, new_id() is an SQL function on the connection, rows land in the
        active chunk whatever their id (routing by arrival), and an id further from now than
        the table's id tolerance raises IdRangeError, rolling the whole batch back. A key
        new_id() mints is above every key committed to the table before the batch began, so
        keys it mints are in commit order across processes; a key the caller gives is not.
        """
        if not self.is_hyper:
            with immediate(self.store._write_index()) as conn:
                yield conn
            return
        with self._writer_for().insert() as conn:
            yield conn
        self.store.auto.poke()  # after the commit: start a maintenance pass if one is due

    @contextmanager
    def _insert_batch(self) -> Iterator[sqlite3.Connection]:
        """batch(), for insert(): every key is passed to the writer's admit() before it is
        written, so the table needs no trigger to check them."""
        if not self.is_hyper:
            with immediate(self.store._write_index()) as conn:
                yield conn
            return
        with self._writer_for().insert(guard=False) as conn:
            yield conn

    def insert(
        self,
        rows: Iterable[Mapping[str, Any]],
        *,
        check: Callable[[list[uuid.UUID]], None] | None = None,
        unless: str | None = None,
    ) -> list[uuid.UUID | None] | None:
        """INSERT INTO t (keys) VALUES (?, ...) for each mapping, in one transaction.

        On a hyper table the library mints the key for rows without one and returns every
        row's key, in order. A minted key is minted inside the write transaction, above every
        key already committed to the table: within a table, the order of minted keys is the
        order their rows commit in, for every process. A key a row gives is kept as given (it
        must lie within the table's id tolerance) and is outside that promise. `check`, if
        given, is called with the keys of the rows to be written once they are minted, before
        any row is written; raising there writes nothing. Keys of the mappings must be columns
        of the table.

        `unless` (a hyper table's column) writes only the rows whose value in that column no
        row of the table holds yet, in any chunk, and the first of several rows in the call
        that share one: a skipped row's place in the list returned holds None. The lookup is
        made under the active chunk's write lock, so two writers that both use `unless` on the
        column never both write a value. The column must keep bounds (a stats column), have an
        index of its own, and never be NULL; any other is refused before anything is read.
        """
        hyper, key = self.is_hyper, self.key
        prepared = [dict(row) for row in rows]
        names = {name for row in prepared for name in row}
        if unknown := sorted(name for name in names if name not in self.columns):
            raise ValueError(f'no such columns in {self.name!r}: {unknown}')
        site = self.store.site
        if unless is not None:
            if not hyper:
                raise ValueError(f'unless= is for a hyper table: {self.name!r} is not one')
            site.unless_column(site.info(self.name), unless)
            if any(unless not in row for row in prepared):
                raise ValueError(f'unless={unless!r}: every row must give {unless!r}')
        ids: list[uuid.UUID | None] = []
        with self._insert_batch() as conn:
            kept, written = prepared, None
            if unless is not None:
                writer = self._writer_for()
                assert writer.info is not None and writer.active is not None
                taken = site.present(
                    writer.info, unless, [row[unless] for row in prepared], conn, writer.active
                )
                kept, written = [], []
                for row in prepared:
                    fresh = row[unless] not in taken
                    written.append(fresh)
                    if fresh:
                        taken.add(row[unless])
                        kept.append(row)
            if hyper:
                mint = conn.mint  # type: ignore[attr-defined]
                minted: list[uuid.UUID] = []
                for row in kept:
                    given = row.get(key)
                    new = mint() if given is None else as_uuid(given)
                    minted.append(new)
                    row[key] = new.bytes
                self._writer_for().admit(minted)
                if check is not None:
                    check(minted)
                keys = iter(minted)
                ids = (
                    list(minted)
                    if written is None
                    else [next(keys) if w else None for w in written]
                )
            groups: dict[tuple[str, ...], list[tuple]] = {}
            for row in kept:
                groups.setdefault(tuple(row), []).append(tuple(row.values()))
            for columns_of, values in groups.items():
                marks = ', '.join('?' * len(columns_of))
                columns = ', '.join(quote(name) for name in columns_of)
                conn.executemany(
                    f'INSERT INTO {quote(self.name)} ({columns}) VALUES ({marks})', values
                )
        if hyper:
            self.store.auto.poke()  # after the commit: start a maintenance pass if one is due
        return ids if hyper else None

    @contextmanager
    def update(self, row_id: uuid.UUID | bytes | str) -> Iterator[sqlite3.Connection]:
        """A write transaction on the chunk holding a row (index.db for an ordinary table).

        A sealed or closing chunk is claimed for the transaction (the claim records this
        process), its bounds widen to cover the change, and its replica goes stale.
        """
        if not self.is_hyper:
            with immediate(self.store._write_index()) as conn:
                found = conn.execute(
                    f'SELECT 1 FROM {quote(self.name)} WHERE {quote(self.key)} = ?',  # type: ignore[arg-type]
                    (row_id,),
                ).fetchone()
                if found is None:
                    raise KeyError(f'no row {row_id!r} in {self.name!r}')
                yield conn
            return
        with self.store.site.update(self.name, row_id) as conn:
            yield conn

    def update_many(
        self, ids: Iterable[uuid.UUID | bytes | str]
    ) -> Iterator[tuple[sqlite3.Connection, list[bytes]]]:
        """(conn, ids in that chunk) per chunk, each under one write transaction.

        Every id is found before anything is written: an unknown id raises KeyError, and
        nothing changes. As in update(), each chunk's rows change in place: an insert or a key
        change raises HyperError at the statement. Leaving the loop early rolls back the chunk
        in hand; chunks already done stay committed.
        """
        if not self.is_hyper:
            raise TypeError(f'{self.name!r} is an ordinary table: use batch()')
        wanted = sorted({as_blob(row_id) for row_id in ids})
        if not wanted:
            return
        key = self.c[self.key]  # type: ignore[index]
        found: dict[uuid.UUID, list[bytes]] = {}
        away = []
        for chunk in self.plan(key.between(as_uuid(wanted[0]), as_uuid(wanted[-1]))):
            if chunk.ref.remote:
                away.append(chunk.ref)
                continue
            with chunk as conn:
                for start in range(0, len(wanted), 500):
                    part = wanted[start : start + 500]
                    marks = ', '.join('?' * len(part))
                    hits = conn.execute(
                        f'SELECT {quote(key.name)} FROM {quote(self.name)} '
                        f'WHERE {quote(key.name)} IN ({marks})',
                        part,
                    ).fetchall()
                    if hits:
                        found.setdefault(chunk.id, []).extend(hit[0] for hit in hits)  # type: ignore[arg-type]
        if missing := set(wanted) - {hit for hits in found.values() for hit in hits}:
            site = self.store.site
            if held := site.remote.holding(site.info(self.name), away, sorted(missing)):
                raise offloaded_error(self.name, held, 'its rows cannot be changed there')
            raise KeyError(
                f'{len(missing)} ids not in {self.name!r}, such as {as_uuid(min(missing))}'
            )
        for chunk_id, hits in found.items():
            with self.store.site.write_chunk(self.name, chunk_id, guard=True) as conn:
                yield conn, hits

    # ------------------------------------------------------------ reading

    def plan(self, predicate: Pred | None = None, *, prune: bool | None = None) -> Plan:
        """The chunks that may hold rows matching the predicate (all of them in test mode)."""
        if predicate is not None and (unknown := _columns_of(predicate) - set(self.columns)):
            raise ValueError(f'no such columns in {self.name!r}: {sorted(unknown)}')
        return Plan(self, predicate, not self.store.test_mode if prune is None else prune)

    def duckdb(self, *, live: bool = True, tables: Iterable[str] = ()) -> DuckSession:
        """A DuckDB session with this table as a view of every row. Its SQL is DuckDB's."""
        return self.plan().duckdb(live=live, tables=tables)

    # ------------------------------------------------------------ operations

    def rotate(self) -> uuid.UUID:
        """Close the active chunk now and start a new one, whatever the policy."""
        return self.store.site.rotate(self.name)

    def rotate_due(self) -> bool:
        """Rotate the active chunk if its policy says it is due, with or without a writer."""
        return self.store.site.rotate_due(self.name)

    def seal_due(self) -> list[uuid.UUID]:
        """Seal closing chunks whose grace has passed."""
        return self.store.site.seal_due(self.name)

    def refresh(self, chunk_id: uuid.UUID | bytes | str) -> Path | None:
        """Build a sealed, clean chunk's replica if it has no fresh one (None: not eligible)."""
        return self.store.site.refresh(self.name, as_uuid(chunk_id))

    def warm_due(self) -> list[uuid.UUID]:
        """Build the replicas columnar_after makes due (newest row older than the age)."""
        return self.store.site.warm_due(self.name)

    def check(self, *, repair: bool = False) -> CheckReport:
        """Verify bounds and files; repair clears only claims it can tell are stale."""
        return self.store.site.check(self.name, repair=repair)

    def drop_before(self, when: datetime) -> DropReport:
        """Remove every row whose id is older than a time."""
        return self.store.site.drop_before(self.name, when)

    def rebuild_index(self) -> list[uuid.UUID]:
        """Register chunk files the tracking table has lost."""
        return self.store.site.rebuild_index(self.name)

    def info(self) -> dict[str, Any]:
        """Policies and chunk counts (a hyper table) or the row count (an ordinary one)."""
        idx = self.store.site.index
        name = quote(self.name)
        if not self.is_hyper:
            return {
                'table': self.name,
                'hyper': False,
                'rows': idx.execute(f'SELECT count(*) FROM {name}').fetchone()[0],
            }
        policy = self.policy
        assert policy is not None
        states = dict(idx.execute(f'SELECT state, count(*) FROM {name} GROUP BY state'))
        rows, size, dirty, fresh = idx.execute(
            f'SELECT sum(rows), sum(bytes), sum(dirty > 0), '
            f"sum(state = 'sealed' AND dirty = 0 AND replica = version "
            f'AND offloaded IS NULL) FROM {name}'
        ).fetchone()
        away = idx.execute(f'SELECT count(*) FROM {name} WHERE offloaded IS NOT NULL').fetchone()[0]
        return {
            'table': self.name,
            'hyper': True,
            'rotation': str(policy.rotation),
            'columnar_after': policy.columnar_after,
            'id_tolerance': policy.id_tolerance,
            'stats': list(policy.stats),
            'chunks': states,
            'fresh_replicas': fresh or 0,
            'rows_recorded': rows or 0,
            'bytes_sealed': size or 0,
            'dirty_chunks': dirty or 0,
            'offload_after': policy.offload_after,
            'offloaded_chunks': away,
        }

    def __repr__(self) -> str:
        return f'Table({self.name!r})'


class Store:
    """A HyperSQLite site: index.db and the chunk folders of its hyper tables.

    `store.index` is a connection to index.db for the application's own SQL: ordinary tables,
    and reads of anything. Writes to a hyper table's tracking rows or to the library's tables
    are refused (sqlite3.DatabaseError: not authorized). An insert into a hyper table starts a
    maintenance pass when one is due, in a thread that lives for the pass (hypersqlite.auto);
    `set_auto_maintain(False)` leaves it to `store.maintain()` or `db maintain` from cron.
    """

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        clock: Callable[[], datetime] | None = None,
        test_mode: bool | None = None,
        busy_timeout: float = 30.0,
        extension_directory: str | os.PathLike[str] | None = None,
        exclusive: bool = False,
        credentials: Credentials | None = None,
    ) -> None:
        self.path = Path(path)
        self.clock = clock or (lambda: datetime.now(UTC))
        self.clock_given = clock is not None  # a subprocess pass could not share it
        if test_mode is None:
            test_mode = os.environ.get('HYPERSQLITE_TEST_MODE', '') not in ('', '0')
        self.test_mode = test_mode
        if extension_directory is None:
            extension_directory = os.environ.get('HYPERSQLITE_DUCKDB_EXTENSIONS') or None
        self.site = Site.open(
            self.path,
            clock=self.clock,
            busy_timeout=busy_timeout,
            extension_directory=extension_directory,
            exclusive=exclusive,
            credentials=credentials,
        )
        try:
            self.index = self.site.connect_index()  # reads only, on a store of a newer format
        except BaseException:
            self.site.close()
            raise
        self.index.set_authorizer(self._authorizer)
        self._tables: dict[str, Table] = {}
        self.auto = Auto(self)
        self._lock = threading.Lock()
        self._busy_timeout = busy_timeout
        self._local = threading.local()
        self._writes: list[sqlite3.Connection] = []

    def _write_index(self) -> sqlite3.Connection:
        """This thread's connection for writes to ordinary tables, under the same authorizer.

        A transaction belongs to a connection, so writes from several threads (an awaitable
        store, a server) each need their own: `index` is the application's one connection.
        """
        self.site.writes()  # FormatError on a store of a newer format
        conn = getattr(self._local, 'index', None)
        if conn is None:
            conn = connect(self.path / INDEX, busy_timeout=self._busy_timeout)
            conn.set_authorizer(self._authorizer)
            with self._lock:
                self._writes.append(conn)
            self._local.index = conn
        return conn

    # ------------------------------------------------------------ basics

    def table(self, name: str) -> Table:
        """A handle on a table in index.db (KeyError if there is none, or for a map: only the
        library writes a map, and it reads one only for a lookup by its column)."""
        if name.startswith(MAP_PREFIX):
            raise KeyError(f'no table {name!r}')
        with self._lock:
            if name not in self._tables:
                table = Table(self, name)
                table.columns  # noqa: B018 - raises KeyError for an unknown table
                self.site.adopt(name)
                self._tables[name] = table
            return self._tables[name]

    def tables(self) -> list[str]:
        """The application's tables in index.db, ordinary and hyper, by name."""
        rows = self.site.index.execute(
            "SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE '\\_%' "
            "ESCAPE '\\' AND name NOT LIKE 'sqlite%' ORDER BY name"
        )
        return [row[0] for row in rows]

    def rebuild_index(self, name: str) -> list[uuid.UUID]:
        """`table(name).rebuild_index()`, and for a hyper table index.db no longer registers
        (index.db was lost) whose folder still holds its chunks, the same from the folder: the
        table's registration is restored from its newest chunk. Returns the chunks added."""
        if name in self.tables():
            return self.table(name).rebuild_index()
        if name.startswith('_') or not (self.site.path / name).is_dir():
            raise KeyError(f'no table {name!r}, and no folder of its chunks')
        return self.site.rebuild_index(name)

    def new_id(self) -> uuid.UUID:
        """A uuid7 at the store's clock, increasing within this process."""
        return self.site.new_id()

    def _authorizer(
        self, action: int, arg1: str | None, arg2: str | None, db: str | None, _: str | None
    ) -> int:
        """Refuse writes and DDL that would touch chunk bookkeeping in index.db.

        The names are refused in every schema but temp, so attaching index.db under another
        name, or a chunk file, does not open a way around the check.
        """
        if action == sqlite3.SQLITE_PRAGMA:
            # writable_schema would let SQL rename a library table out from under the guard
            ok = (arg1 or '').lower() != 'writable_schema'
            return sqlite3.SQLITE_OK if ok else sqlite3.SQLITE_DENY
        if action in _WRITES:
            table = arg1
        elif action in _DDL_ON_TABLE:
            table = arg1 if _DDL_ON_TABLE[action] == 1 else arg2
        else:
            return sqlite3.SQLITE_OK
        if db == 'temp' or table is None:
            return sqlite3.SQLITE_OK
        if table in LIBRARY_TABLES:
            return sqlite3.SQLITE_DENY
        found = self.site.index.execute('SELECT 1 FROM "_hyper" WHERE name = ?', (table,))
        return sqlite3.SQLITE_DENY if found.fetchone() else sqlite3.SQLITE_OK

    def close(self) -> None:
        """Close the store: a maintenance pass this process runs stops between chunks first."""
        self.auto.close()
        with self._lock:
            writes, self._writes = self._writes, []
        for conn in writes:
            conn.close()
        self.index.close()
        self.site.close()

    def __enter__(self) -> Store:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # ------------------------------------------------------------ maintenance

    def lease(self, name: str = 'maintain', *, keep: bool = False) -> Any:
        """Try to hold a named lease in index.db: `with store.lease() as held:`."""
        return self.site.lease(name, keep=keep)

    def maintain(self, *, keep_lease: bool = False) -> dict[str, Any] | None:
        """One maintenance pass over every hyper table, under the lease (None: not ours).

        Rotate what is due, seal what grace allows, warm the replicas columnar_after makes
        due, collect deferred files. It runs whether or not a pass is due, and records the
        next due time as an automatic pass does.
        """
        return self.site.maintain(keep_lease=keep_lease)

    def set_auto_maintain(self, on: bool, *, every: Duration | None = None) -> None:
        """Turn the store's automatic maintenance on or off, for every process that opens it,
        and set the least time from the end of one pass to the start of the next (`every`,
        default 60 s; it applies from the next pass's end). Off, `db maintain` or `maintain()`
        takes it over; rotation stays on the insert path."""
        if every is not None:
            seconds = float(every) if isinstance(every, (int, float)) else _seconds(every)
            if not 0 < seconds < float('inf'):  # NaN, zero, negative and infinity all fail
                raise ValueError(f'every must be a time more than zero, not {every!r}')
            self.site.set_setting('maintain_every', repr(seconds))
        self.site.set_setting('auto_maintain', 'on' if on else 'off')

    def auto_maintain(self) -> dict[str, Any]:
        """The store's automatic maintenance: `on` (the switch), `every` (seconds), `due` (when
        the next pass may start), `error` (what the last pass could not do), `off_here` (why
        this process starts none, or None) and `running` (a pass this process started)."""
        return self.auto.state()

    def gc(self) -> list[Path]:
        """Delete files queued for deletion whose grace period has passed (none while a backup
        runs)."""
        return self.site.gc()

    def backup(
        self, target: Target | str | os.PathLike[str], *, replicas: bool = True
    ) -> BackupReport | None:
        """One backup of the site to a target: a directory by its path, or a
        `hypersqlite.backup.Target` such as `S3`. It runs under the site's backup lease and
        answers None while another backup of this site holds it. With `replicas=False` the
        sealed chunks' Parquet replicas are left out."""
        return run_backup(self.site, target, replicas=replicas)

    def offload(
        self, target: Target | str | os.PathLike[str], table: str | None = None
    ) -> OffloadReport | None:
        """Offload the sealed chunks that `offload_after` lets go and the target is proven to hold
        (hypersqlite.offload): from then on their rows are only there. None while a backup of
        this site runs."""
        return offload(self.site, target, table)

    def restore_chunk(
        self,
        table: str,
        chunk: uuid.UUID | bytes | str,
        target: Target | str | os.PathLike[str] | None = None,
    ) -> bool | None:
        """Bring one offloaded chunk's file back. True once it is local; None while a backup of
        this site runs. `target`: the target itself, to read it with keys other than the
        store's own."""
        return restore_chunk(self.site, table, chunk, target)

    def retarget(
        self, target: Target | str | os.PathLike[str], *, full: bool = False
    ) -> RetargetReport | None:
        """Record that the target that holds the offloaded chunks is now this one, once every
        one's objects are listed there at their sizes, and with `full` read and checked too.
        Copies nothing. None while a backup of this site runs."""
        return retarget(self.site, target, full=full)

    def check(self, *, repair: bool = False) -> dict[str, CheckReport]:
        """check() for every hyper table, a map's under its table and column
        (`task (map of thing)`), as maintain() reports it."""
        return {
            report_name(self.site.index, name): self.site.check(name, repair=repair)
            for name in self.site.hyper_tables()
        }

    def info(self) -> list[dict[str, Any]]:
        """info() for every table."""
        return [self.table(name).info() for name in self.tables()]

    # ------------------------------------------------------------ analytics

    def duckdb(
        self, *sources: Plan | Table, live: bool = True, tables: Iterable[str] = ()
    ) -> DuckSession:
        """One DuckDB session over several plans or tables (a view each), ordinary tables copied."""
        plans = [source.plan() if isinstance(source, Table) else source for source in sources]
        hyper = [p.engine for p in plans if p.engine is not None]
        ordinary = [p.table.name for p in plans if p.engine is None]
        return DuckSession(self.site, hyper, live=live, tables=[*ordinary, *tables])


def describe(info: list[dict[str, Any]]) -> str:
    """Store.info() as text."""
    lines = []
    for item in info:
        if not item['hyper']:
            lines.append(f'{item["table"]}: ordinary, {item["rows"]} rows')
            continue
        chunks = ', '.join(f'{count} {state}' for state, count in sorted(item['chunks'].items()))
        age = item['columnar_after']
        lines.append(
            f'{item["table"]}: hyper, rotation {item["rotation"]}, columnar after '
            f'{"never" if age is None else timedelta(seconds=age)}, stats on '
            f'{", ".join(item["stats"])}; chunks: {chunks}; {item["fresh_replicas"]} fresh '
            f'replicas; {item["rows_recorded"]} rows recorded in closed chunks; '
            f'{item["dirty_chunks"]} dirty'
        )
        if item['offload_after'] is not None or item['offloaded_chunks']:
            keep = item['offload_after']
            lines[-1] += (
                f'; {item["offloaded_chunks"]} offloaded (offload: '
                f'{"never" if keep is None else Keep.parse(keep)})'
            )
    return '\n'.join(lines)
