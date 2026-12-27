# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The store: models in, typed rows out, on the engine beneath.

    db = Store('data/site', Host, Task)               # creates what is missing
    db.insert(Task(owner='ada', status='queued'))     # the row back, its id minted
    db.get(Task, key)                                 # Task | None
    db.all(Task.where(Task.status == 'failed').newest(100))
    db.set(Task, key, status='completed')             # the updated row, or None
    db.set_where(Task.where(Task.status == 'queued'), status='cancelled')
    ada = db.scoped(Task.owner == 'ada')              # the same store, narrowed
    ada.insert(Task, {'status': 'queued'})            # owner stamped from the scope
    db.duck(t'SELECT median(duration) FROM {Task}')   # the hatch: DuckDB SQL, a t-string

`db.aio` is the same store with the same names, awaitable (`hypersqlite.aio.Store`).

Reads, lookups and writes run in the calling thread. The pool (`workers`, at most) runs only the
per-chunk partials of an aggregate whose plan keeps two or more chunks averaging `parallel_rows`
rows. A distributive aggregate reads the sealed chunks it keeps with fresh replicas in DuckDB
when they hold more than `duck_rows + duck_rows_per_chunk × those chunks` rows, and the rest as
SQLite partials (a split); DuckDB's threads, replica builds included, are capped at `workers`.
"""

from __future__ import annotations

import copy
import os
import sqlite3
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from pathlib import Path
from string.templatelib import Template
from typing import TYPE_CHECKING, Any, overload

import msgspec

from hypersqlite import tables
from hypersqlite.block import Block, BlockExecutor, held, hold
from hypersqlite.catalog import immediate, quote
from hypersqlite.errors import OffloadError, ScopeError, TransactionError
from hypersqlite.execute import CONNECTIONS, PARALLEL_ROWS, WORKERS, Executor, Fragment
from hypersqlite.expr import Assign, Column, Where, resolve
from hypersqlite.ids import datetime_text
from hypersqlite.maps import MAP_ROTATE, MapInfo
from hypersqlite.model import MINT, ColumnInfo, ModelInfo, info_of
from hypersqlite.planner import Planned, decoder, plan
from hypersqlite.predicate import And, Pred, row_sql
from hypersqlite.query import Query
from hypersqlite.scope import columns, equalities, holds
from hypersqlite.site import INDEX, offloaded_error, unregistered, unregistered_error

if TYPE_CHECKING:
    from hypersqlite.aio import Store as AsyncStore
    from hypersqlite.backup import BackupReport, Target
    from hypersqlite.offload import OffloadReport, RetargetReport
    from hypersqlite.roles import Members, Roles, RoleStore, Who
    from hypersqlite.site import Credentials

__all__ = ['Store', 'WriteReport', 'DUCK_ROWS', 'DUCK_ROWS_PER_CHUNK']

_IN_BATCH = 500  # keys per IN (...) list: well under SQLite's bound on parameters
DUCK_ROWS = 250_000  # the routing rule's fixed part (E21)
DUCK_ROWS_PER_CHUNK = 0  # and its part per chunk kept (E21: past the connection bound, a SQLite
# chunk costs as much as a DuckDB file, so the two per-chunk costs cancel)


@dataclass
class WriteReport:
    """What a bulk write did (`set_many`, `set_where`, and the deletes): rows changed or
    deleted, chunks committed in order, the chunk that failed, and the keys given that had no
    row (or whose row the scope hides).

    Chunks commit one after another, each in its own transaction; the first failure stops the
    call. Values are constants, so running the same call again finishes the job.
    """

    rows: int = 0
    chunks: list[uuid.UUID | None] = field(default_factory=list)
    failed: dict[uuid.UUID | None, str] = field(default_factory=dict)
    missing: list[Any] = field(default_factory=list)

    @property
    def complete(self) -> bool:
        return not self.failed


def encode(info: ColumnInfo, value: Any) -> Any:
    """A value as the column stores it."""
    if value is None:
        return None
    if info.python is uuid.UUID:
        return value.bytes
    if info.python is datetime:
        return datetime_text(value)
    return value


class Store:
    """A HyperSQLite site, seen through models."""

    engine: tables.Store
    executor: Executor
    models: list[type]
    scope: tuple[Where, ...]
    _block: Block | None  # set on a transaction's view of the store
    duck_rows: int | None
    duck_rows_per_chunk: int
    scoped_duck_rows: int | None
    windowed: frozenset[type]  # models whose aggregate route the time window decides (roles)
    edged: frozenset[type]  # models whose role scope is on the key alone (roles)
    roles: Roles | None
    maps: bool  # whether a read of rows by a mapped column reads through its map
    max_remote_chunks: int | None  # the most offloaded chunks a query may read

    def __init__(
        self,
        path: str | Path,
        *models: type,
        clock: Callable[[], datetime] | None = None,
        workers: int = WORKERS,
        parallel_rows: int = PARALLEL_ROWS,
        duck_rows: int | None = DUCK_ROWS,
        duck_rows_per_chunk: int = DUCK_ROWS_PER_CHUNK,
        connections: int = CONNECTIONS,
        scoped_duck_rows: int | None = None,
        roles: Roles | None = None,
        busy_timeout: float = 30.0,
        test_mode: bool | None = None,
        maps: bool = True,
        exclusive: bool = False,
        credentials: Credentials | None = None,
        max_remote_chunks: int | None = None,
        extension_directory: str | os.PathLike[str] | None = None,
    ) -> None:
        """Open (or create) the site at `path`, and create each model's table if missing.

        `workers` is the most threads a query may use: the pool for partial aggregates, which
        runs when a plan keeps two or more chunks averaging `parallel_rows` rows, and DuckDB's
        own threads. A distributive aggregate reads the sealed chunks it keeps with fresh replicas
        in DuckDB when their rows exceed `duck_rows + duck_rows_per_chunk × those chunks`, and
        every other chunk as SQLite partials (`duck_rows=None`: never). `connections` bounds the
        read connections each thread keeps open. `scoped_duck_rows` lets a scoped store's
        `duck()` run, copying at most that many scoped rows (more refuse; None, the default: a
        scoped store refuses the hatch).
        `roles` are the application's roles, for `as_role`. `busy_timeout` is how long, in
        seconds, to wait for a lock another process holds.
        `test_mode` (default: `HYPERSQLITE_TEST_MODE`) turns pruning off, so every chunk is read:
        a check that pruning never drops a row.
        `maps=False` reads every query as if no column were Mapped (the maps are still kept by
        maintenance): the same rows in the same order, without them. Set `store.maps` to
        change it on an open store.
        A hyper model's table that index.db does not register, whose folder holds chunks with
        rows (index.db was lost, or a restore did not finish), raises HyperError before any table
        is created: registered afresh, it would hold none of them. `db rebuild` restores it.
        Where there is no index.db yet, that is checked before one is made, so a refused open
        leaves nothing behind.
        `exclusive=True` holds the store for this process alone until it closes, for a store on
        a filesystem whose shared memory SQLite cannot trust (a network filesystem): every file
        is opened with an exclusive lock and its write-ahead log's index kept in this process's
        memory. Threads, the awaitable store, maintenance, replicas and backup work as always.
        Another process that opens the store, either way, raises HyperError at once, naming the
        process that holds it; it never waits.
        `credentials` returns the (access key, secret key) that offloaded chunks in an S3 target
        are read with, asked for when one is first read (default: `HYPERSQLITE_S3_ACCESS_KEY` and
        `HYPERSQLITE_S3_SECRET_KEY`); a key that can only read is enough, and best.
        `max_remote_chunks` refuses, with OffloadError, a query that would read more offloaded
        chunks than that (None: no limit). `extension_directory` is where DuckDB finds its
        `sqlite` and `httpfs` extensions (default: `HYPERSQLITE_DUCKDB_EXTENSIONS`).
        """
        site = Path(path)
        if not (site / INDEX).exists():
            for model in models:
                info = info_of(model)
                if not info.hyper:
                    continue
                found = unregistered(site, info.table, busy_timeout=busy_timeout)
                if found is not None:
                    raise unregistered_error(info.table, found)
        if scoped_duck_rows is not None and scoped_duck_rows < 0:
            raise ValueError(f'scoped_duck_rows must be 0 or more, not {scoped_duck_rows}')
        if max_remote_chunks is not None and max_remote_chunks < 0:
            raise ValueError(f'max_remote_chunks must be 0 or more, not {max_remote_chunks}')
        self.engine = tables.Store(
            path,
            clock=clock,
            busy_timeout=busy_timeout,
            test_mode=test_mode,
            exclusive=exclusive,
            credentials=credentials,
            extension_directory=extension_directory,
        )
        self.max_remote_chunks = max_remote_chunks
        try:
            self.executor = Executor(workers, parallel_rows=parallel_rows, connections=connections)
        except BaseException:  # the engine holds the site (alone, with exclusive=True)
            self.engine.close()
            raise
        self.engine.site.duckdb_threads = workers  # replica builds too: one thread maximum
        self.duck_rows, self.duck_rows_per_chunk = duck_rows, duck_rows_per_chunk
        self.scoped_duck_rows = scoped_duck_rows
        self.roles = roles
        self.maps = maps
        self._maps: dict[str, dict[str, MapInfo]] = {}  # table -> column -> its map
        self.models = []
        self.scope = ()
        self.windowed = frozenset()
        self.edged = frozenset()
        self._owner = True
        self._block = None
        try:
            known = self.engine.tables()
            for model in models:  # every model, before any is created: refused, none is
                info = info_of(model)
                if info.hyper and info.table not in known:
                    self.engine.site.refuse_unregistered(info.table)
            for model in models:
                self.create(model)
        except BaseException:
            self.close()
            raise

    # -- schema

    def create(self, model: type) -> None:
        """Create the model's table if missing (STRICT, from its fields); a Hyper is chunked."""
        self._not_a_block('create()')
        self._not_holding('create()')
        info = info_of(model)
        if model not in self.models:
            self.models.append(model)
        if info.table not in self.engine.tables():
            if info.hyper:  # before the DDL, so a refused open registers nothing
                self.engine.site.refuse_unregistered(info.table)
            for statement in info.ddl():
                self.engine.index.execute(statement)
            if info.hyper:
                policy = info.policy
                extra = {
                    k: policy[k]
                    for k in ('grace', 'columnar_after', 'offload_after', 'id_tolerance')
                    if k in policy
                }
                rotation: str | int = policy.get('map_rotate', MAP_ROTATE)
                self.engine.table(info.table).make_hyper(
                    policy['rotate'],
                    stats=info.stats,
                    maps={column: rotation for column in info.mapped},
                    **extra,
                )
        if info.hyper:  # the maps its registration has, whatever the model now says
            found = {m.column: m for m in self.engine.site.maps(info.table)}
            if found:
                self._maps[info.table] = found
            else:
                self._maps.pop(info.table, None)

    # -- scope

    def scoped(self, *conditions: Where) -> Store:
        """The same store, with conditions ANDed into every read and checked on every write.

        A condition holds one model's columns and narrows that model only; conditions add up.
        Its equalities (`Task.owner == 'ada'`) stamp inserts. A row the scope hides is missing
        to `get`, `set` and every query. The narrowed store shares the engine: closing it
        closes nothing.
        """
        for condition in conditions:
            if not isinstance(condition, Where):
                raise TypeError(f'a scope is a condition, not {type(condition).__name__}')
            if len(condition.models) != 1:
                raise TypeError("a scope condition holds one model's columns")
        narrowed = copy.copy(self)
        narrowed.scope = (*self.scope, *conditions)
        narrowed._owner = False
        return narrowed

    def as_role(self, name: str, who: Who) -> RoleStore:
        """The store as a role sees it for one verified identity (hypersqlite.roles): its
        scope applied, its hidden columns out of reach, its rows projected, its budget kept.

        The caller vouches for `who` and for its holding the role; the server checks both.
        """
        from hypersqlite.roles import RoleStore

        if self.roles is None or name not in self.roles:
            known = [] if self.roles is None else self.roles.names()
            raise ScopeError(f'no role {name!r} (roles: {", ".join(known) or "none"})')
        return RoleStore(self, name, self.roles[name], who)

    @property
    def members(self) -> Members:
        """Who holds which roles: a table in index.db keyed by issuer and subject."""
        from hypersqlite.roles import Members

        self._not_a_block('members')
        return Members(self)

    def _scope_of(self, model: type) -> Pred | None:
        """The model's scope on this store, resolved against the clock (None: unscoped)."""
        parts = [s.pred for s in self.scope if s.models == {model}]
        if not parts:
            return None
        return resolve(parts[0] if len(parts) == 1 else And(tuple(parts)), self.engine.clock())

    # -- reads

    def plan(self, query: Query[Any], *, engine: str | None = None) -> Planned:
        """The plan for a query, without running it (`engine='duckdb'` forces that route)."""
        return self._plan(query, engine, maps=True)

    def _plan(self, query: Query[Any], engine: str | None, *, maps: bool) -> Planned:
        """The plan; `maps=False` for a write by condition, which never reads through a map."""
        if self._block is not None:
            return self._plan_in_block(query, engine, maps)
        if held(self._index_path()):
            return self._sqlite_only(
                query, engine, 'while this thread or task holds a block, ', maps
            )
        return plan(self, query, engine=engine, maps=maps)

    def _sqlite_only(
        self, query: Query[Any], engine: str | None, where: str, maps: bool = True
    ) -> Planned:
        """A plan on SQLite alone: a DuckDB read may refresh a replica, which writes index.db,
        and the block holds its lock."""
        if engine == 'duckdb' or (query.is_aggregate and not query.distributive):
            raise TransactionError(
                f'{where}reads run on SQLite only: run DuckDB queries (median, '
                "count_distinct, quantile, engine='duckdb') after the block closes"
            )
        return plan(self, query, engine='sqlite', maps=maps, block=engine is None)

    def _plan_in_block(self, query: Query[Any], engine: str | None, maps: bool = True) -> Planned:
        """Inside a block every read runs on SQLite (see _sqlite_only). A hyper query joined
        to an ordinary table is refused: its ordinary side would be read as it was before the
        block's writes."""
        self._block.check()  # type: ignore[union-attr]
        if engine == 'duckdb' or (query.is_aggregate and not query.distributive):
            return self._sqlite_only(query, engine, 'in a transaction, ', maps)
        if query.joined is not None and info_of(query.model).hyper:
            raise TransactionError(
                'a join from a hyper table reads its ordinary side outside the transaction, '
                "without the block's writes: run it outside the block"
            )
        return plan(self, query, engine='sqlite', maps=maps, block=engine is None)

    def _map_for(self, table: str, column: str) -> MapInfo | None:
        """The map of a column a read of rows may use: the store's maps on, and pruning."""
        if not self.maps or self.engine.test_mode:
            return None
        return self._maps.get(table, {}).get(column)

    def all[R](self, query: Query[R], *, engine: str | None = None) -> list[R]:
        """Every row the query yields, typed as its row type."""
        return self.plan(query, engine=engine).run()

    def first[R](self, query: Query[R]) -> R | None:
        """The first row the query yields, or None. Reading stops at the first row found."""
        rows = self.all(query.limit(1) if query.limit_ is None else query)
        return rows[0] if rows else None

    def explain(self, query: Query[Any]) -> str:
        """What a query will do: its route, schedule, predicate and chunks."""
        return self.plan(query).explain()

    def get[M](self, model: type[M], key: Any) -> M | None:
        """The row with this key, or None (also when the scope hides it)."""
        info = info_of(model)
        key_col: Column[Any] = info.expressions[info.key]
        planned = self.plan(Query(model).where(key_col == key).limit(1))
        if planned.route != 'sqlite':
            return (planned.run() or [None])[0]
        frags: Sequence[Fragment] = sorted(  # newest first
            planned.fragments, key=lambda f: f.chunk or uuid.UUID(int=0), reverse=True
        )
        row = self.executor.first([f for f in frags if f.remote is None])
        if row is None:  # the backup target last of all
            if away := [f for f in frags if f.remote is not None]:
                row = self.executor.first(away)
            else:
                planned.touch()
        if row is None:
            return None
        return decoder(model, list(info.columns.values()))([row])[0]

    # -- transactions

    @contextmanager
    def transaction(self) -> Iterator[Store]:
        """A block over ordinary tables: `with db.transaction() as tx:`, all or nothing.

        It takes index.db's write lock when it opens (others wait for it, up to
        `busy_timeout`, as for any held lock: keep it to milliseconds, and never await another
        service inside it). Inside, every call on an ordinary model (reads and writes) runs in
        the one transaction, and a read sees the block's own writes. A hyper table cannot join:
        a write to one through the block raises, and a read stands outside it, on committed
        data. It commits on a clean exit, and rolls back and re-raises on any exception. Blocks
        do not nest. While one is open, anything through the store itself from the same thread
        or task that would wait on the block's own lock raises at once (a write, a membership
        change, `create`, a DuckDB read, `duck`, `maintain`, `close`): write through `tx`. If
        SQLite ends the whole transaction on an error, the block is lost: nothing in it lands,
        and every later call and the exit raise TransactionError.
        """
        view = self._begin()
        with hold(view._index_path(), view._block):  # type: ignore[arg-type]
            try:
                yield view
            except BaseException:
                view._block.end(commit=False)  # type: ignore[union-attr]
                raise
            view._block.end(commit=True)  # type: ignore[union-attr]

    def _begin(self) -> Store:
        """Open a block and return the store's view of it (no context marked: the caller)."""
        if self._block is not None or held(self._index_path()):
            raise TransactionError('transactions do not nest: one block at a time')
        block = Block(
            self._index_path(),
            busy_timeout=self.engine._busy_timeout,
            authorizer=self.engine._authorizer,
        )
        view = copy.copy(self)
        view._owner = False
        view._block = block
        view.executor = BlockExecutor(self.executor, block)
        return view

    def _index_path(self) -> Path:
        return self.engine.path / 'index.db'

    def _writing(self, model: type) -> None:
        """Before any write: through a block, not to a hyper table; through the store, not from
        the thread or task holding a block (its lock would wait on itself)."""
        if self._block is not None:
            self._block.check()
            if info_of(model).hyper:
                raise TransactionError(
                    f'{model.__name__} is a hyper table: it cannot join a transaction (each '
                    'chunk is its own file); write it outside the block'
                )
            return
        self._not_holding('a write through the store')

    def _not_holding(self, what: str) -> None:
        """Refuse, at once, what would wait on the lock of a block this thread or task holds."""
        if held(self._index_path()):
            raise TransactionError(
                f'this thread or task holds an open transaction on this store: {what} would '
                'wait on its lock. Write through the block (`tx`), or after it closes'
            )

    @contextmanager
    def _ordinary(self) -> Iterator[sqlite3.Connection]:
        """A write on index.db: a savepoint in the block's transaction, or one of its own."""
        if self._block is not None:
            with self._block.savepoint() as conn:
                yield conn
            return
        with immediate(self.engine._write_index()) as conn:
            yield conn

    # -- writes

    @overload
    def insert[M](self, model: type[M], data: Mapping[str, Any] | msgspec.Struct, /) -> M: ...
    @overload
    def insert[M](self, row: M, /) -> M: ...
    def insert(self, row: Any, data: Any = None, /) -> Any:
        """Insert one row and return it: a model's Struct, or `insert(Task, {...})`.

        `insert(Task, {...})` (or any Struct with the fields named) builds the row: a column left
        out takes the scope's equality on it, else the model's default. A key left as MINT (a
        Hyper row's id, or an ordinary table's `Key[UUID] = MINT`) gets one minted, and the row
        comes back with it. A Hyper row's id is always minted: a row that gives one raises
        TypeError, and a batch with one such row is refused whole. Many rows: `insert_many`.
        """
        if isinstance(row, type):
            return self._insert([self._build(row, _one(row, data))])[0]
        if data is not None or not isinstance(row, msgspec.Struct):
            raise TypeError(_many_hint(row))
        return self._insert([row])[0]

    @overload
    def insert_many[M](
        self,
        model: type[M],
        data: Sequence[Mapping[str, Any] | msgspec.Struct],
        /,
        *,
        unless: Column[Any] | None = None,
    ) -> list[M]: ...
    @overload
    def insert_many[M](
        self, rows: Sequence[M], /, *, unless: Column[Any] | None = None
    ) -> list[M]: ...
    def insert_many(
        self, rows: Any, data: Any = None, /, *, unless: Column[Any] | None = None
    ) -> list[Any]:
        """Insert rows of one model in one transaction; the rows come back in order, minted keys
        filled in. `insert_many(Task, [{...}, ...])` builds each row as `insert` does. An empty
        sequence inserts nothing and returns [].

        `unless=Task.uid` (a hyper table's `Stat` and `Indexed` column, not None) writes only
        the rows whose value there no row of the table holds yet, in any chunk, and the first of
        several in the call that share one; the rows written come back, in order. The key is
        still minted here. A batch that arrives twice writes nothing the second time, and two
        writers that both name the column never both write a value. A scoped store refuses it:
        whether a value is present outside the scope is not the caller's to learn."""
        if isinstance(rows, type):
            return self._insert([self._build(rows, d) for d in _many(data)], unless)
        if data is not None:
            raise TypeError('insert_many() takes a sequence of rows, or a model and a sequence')
        return self._insert(_many(rows), unless)

    def _unless(self, model: type, unless: Column[Any]) -> str:
        """The column insert unless present looks up, refused unless it can serve."""
        column = getattr(unless, 'info', None)
        if column is None or column.model is not model:
            raise TypeError(f'unless= takes a column of {model.__name__}, not {unless!r}')
        if not info_of(model).hyper:
            raise TypeError(f'unless= is for a hyper table: {model.__name__} is not one')
        if not (column.stats and column.indexed) or column.nullable or column.key:
            raise TypeError(
                f'unless={column.qualname}: the column must be Stat and Indexed, and never None '
                '(its bounds keep the lookup to a chunk or two, its index finds the value there)'
            )
        if self._scope_of(model) is not None:
            raise ScopeError(
                f'unless={column.qualname} on a scoped store: whether a value is present '
                "outside the scope is not the caller's to learn"
            )
        return column.name

    def _insert(self, batch: Sequence[Any], unless: Column[Any] | None = None) -> list[Any]:
        if not batch:
            return []
        model = type(batch[0])
        if any(type(row) is not model for row in batch):
            raise TypeError('insert_many() takes rows of one model per call')
        self._writing(model)
        info = info_of(model)
        named = None if unless is None else self._unless(model, unless)
        if info.hyper and any(row.id != MINT for row in batch):  # before anything is written
            raise TypeError(
                f'{model.__name__} is a hyper table: its id is always minted, so a row cannot '
                'give one (leave id out)'
            )
        cols = list(info.columns.values())
        mappings = []
        out = []
        for row in batch:
            values = dict(zip(info.columns, msgspec.structs.astuple(row), strict=True))
            if not info.hyper and info.minted and values[info.key] == MINT:
                values[info.key] = self.engine.new_id()  # an ordinary table's minted key, in order
            values = self._prepare(model, values)
            stored = {c.name: encode(c, values[c.name]) for c in cols}
            if info.hyper and values['id'] == MINT:
                stored['id'] = None
            mappings.append(stored)
            out.append(values)
        if info.hyper:
            check = self._scope_check(model, out)
            ids = self.engine.table(info.table).insert(mappings, check=check, unless=named)
            for values, minted in zip(out, ids or [], strict=True):
                values['id'] = minted
            if named is not None:
                out = [values for values in out if values['id'] is not None]
        else:
            names = list(mappings[0])
            marks = ', '.join('?' * len(names))
            columns_sql = ', '.join(quote(n) for n in names)
            with self._ordinary() as conn:
                conn.executemany(
                    f'INSERT INTO {quote(info.table)} ({columns_sql}) VALUES ({marks})',
                    [tuple(m[n] for n in names) for m in mappings],
                )
        return [model(**values) for values in out]

    def _build(self, model: type, data: Mapping[str, Any] | msgspec.Struct) -> Any:
        """A model row from named values: left-out columns stamped from the scope's equalities,
        else the model's defaults. A left-out column with no default and no equality refuses."""
        info = info_of(model)
        if isinstance(data, msgspec.Struct):
            values = {f: getattr(data, f) for f in data.__struct_fields__}
        elif isinstance(data, Mapping):
            values = dict(data)
        else:
            raise TypeError(f'insert({model.__name__}, ...) takes a mapping or a Struct')
        unknown = set(values) - set(info.columns)
        if unknown:
            raise TypeError(f'{model.__name__} has no column {sorted(unknown)[0]!r}')
        scope = self._scope_of(model)
        stamps = equalities(scope)
        scoped = columns(scope)
        for name, column in info.columns.items():
            if name in values:
                continue
            if name in stamps:
                values[name] = stamps[name]
            elif not column.has_default:
                if name in scoped:
                    raise ScopeError(
                        f'{column.qualname} was left out, and the scope ({scope}) is not an '
                        'equality on it to stamp'
                    )
                raise TypeError(f'{model.__name__}: {name!r} was left out and has no default')
        return model(**values)

    def _prepare(self, model: type, values: dict[str, Any]) -> dict[str, Any]:
        """A row's values before an insert: on a scoped store, stamped and checked."""
        scope = self._scope_of(model)
        if scope is None:
            return values
        info = info_of(model)
        for name, value in equalities(scope).items():
            if values[name] == value:
                continue
            column = info.columns[name]
            if column.has_default and values[name] == _default_of(model, name):
                values[name] = value  # left at its default: stamped
            else:
                raise ScopeError(f'{column.qualname}={values[name]!r} is out of scope ({scope})')
        if info.hyper and values[info.key] == MINT and info.key in columns(scope):
            return values  # checked with its key, minted under the write lock (_scope_check)
        if not holds(scope, values):
            raise ScopeError(f'{model.__name__} row is out of scope ({scope})')
        return values

    def _scope_check(
        self, model: type, rows: list[dict[str, Any]]
    ) -> Callable[[list[Any]], None] | None:
        """For a hyper model scoped on its key: a check of each row with the key minted for it,
        inside the write (a row out of scope writes nothing)."""
        scope = self._scope_of(model)
        info = info_of(model)
        if scope is None or info.key not in columns(scope):
            return None

        def check(ids: list[Any]) -> None:
            for values, minted in zip(rows, ids, strict=True):
                if not holds(scope, {**values, info.key: minted}):
                    raise ScopeError(f'{model.__name__} row is out of scope ({scope})')

        return check

    def set[M](self, model: type[M], key: Any, *assigns: Assign, **values: Any) -> M | None:
        """Update one row by key: `set(Task, k, status='done')`, or `Task.status.to('done')`.

        Returns the updated row, or None if no row has the key (or the scope hides it). A
        change that would take the row out of the scope raises ScopeError and changes nothing.
        """
        self._writing(model)
        info = info_of(model)
        changes = self._assignments(model, assigns, values)
        table = self.engine.table(info.table)
        cols = list(info.columns.values())
        sets = ', '.join(f'{quote(a.info.name)} = ?' for a in changes)
        select = ', '.join(quote(c.name) for c in cols)
        sql = (
            f'UPDATE {quote(info.table)} SET {sets} WHERE {quote(info.key)} = ? RETURNING {select}'
        )
        params = [encode(a.info, a.value) for a in changes]
        key_value = encode(info.key_info, key)
        if not self._may_set(model, key):
            return None
        try:
            with self._ordinary() if not info.hyper else table.update(key) as conn:
                row = conn.execute(sql, [*params, key_value]).fetchone()
                if row is None:
                    return None
                self._check_set(model, dict(zip(info.columns, row, strict=True)))
        except KeyError:
            return None
        except OffloadError:
            if self.scope:  # which chunk holds it is not the caller's to learn
                raise self._away(info.table, []) from None
            raise
        return decoder(model, cols)([row])[0]

    def _may_set(self, model: type, key: Any) -> bool:
        """Whether set() may touch this key: not when the scope hides the row."""
        return self._scope_of(model) is None or self.get(model, key) is not None

    def _check_set(self, model: type, stored: Mapping[str, Any]) -> None:
        """Refuse a change that takes the row out of the scope, inside its transaction."""
        scope = self._scope_of(model)
        if scope is None:
            return
        info = info_of(model)
        row = decoder(model, list(info.columns.values()))([tuple(stored.values())])[0]
        values = dict(zip(info.columns, msgspec.structs.astuple(row), strict=True))
        if not holds(scope, values):
            raise ScopeError(f'this change takes the row out of scope ({scope})')

    def set_where(self, query: Query[Any], *assigns: Assign, **values: Any) -> WriteReport:
        """Set columns on every row a query matches: one transaction per chunk, one after
        another, in the calling thread.

        A chunk with no row to set is not touched. The first failure stops the call: the chunks
        before it stay committed and the report says which. Assignments are constants, so the
        same call again changes only the rows not yet changed and finishes the job. On a scoped
        store only rows in scope change, and a column the scope reads cannot be set.
        """
        model = query.model
        info = info_of(model)
        if query.joined is not None or query.is_aggregate or query.limit_ is not None:
            raise TypeError('set_where() takes a plain where() query')
        self._writing(model)
        changes = self._assignments(model, assigns, values)
        self._check_set_where(model, changes)
        planned = self._plan(query, None, maps=False)
        where, wparams = row_sql(planned.predicate, key=info.key)
        sets = ', '.join(f'{quote(a.info.name)} = ?' for a in changes)
        name = quote(info.table)
        sql = f'UPDATE {name} SET {sets} WHERE {where}'
        params = [*[encode(a.info, a.value) for a in changes], *wparams]
        report = WriteReport()
        for fragment in self._writable(info.table, planned):
            chunk = fragment.chunk
            if chunk is not None:
                probe = replace(
                    fragment,
                    sql=f'SELECT 1 FROM {name} WHERE {where} LIMIT 1',
                    params=tuple(wparams),
                    decode=None,
                )
                if not self.executor.fetch(probe):
                    continue  # nothing to set: the chunk and its replica are left alone
            try:
                if chunk is None:
                    with self._ordinary() as conn:
                        changed = conn.execute(sql, params).rowcount
                else:
                    with self.engine.site.write_chunk(info.table, chunk, guard=True) as conn:
                        changed = conn.execute(sql, params).rowcount
            except Exception as error:  # noqa: BLE001 - reported, not hidden
                report.failed[chunk] = f'{type(error).__name__}: {error}'
                break
            report.rows += changed
            report.chunks.append(chunk)
        return report

    def set_many(
        self, model: type, changes: Mapping[Any, Mapping[str, Any] | Sequence[Assign]]
    ) -> WriteReport:
        """Set each row's own columns, by key: `set_many(Task, {key: {'status': 'done'}, ...})`;
        a key may map to `.to()` assignments instead of a mapping.

        Every row is checked as `set` checks it before anything is written, and every key is
        found before the first write. An ordinary table is one transaction; a hyper table
        commits one chunk at a time, in order, and the first failure stops the call (the chunks
        before it stay committed, and the same call again finishes the job). A key with no row,
        or one the scope hides, is listed in the report's `missing`, and the rest are written.
        On a scoped store a column the scope reads cannot be set.
        """
        self._writing(model)
        info = info_of(model)
        planned: dict[Any, list[Assign]] = {}
        for key, values in changes.items():
            if isinstance(values, Mapping):
                found = self._assignments(model, (), values)
            elif isinstance(values, Sequence) and not isinstance(values, str):
                found = self._assignments(model, values, {})
            else:
                raise TypeError(
                    f'set_many() takes a mapping or assignments for each key, not {values!r}'
                )
            self._check_set_where(model, found)
            planned[key] = found

        def write(conn: sqlite3.Connection, keys: list[Any], scope: tuple[str, list]) -> list:
            where, params = scope
            done = []
            for key in keys:
                assigns = planned[key]
                sets = ', '.join(f'{quote(a.info.name)} = ?' for a in assigns)
                changed = conn.execute(
                    f'UPDATE {quote(info.table)} SET {sets} '
                    f'WHERE {quote(info.key)} = ? AND ({where})',
                    [
                        *(encode(a.info, a.value) for a in assigns),
                        encode(info.key_info, key),
                        *params,
                    ],
                ).rowcount
                if changed:
                    done.append(key)
            return done

        return self._keyed(model, list(planned), write, recount=False)

    def delete(self, model: type, key: Any) -> bool:
        """Delete the row with this key, and say whether a row went. A key with no row, or one
        the scope hides, is not an error. On a hyper table the key finds its chunk, and the
        delete runs there as an ordinary one (a sealed chunk under a claim, as `set` writes). A
        row whose chunk `drop_before` removes while the call runs is no row: False, as `set`
        answers None."""
        try:
            report = self._keyed(model, [key], self._deleter(model), recount=True, raises=True)
        except KeyError:
            # the row's chunk left the index between the find and the write: only drop_before
            # does that, and only to a chunk whose rows are all past its cutoff, so the row is
            # gone. Any other KeyError, with the row still there, is raised as it was.
            if not info_of(model).hyper or self.get(model, key) is not None:
                raise
            return False
        return report.rows == 1

    def delete_many(self, model: type, keys: Iterable[Any]) -> WriteReport:
        """Delete the rows with these keys: one transaction on an ordinary table, one per chunk
        on a hyper table, as `set_many`. A key with no row, or one the scope hides, is listed in
        the report's `missing`."""
        return self._keyed(model, list(keys), self._deleter(model), recount=True)

    def delete_where(self, query: Query[Any], *, all: bool = False) -> WriteReport:
        """Delete every row a plain `where()` query matches (and the scope keeps): one
        transaction per chunk, in order, as `set_where`; a chunk with no such row is not
        touched. A query with no condition deletes every row, so it says so:
        `delete_where(Task.where(), all=True)`. To shed a hyper table's history, `drop_before`
        removes whole chunks, which is far cheaper than deleting their rows."""
        model = query.model
        info = info_of(model)
        if query.joined is not None or query.is_aggregate or query.limit_ is not None:
            raise TypeError('delete_where() takes a plain where() query')
        if query.condition is None and not all:
            raise TypeError(
                'delete_where() with no condition deletes every row: pass all=True to mean it'
            )
        self._writing(model)
        planned = self._plan(query, None, maps=False)
        where, wparams = row_sql(planned.predicate, key=info.key)
        name = quote(info.table)
        report = WriteReport()
        for fragment in self._writable(info.table, planned):
            chunk = fragment.chunk
            if chunk is not None:
                probe = replace(
                    fragment,
                    sql=f'SELECT 1 FROM {name} WHERE {where} LIMIT 1',
                    params=tuple(wparams),
                    decode=None,
                )
                if not self.executor.fetch(probe):
                    continue  # nothing to delete: the chunk and its replica are left alone
            try:
                if chunk is None:
                    with self._ordinary() as conn:
                        gone = conn.execute(f'DELETE FROM {name} WHERE {where}', wparams).rowcount
                else:
                    with self.engine.site.write_chunk(
                        info.table, chunk, guard=True, recount=True
                    ) as conn:
                        gone = conn.execute(f'DELETE FROM {name} WHERE {where}', wparams).rowcount
            except Exception as error:  # noqa: BLE001 - reported, not hidden
                report.failed[chunk] = f'{type(error).__name__}: {error}'
                break
            report.rows += gone
            report.chunks.append(chunk)
        return report

    def _writable(self, table: str, planned: Planned) -> list[Fragment]:
        """A write by condition, over chunks here: refused before it writes anything where a
        row it would change is in an offloaded chunk (the target is asked)."""
        planned.touch()
        fragments = planned.fragments
        away = [f.remote for f in fragments if f.remote is not None]
        if held := [chunk for read in away if read.any() for chunk in read.chunks]:
            raise self._away(table, held)
        return [f for f in fragments if f.remote is None]

    def _away(self, table: str, chunks: list[uuid.UUID]) -> OffloadError:
        if self.scope:
            return OffloadError(
                f'{table!r}: some of these rows are only in the backup target, and cannot be '
                'changed there; nothing was written'
            )
        return offloaded_error(
            table, chunks, 'its rows cannot be changed there; nothing was written'
        )

    def _deleter(
        self, model: type
    ) -> Callable[[sqlite3.Connection, list[Any], tuple[str, list]], list]:
        info = info_of(model)

        def write(conn: sqlite3.Connection, keys: list[Any], scope: tuple[str, list]) -> list:
            where, params = scope
            encoded = {encode(info.key_info, k): k for k in keys}
            gone: list[Any] = []
            batch = list(encoded)
            for start in range(0, len(batch), _IN_BATCH):
                part = batch[start : start + _IN_BATCH]
                marks = ', '.join('?' * len(part))
                gone += [
                    encoded[row[0]]
                    for row in conn.execute(
                        f'DELETE FROM {quote(info.table)} WHERE {quote(info.key)} IN ({marks}) '
                        f'AND ({where}) RETURNING {quote(info.key)}',
                        [*part, *params],
                    ).fetchall()
                ]
            return gone

        return write

    def _keyed(
        self,
        model: type,
        keys: list[Any],
        write: Callable[[sqlite3.Connection, list[Any], tuple[str, list]], list],
        *,
        recount: bool,
        raises: bool = False,
    ) -> WriteReport:
        """Find every key under the scope, group them by chunk, then write: one transaction on
        an ordinary table, one per chunk, in order, on a hyper table. `write` returns the keys
        it changed; a key not found, or whose row went before the write, is `missing`."""
        self._writing(model)
        info = info_of(model)
        given = list(dict.fromkeys(keys))  # in the order given, once each
        report = WriteReport()
        if not given:
            return report
        scope = self._scope_sql(model)
        done: list[Any] = []
        if not info.hyper:
            try:
                with self._ordinary() as conn:
                    stored = self._found(conn, info, given, scope)
                    present = [k for k in given if encode(info.key_info, k) in stored]
                    done = write(conn, present, scope) if present else []
            except Exception as error:
                if raises:
                    raise
                report.failed[None] = f'{type(error).__name__}: {error}'
                return report
            written = set(done)
            report.rows, report.chunks = len(done), [None]
            report.missing = [k for k in given if k not in written]
            return report
        located = self._locate(model, info, given, scope)
        for chunk, here in located.items():
            assert chunk is not None  # a hyper table's fragments name their chunk
            try:
                with self.engine.site.write_chunk(
                    info.table, chunk, guard=True, recount=recount
                ) as conn:
                    changed = write(conn, here, scope)
            except Exception as error:
                if raises:
                    raise
                report.failed[chunk] = f'{type(error).__name__}: {error}'
                break
            done += changed
            report.rows += len(changed)
            report.chunks.append(chunk)
        found = {k for here in located.values() for k in here}
        reached = {k for chunk in report.chunks for k in located[chunk]}
        written = set(done)
        # missing: never found, or found in a chunk written but gone before the write; a key in
        # a chunk the call did not reach (after a failure) is neither written nor missing
        report.missing = [k for k in given if k not in found or (k in reached and k not in written)]
        return report

    def _scope_sql(self, model: type) -> tuple[str, list[Any]]:
        """The scope as row SQL, ANDed into every keyed write ('1' when unscoped)."""
        scope = self._scope_of(model)
        if scope is None:
            return '1', []
        where, params = row_sql(scope, key=info_of(model).key)
        return where, list(params)

    def _found(
        self,
        conn: sqlite3.Connection,
        info: ModelInfo,
        keys: list[Any],
        scope: tuple[str, list],
    ) -> frozenset[Any]:
        """The stored keys among `keys` that have a row the scope keeps, read on `conn`."""
        where, params = scope
        found: list[Any] = []
        encoded = [encode(info.key_info, k) for k in keys]
        for start in range(0, len(encoded), _IN_BATCH):
            part = encoded[start : start + _IN_BATCH]
            marks = ', '.join('?' * len(part))
            found += [
                row[0]
                for row in conn.execute(
                    f'SELECT {quote(info.key)} FROM {quote(info.table)} '
                    f'WHERE {quote(info.key)} IN ({marks}) AND ({where})',
                    [*part, *params],
                )
            ]
        return frozenset(found)

    def _locate(
        self, model: type, info: ModelInfo, keys: list[Any], scope: tuple[str, list]
    ) -> dict[uuid.UUID | None, list[Any]]:
        """The chunk of each key's row (under the scope), keys in the order given, chunks in
        key order. A key with no row is in none."""
        where, params = scope
        key_col: Column[Any] = info.expressions[info.key]
        by_encoded = {encode(info.key_info, k): k for k in keys}
        located: dict[uuid.UUID | None, list[Any]] = {}
        for start in range(0, len(keys), _IN_BATCH):
            part = keys[start : start + _IN_BATCH]
            planned = self.plan(Query(model).where(key_col.isin(part)))
            encoded = [encode(info.key_info, k) for k in part]
            marks = ', '.join('?' * len(encoded))
            sql = (
                f'SELECT {quote(info.key)} FROM {quote(info.table)} '
                f'WHERE {quote(info.key)} IN ({marks}) AND ({where})'
            )
            away = [f.remote for f in planned.fragments if f.remote is not None]
            left = set(encoded)
            for fragment in planned.fragments:
                if fragment.remote is not None:
                    continue
                probe = replace(fragment, sql=sql, params=(*encoded, *params), decode=None)
                for (stored,) in self.executor.fetch(probe):
                    located.setdefault(fragment.chunk, []).append(by_encoded[stored])
                    left.discard(stored)
            if left:
                planned.touch()
            if left and away:  # a key found nowhere here: ask the target, before any write
                engine_info = self.engine.site.info(info.table)
                refs = [ref for read in away for ref in read.refs]
                if held := self.engine.site.remote.holding(
                    engine_info, refs, sorted(left), also=away[0].where, named=not self.scope
                ):
                    raise self._away(info.table, held)
        order = {k: i for i, k in enumerate(keys)}
        return {
            chunk: sorted(here, key=order.__getitem__)
            for chunk, here in sorted(located.items(), key=lambda item: item[0] or uuid.UUID(int=0))
        }

    def _check_set_where(self, model: type, changes: Sequence[Assign]) -> None:
        """Refuse a bulk change to a column the scope reads, before it starts."""
        scoped = columns(self._scope_of(model))
        for change in changes:
            if change.info.name in scoped:
                raise ScopeError(
                    f'set_where() cannot change a scoped column ({change.info.qualname})'
                )

    def _assignments(
        self, model: type, assigns: Iterable[Assign], values: Mapping[str, Any]
    ) -> list[Assign]:
        info = info_of(model)
        out = list(assigns)
        for name, value in values.items():
            if name not in info.columns:
                raise TypeError(f'{model.__name__} has no column {name!r}')
            out.append(info.expressions[name].to(value))
        for change in out:
            if not isinstance(change, Assign):
                raise TypeError(f'not an assignment: {change!r} (use Task.status.to(...))')
            if change.info.model is not model:
                raise TypeError(f'{change.info.qualname} is not a column of {model.__name__}')
            if change.info.key:
                raise TypeError('set() cannot change a key')
        if not out:
            raise TypeError('set() needs at least one column')
        return out

    # -- the hatch

    @overload
    def duck(self, template: Template) -> list[tuple[Any, ...]]: ...
    @overload
    def duck[R](self, template: Template, *, into: type[R]) -> list[R]: ...
    def duck(self, template: Template, *, into: type | None = None) -> list[Any]:
        """Raw DuckDB SQL as a t-string over pruned, scoped views (see hypersqlite.hatch).

        A scoped store refuses unless made with `scoped_duck_rows`, and refuses past it.
        """
        from hypersqlite.hatch import run

        self._not_a_block('duck()')
        self._not_holding('duck()')
        return run(self, template, into)

    def _not_a_block(self, what: str) -> None:
        if self._block is not None:
            raise TransactionError(f'a transaction has no {what}: use the store')

    # -- async

    @property
    def aio(self) -> AsyncStore:
        """The same store, awaitable, with the same names."""
        from hypersqlite.aio import Store as AsyncStore

        self._not_a_block('aio')
        return AsyncStore(self)

    # -- upkeep

    def maintain(self, *, keep_lease: bool = False) -> dict[str, Any] | None:
        """One maintenance pass over every hyper table, under the maintenance lease (None: another
        process holds it): rotate what is due, seal what grace allows, build the replicas
        `columnar_after` makes due, delete files whose grace has passed. Run it from a timer or
        cron (`db maintain`), or call it here."""
        self._not_a_block('maintain()')
        self._not_holding('maintain()')
        return self.engine.maintain(keep_lease=keep_lease)

    def set_auto_maintain(self, on: bool, *, every: str | float | timedelta | None = None) -> None:
        """Turn the store's automatic maintenance on (the default) or off, for every process
        that opens it, and set the least time between passes (`every`, default 60 s). Off,
        `db maintain` from cron or `maintain()` takes it over; rotation stays on the insert path.
        A scoped store refuses it."""
        self._not_a_block('set_auto_maintain()')
        self._not_holding('set_auto_maintain()')
        if self.scope:
            raise ScopeError('set_auto_maintain() on a scoped store: the switch is the whole store')
        self.engine.set_auto_maintain(on, every=every)

    def auto_maintain(self) -> dict[str, Any]:
        """The store's automatic maintenance: `on`, `every` (seconds), `due` (when the next pass
        may start), `error` (what the last pass could not do), `off_here` (why this process
        starts none, or None) and `running`."""
        return self.engine.auto_maintain()

    def backup(
        self, target: Target | str | os.PathLike[str], *, replicas: bool = True
    ) -> BackupReport | None:
        """One backup of the site to a target: a directory by its path, or a
        `hypersqlite.backup.Target` such as `S3` (see hypersqlite.backup). Sealed, clean chunks
        the last backup holds are named again, not copied. None while another backup of this
        site holds its lease. `replicas=False` leaves the Parquet replicas out. A scoped store
        refuses: a backup holds every row."""
        self._not_a_block('backup()')
        self._not_holding('backup()')
        if self.scope:
            raise ScopeError('a scoped store does not back up: a backup holds every row')
        return self.engine.backup(target, replicas=replicas)

    def offload(
        self, target: Target | str | os.PathLike[str], model: type | None = None
    ) -> OffloadReport | None:
        """Offload every sealed chunk past its table's `offload_after` (of one model, or all)
        that the target is proven to hold: its rows are then only there, read through DuckDB,
        and take no write until `restore_chunk`. Back up first. None while a backup of this site
        runs. A scoped store refuses it."""
        self._whole('offload()')
        table = None if model is None else info_of(model).table
        return self.engine.offload(target, table)

    def restore_chunk(
        self,
        model: type,
        chunk: uuid.UUID | str,
        target: Target | str | os.PathLike[str] | None = None,
    ) -> bool | None:
        """Bring one offloaded chunk's file back from the target, to be read and written here.
        True once it is local, None while a backup of this site runs. A scoped store refuses
        it."""
        self._whole('restore_chunk()')
        return self.engine.restore_chunk(info_of(model).table, chunk, target)

    def retarget(
        self, target: Target | str | os.PathLike[str], *, full: bool = False
    ) -> RetargetReport | None:
        """Record where the target that holds the offloaded chunks is now, after the operator
        moved it: only once every offloaded chunk's objects are listed there at their sizes, and
        with `full` read whole and checked too, as they should be before the old ones go. Copies
        nothing. None while a backup of this site runs. A scoped store refuses it."""
        self._whole('retarget()')
        return self.engine.retarget(target, full=full)

    def _whole(self, call: str) -> None:
        """Refuse a call on the whole store inside a block, or from a scoped store."""
        self._not_a_block(call)
        self._not_holding(call)
        if self.scope:
            raise ScopeError(f'{call} on a scoped store: it is a call on the whole store')

    # -- lifetime

    def close(self) -> None:
        """Close the pool, every read connection and the engine (a scoped store: nothing)."""
        self._not_a_block('close()')
        self._not_holding('close()')
        if self._owner:
            self.executor.close()
            self.engine.close()

    def __enter__(self) -> Store:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


def _default_of(model: type, name: str) -> Any:
    """A field's default value (msgspec.NODEFAULT when it has none, or a factory makes it)."""
    fields = model.__struct_fields__  # type: ignore[attr-defined]
    given = model.__struct_defaults__  # type: ignore[attr-defined]
    offset = len(fields) - len(given)
    i = fields.index(name)
    return given[i - offset] if i >= offset else msgspec.NODEFAULT


def _one(model: type, data: Any) -> Any:
    """The one row `insert(Model, data)` takes: a mapping or a Struct, never a sequence."""
    if isinstance(data, Mapping | msgspec.Struct):
        return data
    raise TypeError(_many_hint(data, model))


def _many(rows: Any) -> list[Any]:
    """The rows `insert_many` takes: a sequence (or any iterable) of rows, never one row."""
    if isinstance(rows, Mapping | msgspec.Struct) or not isinstance(rows, Iterable):
        raise TypeError('insert_many() takes a sequence of rows; one row: insert()')
    return list(rows)


def _many_hint(value: Any, model: type | None = None) -> str:
    what = f'insert({model.__name__}, ...)' if model is not None else 'insert()'
    return f'{what} takes one row, not {type(value).__name__}; for many rows, use insert_many()'
