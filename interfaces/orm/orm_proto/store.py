# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

# Prototype, not the API: the ORM exploration round (interfaces/orm/README.md).

"""The store: runs queries, and writes rows, on the engine.

    db = Store(path, Host, Task)                       # creates what is missing
    db.insert(Task(owner='ada', status='queued'))      # the row back, its id minted
    db.get(Task, key)                                  # Task | None
    db.all(Task.where(Task.status == 'failed').newest(100))
    db.set(Task, key, status='completed')              # the updated row, or None if no such row
    db.scoped(Task.owner == 'ada')                     # the same store, narrowed

`db.aio` is the same store with the same names, awaitable (`orm_proto.aio.Store` in a route).
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from string.templatelib import Template
from typing import Any, overload

import msgspec

import hypersqlite.tables
from hypersqlite.catalog import quote
from hypersqlite.ids import as_blob
from hypersqlite.predicate import And, Atom, Not, Or, Pred
from orm_proto.execute import Executor, Fragment
from orm_proto.expr import Assign, Column, Where, resolve
from orm_proto.model import MINT, ColumnInfo, info_of
from orm_proto.plan import Planned, decoder, plan
from orm_proto.query import Query

__all__ = ['Store', 'AsyncStore', 'ScopeError', 'SetReport']


class ScopeError(PermissionError):
    """A write that would put a row outside the store's scope."""


@dataclass
class SetReport:
    """What a bulk set did: chunks committed, rows changed, and the chunks that failed."""

    rows: int = 0
    chunks: list[uuid.UUID | None] = field(default_factory=list)
    failed: dict[uuid.UUID | None, str] = field(default_factory=dict)

    @property
    def complete(self) -> bool:
        return not self.failed


def _encode(info: ColumnInfo, value: Any) -> Any:
    if value is None:
        return None
    if info.python is uuid.UUID:
        return value.bytes
    if info.python is datetime:
        return value.isoformat()
    return value


def _holds(pred: Pred | None, row: Mapping[str, Any]) -> bool:
    """Evaluate a predicate on one row's stored values, as SQLite would (NULL is not true)."""
    match pred:
        case None:
            return True
        case And(items):
            return all(_holds(item, row) for item in items)
        case Or(items):
            return any(_holds(item, row) for item in items)
        case Not(item):
            return not _holds(item, row)  # scopes hold no NULL comparisons under NOT here
        case Atom(column, op, values):
            v = row[column]
            vals = [as_blob(x) if isinstance(x, uuid.UUID) else x for x in values]
            v = as_blob(v) if isinstance(v, uuid.UUID) else v
            if op == 'is null':
                return v is None
            if op == 'is not null':
                return v is not None
            if v is None:
                return False
            match op:
                case '=':
                    return v == vals[0]
                case '!=':
                    return v != vals[0]
                case '<':
                    return v < vals[0]
                case '<=':
                    return v <= vals[0]
                case '>':
                    return v > vals[0]
                case '>=':
                    return v >= vals[0]
                case 'between':
                    return vals[0] <= v <= vals[1]
                case 'not between':
                    return not vals[0] <= v <= vals[1]
                case 'in':
                    return v in vals
                case 'not in':
                    return v not in vals
    raise TypeError(f'cannot evaluate {pred!r}')


def _equalities(pred: Pred | None) -> dict[str, Any]:
    """column = value atoms ANDed at the top of a scope: what an insert is stamped with."""
    match pred:
        case Atom(column, '=', (value,)):
            return {column: value}
        case And(items):
            out: dict[str, Any] = {}
            for item in items:
                out.update(_equalities(item))
            return out
    return {}


class Store:
    """A HyperSQLite site seen through models."""

    engine: hypersqlite.tables.Store
    executor: Executor
    models: list[type]

    def __init__(
        self,
        path: str | Path,
        *models: type,
        clock: Callable[[], datetime] | None = None,
        workers: int = 4,
        test_mode: bool | None = None,
        _parent: Store | None = None,
        _scope: tuple[Where, ...] = (),
    ) -> None:
        if _parent is not None:
            self.engine, self.executor, self.models = (
                _parent.engine,
                _parent.executor,
                _parent.models,
            )
            self._owner = False
        else:
            self.engine = hypersqlite.tables.Store(path, clock=clock, test_mode=test_mode)
            self.executor = Executor(workers)
            self.models = []
            self._owner = True
        self.scope = _scope
        for model in models:
            self.create(model)

    # -- schema

    def create(self, model: type) -> None:
        """Create the model's table if missing (STRICT, from its fields) and make it hyper."""
        info = info_of(model)
        if model not in self.models:
            self.models.append(model)
        if info.table in self.engine.tables():
            return
        for statement in info.ddl():
            self.engine.index.execute(statement)
        if info.hyper:
            p = info.policy
            extra = {k: p[k] for k in ('grace', 'columnar_after', 'id_tolerance') if k in p}
            self.engine.table(info.table).make_hyper(p['rotate'], stats=info.stats, **extra)

    # -- scope

    def scoped(self, *conditions: Where) -> Store:
        """The same store with conditions ANDed into every read and checked on every write.

        A condition on a model narrows that model only. Equalities at its top stamp inserts.
        """
        for condition in conditions:
            if len(condition.models) != 1:
                raise TypeError("a scope condition holds one model's columns")
        return Store('', _parent=self, _scope=(*self.scope, *conditions))

    def _scope_of(self, model: type) -> Pred | None:
        parts = [s.pred for s in self.scope if s.models == {model}]
        if not parts:
            return None
        return resolve(parts[0] if len(parts) == 1 else And(tuple(parts)), self.engine.clock())

    # -- reads

    def plan(self, query: Query[Any], *, engine: str | None = None) -> Planned:
        return plan(self, query, engine=engine)

    def all[R](self, query: Query[R], *, engine: str | None = None) -> list[R]:
        """Every row the query yields, typed as its row type."""
        return self.plan(query, engine=engine).run()

    def first[R](self, query: Query[R]) -> R | None:
        rows = self.all(query.limit(1) if query.limit_ is None else query)
        return rows[0] if rows else None

    def explain(self, query: Query[Any]) -> str:
        return self.plan(query).explain()

    def get[M](self, model: type[M], key: Any) -> M | None:
        """The row with this key, or None (also None when the scope hides it)."""
        info = info_of(model)
        key_col: Column[Any] = info.expressions[info.key]
        planned = self.plan(Query(model).where(key_col == key).limit(1))
        if planned.route != 'sqlite':
            return (planned.run() or [None])[0]
        frags: Sequence[Fragment] = sorted(
            planned.fragments, key=lambda f: f.chunk or uuid.UUID(int=0), reverse=True
        )
        row = self.executor.first(frags)
        if row is None:
            return None
        return decoder(model, list(info.columns.values()))([row])[0]

    # -- writes

    @overload
    def insert[M](self, rows: Sequence[M]) -> list[M]: ...
    @overload
    def insert[M](self, rows: M) -> M: ...
    def insert(self, rows: Any) -> Any:
        """Insert one row or a list of rows of one model, in one transaction.

        A Hyper row whose id is MINT gets one minted; the rows come back with their ids.
        """
        single = isinstance(rows, msgspec.Struct)
        batch = [rows] if single else list(rows)
        if not batch:
            return []
        model = type(batch[0])
        if any(type(row) is not model for row in batch):
            raise TypeError('insert() takes rows of one model per call')
        info = info_of(model)
        scope = self._scope_of(model)
        stamps = _equalities(scope)
        cols = list(info.columns.values())
        mappings = []
        out = []
        for row in batch:
            values = dict(zip(info.columns, msgspec.structs.astuple(row), strict=True))
            for name, value in stamps.items():
                if values[name] != value:
                    defaulted = info.columns[name].has_default and values[name] is _default_of(
                        model, name
                    )
                    if not defaulted:
                        raise ScopeError(
                            f'{info.columns[name].qualname}={values[name]!r} is out of scope'
                        )
                    values[name] = value
            if scope is not None and not _holds(scope, values):
                raise ScopeError(f'{model.__name__} row is out of scope: {scope}')
            stored = {c.name: _encode(c, values[c.name]) for c in cols}
            if info.hyper and values['id'] == MINT:
                stored['id'] = None
            mappings.append(stored)
            out.append(values)
        ids = self.engine.table(info.table).insert(mappings)
        if ids is not None:
            for values, minted in zip(out, ids, strict=True):
                values['id'] = minted
        made = [model(**values) for values in out]
        return made[0] if single else made

    def set[M](self, model: type[M], key: Any, *assigns: Assign, **values: Any) -> M | None:
        """Update one row by key: `set(Task, k, status='done')`, or typed: `Task.status.to('done')`.

        Returns the updated row, or None if no row has the key (or the scope hides it). A
        change that would take the row out of the scope raises ScopeError and changes nothing.
        """
        info = info_of(model)
        changes = self._assignments(model, assigns, values)
        scope = self._scope_of(model)
        table = self.engine.table(info.table)
        cols = list(info.columns.values())
        sets = ', '.join(f'{quote(a.info.name)} = ?' for a in changes)
        select = ', '.join(quote(c.name) for c in cols)
        sql = (
            f'UPDATE {quote(info.table)} SET {sets} WHERE {quote(info.key)} = ? RETURNING {select}'
        )
        params = [_encode(a.info, a.value) for a in changes]
        key_value = key.bytes if isinstance(key, uuid.UUID) else key
        if scope is not None:
            current = self.get(model, key)  # None when hidden by the scope
            if current is None:
                return None
        try:
            with table.update(key) as conn:
                row = conn.execute(sql, [*params, key_value]).fetchone()
                if row is None:
                    return None
                if scope is not None:
                    stored = dict(zip(info.columns, row, strict=True))
                    if not _holds(scope, stored):
                        raise ScopeError(f'this change takes the row out of scope: {scope}')
        except KeyError:
            return None
        return decoder(model, cols)([row])[0]

    def set_where(self, query: Query[Any], *assigns: Assign, **values: Any) -> SetReport:
        """Set columns on every row a query matches, one transaction per chunk, in parallel.

        A crash or error part-way leaves some chunks committed and the rest unchanged; the
        report says which. Assignments are constants, so running the same call again is
        safe: it changes the rows not yet changed and leaves the rest as they are.
        """
        model = query.model
        info = info_of(model)
        if query.joined is not None or query.is_aggregate or query.limit_ is not None:
            raise TypeError('set_where() takes a plain where() query')
        changes = self._assignments(model, assigns, values)
        scope = self._scope_of(model)
        for change in changes:
            if scope is not None and change.info.name in _columns(scope):
                raise ScopeError(
                    f'set_where() cannot change a scoped column ({change.info.qualname})'
                )
        planned = self.plan(query)
        pred = planned.predicate
        from hypersqlite.predicate import row_sql

        where, wparams = row_sql(pred, key=info.key)
        sets = ', '.join(f'{quote(a.info.name)} = ?' for a in changes)
        sql = f'UPDATE {quote(info.table)} SET {sets} WHERE {where}'
        params = [*[_encode(a.info, a.value) for a in changes], *wparams]
        report = SetReport()
        table = self.engine.table(info.table)

        def one(chunk: uuid.UUID | None) -> int:
            if chunk is None:
                with table.batch() as conn:
                    return conn.execute(sql, params).rowcount
            with self.engine.site.write_chunk(info.table, chunk, guard=True) as conn:
                return conn.execute(sql, params).rowcount

        chunks = [f.chunk for f in planned.fragments]
        with ThreadPoolExecutor(max(1, min(self.executor.workers, len(chunks) or 1))) as pool:
            futures = {chunk: pool.submit(one, chunk) for chunk in chunks}
            for chunk, future in futures.items():
                try:
                    report.rows += future.result()
                    report.chunks.append(chunk)
                except Exception as error:  # noqa: BLE001 - reported, not hidden
                    report.failed[chunk] = f'{type(error).__name__}: {error}'
        return report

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
        """Raw DuckDB SQL as a t-string over pruned, scoped views (orm_proto.hatch)."""
        from orm_proto.hatch import run

        return run(self, template, into)

    # -- async

    @property
    def aio(self) -> AsyncStore:
        return AsyncStore(self)

    # -- lifetime

    def close(self) -> None:
        if self._owner:
            self.executor.close()
            self.engine.close()

    def __enter__(self) -> Store:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


def _default_of(model: type, name: str) -> Any:
    fields = model.__struct_fields__  # type: ignore[attr-defined]
    given = model.__struct_defaults__  # type: ignore[attr-defined]
    offset = len(fields) - len(given)
    i = fields.index(name)
    return given[i - offset] if i >= offset else msgspec.NODEFAULT


def _columns(pred: Pred) -> set[str]:
    match pred:
        case Atom(column, _, _):
            return {column}
        case And(items) | Or(items):
            return set().union(*(_columns(item) for item in items))
        case Not(item):
            return _columns(item)
    return set()


class AsyncStore:
    """The same store, awaitable: each call runs in a thread and fans out on the chunk pool."""

    def __init__(self, store: Store) -> None:
        self.sync = store

    async def _run(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, lambda: fn(*args, **kwargs))

    async def all[R](self, query: Query[R]) -> list[R]:
        return await self._run(self.sync.all, query)

    async def first[R](self, query: Query[R]) -> R | None:
        return await self._run(self.sync.first, query)

    async def get[M](self, model: type[M], key: Any) -> M | None:
        return await self._run(self.sync.get, model, key)

    @overload
    async def insert[M](self, rows: Sequence[M]) -> list[M]: ...
    @overload
    async def insert[M](self, rows: M) -> M: ...
    async def insert(self, rows: Any) -> Any:
        return await self._run(self.sync.insert, rows)

    async def set[M](self, model: type[M], key: Any, *assigns: Assign, **values: Any) -> M | None:
        return await self._run(self.sync.set, model, key, *assigns, **values)

    async def set_where(self, query: Query[Any], *assigns: Assign, **values: Any) -> SetReport:
        return await self._run(self.sync.set_where, query, *assigns, **values)

    @overload
    async def duck(self, template: Template) -> list[tuple[Any, ...]]: ...
    @overload
    async def duck[R](self, template: Template, *, into: type[R]) -> list[R]: ...
    async def duck(self, template: Template, *, into: type | None = None) -> list[Any]:
        from orm_proto.hatch import run

        return await self._run(run, self.sync, template, into)

    def scoped(self, *conditions: Where) -> AsyncStore:
        return AsyncStore(self.sync.scoped(*conditions))
