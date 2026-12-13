# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The store: models in, typed rows out, on the engine beneath.

    db = Store('data/site', Host, Task)               # creates what is missing
    db.insert(Task(owner='ada', status='queued'))     # the row back, its id minted
    db.get(Task, key)                                 # Task | None
    db.all(Task.where(Task.status == 'failed').newest(100))
    db.set(Task, key, status='completed')             # the updated row, or None
    db.set_where(Task.where(Task.status == 'queued'), status='cancelled')

Reads, lookups and writes run in the calling thread. The pool (`workers`, at most) runs only the
per-chunk partials of an aggregate whose plan keeps two or more chunks averaging `parallel_rows`
rows. A distributive aggregate over sealed chunks with fresh replicas holding more than
`duck_rows + duck_rows_per_chunk × chunks` rows runs in DuckDB, its threads capped at `workers`.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, overload

import msgspec

from hypersqlite import tables
from hypersqlite.catalog import quote
from hypersqlite.execute import CONNECTIONS, PARALLEL_ROWS, WORKERS, Executor, Fragment
from hypersqlite.expr import Assign, Column, Where
from hypersqlite.model import MINT, ColumnInfo, info_of
from hypersqlite.planner import Planned, decoder, plan
from hypersqlite.predicate import row_sql
from hypersqlite.query import Query

__all__ = ['Store', 'SetReport', 'DUCK_ROWS', 'DUCK_ROWS_PER_CHUNK']

DUCK_ROWS = 250_000  # the routing rule's fixed part (E21)
DUCK_ROWS_PER_CHUNK = 0  # and its part per chunk kept (E21: past the connection bound, a SQLite
# chunk costs as much as a DuckDB file, so the two per-chunk costs cancel)


@dataclass
class SetReport:
    """What a bulk set did: rows changed, chunks committed, and the chunk that failed.

    Chunks commit one after another, each in its own transaction; the first failure stops the
    call. Assignments are constants, so running the same call again finishes the job.
    """

    rows: int = 0
    chunks: list[uuid.UUID | None] = field(default_factory=list)
    failed: dict[uuid.UUID | None, str] = field(default_factory=dict)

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
        return value.isoformat()
    return value


class Store:
    """A HyperSQLite site, seen through models."""

    engine: tables.Store
    executor: Executor
    models: list[type]
    scope: tuple[Where, ...]
    duck_rows: int | None
    duck_rows_per_chunk: int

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
        test_mode: bool | None = None,
    ) -> None:
        """Open (or create) the site at `path`, and create each model's table if missing.

        `workers` is the most threads a query may use: the pool for partial aggregates, which
        runs when a plan keeps two or more chunks averaging `parallel_rows` rows, and DuckDB's
        own threads. A distributive aggregate runs in DuckDB when every chunk it keeps is sealed
        with a fresh replica and their rows exceed `duck_rows + duck_rows_per_chunk × chunks`
        (`duck_rows=None`: never). `connections` bounds the read connections each thread keeps
        open. `test_mode` (default: `HYPERSQLITE_TEST_MODE`)
        turns pruning off, so every chunk is read: a check that pruning never drops a row.
        """
        self.engine = tables.Store(path, clock=clock, test_mode=test_mode)
        self.executor = Executor(workers, parallel_rows=parallel_rows, connections=connections)
        self.duck_rows, self.duck_rows_per_chunk = duck_rows, duck_rows_per_chunk
        self.models = []
        self.scope = ()
        try:
            for model in models:
                self.create(model)
        except BaseException:
            self.close()
            raise

    # -- schema

    def create(self, model: type) -> None:
        """Create the model's table if missing (STRICT, from its fields); a Hyper is chunked."""
        info = info_of(model)
        if model not in self.models:
            self.models.append(model)
        if info.table in self.engine.tables():
            return
        for statement in info.ddl():
            self.engine.index.execute(statement)
        if info.hyper:
            policy = info.policy
            extra = {
                k: policy[k] for k in ('grace', 'columnar_after', 'id_tolerance') if k in policy
            }
            self.engine.table(info.table).make_hyper(policy['rotate'], stats=info.stats, **extra)

    # -- reads

    def plan(self, query: Query[Any], *, engine: str | None = None) -> Planned:
        """The plan for a query, without running it (`engine='duckdb'` forces that route)."""
        return plan(self, query, engine=engine)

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
        """The row with this key, or None."""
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
        """Insert one row, or a list of rows of one model, in one transaction.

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
        cols = list(info.columns.values())
        mappings = []
        out = []
        for row in batch:
            values = self._prepare(
                model, dict(zip(info.columns, msgspec.structs.astuple(row), strict=True))
            )
            stored = {c.name: encode(c, values[c.name]) for c in cols}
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

    def _prepare(self, model: type, values: dict[str, Any]) -> dict[str, Any]:
        """A row's values before an insert (the scope stamps and checks them, phase 2)."""
        return values

    def set[M](self, model: type[M], key: Any, *assigns: Assign, **values: Any) -> M | None:
        """Update one row by key: `set(Task, k, status='done')`, or `Task.status.to('done')`.

        Returns the updated row, or None if no row has the key.
        """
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
            with table.update(key) as conn:
                row = conn.execute(sql, [*params, key_value]).fetchone()
                if row is None:
                    return None
                self._check_set(model, dict(zip(info.columns, row, strict=True)))
        except KeyError:
            return None
        return decoder(model, cols)([row])[0]

    def _may_set(self, model: type, key: Any) -> bool:
        """Whether set() may touch this key (the scope hides rows, phase 2)."""
        return True

    def _check_set(self, model: type, stored: Mapping[str, Any]) -> None:
        """Refuse a change, inside its transaction (the scope, phase 2)."""

    def set_where(self, query: Query[Any], *assigns: Assign, **values: Any) -> SetReport:
        """Set columns on every row a query matches: one transaction per chunk, one after
        another, in the calling thread.

        The first failure stops the call: the chunks before it stay committed and the report
        says which. Assignments are constants, so the same call again changes only the rows
        not yet changed and finishes the job.
        """
        model = query.model
        info = info_of(model)
        if query.joined is not None or query.is_aggregate or query.limit_ is not None:
            raise TypeError('set_where() takes a plain where() query')
        changes = self._assignments(model, assigns, values)
        self._check_set_where(model, changes)
        planned = self.plan(query)
        where, wparams = row_sql(planned.predicate, key=info.key)
        sets = ', '.join(f'{quote(a.info.name)} = ?' for a in changes)
        sql = f'UPDATE {quote(info.table)} SET {sets} WHERE {where}'
        params = [*[encode(a.info, a.value) for a in changes], *wparams]
        table = self.engine.table(info.table)
        report = SetReport()
        for fragment in planned.fragments:
            chunk = fragment.chunk
            try:
                if chunk is None:
                    with table.batch() as conn:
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

    def _check_set_where(self, model: type, changes: Sequence[Assign]) -> None:
        """Refuse a bulk change before it starts (the scope, phase 2)."""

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

    # -- upkeep

    def maintain(self, *, keep_lease: bool = False) -> dict[str, Any] | None:
        """One maintenance pass over every hyper table, under the maintenance lease (None: another
        process holds it): rotate what is due, seal what grace allows, build the replicas
        `columnar_after` makes due, delete files whose grace has passed. Run it from a timer or
        cron (`db maintain`), or call it here."""
        return self.engine.maintain(keep_lease=keep_lease)

    # -- lifetime

    def close(self) -> None:
        """Close the pool, every read connection and the engine."""
        self.executor.close()
        self.engine.close()

    def __enter__(self) -> Store:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
