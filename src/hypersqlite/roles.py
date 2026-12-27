# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Roles: what a verified identity may read and change, held by the application, not the token.

    roles = Roles(
        owner=Role({Task: See(where=lambda who: Task.owner == who.sub,
                              update={Task.status, Task.duration},
                              insert={Task.status, Task.duration})}),
        analyst=Role({Task: See(columns={Task.id, Task.status, Task.duration},
                                where=Task.id.since('90d'))},
                     budget=Budget(chunks=2_000)),
        default='owner',
    )
    view = db.as_role('owner', Who(iss='tasks', sub='ada'))   # in-process, no HTTP
    view.all(Task.where(Task.status == 'failed').newest(10))

- Roles are code. Membership is data: a table in index.db keyed by issuer and subject, naming the
  roles each identity holds (`db.members`, the `role` command).
- A role maps each model it may touch to one `See`; a model it does not name is invisible to it.
- `See()` is every column and row, read only. `columns=` narrows what can be read (the key is
  always read). `where=` is a condition, or a function from the identity to one: ANDed into every
  read and checked on every write (a scope). `update=` names the columns the role may set, and
  `insert=` the columns it may give when it inserts (any other column takes the scope's
  equality or the model's default); both are empty by default. `delete=True` lets it delete
  rows in its scope.
- A role whose scope reads a column other than the key inserts only with a key the library
  mints (`Key[UUID] = MINT`), and may not give the key: a key it chose could meet a row it
  cannot see, and the refusal would tell it that row exists.
- A hidden column leaves the caller's grammar: no condition, order, group or aggregate on it,
  and rows come back as the role's projection of the model (a Struct with only what it reads).
- A budget refuses, before it runs, a plan that keeps more chunks, rows or bytes than allowed.
- A role with a row scope on a model (its own, or the store's it was made from) gets a bulk
  write's report on that model as a `RoleReport`: rows, missing keys and a failure by its
  position, with no chunk id, since a chunk's id can tell a key it cannot see.
"""

from __future__ import annotations

import copy
import sqlite3
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

import msgspec

from hypersqlite.errors import ScopeError
from hypersqlite.expr import Agg, Assign, Column, Where
from hypersqlite.model import ColumnInfo, info_of
from hypersqlite.predicate import Pred
from hypersqlite.query import Query
from hypersqlite.scope import columns as pred_columns
from hypersqlite.scope import equalities

if TYPE_CHECKING:
    from hypersqlite.planner import Planned
    from hypersqlite.store import Store, WriteReport

__all__ = [
    'Who',
    'See',
    'Role',
    'Roles',
    'Budget',
    'BudgetError',
    'Members',
    'RoleStore',
    'RolePlan',
    'RoleReport',
    'projection',
]


class BudgetError(ScopeError):
    """A plan larger than the role's budget allows: refused before it runs."""


class Who(msgspec.Struct, frozen=True, kw_only=True):
    """A verified identity: the issuer and subject of its token, and the token's other claims."""

    iss: str
    sub: str
    claims: dict[str, Any] = msgspec.field(default_factory=dict)


type Condition = Where | Callable[[Who], Where] | None


@dataclass(frozen=True)
class See:
    """What a role reads and changes in one model (see the module docstring)."""

    columns: frozenset[Column[Any]] | None = None
    where: Condition = None
    update: frozenset[Column[Any]] = frozenset()
    insert: frozenset[Column[Any]] = frozenset()
    delete: bool = False

    def __init__(
        self,
        *,
        columns: Iterable[Column[Any]] | None = None,
        where: Condition = None,
        update: Iterable[Column[Any]] = (),
        insert: Iterable[Column[Any]] = (),
        delete: bool = False,
    ) -> None:
        if not isinstance(delete, bool):
            raise TypeError(f'See(delete=...) is True or False, not {delete!r}')
        object.__setattr__(self, 'columns', None if columns is None else frozenset(columns))
        object.__setattr__(self, 'where', where)
        object.__setattr__(self, 'update', frozenset(update))
        object.__setattr__(self, 'insert', frozenset(insert))
        object.__setattr__(self, 'delete', delete)

    def condition(self, who: Who) -> Where | None:
        """The scope for this identity."""
        if self.where is None or isinstance(self.where, Where):
            return self.where
        found = self.where(who)
        if not isinstance(found, Where):
            raise TypeError(f'See(where=...) returned {found!r}, not a condition')
        return found


@dataclass(frozen=True)
class Budget:
    """The most a role's plan may keep: chunks, rows and bytes (None: no bound)."""

    chunks: int | None = None
    rows: int | None = None
    bytes: int | None = None


@dataclass(frozen=True)
class Role:
    """The models a role may touch, each with its `See`, and its budget."""

    models: Mapping[type, See]
    budget: Budget = field(default_factory=Budget)

    def __post_init__(self) -> None:
        for model, see in self.models.items():
            info = info_of(model)
            for name, chosen in (
                ('columns', see.columns or ()),
                ('update', see.update),
                ('insert', see.insert),
            ):
                for column in chosen:
                    if not isinstance(column, Column) or column.info.model is not model:
                        raise TypeError(f'See({name}=...) on {model.__name__}: {column!r}')
            readable = _readable(model, see)
            if not see.update <= {info.expressions[n] for n in readable}:
                raise TypeError(f'{model.__name__}: a role may update only columns it reads')
            if any(c.info.key for c in see.update):
                raise TypeError(f'{model.__name__}: no role updates the key')
            if isinstance(see.where, Where):
                _check_insert(model, see, see.where)


class Roles:
    """The application's roles by name, and the default a caller gets without naming one."""

    def __init__(self, *, default: str | None = None, **roles: Role) -> None:
        for name, role in roles.items():
            if not isinstance(role, Role):
                raise TypeError(f'Roles({name}=...) takes a Role, not {role!r}')
        if default is not None and default not in roles:
            raise ValueError(f'default role {default!r} is not one of {sorted(roles)}')
        self.roles = dict(roles)
        self.default = default

    def __getitem__(self, name: str) -> Role:
        return self.roles[name]

    def __contains__(self, name: object) -> bool:
        return name in self.roles

    def __iter__(self) -> Any:
        return iter(self.roles)

    def names(self) -> list[str]:
        return list(self.roles)


def _check_insert(model: type, see: See, condition: Where) -> None:
    """Refuse a role that could insert a key of its choosing against rows its scope hides.

    A scope that reads only the key hides no row with a key the role may insert (that row
    would be in scope too). Any other scope needs inserts keyed by the library.
    """
    if not see.insert:
        return
    info = info_of(model)
    beyond = sorted(pred_columns(condition.pred) - {info.key})
    if not beyond:
        return
    why = (
        f'{model.__name__}: the scope reads {beyond[0]!r}, so a key the role chose could meet a '
        'row it cannot see'
    )
    if any(c.info.key for c in see.insert):
        raise TypeError(f'{why}; it may not give the key')
    if not info.minted:
        raise TypeError(f'{why}; its inserts need a key the library mints (Key[UUID] = MINT)')


def _readable(model: type, see: See) -> list[str]:
    """The column names a See reads, in the model's order (the key always)."""
    info = info_of(model)
    chosen = None if see.columns is None else {c.info.name for c in see.columns}
    return [n for n, c in info.columns.items() if chosen is None or n in chosen or c.key]


_PROJECTIONS: dict[tuple[type, tuple[str, ...]], type] = {}


def projection(model: type, names: Sequence[str]) -> type:
    """The Struct a role reads a model as: the named columns, typed as the model types them.

    The model itself when every column is read. The same names give the same type.
    """
    info = info_of(model)
    if list(names) == list(info.columns):
        return model
    key = (model, tuple(names))
    found = _PROJECTIONS.get(key)
    if found is None:
        fields = []
        for name in names:
            column = info.columns[name]
            kind: Any = column.python | None if column.nullable else column.python
            fields.append((name, kind))
        found = msgspec.defstruct(
            f'{model.__name__}View', fields, kw_only=True, module=model.__module__
        )
        _PROJECTIONS[key] = found
    return found


# ---------------------------------------------------------------- membership


class Members:
    """Who holds which roles: rows of (issuer, subject, role) in index.db."""

    def __init__(self, store: Store) -> None:
        self.store = store

    @property
    def index(self) -> sqlite3.Connection:
        return self.store.engine.site.index  # the library's own connection, per thread

    def add(self, iss: str, sub: str, role: str) -> bool:
        """Grant a role; False when it was held already."""
        self.store._not_holding('a membership change')
        self.store.engine.site.writes()
        stamp = datetime.now(UTC).isoformat()
        found = self.index.execute(
            'INSERT INTO "_member" (iss, sub, role, added) VALUES (?, ?, ?, ?) '
            'ON CONFLICT DO NOTHING',
            (iss, sub, role, stamp),
        )
        return found.rowcount == 1

    def drop(self, iss: str, sub: str, role: str | None = None) -> int:
        """Take a role away (None: every role the identity holds); how many went."""
        self.store._not_holding('a membership change')
        self.store.engine.site.writes()
        if role is None:
            found = self.index.execute(
                'DELETE FROM "_member" WHERE iss = ? AND sub = ?', (iss, sub)
            )
        else:
            found = self.index.execute(
                'DELETE FROM "_member" WHERE iss = ? AND sub = ? AND role = ?', (iss, sub, role)
            )
        return found.rowcount

    def of(self, iss: str, sub: str) -> list[str]:
        """The roles an identity holds, by name."""
        rows = self.index.execute(
            'SELECT role FROM "_member" WHERE iss = ? AND sub = ? ORDER BY role', (iss, sub)
        )
        return [row[0] for row in rows]

    def all(self) -> list[tuple[str, str, str]]:
        """Every (issuer, subject, role), in order."""
        rows = self.index.execute('SELECT iss, sub, role FROM "_member" ORDER BY iss, sub, role')
        return [tuple(row) for row in rows]


# ---------------------------------------------------------------- the narrowed store


class RoleStore:
    """A store as one role sees it for one identity: `db.as_role(name, who)`.

    The same names as the store: `all`, `first`, `get`, `plan`, `explain`, `insert`, `set`,
    `set_where`, and `schema` for what the role reads. Rows come back as the role's projection
    of each model. There is no hatch: raw SQL could read a hidden column.
    """

    def __init__(self, store: Store, name: str, role: Role, who: Who) -> None:
        self.name, self.role, self.who = name, role, who
        conditions = []
        for model, see in role.models.items():
            condition = see.condition(who)
            if condition is None:
                continue
            if condition.models != {model}:
                raise TypeError(f'role {name!r}: a See on {model.__name__} holds its own columns')
            _check_insert(model, see, condition)  # a callable's condition, now it is known
            conditions.append(condition)
        self._store = store.scoped(*conditions)  # private: its rows are not projected
        # a scope that hides rows: the route of an aggregate comes from the time window too
        self._store.windowed = frozenset(m for m in role.models if self._windowed(m))
        # a scope on the key alone: a chunk it cuts is counted, and routed, by the key alone
        self._store.edged = frozenset(
            m for m in role.models if self._store._scope_of(m) is not None and not self._windowed(m)
        )

    # -- what the role sees

    def see(self, model: type) -> See:
        found = self.role.models.get(model)
        if found is None:
            raise ScopeError(f'role {self.name!r} does not see {model.__name__}')
        return found

    def readable(self, model: type) -> list[str]:
        return _readable(model, self.see(model))

    def row_type(self, model: type) -> type:
        """The Struct this role reads the model as."""
        return projection(model, self.readable(model))

    def schema(self) -> dict[str, Any]:
        """Per model the role sees: its table, key, columns (name, type, nullable), which it
        may update and give on insert, whether it may delete, and its budget."""
        out: dict[str, Any] = {}
        for model, see in self.role.models.items():
            info = info_of(model)
            out[info.table] = {
                'model': model.__name__,
                'key': info.key,
                'columns': [
                    {
                        'name': name,
                        'type': info.columns[name].python.__name__,
                        'nullable': info.columns[name].nullable,
                    }
                    for name in self.readable(model)
                ],
                'update': sorted(c.info.name for c in see.update),
                'insert': sorted(c.info.name for c in see.insert),
                'delete': see.delete,
                'budget': {
                    k: v
                    for k, v in vars(self.role.budget).items()
                    if v is not None  # only the bounds set
                },
            }
        return out

    # -- checks

    def _check(self, query: Query[Any]) -> Query[Any]:
        """Refuse what reads a hidden column; type plain rows as the projection."""
        model = query.model
        visible = set(self.readable(model))
        if query.joined is not None:
            raise ScopeError('a role reads one model at a time: no joins')
        used: set[str] = set()
        if query.condition is not None:
            used |= pred_columns(query.condition.pred)
        used |= {o.info.name for o in query.orders}
        used |= {g.name for g in query.groups}
        used |= {a.info.name for _, a in query.aggs if isinstance(a, Agg) and a.info is not None}
        if query.row is not None and not query.aggs and not query.groups:
            used |= {src.name for _, src in query.fields if isinstance(src, ColumnInfo)}
        hidden = sorted(used - visible)
        if hidden:
            raise ScopeError(f'{model.__name__}: no column {hidden[0]!r} for role {self.name!r}')
        if query.row is None and not query.aggs and not query.groups:
            row = self.row_type(model)
            if row is not model:
                query = query.into(row)
        return query

    def _counted(self, query: Query[Any]) -> Counted:
        """The chunks, rows and bytes a query keeps, as its budget counts them.

        For a role whose scope reads a column other than the key, the count is of the time
        window: the query's and the scope's bounds on the key, widened to whole milliseconds,
        and nothing else (a chunk's recorded bounds cover the rows the scope hides). Every other
        role counts the chunks the scope and condition keep. Either way whatever the route: a
        newest-first search counts every chunk it may walk. Rows are the recorded rows of sealed
        chunks and a count of live ones; bytes are the chunk files' sizes, and for an offloaded
        chunk what reading its replica from the target would fetch. An ordinary table is
        one chunk and its rows, and no bytes: index.db holds every ordinary table, and its size
        would show writes to the others. A chunk under a write is counted by its recorded bounds
        on the key (`planner.counted_refs`).
        """
        from hypersqlite import planner

        info = info_of(query.model)
        store = self._store
        if not info.hyper:
            found = store.engine.site.index.execute(f'SELECT count(*) FROM "{info.table}"')
            return Counted(1, found.fetchone()[0], 0)
        pred = planner._scoped(store, query)
        refs = planner.counted_refs(store, query.model, info, pred)
        return Counted(
            len(refs),
            rows=lambda: sum(r.rows if r.rows is not None else _live_rows(r.path) for r in refs),
            bytes=lambda: sum(
                r.offloaded.bytes
                if r.offloaded is not None
                else r.path.stat().st_size
                if r.path.exists()
                else 0
                for r in refs
            ),
        )

    def _budget(self, query: Query[Any]) -> None:
        """Refuse, before it runs, a query that keeps more than the role's budget (`_counted`).

        For a role with a row scope on the model, the refusal names the budget and its limit and
        no count: a count of rows or bytes moves with rows the role cannot see."""
        budget = self.role.budget
        if budget == Budget():
            return
        counted = self._counted(query)
        scoped = self._store._scope_of(query.model) is not None
        for name, bound in (
            ('chunks', budget.chunks),
            ('rows', budget.rows),
            ('bytes', budget.bytes),
        ):
            if bound is None:
                continue
            kept = counted.value(name)
            if kept <= bound:
                continue
            if scoped:
                raise BudgetError(
                    f'the query is over the {name} budget of role {self.name!r} ({bound:,})'
                )
            raise BudgetError(
                f'the query keeps {kept:,} {name}; role {self.name!r} allows {bound:,}'
            )

    def _windowed(self, model: type) -> bool:
        """Whether the scope on a model reads a column other than the key: a scope that hides
        rows a query's own bounds cannot tell apart, so the budget counts the time window."""
        scope = self._store._scope_of(model)
        return scope is not None and bool(pred_columns(scope) - {info_of(model).key})

    # -- reads

    def plan(self, query: Query[Any], *, engine: str | None = None) -> Planned | RolePlan:
        """The plan for a query, refused past the role's budget. For a role with a row scope, a
        `RolePlan`: what the query does and the chunks its budget counts, with no chunk ids,
        files, bounds or route, since a chunk at the scope's edge holds rows it cannot see."""
        self.see(query.model)
        checked = self._check(query)
        self._budget(checked)
        planned = self._store.plan(checked, engine=engine)
        if self._store._scope_of(checked.model) is None:
            return planned
        return RolePlan(
            checked,
            planned.operator,
            planned.predicate,
            self._counted(checked).chunks,
            planned.run,
            windowed=self._windowed(checked.model),
        )

    def all(self, query: Query[Any], *, engine: str | None = None) -> list[Any]:
        return self.plan(query, engine=engine).run()

    def first(self, query: Query[Any]) -> Any | None:
        rows = self.all(query.limit(1) if query.limit_ is None else query)
        return rows[0] if rows else None

    def explain(self, query: Query[Any]) -> str:
        return self.plan(query).explain()

    def get(self, model: type, key: Any) -> Any | None:
        self.see(model)
        row = self._store.get(model, key)
        return None if row is None else self._project(model, row)

    def _project(self, model: type, row: Any) -> Any:
        kind: Any = self.row_type(model)
        if kind is model:
            return row
        return kind(**{name: getattr(row, name) for name in kind.__struct_fields__})

    # -- writes

    def insert(self, row: Any, data: Any = None, /) -> Any:
        """Insert one row (a Struct, or a model and a mapping), naming only columns the role may
        give; the scope stamps and checks the rest. Many rows: `insert_many`."""
        from hypersqlite.store import _many_hint, _one

        if isinstance(row, type):
            model, item = row, _one(row, data)
        elif data is None and isinstance(row, msgspec.Struct):
            model, item = type(row), row
        else:
            raise TypeError(_many_hint(row))
        self._may_insert(model, [item])
        made: Any = self._store.insert(model, item)
        return self._project(model, made)

    def insert_many(self, rows: Any, data: Any = None, /, *, unless: Any = None) -> list[Any]:
        """Insert rows of one model in one transaction, as `insert` checks each; `unless` as the
        store's (refused where the role's scope covers the model)."""
        from hypersqlite.store import _many

        if isinstance(rows, type):
            model, batch = rows, _many(data)
        else:
            if data is not None:
                raise TypeError('insert_many() takes a sequence of rows, or a model and one')
            batch = _many(rows)
            if not batch:
                return []
            model = type(batch[0])
        if not batch:
            return []
        self._may_insert(model, batch)
        made: list[Any] = self._store.insert_many(model, batch, unless=unless)
        return [self._project(model, row) for row in made]

    def _may_insert(self, model: type, batch: Sequence[Any]) -> None:
        see = self.see(model)
        allowed = {c.info.name for c in see.insert}
        if not allowed:
            raise ScopeError(f'role {self.name!r} may not insert into {model.__name__}')
        info = info_of(model)
        stamps = set(equalities(self._store._scope_of(model)))
        visible = set(self.readable(model))
        for item in batch:
            names = set(item.__struct_fields__) if isinstance(item, msgspec.Struct) else set(item)
            if extra := sorted(names - allowed):
                raise ScopeError(f'role {self.name!r} may not give {model.__name__}.{extra[0]}')
            missing = [
                n
                for n, c in info.columns.items()
                if n not in names and n not in stamps and not c.has_default
            ]
            if missing:  # a column the role reads is named; a hidden one is not
                shown = next((n for n in missing if n in visible), None)
                if shown:
                    raise TypeError(f'{model.__name__}: {shown!r} was left out and has no default')
                raise ScopeError(
                    f'role {self.name!r} cannot insert into {model.__name__}: a column it cannot '
                    'give has no default'
                )

    def _updates(self, model: type, assigns: Sequence[Assign], values: Mapping[str, Any]) -> None:
        allowed = {c.info.name for c in self.see(model).update}
        names = [a.info.name for a in assigns] + list(values)
        if extra := [n for n in names if n not in allowed]:
            raise ScopeError(f'role {self.name!r} may not set {model.__name__}.{extra[0]}')

    def set(self, model: type, key: Any, *assigns: Assign, **values: Any) -> Any | None:
        self._updates(model, assigns, values)
        row = self._store.set(model, key, *assigns, **values)
        return None if row is None else self._project(model, row)

    def set_where(
        self, query: Query[Any], *assigns: Assign, **values: Any
    ) -> WriteReport | RoleReport:
        """Set columns on every row in scope a plain `where()` query matches; the budget counts
        the query. Under a row scope the report is a `RoleReport`."""
        self._updates(query.model, assigns, values)
        checked = self._check(query)
        self._budget(checked)
        return self._narrowed(query.model, self._store.set_where(query, *assigns, **values))

    def set_many(
        self, model: type, changes: Mapping[Any, Mapping[str, Any] | Sequence[Assign]]
    ) -> WriteReport | RoleReport:
        """Set each row's own columns, by key, as `set` checks each; the budget counts the
        query for those keys. A key the scope hides is `missing`, as a key with no row."""
        for values in changes.values():
            if isinstance(values, Mapping):
                self._updates(model, (), values)
            elif isinstance(values, Sequence) and not isinstance(values, str):
                self._updates(model, [a for a in values if isinstance(a, Assign)], {})
        self._budget_keys(model, list(changes))
        return self._narrowed(model, self._store.set_many(model, changes))

    def delete(self, model: type, key: Any) -> bool:
        """Delete one row in scope, where the role's See grants deletes; False for a key with
        no row or one the scope hides. Not counted against the budget, as `get` is not."""
        self._may_delete(model)
        return self._store.delete(model, key)

    def delete_many(self, model: type, keys: Iterable[Any]) -> WriteReport | RoleReport:
        """Delete the rows in scope with these keys; the budget counts the query for them."""
        self._may_delete(model)
        given = list(keys)
        self._budget_keys(model, given)
        return self._narrowed(model, self._store.delete_many(model, given))

    def delete_where(self, query: Query[Any], *, all: bool = False) -> WriteReport | RoleReport:
        """Delete the rows in scope a plain `where()` query matches; counted as `set_where`."""
        self._may_delete(query.model)
        checked = self._check(query)
        self._budget(checked)
        return self._narrowed(query.model, self._store.delete_where(query, all=all))

    def _narrowed(self, model: type, report: WriteReport) -> WriteReport | RoleReport:
        """A bulk write's report as this role may see it: the store's own with no row scope on
        the model; under one, a `RoleReport` with no chunk id. A size-rotated chunk is named
        after the largest key before it, which may be a row the scope hides, and a failure's
        text can name its chunk or file, so only the error's type is kept."""
        if self._store._scope_of(model) is None:
            return report
        failed = {
            len(report.chunks): text.partition(':')[0] for text in report.failed.values()
        }  # the first failure stops the call: the chunks committed before it are its position
        return RoleReport(rows=report.rows, failed=failed, missing=list(report.missing))

    def _may_delete(self, model: type) -> None:
        if not self.see(model).delete:
            raise ScopeError(f'role {self.name!r} may not delete from {model.__name__}')

    def _budget_keys(self, model: type, keys: list[Any]) -> None:
        """A keyed bulk call's budget: the query for those keys, counted as any query."""
        if not keys or self.role.budget == Budget():
            return
        info = info_of(model)
        column: Any = info.expressions[info.key]
        self._budget(self._check(model.where(column.isin(keys))))  # type: ignore[attr-defined]

    def duck(self, *args: Any, **kwargs: Any) -> Any:
        raise ScopeError(f'role {self.name!r}: no hatch, since raw SQL could read hidden columns')

    @contextmanager
    def transaction(self) -> Iterator[RoleStore]:
        """A block over ordinary tables (see hypersqlite.Store.transaction), with this role's
        scope, columns and grants applied to every call inside it."""
        with self._store.transaction() as inner:
            view = copy.copy(self)
            view._store = inner
            yield view


@dataclass
class RoleReport:
    """What a bulk write did, as a role with a row scope sees it: the rows changed or deleted,
    the keys given that had no row (or whose row the scope hides), and the write that failed, by
    its position (from 0, in the order the writes commit; position n says n committed before
    it) with the error's type. No chunk id: one can tell a key the role cannot see."""

    rows: int = 0
    failed: dict[int, str] = field(default_factory=dict)
    missing: list[Any] = field(default_factory=list)

    @property
    def complete(self) -> bool:
        return not self.failed


@dataclass
class Counted:
    """What a budget counts: chunks, and rows and bytes when asked (they read the files)."""

    chunks: int
    rows: int | Callable[[], int]
    bytes: int | Callable[[], int]

    def value(self, name: str) -> int:
        found: int | Callable[[], int] = getattr(self, name)
        return found() if callable(found) else found


@dataclass
class RolePlan:
    """A plan as a role with a row scope sees it: the query, its condition with the scope's,
    and how many chunks its budget counts (the time window, when the scope reads a column other
    than the key). No chunk id, file, bound, route, or count of rows or bytes, which cover rows
    the role cannot see. `run()` runs it; `explain()` shows it."""

    query: Query[Any]
    operator: str
    predicate: Pred | None
    chunks: int
    run: Callable[[], list[Any]] = field(repr=False)
    windowed: bool = False

    def explain(self) -> str:
        # no total: the chunks wholly outside a scope on the key would show in it
        if self.windowed:
            counted = f'window: {self.chunks} chunks, by the bounds on the key to the millisecond'
        else:
            counted = f'chunks: {self.chunks} kept'
        return '\n'.join(
            [
                f'query: {self.operator} on {self.query.model.__name__}',
                f'predicate: {self.predicate}',
                counted,
            ]
        )


def _live_rows(path: Path) -> int:
    """Rows in a chunk with none recorded (a live chunk), counted."""
    from hypersqlite.chunk import chunk_uri

    if not path.exists():
        return 0
    with closing(sqlite3.connect(chunk_uri(path, 'ro'), uri=True)) as conn:
        tables = conn.execute(
            "SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE '\\_%' "
            "ESCAPE '\\' AND name NOT LIKE 'sqlite%'"
        ).fetchall()
        return sum(conn.execute(f'SELECT count(*) FROM "{t[0]}"').fetchone()[0] for t in tables)
