# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

# Prototype, not the API: the ORM exploration round (interfaces/orm/README.md).

"""Queries: immutable values built from a model and run by a store.

    Task.where(Task.status == 'failed').newest(100)                    # Query[Task]
    Task.where(Task.id.since('2h')).group(Task.status)
        .agg(n=count(), mean=avg(Task.duration)).into(StatusStats)     # Query[StatusStats]
    Task.where(Task.status == 'failed').join(Host).into(FailedOn)      # Query[FailedOn]

Every step returns a new query. `into` checks names and types against what the query yields
when it is called, before any chunk opens.
"""

from __future__ import annotations

import types
import typing
import uuid
from dataclasses import dataclass, field, replace
from typing import Any, Self, cast

import msgspec

from orm_proto.expr import Agg, Column, Order, Where
from orm_proto.model import ColumnInfo, info_of

__all__ = ['Query', 'Page']


class Page(msgspec.Struct, kw_only=True):
    """A uuid7 cursor: the rows older than `after`, newest first, `size` at a time."""

    after: uuid.UUID | None = None
    size: int = 50


@dataclass(frozen=True)
class Query[R]:
    """What to read: one model's rows, shaped. R is the type of a result row."""

    model: type
    condition: Where | None = None  # on the model's own columns: prunes chunks
    join_condition: Where | None = None  # on the joined table's columns
    orders: tuple[Order, ...] = ()
    limit_: int | None = None
    groups: tuple[ColumnInfo, ...] = ()
    aggs: tuple[tuple[str, Agg[Any]], ...] = ()
    joined: type | None = None
    row: type | None = None  # the into() type; None: the model itself
    fields: tuple[tuple[str, ColumnInfo | Agg[Any]], ...] = field(default=())

    # -- conditions and order

    def where(self, condition: Where) -> Self:
        """AND a condition into the query."""
        if not isinstance(condition, Where):
            raise TypeError(f'not a condition: {condition!r}')
        if condition.models == {self.model}:
            merged = condition if self.condition is None else self.condition & condition
            return replace(self, condition=merged)
        if self.joined is not None and condition.models == {self.joined}:
            found = self.join_condition
            return replace(self, join_condition=condition if found is None else found & condition)
        names = sorted(m.__name__ for m in condition.models)
        raise TypeError(
            f"a condition on {names}: each where() holds one table's columns "
            f'(this query reads {self.model.__name__}'
            f'{" joined to " + self.joined.__name__ if self.joined else ""})'
        )

    def order(self, *orders: Order | Column[Any]) -> Self:
        made = tuple(o if isinstance(o, Order) else o.asc() for o in orders)
        return replace(self, orders=made)

    def limit(self, n: int) -> Self:
        if n < 0:
            raise ValueError(f'limit needs n >= 0, not {n}')
        return replace(self, limit_=n)

    def newest(self, n: int) -> Self:
        """Key descending, at most n rows."""
        key = info_of(self.model).key_info
        return replace(self.limit(n), orders=(Order(key, True),))

    def oldest(self, n: int) -> Self:
        key = info_of(self.model).key_info
        return replace(self.limit(n), orders=(Order(key, False),))

    def page(self, page: Page) -> Self:
        """The rows older than the cursor, newest first, one page."""
        query = self if page.after is None else self.where(self._key() < page.after)
        return query.newest(page.size)

    def _key(self) -> Column[Any]:
        info = info_of(self.model)
        return info.expressions[info.key]

    # -- shape

    def group(self, *columns: Column[Any]) -> Self:
        return replace(self, groups=tuple(c.info for c in columns))

    def agg(self, **aggs: Agg[Any]) -> Query[dict[str, Any]]:
        """Aggregates by name; the rows are dicts until into() types them."""
        for name, item in aggs.items():
            if not isinstance(item, Agg):
                raise TypeError(f'{name}={item!r} is not an aggregate (count(), avg(...))')
        return cast(Query[dict[str, Any]], replace(self, aggs=tuple(aggs.items())))

    def join(self, other: type) -> Self:
        """Follow this model's Ref to an ordinary table's rows (an inner join)."""
        if self.joined is not None:
            raise TypeError('one join per query in this round')
        if info_of(other).hyper:
            raise TypeError('hyper-to-hyper joins run in DuckDB only: use the hatch')
        self.ref_to(other)
        return replace(self, joined=other)

    def ref_to(self, other: type) -> ColumnInfo:
        refs = [c for c in info_of(self.model).columns.values() if c.ref is other]
        if len(refs) != 1:
            raise TypeError(f'{self.model.__name__} needs one Ref[{other.__name__}] to join it')
        return refs[0]

    def into[S](self, row: type[S]) -> Query[S]:
        """Type the result rows: a Struct whose fields match what the query yields, by name.

        Checked now: every field must be a group column, an aggregate, or (without aggregates)
        a column of the model or the joined table, and its annotation must accept the value.
        """
        if not (isinstance(row, type) and issubclass(row, msgspec.Struct)):
            raise TypeError(f'into() takes a msgspec.Struct type, not {row!r}')
        hints = typing.get_type_hints(row)
        available = self._available()
        fields: list[tuple[str, ColumnInfo | Agg[Any]]] = []
        for name in row.__struct_fields__:
            if name not in available:
                raise TypeError(
                    f'{row.__name__}.{name}: the query yields no {name!r} '
                    f'(it yields {", ".join(available)})'
                )
            source = available[name]
            want, may_be_null = self._result_type(source)
            if not _accepts(hints[name], want, may_be_null):
                shown = f'{want.__name__}{" | None" if may_be_null else ""}'
                raise TypeError(
                    f'{row.__name__}.{name}: is {hints[name]!r}, the query yields {shown}'
                )
            fields.append((name, source))
        if self.aggs and (missing := set(available) - set(row.__struct_fields__)):
            raise TypeError(f'{row.__name__} leaves out {sorted(missing)} of the aggregate rows')
        return cast(Query[S], replace(self, row=row, fields=tuple(fields)))

    def _available(self) -> dict[str, ColumnInfo | Agg[Any]]:
        if self.aggs or self.groups:
            out: dict[str, ColumnInfo | Agg[Any]] = {g.name: g for g in self.groups}
            out.update(self.aggs)
            return out
        out = dict(info_of(self.model).columns)
        if self.joined is not None:
            for name, col in info_of(self.joined).columns.items():
                out.setdefault(name, col)
        return out

    def _result_type(self, source: ColumnInfo | Agg[Any]) -> tuple[type, bool]:
        if isinstance(source, ColumnInfo):
            return source.python, source.nullable  # an inner join: joined columns as declared
        grouped = bool(self.groups)
        match source.kind:
            case 'count' | 'count_distinct':
                return int, False
            case 'avg' | 'median' | 'quantile':
                return float, True
            case 'sum':
                assert source.info is not None
                return source.info.python, True
            case _:  # min, max: NULL only from an empty set or a nullable column
                assert source.info is not None
                return source.info.python, source.info.nullable or not grouped

    # -- for the planner

    @property
    def is_aggregate(self) -> bool:
        return bool(self.aggs or self.groups)

    @property
    def distributive(self) -> bool:
        return all(agg.distributive for _, agg in self.aggs)


def _accepts(hint: Any, want: type, may_be_null: bool) -> bool:
    args = (
        typing.get_args(hint)
        if typing.get_origin(hint) in (typing.Union, types.UnionType)
        else (hint,)
    )
    if typing.get_origin(hint) is typing.Annotated:
        return _accepts(typing.get_args(hint)[0], want, may_be_null)
    if hint is Any:
        return True
    if may_be_null and type(None) not in args:
        return False
    plain = [a for a in args if a is not type(None)]
    return any(a is want or (a is float and want is int) for a in plain)
