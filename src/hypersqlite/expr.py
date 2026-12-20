# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0


"""Typed column expressions in a closed grammar.

The grammar holds only what the library can prune and distribute: a column compared with values
(`=`, `!=`, `<`, `<=`, `>`, `>=`, between, in, is null), combined with `&`, `|` and `~`; a time
window on the key; assignments for `set`; an order; and aggregates. There is no arithmetic and
no function call on a column, so there is nothing for SQLite and DuckDB to evaluate differently
(E16). A condition is the engine's own predicate tree, so pruning, row SQL in both dialects and
the exactness check for DuckDB come from the engine unchanged.

Values are checked against the column's type when the expression is built: a str compared with
an INTEGER column raises TypeError here, before any chunk opens (the type checker catches the same
mistake earlier, E13).
"""

from __future__ import annotations

import math
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from cmdkit.types import TimeDelta

from hypersqlite.ids import id_floor
from hypersqlite.predicate import And, Atom, Not, Or, Pred

if TYPE_CHECKING:
    from hypersqlite.model import ColumnInfo

__all__ = [
    'Column',
    'KeyColumn',
    'Where',
    'Since',
    'Assign',
    'Order',
    'Agg',
    'count',
    'sum',
    'avg',
    'min',
    'max',
    'median',
    'count_distinct',
    'quantile',
    'resolve',
]


# ---------------------------------------------------------------- conditions


@dataclass(frozen=True, eq=False)
class Since(Pred):
    """A time window on the key, resolved to an id range against the store's clock at plan time."""

    column: str
    start: timedelta | datetime
    end: timedelta | datetime | None = None

    def __str__(self) -> str:
        def shown(value: timedelta | datetime) -> str:
            return f'now - {value}' if isinstance(value, timedelta) else value.isoformat()

        upper = '' if self.end is None else f' AND {self.column} < id({shown(self.end)})'
        return f'{self.column} >= id({shown(self.start)}){upper}'


def resolve(pred: Pred | None, now: datetime) -> Pred | None:
    """The engine predicate: every Since becomes id_floor(start) <= key (< id_floor(end))."""

    def when(value: timedelta | datetime) -> datetime:
        return now - value if isinstance(value, timedelta) else value

    match pred:
        case None:
            return None
        case Since(column, start, end):
            low = Atom(column, '>=', (id_floor(when(start)),))
            if end is None:
                return low
            return And((low, Atom(column, '<', (id_floor(when(end)),))))
        case And(items):
            return And(tuple(resolve(item, now) for item in items))  # type: ignore[misc]
        case Or(items):
            return Or(tuple(resolve(item, now) for item in items))  # type: ignore[misc]
        case Not(item):
            return Not(resolve(item, now))  # type: ignore[arg-type]
    return pred


class Where:
    """A condition on one model's columns. Combine with &, | and ~; `and`/`or`/`not` refuse."""

    __slots__ = ('pred', 'models')

    def __init__(self, pred: Pred, models: frozenset[type]) -> None:
        self.pred, self.models = pred, models

    def __and__(self, other: Where) -> Where:
        return Where(And((self.pred, other.pred)), self.models | other.models)

    def __or__(self, other: Where) -> Where:
        return Where(Or((self.pred, other.pred)), self.models | other.models)

    def __invert__(self) -> Where:
        return Where(Not(self.pred), self.models)

    def __bool__(self) -> bool:
        raise TypeError(
            'a condition has no truth value: combine conditions with &, | and ~, '
            'not and, or and not'
        )

    def __repr__(self) -> str:
        return f'Where({self.pred})'


# ---------------------------------------------------------------- columns


def _checked(info: ColumnInfo, value: Any) -> Any:
    """The value as the column stores it, or TypeError: no coercion the two engines differ on."""
    kind = info.python
    if value is None:
        raise TypeError(f'{info.qualname}: compare with None using is_null() or == None')
    if kind is float:
        if isinstance(value, bool) or not isinstance(value, int | float):
            raise TypeError(f'{info.qualname} is REAL: {value!r} is not a number')
        if isinstance(value, float) and math.isnan(value):
            raise TypeError(f'{info.qualname}: NaN compares differently in SQLite and DuckDB')
        return float(value)
    if kind is int and (isinstance(value, bool) or not isinstance(value, int)):
        raise TypeError(f'{info.qualname} is INTEGER: {value!r} is not an int')
    if kind is bool:
        if not isinstance(value, bool):
            raise TypeError(f'{info.qualname} is a bool: {value!r} is not True or False')
        return int(value)  # as stored: both engines compare 0 and 1 alike
    if kind is uuid.UUID:
        if isinstance(value, uuid.UUID):
            return value
        raise TypeError(f'{info.qualname} is a UUID: {value!r} is not one')
    if not isinstance(value, kind):
        raise TypeError(f'{info.qualname} is {kind.__name__}: {value!r} is not')
    return value


def after_prefix(prefix: str) -> str | None:
    """The least text greater than every text that begins with `prefix` (None: no such text)."""
    chars = list(prefix)
    while chars:
        code = ord(chars[-1]) + 1
        if 0xD800 <= code <= 0xDFFF:  # surrogates are not text: the next character is U+E000
            code = 0xE000
        if code <= 0x10FFFF:
            chars[-1] = chr(code)
            return ''.join(chars)
        chars.pop()
    return None


class Column[T]:
    """A model's column as an expression. `Task.status` is one; `task.status` is the value."""

    __slots__ = ('info',)

    def __init__(self, info: ColumnInfo) -> None:
        self.info = info

    @property
    def name(self) -> str:
        return self.info.name

    @property
    def model(self) -> type:
        return self.info.model

    def _atom(self, op: str, *values: Any) -> Where:
        checked = tuple(_checked(self.info, value) for value in values)
        return Where(Atom(self.info.name, op, checked), frozenset((self.info.model,)))

    def __eq__(self, other: T | None) -> Where:  # type: ignore[override]
        return self.is_null() if other is None else self._atom('=', other)

    def __ne__(self, other: T | None) -> Where:  # type: ignore[override]
        return self.not_null() if other is None else self._atom('!=', other)

    def __lt__(self, other: T) -> Where:
        return self._atom('<', other)

    def __le__(self, other: T) -> Where:
        return self._atom('<=', other)

    def __gt__(self, other: T) -> Where:
        return self._atom('>', other)

    def __ge__(self, other: T) -> Where:
        return self._atom('>=', other)

    def between(self, low: T, high: T) -> Where:
        """low <= column <= high."""
        return self._atom('between', low, high)

    def isin(self, values: Iterable[T]) -> Where:
        """column IN (values)."""
        return self._atom('in', *values)

    def startswith(self: Column[str] | Column[str | None], prefix: str) -> Where:
        """Values that begin with `prefix`, as a range: `prefix <= column < after(prefix)`.

        Both engines compare text by its UTF-8 bytes, and UTF-8 keeps code-point order, so the
        range holds exactly the values that begin with the prefix, and it prunes on Stat bounds
        like any comparison. `after(prefix)` is the prefix with its last character advanced by
        one code point (past the surrogates); a last character U+10FFFF is dropped and the one
        before it advanced, and a prefix of U+10FFFF characters alone has no upper end. The
        empty prefix is every value that is not NULL.
        """
        if self.info.python is not str:
            raise TypeError(f'{self.info.qualname} is not text: startswith() needs a str column')
        if not isinstance(prefix, str):
            raise TypeError(f'startswith() takes a str, not {prefix!r}')
        if not prefix:
            return self.not_null()
        low = self._atom('>=', prefix)
        upper = after_prefix(prefix)
        return low if upper is None else low & self._atom('<', upper)

    def is_null(self) -> Where:
        return Where(Atom(self.info.name, 'is null'), frozenset((self.info.model,)))

    def not_null(self) -> Where:
        return Where(Atom(self.info.name, 'is not null'), frozenset((self.info.model,)))

    def to(self, value: T) -> Assign:
        """An assignment for set(): Task.status.to('done')."""
        if value is not None:
            value = _checked(self.info, value)
        elif not self.info.nullable:
            raise TypeError(f'{self.info.qualname} is NOT NULL')
        return Assign(self.info, value)

    def asc(self) -> Order:
        return Order(self.info, False)

    def desc(self) -> Order:
        return Order(self.info, True)

    def __hash__(self) -> int:
        return hash((self.info.model, self.info.name))

    def __repr__(self) -> str:
        return f'{self.info.qualname}'


class KeyColumn[T](Column[T]):
    """The key of a hyper table: a uuid7, so a time window is an id range."""

    __slots__ = ()

    def since(self, ago: timedelta | str | datetime) -> Where:
        """Rows whose key was minted at or after now - ago (or after a datetime).

        `ago` is a CmdKit TimeDelta or its string form ('2h', '90s'), or a datetime. It is
        resolved against the store's clock when the query runs, not when it is built.
        """
        start = TimeDelta(ago) if isinstance(ago, str) else ago
        return Where(Since(self.info.name, start), frozenset((self.info.model,)))

    def window(self, start: timedelta | str | datetime, end: timedelta | str | datetime) -> Where:
        """Rows minted in [start, end): each a datetime, or a TimeDelta ago."""
        low = TimeDelta(start) if isinstance(start, str) else start
        high = TimeDelta(end) if isinstance(end, str) else end
        return Where(Since(self.info.name, low, high), frozenset((self.info.model,)))


# ---------------------------------------------------------------- set, order, aggregates


@dataclass(frozen=True, slots=True)
class Assign:
    """column = value, for set()."""

    info: ColumnInfo
    value: Any


@dataclass(frozen=True, slots=True)
class Order:
    info: ColumnInfo
    desc: bool


# How each aggregate splits: a per-chunk part and a combine, or only the whole query (DuckDB).
DISTRIBUTIVE = frozenset({'count', 'sum', 'min', 'max', 'avg'})
WHOLE = frozenset({'median', 'count_distinct', 'quantile'})


@dataclass(frozen=True, slots=True)
class Agg[T]:
    """An aggregate over a column (or rows, for count()). T is its result type."""

    kind: str
    info: ColumnInfo | None = None
    arg: float | None = None  # the quantile

    @property
    def distributive(self) -> bool:
        return self.kind in DISTRIBUTIVE


def _info(column: Column[Any]) -> ColumnInfo:
    if not isinstance(column, Column):
        raise TypeError(f'not a column: {column!r} (use the class attribute, Task.duration)')
    return column.info


def count(column: Column[Any] | None = None) -> Agg[int]:
    """count(*), or the count of non-NULL values of a column."""
    return Agg('count', None if column is None else _info(column))


def sum[N: (int, float)](column: Column[N] | Column[N | None]) -> Agg[N | None]:  # noqa: A001
    return Agg('sum', _info(column))


def avg(
    column: Column[int] | Column[float] | Column[int | None] | Column[float | None],
) -> Agg[float | None]:
    return Agg('avg', _info(column))


def min[V](column: Column[V]) -> Agg[V]:  # noqa: A001
    return Agg('min', _info(column))


def max[V](column: Column[V]) -> Agg[V]:  # noqa: A001
    return Agg('max', _info(column))


def median(
    column: Column[int] | Column[float] | Column[int | None] | Column[float | None],
) -> Agg[float | None]:
    """Whole-query only: runs in DuckDB over replicas."""
    return Agg('median', _info(column))


def count_distinct(column: Column[Any]) -> Agg[int]:
    """Whole-query only: runs in DuckDB over replicas."""
    return Agg('count_distinct', _info(column))


def quantile(
    column: Column[int] | Column[float] | Column[int | None] | Column[float | None], q: float
) -> Agg[float | None]:
    """Whole-query only (DuckDB's quantile_cont)."""
    if not 0 <= q <= 1:
        raise ValueError(f'quantile needs 0 <= q <= 1, not {q}')
    return Agg('quantile', _info(column), q)
