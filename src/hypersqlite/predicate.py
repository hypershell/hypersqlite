# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The pruning grammar: predicates rendered for the tracking table and for chunk rows."""

from __future__ import annotations

import uuid
from collections.abc import Callable, Collection, Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from hypersqlite.catalog import bound_columns, quote
from hypersqlite.ids import as_blob, as_uuid, id_floor

__all__ = [
    'Pred',
    'Atom',
    'And',
    'Or',
    'Not',
    'Col',
    'normalize',
    'prune_sql',
    'bounds_sql',
    'row_sql',
    'CANDIDATE',
]

# A chunk whose bounds may be stale is always a candidate.
CANDIDATE = "state IN ('active','closing') OR dirty > 0"

NEGATE = {
    '=': '!=',
    '!=': '=',
    '<': '>=',
    '>=': '<',
    '<=': '>',
    '>': '<=',
    'between': 'not between',
    'not between': 'between',
    'in': 'not in',
    'not in': 'in',
    'is null': 'is not null',
    'is not null': 'is null',
}

type Rendered = tuple[str, list[Any]]


class Pred:
    """A condition on rows; combine with &, | and ~."""

    def __and__(self, other: Pred) -> Pred:
        return And((self, other))

    def __or__(self, other: Pred) -> Pred:
        return Or((self, other))

    def __invert__(self) -> Pred:
        return Not(self)


def _show(value: Any) -> str:
    return f"'{value}'" if isinstance(value, uuid.UUID) else repr(value)


@dataclass(frozen=True, eq=False)
class Atom(Pred):
    """One comparison of a column with values."""

    column: str
    op: str
    values: tuple[Any, ...] = ()

    def __post_init__(self) -> None:
        if self.op not in NEGATE:
            raise ValueError(f'unknown operator {self.op!r}')
        if any(value is None for value in self.values):
            raise ValueError('compare with None using is_null() or not_null()')

    def __str__(self) -> str:
        values = [_show(value) for value in self.values]
        if self.op in ('is null', 'is not null'):
            return f'{self.column} {self.op.upper()}'
        if self.op in ('between', 'not between'):
            return f'{self.column} {self.op.upper()} {values[0]} AND {values[1]}'
        if self.op in ('in', 'not in'):
            return f'{self.column} {self.op.upper()} ({", ".join(values)})'
        return f'{self.column} {self.op} {values[0]}'


@dataclass(frozen=True, eq=False)
class And(Pred):
    """All of several conditions."""

    items: tuple[Pred, ...]

    def __str__(self) -> str:
        return '(' + ' AND '.join(map(str, self.items)) + ')'


@dataclass(frozen=True, eq=False)
class Or(Pred):
    """Any of several conditions."""

    items: tuple[Pred, ...]

    def __str__(self) -> str:
        return '(' + ' OR '.join(map(str, self.items)) + ')'


@dataclass(frozen=True, eq=False)
class Not(Pred):
    """The negation of a condition."""

    item: Pred

    def __str__(self) -> str:
        return f'NOT {self.item}'


class Col:
    """A column, for building conditions: Col('x') < 5."""

    def __init__(self, name: str) -> None:
        self.name = name

    def __repr__(self) -> str:
        return f'Col({self.name!r})'

    def __hash__(self) -> int:
        return hash(self.name)

    def __eq__(self, value: object) -> Atom:  # type: ignore[override]
        return Atom(self.name, '=', (value,))

    def __ne__(self, value: object) -> Atom:  # type: ignore[override]
        return Atom(self.name, '!=', (value,))

    def __lt__(self, value: Any) -> Atom:
        return Atom(self.name, '<', (value,))

    def __le__(self, value: Any) -> Atom:
        return Atom(self.name, '<=', (value,))

    def __gt__(self, value: Any) -> Atom:
        return Atom(self.name, '>', (value,))

    def __ge__(self, value: Any) -> Atom:
        return Atom(self.name, '>=', (value,))

    def between(self, low: Any, high: Any) -> Atom:
        """low <= column <= high."""
        return Atom(self.name, 'between', (low, high))

    def isin(self, values: Iterable[Any]) -> Atom:
        """column IN (values)."""
        return Atom(self.name, 'in', tuple(values))

    def is_null(self) -> Atom:
        return Atom(self.name, 'is null')

    def not_null(self) -> Atom:
        return Atom(self.name, 'is not null')

    def time_between(self, start: datetime, end: datetime) -> Pred:
        """On the key: id_floor(start) <= id < id_floor(end)."""
        return And(
            (Atom(self.name, '>=', (id_floor(start),)), Atom(self.name, '<', (id_floor(end),)))
        )


def normalize(pred: Pred, negate: bool = False) -> Pred:
    """Push NOT down to the atoms (De Morgan), leaving only And, Or, and Atom."""
    match pred:
        case Atom(column, op, values):
            return Atom(column, NEGATE[op], values) if negate else pred
        case Not(item):
            return normalize(item, not negate)
        case And(items):
            parts = tuple(normalize(item, negate) for item in items)
            return Or(parts) if negate else And(parts)
        case Or(items):
            parts = tuple(normalize(item, negate) for item in items)
            return And(parts) if negate else Or(parts)
    raise TypeError(f'not a predicate: {pred!r}')


def _join(parts: list[Rendered], word: str) -> Rendered:
    sql = '(' + f' {word} '.join(part[0] for part in parts) + ')'
    return sql, [param for part in parts for param in part[1]]


def _render(pred: Pred, atom: Callable[[Atom], Rendered]) -> Rendered:
    match pred:
        case Atom():
            return atom(pred)
        case And(items):
            return _join([_render(item, atom) for item in items], 'AND')
        case Or(items):
            return _join([_render(item, atom) for item in items], 'OR')
    raise TypeError(f'not a normalized predicate: {pred!r}')


def _sqlite_value(value: Any) -> Any:
    return value.bytes if isinstance(value, uuid.UUID) else value


def _bounds_atom(atom: Atom, stats: Collection[str]) -> Rendered:
    """One atom as a condition on a sealed chunk's bounds."""
    if atom.column not in stats:
        return 'TRUE', []
    low, high, nulls = (quote(name) for name in bound_columns(atom.column))
    values = [_sqlite_value(value) for value in atom.values]
    match atom.op:
        case '=':
            return f'({low} <= ? AND {high} >= ?)', [values[0], values[0]]
        case '!=':
            return f'NOT ({low} = ? AND {high} = ?)', [values[0], values[0]]
        case '<' | '<=':
            return f'{low} {atom.op} ?', values
        case '>' | '>=':
            return f'{high} {atom.op} ?', values
        case 'between':
            return f'({high} >= ? AND {low} <= ?)', values
        case 'not between':
            return f'({low} < ? OR {high} > ?)', values
        case 'in':
            if not values:
                return 'FALSE', []
            parts = [(f'({low} <= ? AND {high} >= ?)', [value, value]) for value in values]
            return _join(parts, 'OR')
        case 'not in':
            if not values:
                return 'TRUE', []  # x NOT IN () is true, even for NULL
            parts = [(f'({low} = ? AND {high} = ?)', [value, value]) for value in values]
            sql, params = _join(parts, 'OR')
            return f'NOT {sql}', params
        case 'is null':
            return f'{nulls} > 0', []
        case 'is not null':
            # Null counts are over-estimates, so never compare them with the row count.
            return f'{low} IS NOT NULL', []
    raise ValueError(f'unknown operator {atom.op!r}')


def bounds_sql(pred: Pred, stats: Collection[str]) -> Rendered:
    """The bounds part of the pruning condition (NULL on a sealed chunk acts as FALSE)."""
    return _render(normalize(pred), lambda atom: _bounds_atom(atom, stats))


def prune_sql(pred: Pred | None, stats: Collection[str]) -> Rendered:
    """The full candidate condition on the tracking table."""
    if pred is None:
        return 'TRUE', []
    sql, params = bounds_sql(pred, stats)
    return f'({CANDIDATE} OR {sql})', params


def duckdb_key(value: Any) -> Any:
    """How a key value is passed to DuckDB. The seam an experiment will settle."""
    return as_uuid(value)


def row_sql(
    pred: Pred | None,
    dialect: str = 'sqlite',
    *,
    key: str | None = None,
    key_value: Callable[[Any], Any] = duckdb_key,
) -> Rendered:
    """The same predicate on the rows of one chunk, for 'sqlite' or 'duckdb'.

    In SQLite, UUID values are passed as 16-byte blobs. In DuckDB, values on the key
    column go through `key_value` (default: a UUID) and other UUID values are blobs.
    """
    if dialect not in ('sqlite', 'duckdb'):
        raise ValueError(f'unknown dialect {dialect!r}')
    if pred is None:
        return 'TRUE', []

    def convert(atom: Atom, value: Any) -> Any:
        if dialect == 'duckdb' and atom.column == key:
            return key_value(as_blob(value))
        return _sqlite_value(value)

    def atom(atom: Atom) -> Rendered:
        col = quote(atom.column)
        values = [convert(atom, value) for value in atom.values]
        match atom.op:
            case '=' | '!=' | '<' | '<=' | '>' | '>=':
                return f'{col} {atom.op} ?', values
            case 'between' | 'not between':
                return f'({col} {atom.op.upper()} ? AND ?)', values
            case 'in' | 'not in':
                if not values:
                    return ('FALSE' if atom.op == 'in' else 'TRUE'), []
                marks = ', '.join('?' * len(values))
                return f'{col} {atom.op.upper()} ({marks})', values
            case 'is null' | 'is not null':
                return f'{col} {atom.op.upper()}', []
        raise ValueError(f'unknown operator {atom.op!r}')

    return _render(normalize(pred), atom)
