# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0
# The engine's grammar, beneath the typed surface's conditions (hypersqlite.expr): its names may
#   change, since whether the engine is public is not ruled.

"""The pruning grammar: predicates rendered for the tracking table and for chunk rows."""

from __future__ import annotations

import math
import uuid
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from hypersqlite.catalog import bound_columns, quote
from hypersqlite.errors import NotExactError
from hypersqlite.ids import as_blob, as_uuid, datetime_text, id_floor

__all__ = [
    'Pred',
    'Atom',
    'And',
    'Or',
    'Not',
    'Col',
    'normalize',
    'prune_sql',
    'key_range',
    'window',
    'keeps_all',
    'bounds_sql',
    'row_sql',
    'duckdb_filter',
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


# The longest chain of one connective rendered flat. SQLite and DuckDB each refuse an
# expression deeper than a limit (1000 by default), and `a OR b OR c` is a chain as deep as its
# terms, so a longer join is rendered as a tree of such chains: 32,766 terms are 133 deep.
_FLAT = 64


def _chain(parts: list[Rendered], word: str) -> Rendered:
    sql = '(' + f' {word} '.join(part[0] for part in parts) + ')'
    return sql, [param for part in parts for param in part[1]]


def _join(parts: list[Rendered], word: str) -> Rendered:
    """Parts joined by AND or OR: one flat chain up to `_FLAT` of them, else chains of `_FLAT`
    joined in turn (the same condition, as AND and OR are associative in SQL's logic)."""
    while len(parts) > _FLAT:
        parts = [_chain(parts[i : i + _FLAT], word) for i in range(0, len(parts), _FLAT)]
    return _chain(parts, word)


def join_depth(count: int) -> int:
    """How deep `_join` makes the joins of `count` parts, above its deepest part."""
    depth = 0
    while count > _FLAT:
        depth += _FLAT - 1
        count = -(-count // _FLAT)
    return depth + max(count - 1, 0)


def flat_items(pred: And | Or) -> list[Pred]:
    """The items of an AND or an OR, with the items of any nested AND (or OR) in their place:
    `a | b | c` builds Or(Or(a, b), c), which renders as one join of three, not two deep."""
    found: list[Pred] = []
    for item in pred.items:
        if type(item) is type(pred):
            found += flat_items(item)  # type: ignore[arg-type]
        else:
            found.append(item)
    return found


def _render(pred: Pred, atom: Callable[[Atom], Rendered]) -> Rendered:
    match pred:
        case Atom():
            return atom(pred)
        case And() | Or():
            word = 'AND' if isinstance(pred, And) else 'OR'
            return _join([_render(item, atom) for item in flat_items(pred)], word)
    raise TypeError(f'not a normalized predicate: {pred!r}')


def _sqlite_value(value: Any) -> Any:
    if isinstance(value, uuid.UUID):
        return value.bytes
    if isinstance(value, datetime):
        return datetime_text(value)  # as rows store it, never sqlite3's own adapter
    return value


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


def _conjuncts(pred: Pred) -> Iterable[Pred]:
    """The items of a normalized predicate's top-level AND (nested ANDs flattened)."""
    if isinstance(pred, And):
        for item in pred.items:
            yield from _conjuncts(item)
    else:
        yield pred


def key_range(pred: Pred | None, key: str) -> tuple[bytes | None, bytes | None] | None:
    """The keys a predicate confines rows to, as (low, high) 16-byte blobs, both inclusive;
    None at an open end. None when it confines them to no range: no condition on the key at
    the top level, or only under OR or NOT. The range may be wider than the predicate (`>` is
    taken as `>=`): it narrows a search, and the predicate still decides.
    """
    if pred is None:
        return None
    low: bytes | None = None
    high: bytes | None = None
    found = False
    for item in _conjuncts(normalize(pred)):
        if not isinstance(item, Atom) or item.column != key:
            continue
        try:
            values = [as_blob(value) for value in item.values]
        except TypeError, ValueError:
            return None
        lo: bytes | None
        hi: bytes | None
        match item.op:
            case '=' | 'in' if values:
                lo, hi = min(values), max(values)
            case 'between':
                lo, hi = values
            case '>' | '>=':
                lo, hi = values[0], None
            case '<' | '<=':
                lo, hi = None, values[0]
            case _:
                continue
        found = True
        if lo is not None and (low is None or lo > low):
            low = lo
        if hi is not None and (high is None or hi < high):
            high = hi
    return (low, high) if found else None


_MILLIS = (1 << 80) - 1  # a UUIDv7's bits below its milliseconds


def window(pred: Pred | None, key: str) -> Pred | None:
    """The time window a condition keeps: its bounds on the key (top-level ANDs only), widened
    to whole milliseconds, and nothing else. None: no bound on the key, so every chunk."""
    found = key_range(pred, key)
    if found is None:
        return None
    low, high = found
    parts: list[Pred] = []
    if low is not None:
        parts.append(Atom(key, '>=', (uuid.UUID(int=as_uuid(low).int & ~_MILLIS),)))
    if high is not None:
        parts.append(Atom(key, '<=', (uuid.UUID(int=as_uuid(high).int | _MILLIS),)))
    if not parts:
        return None
    return parts[0] if len(parts) == 1 else And(tuple(parts))


def keeps_all(pred: Pred | None, key: str, low: bytes, high: bytes) -> bool:
    """Whether a condition on the key keeps every key from `low` to `high` (a chunk's recorded
    first and last key, both inclusive). Only a top-level AND of comparisons on the key is
    judged; anything else (an OR, a NOT, another column) is not known to, so False.
    """
    if pred is None:
        return True
    for item in _conjuncts(normalize(pred)):
        if not isinstance(item, Atom) or item.column != key:
            return False
        try:
            values = [as_blob(value) for value in item.values]
        except TypeError, ValueError:
            return False
        match item.op:
            case '>=':
                kept = low >= values[0]
            case '>':
                kept = low > values[0]
            case '<=':
                kept = high <= values[0]
            case '<':
                kept = high < values[0]
            case 'between':
                kept = low >= values[0] and high <= values[1]
            case '=' | 'in':
                kept = low == high and low in values
            case _:
                return False
        if not kept:
            return False
    return True


def duckdb_key(value: Any) -> Any:
    """How a key value is passed to DuckDB: a UUID (the key in a Parquet chunk is UUID, E3)."""
    return as_uuid(value)


def _row_atom(atom: Atom, values: list[Any]) -> Rendered:
    """One atom on the rows of a chunk, with its values already converted."""
    col = quote(atom.column)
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

    return _render(
        normalize(pred), lambda atom: _row_atom(atom, [convert(atom, v) for v in atom.values])
    )


_UNSAFE = object()
EXACT_FLOAT_INT = 1 << 53


def _parquet_value(value: Any, declared: str | None, is_key: bool, collated: bool) -> Any:
    """A value DuckDB compares on a Parquet column exactly as SQLite does, or _UNSAFE."""
    if isinstance(value, bool):  # SQLite binds 1 or 0, and so is it written here
        value = int(value)
    if is_key:  # UUID in Parquet: 16-byte values compare as unsigned bytes (E3)
        if isinstance(value, uuid.UUID):
            return value
        if isinstance(value, bytes | bytearray | memoryview) and len(value) == 16:
            return as_uuid(bytes(value))
        return _UNSAFE
    match declared:
        case 'INT' | 'INTEGER' if isinstance(value, int):
            return value
        case 'REAL' if isinstance(value, float) and not math.isnan(value):
            return value  # NaN binds as NULL in SQLite, and is a value in DuckDB
        case 'REAL' if isinstance(value, int) and abs(value) <= EXACT_FLOAT_INT:
            return float(value)
        case 'TEXT' if isinstance(value, str) and not collated:
            return value
        case 'TEXT' if isinstance(value, datetime) and not collated:
            return datetime_text(value)
        case 'BLOB' if isinstance(value, bytes | bytearray | memoryview):
            return bytes(value)
        case 'BLOB' if isinstance(value, uuid.UUID):
            return value.bytes
    return _UNSAFE


def _duck_literal(value: Any) -> str:
    """A DuckDB literal for a value _parquet_value accepted (a view takes no parameters)."""
    if isinstance(value, uuid.UUID):
        return f"'{value}'::UUID"
    if isinstance(value, bytes):
        return f"from_hex('{value.hex()}')"
    if isinstance(value, float) and math.isinf(value):
        return f"'{value}'::DOUBLE"  # bare, it reads as a column's name
    if isinstance(value, int | float):
        return repr(value)
    return "'" + str(value).replace("'", "''") + "'"


def duckdb_filter(
    pred: Pred | None, *, key: str, types: Mapping[str, str], collated: bool = False
) -> str:
    """The predicate as a DuckDB filter on a replica, exactly as SQLite evaluates it.

    Literals are inlined, so the filter can go into a view. Every value must be one DuckDB
    compares exactly as SQLite would on that column (`types`: declared type by column): same
    storage class, no collation. Anything else raises NotExactError rather than
    widening or narrowing the result, so a view built on it holds exactly the plan's rows.
    """
    if pred is None:
        return 'TRUE'

    def atom(item: Atom) -> Rendered:
        declared = types.get(item.column)
        values = [
            _parquet_value(value, declared, item.column == key, collated) for value in item.values
        ]
        if declared is None or any(value is _UNSAFE for value in values):
            raise NotExactError(
                f'{item.column} {item.op} {list(item.values)!r}: DuckDB would not compare this '
                f'exactly as SQLite does; read these rows through a plan instead'
            )
        return _row_atom(item, values)

    sql, params = _render(normalize(pred), atom)
    parts = sql.split('?')
    out = [parts[0]]
    for value, rest in zip(params, parts[1:], strict=True):
        out += [_duck_literal(value), rest]
    return ''.join(out)
