# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The scope's checks on one row: whether a condition holds, and what an insert is stamped with.

A scope is a condition per model, bound to a store (`db.scoped(Task.owner == 'ada')`): ANDed into
every read and checked on every write. Reads need nothing here (the planner ANDs the condition
in); writes evaluate it on the row they would leave behind, in Python, as SQLite would.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from hypersqlite.predicate import And, Atom, Not, Or, Pred

__all__ = ['holds', 'equalities', 'columns']


def holds(pred: Pred | None, row: Mapping[str, Any]) -> bool:
    """Whether a predicate is true of one row's values (Python values, as a model holds them).

    As in SQL, a comparison with NULL is not true, and neither is its negation.
    """
    return _truth(pred, row) is True


def _truth(pred: Pred | None, row: Mapping[str, Any]) -> bool | None:
    """Three-valued: True, False, or None (unknown, a NULL in a comparison)."""
    match pred:
        case None:
            return True
        case And(items):
            found = [_truth(item, row) for item in items]
            if False in found:
                return False
            return None if None in found else True
        case Or(items):
            found = [_truth(item, row) for item in items]
            if True in found:
                return True
            return None if None in found else False
        case Not(item):
            inner = _truth(item, row)
            return None if inner is None else not inner
        case Atom(column, op, values):
            return _atom(row[column], op, values)
    raise TypeError(f'cannot evaluate {pred!r} on a row')


def _atom(v: Any, op: str, values: tuple[Any, ...]) -> bool | None:
    if op == 'is null':
        return v is None
    if op == 'is not null':
        return v is not None
    if v is None:
        return None
    match op:
        case '=':
            return v == values[0]
        case '!=':
            return v != values[0]
        case '<':
            return v < values[0]
        case '<=':
            return v <= values[0]
        case '>':
            return v > values[0]
        case '>=':
            return v >= values[0]
        case 'between':
            return values[0] <= v <= values[1]
        case 'not between':
            return not values[0] <= v <= values[1]
        case 'in':
            return v in values
        case 'not in':
            return v not in values
    raise TypeError(f'cannot evaluate the operator {op!r} on a row')


def equalities(pred: Pred | None) -> dict[str, Any]:
    """`column = value` atoms ANDed at the top of a scope: what an insert may be stamped with."""
    match pred:
        case Atom(column, '=', (value,)):
            return {column: value}
        case And(items):
            out: dict[str, Any] = {}
            for item in items:
                out.update(equalities(item))
            return out
    return {}


def columns(pred: Pred | None) -> set[str]:
    """Every column a predicate reads."""
    match pred:
        case Atom(column, _, _):
            return {column}
        case And(items) | Or(items):
            return set().union(*(columns(item) for item in items))
        case Not(item):
            return columns(item)
    found = getattr(pred, 'column', None)  # a key window (Since), before it is resolved
    return {found} if isinstance(found, str) else set()
