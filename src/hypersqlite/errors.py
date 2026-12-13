# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0
# Provisional: error names, and when IdRangeError is raised, may change with the interface
#   rulings: naming and the supplied-id question (axis 6). See interfaces/scenarios.md.

"""Exceptions."""

__all__ = [
    'HyperError',
    'NotExactError',
    'IdRangeError',
    'PlanMismatchError',
    'ScopeError',
    'TransactionError',
]


class HyperError(Exception):
    """Base for errors raised by this library."""


class NotExactError(HyperError):
    """A predicate has a part DuckDB would not evaluate exactly as SQLite does."""


class IdRangeError(HyperError):
    """An inserted id lies further from now than the table's id tolerance allows."""


class PlanMismatchError(HyperError):
    """Plan.verify found that the pruned read and the full read disagree."""


class ScopeError(HyperError, PermissionError):
    """A write that would leave a row outside a scoped store's scope, or a call the scope
    refuses (the hatch without `scoped_duck_rows`, or past it; a join to a scoped model)."""


class TransactionError(HyperError):
    """A call a transaction block refuses: a write to a hyper table through it, a nested block,
    a DuckDB route inside it, a write through the store itself from the thread or task holding
    the block (it would wait on its own lock), or a block used after it closed."""
