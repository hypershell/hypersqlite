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
    'FormatError',
    'OffloadError',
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


class FormatError(HyperError):
    """A store whose format is newer than this release knows: a write to it is refused, and
    so is an open if this release cannot read it either. Upgrade the library to the release
    the message names, or later."""


class OffloadError(HyperError):
    """A chunk whose rows are only in the backup target cannot serve a call: a write to it, a
    read that only SQLite can do, no keys or no `httpfs` to read it with, a target out of
    reach, or an object there that is gone or that DuckDB cannot read. The message says which,
    and names the call that brings a chunk back: `db.restore_chunk`. An object damaged so that it
    still reads raises nothing here: `verify(target, full=True)` finds it."""
