# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A read connection's view of one table and, under a scope, the guard that holds reads to it.

**The view.** A chunk connection a read opens can carry a TEMP view named like the table,
`SELECT * FROM main.<table> WHERE <predicate>`. SQL that names the table without a schema reads
the view (SQLite looks in `temp` first), so it sees only the predicate's rows, and SQLite keeps
the plans it makes on the table itself (E11). Every chunk connection an engine plan opens
carries one with the plan's predicate. The values never enter the SQL text: the view reads
them through `_hsq_scope(i)`, a deterministic function over values held in Python, so a
quote, a NUL or a long value in them changes nothing in what the view says (E39). Setting
new values of the same predicate is an assignment; a predicate of another shape remakes the
view, which costs a DROP and a CREATE.

**The guard.** Under a scope (a scoped store's, a role's), a read connection also carries an
authorizer that lists what a statement may do and refuses the rest:

- read the table in `main` only through the library's own views of the scope, and read the
  views. SQLite names the innermost view or CTE a read comes through, and a CTE takes any name
  a statement writes, so these views take a name made at random once per process (SCOPE_VIEW,
  WALK_VIEW), which no statement on the connection can learn; the table's bare name is a view
  over SCOPE_VIEW;
- read a table in another schema only when the read's join names it;
- select, call a function (not `load_extension`) and recurse.

So no statement on the connection reads a row of the table outside the view, by any name:
`main.<table>`, a subquery, a CTE, `INDEXED BY`, a count, a row id. Making or dropping a view
or trigger, `ATTACH`, every `PRAGMA` and every other table (the chunk's `_meta`, SQLite's
statistics, `dbstat`, `sqlite_dbpage`) are refused. While the library itself remakes the view,
or counts the rows past a bound for a key walk, the guard lets it through; those statements
carry the random mark in their text (`private`), as Python runs a statement it has kept
prepared without asking the authorizer again, and no other SQL may replay one. If remaking the
view fails, the connection is left with no view and no values, and the guard refuses every
read of the table until a view is set again.

DuckDB has no authorizer: a read that runs there carries its scope in its SQL, and the hatch
copies a scoped store's rows before any SQL runs (see `hypersqlite.hatch`).
"""

from __future__ import annotations

import re
import secrets
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from itertools import count
from typing import Any

from hypersqlite.catalog import quote
from hypersqlite.predicate import Pred, row_sql

__all__ = [
    'View', 'Guard', 'ReadConnection', 'view_of', 'set_view', 'library', 'private', 'WALK_VIEW',
]  # fmt: skip

SCOPE_FUNCTION = '_hsq_scope'
# Under a guard the scope's views take names no SQL on the connection can learn, made once per
# process. SQLite names the innermost view or CTE a read comes through, and a CTE takes any
# name, so a name a statement could write (the table's own) would prove nothing.
_SECRET = secrets.token_hex(16)
SCOPE_VIEW = f'_hsq_scope_{_SECRET}'  # the scope's rows; the table's bare name reads it
WALK_VIEW = f'_hsq_walk_{_SECRET}'  # the same rows, read through the key's index (E38)

_TOKENS = re.compile(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|\?")

_ALLOWED = frozenset({sqlite3.SQLITE_SELECT, sqlite3.SQLITE_RECURSIVE})


@dataclass(frozen=True, slots=True)
class View:
    """What a read connection's view of one table holds."""

    table: str
    where: str  # SQLite SQL on the table's rows, with `?` for each value
    values: tuple[Any, ...]
    guard: bool = False  # a scope's view: reads of the table go through it, or are refused
    joins: frozenset[tuple[str, str]] = frozenset()  # (schema, table) a guarded read may join
    walk: str | None = None  # the key's index: WALK_VIEW reads the same rows through it

    @property
    def shape(self) -> tuple[Any, ...]:
        return (self.table, self.where, self.guard, self.joins, self.walk)


def view_of(
    table: str,
    pred: Pred | None,
    *,
    key: str | None = None,
    guard: bool = False,
    joins: frozenset[tuple[str, str]] = frozenset(),
    walk: str | None = None,
) -> View:
    """The view of a table's rows meeting a predicate (every row with None)."""
    sql, params = row_sql(pred, key=key)
    return View(table, sql, tuple(params), guard, joins, walk)


def private(sql: str) -> str:
    """The library's own statement, run past a guard, marked so no other SQL is the same text:
    Python keeps prepared statements by their text, and runs a kept one without asking the
    authorizer again."""
    return f'{sql} /* {_SECRET} */'


def _through_function(sql: str) -> str:
    """The predicate with each `?` (outside quotes) read through the scope function."""
    n = count()
    return _TOKENS.sub(
        lambda m: f'{SCOPE_FUNCTION}({next(n)})' if m.group(0) == '?' else m.group(0), sql
    )


class Guard:
    """The authorizer of a scoped read connection (see the module's notes)."""

    __slots__ = ('table', 'views', 'readable', 'joins', 'library')

    def __init__(self) -> None:
        self.table: str | None = None  # None: no view, so no read of any table passes
        self.views: frozenset[str] = frozenset()  # the secret views a read of the table may pass
        self.readable: frozenset[str] = frozenset()  # the views in temp a statement may read
        self.joins: frozenset[tuple[str, str]] = frozenset()
        self.library = False  # True only while the library runs its own statement

    def __call__(
        self, action: int, arg1: str | None, arg2: str | None, db: str | None, source: str | None
    ) -> int:
        if self.library:
            return sqlite3.SQLITE_OK
        if action == sqlite3.SQLITE_READ:
            if db == 'main' and arg1 == self.table:
                return sqlite3.SQLITE_OK if source in self.views else sqlite3.SQLITE_DENY
            if db == 'temp' and arg1 in self.readable:
                return sqlite3.SQLITE_OK
            if (db, arg1) in self.joins:
                return sqlite3.SQLITE_OK
            return sqlite3.SQLITE_DENY
        if action == sqlite3.SQLITE_FUNCTION:
            return sqlite3.SQLITE_DENY if arg2 == 'load_extension' else sqlite3.SQLITE_OK
        return sqlite3.SQLITE_OK if action in _ALLOWED else sqlite3.SQLITE_DENY


class ReadConnection(sqlite3.Connection):
    """A read connection that can carry a view and, under a scope, a guard."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.view_shape: tuple[Any, ...] | None = None
        self.view_values: tuple[Any, ...] | None = None
        self.guard: Guard | None = None
        self.create_function(SCOPE_FUNCTION, 1, self._value, deterministic=True)

    def _value(self, i: int) -> Any:
        values = self.view_values
        if values is None:
            raise LookupError('the read view holds no values')
        return values[i]

    def install_guard(self) -> None:
        """Hold this connection's reads to its view, from now on (see Guard)."""
        self.guard = Guard()
        self.set_authorizer(self.guard)


@contextmanager
def library(conn: sqlite3.Connection) -> Iterator[None]:
    """Run the library's own statement past a guard (a no-op without one)."""
    guard = conn.guard if isinstance(conn, ReadConnection) else None
    if guard is None:
        yield
        return
    guard.library = True
    try:
        yield
    finally:
        guard.library = False


def set_view(conn: ReadConnection, view: View) -> None:
    """Point the connection's view at these rows: before every read under a scope.

    Values of the same shape are assigned; another shape remakes the view. Until that succeeds
    the connection holds no values and, under a guard, no view: every read of the table fails.
    """
    if view.guard and conn.guard is None:
        raise RuntimeError('a scope view on a connection without a guard')
    if conn.view_shape != view.shape:
        conn.view_shape = conn.view_values = None
        guard = conn.guard
        if guard is not None:  # nothing passes until the new view is made
            guard.table, guard.views, guard.readable = view.table, frozenset(), frozenset()
            guard.joins = frozenset()
        table, where = quote(view.table), _through_function(view.where)
        with library(conn):
            for name in (view.table, SCOPE_VIEW, WALK_VIEW):
                conn.execute(private(f'DROP VIEW IF EXISTS temp.{quote(name)}'))
            if guard is None:  # a plan's view: the bare name holds the rows, no guard
                conn.execute(
                    f'CREATE TEMP VIEW {table} AS SELECT * FROM main.{table} WHERE {where}'
                )
            else:  # the bare name reads the secret view, the only kind the guard trusts
                scope, walk = quote(SCOPE_VIEW), quote(WALK_VIEW)
                conn.execute(
                    private(f'CREATE TEMP VIEW {scope} AS SELECT * FROM main.{table} WHERE {where}')
                )
                conn.execute(private(f'CREATE TEMP VIEW {table} AS SELECT * FROM {scope}'))
                trusted = {SCOPE_VIEW}
                if view.walk is not None:
                    conn.execute(
                        private(
                            f'CREATE TEMP VIEW {walk} AS SELECT * FROM main.{table} '
                            f'INDEXED BY {quote(view.walk)} WHERE {where}'
                        )
                    )
                    trusted.add(WALK_VIEW)
                guard.views = frozenset(trusted)
                guard.readable = frozenset({view.table, *trusted})
                guard.joins = view.joins
        conn.view_shape = view.shape
    conn.view_values = view.values
