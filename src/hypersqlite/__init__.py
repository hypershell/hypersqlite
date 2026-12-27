# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""SQLite with time-chunked hyper tables, typed by msgspec models, and Parquet replicas of
sealed chunks for analytics.

    class Task(Hyper, rotate='@hourly'):
        owner: Stat[str]
        status: Stat[str]
        exit_code: Col[int | None] = NULL

    with Store('data/site', Task) as db:
        task = db.insert(Task(owner='ada', status='queued'))
        db.set(Task, task.id, status='done', exit_code=0)
        db.all(Task.where(Task.status == 'done').newest(10))
        mine = db.scoped(Task.owner == 'ada')     # reads narrowed, writes checked
        db.duck(t'SELECT median(x) FROM {Task}')  # the hatch: DuckDB SQL as a t-string

`hypersqlite.aio.Store` is the same store with the same names, awaitable. Roles (`Role`,
`Roles`, `See`) say what an identity may read and change: `db.as_role(name, who)` in-process,
and the optional Server (`hypersqlite[server]`, `hypersqlite.server`) over HTTP.

The typed surface is the interface. The engine beneath it, chunk files
tracked in index.db, is `hypersqlite.tables`; whether it is public is not ruled.
"""

from hypersqlite.errors import (
    FormatError,
    HyperError,
    IdRangeError,
    NotExactError,
    OffloadError,
    PlanMismatchError,
    ScopeError,
    TransactionError,
)
from hypersqlite.expr import (
    Column,
    Where,
    avg,
    count,
    count_distinct,
    max,
    median,
    min,
    quantile,
    sum,
)
from hypersqlite.ids import id_floor, id_time
from hypersqlite.model import (
    MINT,
    NULL,
    Col,
    Hyper,
    Indexed,
    Key,
    Mapped,
    Ref,
    Stat,
    Table,
    default,
)
from hypersqlite.planner import Planned
from hypersqlite.query import Page, Query
from hypersqlite.roles import Budget, BudgetError, Role, RoleReport, Roles, See, Who
from hypersqlite.store import Store, WriteReport

__version__ = '0.1.0a2'

__all__ = [
    'Store', 'Table', 'Hyper', 'Key', 'Stat', 'Col', 'Indexed', 'Mapped', 'Ref', 'MINT', 'NULL',
    'default',
    'Query', 'Page', 'Column', 'Where', 'Planned', 'WriteReport',
    'count', 'sum', 'avg', 'min', 'max', 'median', 'count_distinct', 'quantile',
    'id_floor', 'id_time',
    'Role', 'Roles', 'See', 'Budget', 'Who', 'RoleReport',
    'HyperError', 'IdRangeError', 'NotExactError', 'PlanMismatchError', 'ScopeError', 'BudgetError',
    'TransactionError', 'FormatError', 'OffloadError',
]  # fmt: skip
