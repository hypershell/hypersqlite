# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Prototype of a typed ORM surface over the HyperSQLite engine, for one exploration round.

Not the API: nothing here is adopted. See interfaces/orm/README.md.
"""

from orm_proto.expr import avg, count, count_distinct, max, median, min, quantile, sum
from orm_proto.model import MINT, NULL, Col, Hyper, Indexed, Key, Ref, Stat, Table, default
from orm_proto.query import Page, Query
from orm_proto.store import AsyncStore, ScopeError, SetReport, Store

__all__ = [
    'Table', 'Hyper', 'Key', 'Stat', 'Col', 'Indexed', 'Ref', 'MINT', 'NULL', 'default',
    'Query', 'Page', 'Store', 'AsyncStore', 'ScopeError', 'SetReport',
    'count', 'sum', 'avg', 'min', 'max', 'median', 'count_distinct', 'quantile',
]  # fmt: skip
