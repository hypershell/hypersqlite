# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0
# Provisional: the exported names may change with the interface rulings (all axes, naming above
#   all). See interfaces/scenarios.md.

"""SQLite with time-chunked hyper tables, and Parquet replicas of sealed chunks for analytics.

Provisional: the public surface is under review; names and signatures may change.
"""

from hypersqlite.duck import DuckSession
from hypersqlite.errors import HyperError, IdRangeError, NotExactError, PlanMismatchError
from hypersqlite.ids import id_floor, id_time
from hypersqlite.predicate import Col
from hypersqlite.tables import Chunk, Column, Columns, Plan, Policy, Store, Table, describe

__version__ = '0.0.0a0'

__all__ = [
    'Store',
    'Table',
    'Column',
    'Columns',
    'Plan',
    'Chunk',
    'Policy',
    'Col',
    'DuckSession',
    'describe',
    'id_floor',
    'id_time',
    'HyperError',
    'IdRangeError',
    'NotExactError',
    'PlanMismatchError',
]
