# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

# Prototype, not the API: the ORM exploration round (interfaces/orm/README.md).

"""The awaitable face: `from orm_proto.aio import Store` gives the same names, awaitable.

    async def search(db: Scoped[Store], ...) -> list[Task]:
        return await db.all(Task.where(...))

One spelling serves both: the method names and arguments are the sync store's, and which face
a function holds is in its annotation (and its import), not in the call.
"""

from orm_proto.store import AsyncStore as Store

__all__ = ['Store']
