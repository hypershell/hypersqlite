# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The `db` command group and the `Database` mixin, on CmdKit v3. Runs against the prototype.

An application lists the group among its own commands, as it would CmdKit's ConfigCommand:

    from hypersqlite.commands import Database, DBCommand

    class Server(Application, Database):  # self.db is the store
        ...

    class TaskHeron(ApplicationGroup):
        \"\"\"Run tasks from a shared queue.\"\"\"

        name = 'th'
        commands = (Server, Client, DBCommand)

The group takes what it works on from the application above it: the site directory is the
`database.path` setting of that application's configuration (or TH_DATABASE_PATH in the
environment), and by default a `db` folder in the application's data directory
(`context.default.lib`). Commands of the application itself mix in `Database` to get `self.db`.
"""

from __future__ import annotations

import sys
from datetime import UTC, datetime
from functools import cached_property
from pathlib import Path

from cmdkit import Application, ApplicationGroup, Options, argument, option, setting
from cmdkit.exit import ExitStatus, Failure
from cmdkit.options import ArgumentError
from cmdkit.types import DateTime, TimeDelta

sys.path.insert(0, str(Path(__file__).resolve().parent))
import proto as hypersqlite  # noqa: E402 -- the prototype stands in for the package

__all__ = ['Database', 'DBCommand']


class Database(Options, section='database'):
    """Database options."""

    @setting
    def database_path(self, path: str = '') -> Path:
        """Site directory (default: a db folder in the program's data directory)."""
        return Path(path).expanduser() if path else self.context.default.lib / 'db'

    @setting
    def database_timeout(self, wait: str = '30s') -> TimeDelta:
        """How long to wait for a lock before giving up."""
        return TimeDelta(wait)

    @cached_property
    def db(self) -> hypersqlite.Store:
        """The site, opened on first use and closed when the command ends."""
        store = hypersqlite.open(
            self.database_path,
            create=False,
            busy_timeout=self.database_timeout.total_seconds(),
        )
        return self.exit_stack.enter_context(store)


class TableCommand(Application, Database):
    """A db command that works on some hyper tables (default: all of them)."""

    @argument
    def tables(self, *table: str) -> tuple[str, ...]:
        """Hyper tables to work on (default: all)."""
        ...

    def chosen(self) -> list[str]:
        known = self.db.tables()
        if unknown := [name for name in self.tables if name not in known]:
            raise ArgumentError(f'not a hyper table: {", ".join(unknown)}')
        return list(self.tables) or known


class DBMaintain(Application, Database):
    """Rotate, seal, archive, repair stale dirty chunks, and collect files: one pass.

    Meant for cron (every few minutes). One maintainer runs at a time, by a lease in
    index.db; if another holds it, this exits 0 and does nothing.
    """

    name = 'maintain'

    @option
    def lease(self, ttl: str = '10m') -> TimeDelta:
        """How long the lease lasts if this run dies holding it."""
        return TimeDelta(ttl)

    @option
    def stale_after(self, age: str = '1h') -> TimeDelta:
        """How long a chunk must stay dirty before it is repaired."""
        return TimeDelta(age)

    @option('-v')
    def verbose(self, chosen: bool = False) -> bool:
        """Say what was done, even when nothing was."""
        ...

    def run(self) -> None:
        done = self.db.maintain(lease=self.lease, stale_after=self.stale_after)
        if done is None:
            if self.verbose:
                print(f'{self.prog}: another maintainer holds the lease')
        elif self.verbose or any(vars(done).values()):
            print(done)


class DBRotate(Application, Database):
    """Close a hyper table's active chunk now, whatever its policy."""

    name = 'rotate'

    @argument
    def table(self, table: str) -> str:
        """Hyper table."""
        ...

    def run(self) -> None:
        print(f'{self.table}: new active chunk {self.db.rotate(self.table)}')


class DBSeal(TableCommand):
    """Seal every closing chunk whose grace has passed."""

    name = 'seal'

    def run(self) -> None:
        for table in self.chosen():
            print(f'{table}: sealed {len(self.db.seal(table)[table])}')


class DBArchive(TableCommand):
    """Convert to Parquet every chunk its table's archive_after says is due."""

    name = 'archive'

    def run(self) -> None:
        for table in self.chosen():
            print(f'{table}: archived {len(self.db.archive(table)[table])}')


class DBGC(Application, Database):
    """Delete files queued for deletion whose grace has passed."""

    name = 'gc'

    def run(self) -> None:
        print(f'removed {len(self.db.gc())} files')


class DBCheck(TableCommand):
    """Verify sealed chunks' bounds and report orphan files and dirty chunks.

    Exits 1 if a problem remains. With --repair, bounds are recomputed under the maintenance
    lease, and a dirty count is cleared only once it has been seen for --stale-after.
    """

    name = 'check'

    @option
    def repair(self, chosen: bool = False) -> bool:
        """Fix what can be fixed."""
        ...

    @option
    def stale_after(self, age: str = '1h') -> TimeDelta:
        """How long a chunk must stay dirty before --repair clears it."""
        return TimeDelta(age)

    def run(self) -> int:
        failed = False
        for table in self.chosen():
            report = self.db.check(table, repair=self.repair, stale_after=self.stale_after)[table]
            for chunk, column, why in report.bad_bounds:
                print(f'{table}: chunk {chunk} {column}: {why}')
            for what in ('orphans', 'missing', 'dirty', 'repaired'):
                if found := getattr(report, what):
                    print(f'{table}: {what}: {", ".join(map(str, found))}')
            fixed = set(report.repaired)
            left = [c for c, _, _ in report.bad_bounds if c not in fixed] + [
                c for c in report.dirty if c not in fixed
            ]
            failed |= bool(left or report.orphans or report.missing)
            print(f'{table}: {"problems remain" if left else "ok"}')
        return ExitStatus.FAILURE if failed else ExitStatus.SUCCESS


class DBDrop(Application, Database):
    """Remove every row of a hyper table older than a time."""

    name = 'drop'

    @argument
    def table(self, table: str) -> str:
        """Hyper table."""
        ...

    @option
    def before(self, when: DateTime) -> datetime:
        """Remove rows older than this (local time unless a zone is given)."""
        return when.astimezone(UTC)

    @option
    def yes(self, chosen: bool = False) -> bool:
        """Really remove them (there is no undo)."""
        ...

    def run(self) -> None:
        if not self.yes:
            raise Failure(f'this deletes data in {self.table!r}: add --yes', ExitStatus.USAGE)
        report = self.db.drop_before(self.table, self.before)
        print(
            f'{self.table}: dropped {len(report.dropped)} chunks, trimmed '
            f'{sum(report.trimmed.values())} rows from {len(report.trimmed)}, '
            f'skipped {len(report.skipped)}'
        )


class DBRebuild(Application, Database):
    """Register chunk files that a hyper table's tracking rows have lost."""

    name = 'rebuild'

    @argument
    def table(self, table: str) -> str:
        """Hyper table."""
        ...

    def run(self) -> None:
        print(f'{self.table}: registered {len(self.db.rebuild(self.table))} chunks')


class DBInfo(Application, Database):
    """Show every hyper table: policy, chunks by state, rows, size on disk."""

    name = 'info'

    def run(self) -> None:
        print(self.db.info())


class DBCommand(ApplicationGroup):
    """Look after the database: maintenance, checks, retention."""

    name = 'db'
    commands = (DBMaintain, DBRotate, DBSeal, DBArchive, DBGC, DBCheck, DBDrop, DBRebuild, DBInfo)
