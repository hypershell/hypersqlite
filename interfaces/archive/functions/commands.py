# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The `db` command group and the `Database` mixin, on CmdKit v3. Runs against the prototype.

An application lists the group among its own commands, as it would CmdKit's ConfigCommand:

    from hypersqlite.commands import Database, DBCommand

    class Server(Application, Database):  # self.db is a hypersqlite.Connection
        def run(self) -> None:
            hypersqlite.maintain(self.db)  # or from the application's own scheduler
            ...

    class TaskHeron(ApplicationGroup):
        \"\"\"Run tasks from a shared queue.\"\"\"

        name = 'th'
        commands = (Server, Client, DBCommand)

The group takes what it works on from the application above it: the site directory is the
`database.path` setting of that application's configuration (or TH_DATABASE_PATH in the
environment), by default a `db` folder in the application's data directory
(`context.default.lib`). Each command is one library function: `db maintain` is
`hypersqlite.maintain(conn)`, and so on.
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
    def db(self) -> hypersqlite.Connection:
        """The site's index.db, opened on first use and closed when the command ends."""
        conn = hypersqlite.connect(
            self.database_path,
            create=False,
            timeout=self.database_timeout.total_seconds(),
        )
        self.exit_stack.callback(conn.close)
        return conn


class TableCommand(Application, Database):
    """A db command that works on some hyper tables (default: all of them)."""

    @argument
    def tables(self, *table: str) -> tuple[str, ...]:
        """Hyper tables to work on (default: all)."""
        ...

    def chosen(self) -> list[str]:
        known = hypersqlite.tables(self.db)
        if unknown := [name for name in self.tables if name not in known]:
            raise ArgumentError(f'not a hyper table: {", ".join(unknown)}')
        return list(self.tables) or known


class DBMaintain(Application, Database):
    """Rotate idle chunks, seal, archive, collect files: one pass of hypersqlite.maintain.

    Run it from whatever scheduler you already have (cron, a systemd timer, a task queue).
    One maintainer runs at a time, by a lease in index.db; if another holds it, this exits 0
    and does nothing. It never clears a dirty count: that is `db check --repair`.
    """

    name = 'maintain'

    @option
    def lease(self, ttl: str = '10m') -> TimeDelta:
        """How long the lease lasts if this run dies holding it."""
        return TimeDelta(ttl)

    @option('-v')
    def verbose(self, chosen: bool = False) -> bool:
        """Say what was done, even when nothing was."""
        ...

    def run(self) -> None:
        done = hypersqlite.maintain(self.db, lease=self.lease.total_seconds())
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
        print(f'{self.table}: new active chunk {hypersqlite.rotate(self.db, self.table)}')


class DBSeal(TableCommand):
    """Seal every closing chunk whose grace has passed."""

    name = 'seal'

    def run(self) -> None:
        for table in self.chosen():
            print(f'{table}: sealed {len(hypersqlite.seal(self.db, table)[table])}')


class DBArchive(TableCommand):
    """Convert to Parquet every sealed chunk whose ids are all older than archive_after."""

    name = 'archive'

    def run(self) -> None:
        for table in self.chosen():
            print(f'{table}: archived {len(hypersqlite.archive(self.db, table)[table])}')


class DBGC(Application, Database):
    """Delete files queued for deletion whose grace has passed."""

    name = 'gc'

    def run(self) -> None:
        print(f'removed {len(hypersqlite.gc(self.db))} files')


class DBCheck(TableCommand):
    """Verify sealed chunks' bounds and report orphan files and dirty chunks.

    Exits 1 if a problem remains. --repair recomputes bounds and clears every dirty count,
    which is only safe when no writer is live anywhere: stop them first and add --yes.
    """

    name = 'check'

    @option
    def repair(self, chosen: bool = False) -> bool:
        """Fix what can be fixed (stop every writer first)."""
        ...

    @option
    def yes(self, chosen: bool = False) -> bool:
        """Confirm that no writer is running."""
        ...

    def run(self) -> int:
        if self.repair and not self.yes:
            raise Failure(
                '--repair is only safe with every writer stopped: add --yes', ExitStatus.USAGE
            )
        failed = False
        for table in self.chosen():
            report = hypersqlite.check(self.db, table, repair=self.repair)[table]
            for chunk, column, why in report.bad_bounds:
                print(f'{table}: chunk {chunk} {column}: {why}')
            for what in ('orphans', 'missing', 'dirty', 'repaired'):
                if found := getattr(report, what):
                    print(f'{table}: {what}: {", ".join(map(str, found))}')
            left = not report.ok and not self.repair
            failed |= left or bool(report.orphans or report.missing)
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
        report = hypersqlite.drop_before(self.db, self.table, self.before)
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
        print(f'{self.table}: registered {len(hypersqlite.rebuild(self.db, self.table))} chunks')


class DBInfo(Application, Database):
    """Show every hyper table: policy, chunks by state, rows, size on disk."""

    name = 'info'

    def run(self) -> None:
        print(hypersqlite.info(self.db))


class DBCommand(ApplicationGroup):
    """Look after the database: maintenance, checks, retention."""

    name = 'db'
    commands = (DBMaintain, DBRotate, DBSeal, DBArchive, DBGC, DBCheck, DBDrop, DBRebuild, DBInfo)
