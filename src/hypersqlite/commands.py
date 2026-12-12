# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0
# Provisional: the `db` command names, the Database and MaintainedDatabase mixins, and the
#   maintenance default may change with the interface rulings: naming and maintenance default
#   (axes 6, 10). See interfaces/scenarios.md.

"""The `db` command group and the mixins an application uses, on CmdKit v3.

An application lists `DbCommand` among its own commands, as it would CmdKit's
`ConfigCommand`. Like that group it needs nothing else: the site is found from the
application above it (its configuration, environment and lib directory)::

    class Pipeline(ApplicationGroup):
        \"\"\"Run the pipeline.\"\"\"

        name = 'pipeline'
        commands = (Serve, Submit, DbCommand, ConfigCommand)

.. code-block:: console

    $ pipeline db info
    $ pipeline db check --repair
    $ pipeline db maintain --loop --interval 60s
    $ pipeline db drop alert --before 2026-01-01 --yes

The application's own commands mix in `Database` for ``self.store``, or `MaintainedDatabase`
for a long-running command that maintains the site as it goes (``self.maintain()``).
"""

from __future__ import annotations

import time
from collections.abc import Callable
from datetime import UTC, datetime
from functools import cached_property
from pathlib import Path
from typing import Any, ClassVar

from cmdkit.app import Application, ApplicationGroup
from cmdkit.exit import ExitStatus, Failure
from cmdkit.options import Options, argument, option, setting
from cmdkit.types import DateTime, TimeDelta

from hypersqlite.ids import id_floor
from hypersqlite.tables import Store, describe

__all__ = ['Database', 'MaintainedDatabase', 'DbCommand']

WAIT = TimeDelta('30s')
EVERY = TimeDelta('60s')


class Database(Options):
    """
    Database.

    Where the application keeps its HyperSQLite site. ``database.path`` in configuration
    (``<PREFIX>_DATABASE_PATH`` in the environment) is the site directory; by default a
    folder named ``db`` in the program's lib directory. ``self.store`` opens it on first
    use and closes it when the command is done.
    """

    database_clock: ClassVar[Callable[[], datetime] | None] = None  # tests inject a clock

    @setting
    def database_path(self, path: str = '') -> Path:
        """The site directory (default: db in the program's lib directory)."""
        return Path(path).expanduser() if path else self.context.default.lib / 'db'

    @setting
    def database_timeout(self, wait: TimeDelta = WAIT) -> float:
        """How long to wait for a lock held by another process."""
        return wait.total_seconds()

    @cached_property
    def store(self) -> Store:
        store = Store(
            self.database_path,
            clock=type(self).database_clock,  # from the class: a plain function stays unbound
            busy_timeout=self.database_timeout,
        )
        return self.exit_stack.enter_context(store)


class MaintainedDatabase(Database):
    """
    Database.

    For a long-running command: ``self.maintain()`` runs a maintenance pass (rotate what is
    due, seal, warm replicas, collect files) under the site's lease, at most once every
    ``database.maintain_every``. Call it from the command's own loop; it returns at once when
    a pass is not due or another process holds the lease. There is no background thread.
    Pass ``--no-maintain`` when cron runs ``db maintain`` instead.
    """

    @option('--no-maintain')
    def database_maintain(self, enabled: bool = True) -> bool:
        """Leave maintenance to `db maintain`."""
        ...

    @setting
    def database_maintain_every(self, every: TimeDelta = EVERY) -> float:
        """The least time between two maintenance passes by this command."""
        return every.total_seconds()

    _last_pass: float | None = None

    def maintain(self) -> dict[str, Any] | None:
        """One maintenance pass if one is due and the lease is free; what it did, or None."""
        if not self.database_maintain:
            return None
        now = time.monotonic()
        if self._last_pass is not None and now - self._last_pass < self.database_maintain_every:
            return None
        if self._last_pass is None:  # give a kept lease back when the command ends
            self.exit_stack.callback(self._release)
        self._last_pass = now
        return self.store.maintain(keep_lease=True)

    def _release(self) -> None:
        with self.store.lease():  # held by us: given back on exit
            pass


def hyper_tables(store: Store, names: tuple[str, ...]) -> list[str]:
    """The named tables (default: every hyper table), refusing any that is not hyper."""
    known = sorted(name for name in store.tables() if store.table(name).is_hyper)
    if unknown := [name for name in names if name not in known]:
        raise Failure(f'not hyper tables: {", ".join(unknown)}', ExitStatus.USAGE)
    return list(names) or known


class DbInfo(Application, Database):
    """Show each table: hyper or ordinary, its policies and its chunks."""

    name = 'info'

    def run(self) -> None:
        print(describe(self.store.info()))


class DbCheck(Application, Database):
    """
    Check hyper tables: bounds of sealed chunks, chunks left dirty, orphan and missing files.

    With --repair, only claims that can be told stale are cleared (their process on this host
    has exited), and bounds are recomputed for broken chunks and for chunks those claims held.
    Claims by live processes, or by another host's, are left alone. Exits with status 65 if
    anything is left wrong.
    """

    name = 'check'

    @argument
    def tables(self, *names: str) -> tuple[str, ...]:
        """Hyper tables to check (default: all)."""
        ...

    @option
    def repair(self, chosen: bool = False) -> bool:
        """Repair what can be repaired safely."""
        ...

    def run(self) -> int:
        bad = 0
        for name in hyper_tables(self.store, self.tables):
            report = self.store.table(name).check(repair=self.repair)
            problems = [
                *(f'chunk {c} {col}: {why}' for c, col, why in report.bad_bounds),
                *(f'chunk {c} dirty' for c in report.dirty),
                *(
                    f'stale claim on chunk {c.chunk} by {c.host}:{c.pid}'
                    for c in report.stale_claims
                ),
                *(f'chunk {c} dirty beyond its claims' for c in report.unclaimed),
                *(f'missing file for chunk {c}' for c in report.missing),
                *(f'orphan file {path.name}' for path in report.orphans),
            ]
            if report.repaired:
                print(f'{name}: repaired {len(report.repaired)} chunks')
            for line in problems:
                print(f'{name}: {line}')
            if not problems:
                print(f'{name}: ok')
            bad += bool(problems)
        return ExitStatus.DATA if bad else ExitStatus.SUCCESS


class DbMaintain(Application, Database):
    """
    Maintain the site: rotate what is due, seal, warm replicas, collect files.

    One pass under the site's maintenance lease, or a pass every --interval with --loop.
    A pass is skipped (status 75 for a single pass) while another process holds the lease.
    """

    name = 'maintain'

    @option
    def loop(self, chosen: bool = False) -> bool:
        """Keep going until interrupted."""
        ...

    @option
    def interval(self, every: TimeDelta = EVERY) -> float:
        """Time between passes with --loop."""
        return every.total_seconds()

    def run(self) -> int:
        while True:
            report = self.store.maintain(keep_lease=self.loop)
            if report is None and not self.loop:
                print('another process holds the maintenance lease')
                return ExitStatus.TEMPORARY
            for name, done in (report or {}).items():
                if name == 'gc':
                    print(f'collected {len(done)} files')
                else:
                    print(
                        f'{name}: rotated {int(done["rotated"])}, sealed {len(done["sealed"])}, '
                        f'warmed {len(done["warmed"])}'
                    )
            if not self.loop:
                return ExitStatus.SUCCESS
            time.sleep(self.interval)


class DbRotate(Application, Database):
    """Close a hyper table's active chunk now and start a new one, whatever its policy."""

    name = 'rotate'

    @argument
    def table(self, name: str) -> str:
        """Hyper table to rotate."""
        ...

    def run(self) -> None:
        (name,) = hyper_tables(self.store, (self.table,))
        print(f'{name}: new active chunk {self.store.table(name).rotate()}')


class DbSeal(Application, Database):
    """Seal closing chunks whose grace period has passed."""

    name = 'seal'

    @argument
    def tables(self, *names: str) -> tuple[str, ...]:
        """Hyper tables (default: all)."""
        ...

    def run(self) -> None:
        with self.store.lease() as held:
            if not held:
                raise Failure('another process holds the maintenance lease', ExitStatus.TEMPORARY)
            for name in hyper_tables(self.store, self.tables):
                print(f'{name}: sealed {len(self.store.table(name).seal_due())}')


class DbWarm(Application, Database):
    """
    Build the Parquet replicas columnar_after says are due, or one chunk's with --chunk.

    A replica is built from a sealed, clean chunk, beside its .db, and kept until a write
    makes it stale. Analytics build missing replicas on demand; warming builds them ahead.
    """

    name = 'warm'

    @argument
    def tables(self, *names: str) -> tuple[str, ...]:
        """Hyper tables (default: all)."""
        ...

    @option
    def chunk(self, chunk_id: str | None = None) -> str | None:
        """Build this chunk's replica (it must be sealed and clean), due or not."""
        ...

    def run(self) -> None:
        names = hyper_tables(self.store, self.tables)
        if self.chunk is not None and len(names) != 1:
            raise Failure('--chunk needs exactly one table', ExitStatus.USAGE)
        with self.store.lease() as held:
            if not held:
                raise Failure('another process holds the maintenance lease', ExitStatus.TEMPORARY)
            for name in names:
                table = self.store.table(name)
                if self.chunk is None:
                    print(f'{name}: warmed {len(table.warm_due())}')
                elif (path := table.refresh(self.chunk)) is None:
                    raise Failure(f'{name}: chunk {self.chunk} is not sealed and clean')
                else:
                    print(f'{name}: {path.name}')


class DbGc(Application, Database):
    """Delete files queued for deletion whose grace period has passed."""

    name = 'gc'

    def run(self) -> None:
        print(f'collected {len(self.store.gc())} files')


class DbDrop(Application, Database):
    """
    Remove every row of a hyper table older than a time.

    Whole chunks before it are unregistered (their files collected after grace); rows are
    deleted from the chunks that straddle it.
    """

    name = 'drop'

    @argument
    def table(self, name: str) -> str:
        """Hyper table."""
        ...

    @option
    def before(self, when: DateTime) -> datetime:
        """Remove rows whose id is older than this time (UTC unless it says otherwise)."""
        return when if when.tzinfo else when.replace(tzinfo=UTC)

    @option
    def yes(self, chosen: bool = False) -> bool:
        """Really remove them (without it, only say what would go)."""
        ...

    def run(self) -> None:
        (name,) = hyper_tables(self.store, (self.table,))
        table = self.store.table(name)
        if not self.yes:
            plan = table.plan(table.c[table.key] < id_floor(self.before))  # type: ignore[index]
            print(
                f'{name}: {len(plan)} chunks may hold rows before {self.before:%Y-%m-%d %H:%M}; '
                f'pass --yes to remove them'
            )
            return
        report = table.drop_before(self.before)
        print(
            f'{name}: dropped {len(report.dropped)} chunks, trimmed '
            f'{sum(report.trimmed.values())} rows from {len(report.trimmed)}'
        )


class DbRebuild(Application, Database):
    """Register chunk files a hyper table's tracking rows have lost (from the files)."""

    name = 'rebuild'

    @argument
    def table(self, name: str) -> str:
        """Hyper table."""
        ...

    def run(self) -> None:
        (name,) = hyper_tables(self.store, (self.table,))
        print(f'{name}: registered {len(self.store.table(name).rebuild_index())} chunks')


class DbCommand(ApplicationGroup):
    """
    Look after the application's database.

    The site is the application's ``database.path``. ``maintain``, ``seal`` and ``warm``
    take the site's maintenance lease, so no two of them run at once; ``rotate``, ``gc``,
    ``drop``, ``rebuild`` and ``check --repair`` do not take it.
    """

    name = 'db'
    commands = (DbInfo, DbCheck, DbMaintain, DbRotate, DbSeal, DbWarm, DbGc, DbDrop, DbRebuild)
