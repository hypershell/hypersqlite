# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0
"""The command groups and the mixins an application uses, on CmdKit v3.

An application lists `DatabaseCommand` among its own commands, as it would CmdKit's
`ConfigCommand`, and `ServeCommand`, `RoleCommand` and `TokenCommand` when it serves
(`hypersqlite[server]`). They need nothing else: the site is found from the application above
them (its configuration, environment and lib directory), and its models and roles from the
application's class::

    class Tasks(ApplicationGroup):
        \"\"\"Run the task service.\"\"\"

        name = 'tasks'
        models = (Task,)
        roles = Roles(owner=Role({Task: See(...)}))
        commands = (ConfigCommand, DatabaseCommand, ServeCommand, RoleCommand, TokenCommand)

.. code-block:: console

    $ tasks db info
    $ tasks db chunks task
    $ tasks db maintain --loop --interval 60s
    $ tasks db drop task --before 2026-01-01 --yes
    $ tasks role add ada owner
    $ tasks token ada
    $ tasks serve

The application's own commands mix in `Database` for ``self.db`` (the typed store over the
application's models) and ``self.store`` (its tables layer), or `MaintainedDatabase` for a
long-running command that maintains the site as it goes (``self.maintain()``). An application
with no `models` gets the tables layer alone.
"""

from __future__ import annotations

import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar

from cmdkit.app import Application, ApplicationGroup
from cmdkit.exit import ExitStatus, Failure
from cmdkit.options import Options, argument, option, setting
from cmdkit.types import DateTime, TimeDelta

from hypersqlite.backup import (
    S3,
    BackupError,
    Directory,
    Target,
    backups,
    probe,
    restore,
    verify,
)
from hypersqlite.errors import HyperError, OffloadError
from hypersqlite.ids import datetime_text, id_floor, id_time
from hypersqlite.model import info_of
from hypersqlite.replica import install_extensions
from hypersqlite.tables import Store, describe

if TYPE_CHECKING:
    from hypersqlite.roles import Roles
    from hypersqlite.server import Auth
    from hypersqlite.store import Store as TypedStore

__all__ = [
    'Database',
    'MaintainedDatabase',
    'DatabaseCommand',
    'DbCommand',
    'ServerSettings',
    'BackupSettings',
    'ServeCommand',
    'RoleCommand',
    'TokenCommand',
]

WAIT = TimeDelta('30s')
EVERY = TimeDelta('60s')
TTL = TimeDelta('1h')


def root_of(app: Any) -> Any:
    """The application at the top of the chain of commands (the one with models and roles)."""
    while app.parent is not None:
        app = app.parent
    return app


def models_of(app: Any) -> tuple[type, ...]:
    """The models the top application's class declares (`models = (Task, ...)`)."""
    return tuple(getattr(type(root_of(app)), 'models', ()) or ())


def roles_of(app: Any) -> Roles | None:
    """The roles the top application's class declares (`roles = Roles(...)`), or None."""
    return getattr(type(root_of(app)), 'roles', None)


class Database(Options):
    """
    Database.

    Where the application keeps its HyperSQLite site. ``database.path`` in configuration
    (``<PREFIX>_DATABASE_PATH`` in the environment) is the site directory; by default a
    folder named ``db`` in the program's lib directory. ``self.store`` opens it on first
    use and closes it when the command is done.
    """

    # tests inject a clock; read from the class, so a plain function stays unbound
    database_clock: ClassVar[Callable[[], datetime] | None] = None

    @setting
    def database_path(self, path: str = '') -> Path:
        """The site directory (default: db in the program's lib directory)."""
        return Path(path).expanduser() if path else self.context.default.lib / 'db'

    @setting
    def database_timeout(self, wait: TimeDelta = WAIT) -> float:
        """How long to wait for a lock held by another process."""
        return wait.total_seconds()

    @cached_property
    def db(self) -> TypedStore:
        """The typed store over the application's models, with its roles (opened on first use)."""
        from hypersqlite.store import Store as TypedStore

        try:
            db = TypedStore(
                self.database_path,
                *models_of(self),
                clock=type(self).database_clock,  # pyright: ignore[reportAttributeAccessIssue]
                busy_timeout=self.database_timeout,
                roles=roles_of(self),
            )
        except HyperError as error:  # a table's chunks index.db does not register, say
            raise Failure(str(error), ExitStatus.DATA) from error
        return self.exit_stack.enter_context(db)

    @cached_property
    def store(self) -> Store:
        """The tables layer: the typed store's, when the application declares models."""
        if models_of(self):
            return self.db.engine
        store = Store(
            self.database_path,
            clock=type(self).database_clock,  # pyright: ignore[reportAttributeAccessIssue]
            busy_timeout=self.database_timeout,
        )
        return self.exit_stack.enter_context(store)

    def hyper_tables(self, names: tuple[str, ...]) -> list[str]:
        """The named hyper tables, by table or model name (default: every hyper table)."""
        models = {m.__name__.lower(): info_of(m).table for m in models_of(self)}
        return hyper_tables(self.store, tuple(models.get(n.lower(), n) for n in names))


class MaintainedDatabase(Database):
    """
    Database.

    For a long-running command over a store whose automatic maintenance is off (``db auto
    off``): ``self.maintain()`` runs a maintenance pass (rotate what is due, seal, warm
    replicas, collect files) under the site's lease, at most once every
    ``database.maintain_every``. Call it from the command's own loop; it returns at once when
    a pass is not due or another process holds the lease. Pass ``--no-maintain`` when cron
    runs ``db maintain`` instead. With automatic maintenance on, it is not needed.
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
        site = self.store.site
        checks = [
            (label, table)
            for name in self.hyper_tables(self.tables)
            for label, table in [
                (name, name),
                *((f'{name} (map of {m.column})', m.map) for m in site.maps(name)),
            ]
        ]
        for name, table in checks:
            report = site.check(table, repair=self.repair)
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
                *(f'chunk {c} offloaded, with no stub and none queued' for c in report.unstubbed),
                *(f'chunk {c} recorded here, and its file is a stub' for c in report.stubs),
            ]
            if report.repaired:
                print(f'{name}: repaired {len(report.repaired)} chunks')
            for path in report.removed:
                print(f'{name}: removed {path.name}, left by a process that died')
            for line in problems:
                print(f'{name}: {line}')
            if report.offloaded:
                print(
                    f'{name}: {report.offloaded} chunks offloaded, '
                    f'{len(report.unswapped)} of them with their file here until gc'
                )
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
                    mapped = f', mapped {len(done["mapped"])}' if 'mapped' in done else ''
                    print(
                        f'{name}: rotated {int(done["rotated"])}, '
                        f'sealed {len(done["sealed"])}{mapped}, warmed {len(done["warmed"])}'
                    )
            if not self.loop:
                return ExitStatus.SUCCESS
            time.sleep(self.interval)


class DbAuto(Application, Database):
    """
    Show or set the store's automatic maintenance.

    With no argument, show it: on or off, the least time between passes, when the next pass
    is due, the last pass's error, and why this process would start none. ``on`` or ``off``
    sets it for every process that opens the store; off, run ``db maintain`` from cron.
    Rotation stays on the insert path either way.
    """

    name = 'auto'

    @argument
    def state(self, value: str | None = None) -> str | None:
        """on or off (default: show it)."""
        ...

    @option
    def every(self, every: TimeDelta | None = None) -> float | None:
        """The least time between two passes (with on)."""
        return None if every is None else every.total_seconds()

    def run(self) -> None:
        if self.state not in (None, 'on', 'off'):
            raise Failure(f'expected on or off, not {self.state!r}', ExitStatus.USAGE)
        if self.every is not None and self.state != 'on':
            raise Failure('--every goes with on', ExitStatus.USAGE)
        if self.state is not None:
            self.store.set_auto_maintain(self.state == 'on', every=self.every)
        state = self.store.auto_maintain()
        every = timedelta(seconds=state['every'])
        if not state['on']:
            print(f'automatic maintenance: off (passes every {every} when on)')
        else:
            due = 'now' if state['due'] is None else datetime_text(state['due'])
            print(f'automatic maintenance: on, every {every}, next pass due {due}')
        if state['off_here']:
            print(f'not in this process: {state["off_here"]}')
        if state['error']:
            print(f'last pass: {state["error"]}')


class DbRotate(Application, Database):
    """Close a hyper table's active chunk now and start a new one, whatever its policy."""

    name = 'rotate'

    @argument
    def table(self, name: str) -> str:
        """Hyper table to rotate."""
        ...

    def run(self) -> None:
        (name,) = self.hyper_tables((self.table,))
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
            for name in self.hyper_tables(self.tables):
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
        names = self.hyper_tables(self.tables)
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
        (name,) = self.hyper_tables((self.table,))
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
        for chunk in report.kept:
            print(f'{name}: chunk {chunk} is offloaded and holds newer rows too: kept whole')


class DbRebuild(Application, Database):
    """
    Register chunk files a hyper table's tracking rows have lost (from the files).

    After index.db is lost, this restores a hyper table from its folder: run it for each hyper
    table before the application opens the store. It opens the store without the application's
    models, since opening with them would register each table afresh, with none of its chunks.
    """

    name = 'rebuild'

    @argument
    def table(self, name: str) -> str:
        """Hyper table."""
        ...

    @cached_property
    def store(self) -> Store:
        """The store without the application's models (see the command's help)."""
        store = Store(
            self.database_path,
            clock=type(self).database_clock,  # pyright: ignore[reportAttributeAccessIssue]
            busy_timeout=self.database_timeout,
        )
        return self.exit_stack.enter_context(store)

    def run(self) -> None:
        models = {m.__name__.lower(): info_of(m).table for m in models_of(self)}
        name = models.get(self.table.lower(), self.table)
        if name in self.store.tables():
            (name,) = hyper_tables(self.store, (name,))
        elif name.startswith('_') or not (self.database_path / name).is_dir():
            raise Failure(f'not hyper tables: {name}', ExitStatus.USAGE)
        try:
            found = self.store.rebuild_index(name)
        except KeyError as error:  # a folder that holds no chunk of that name
            if 'no chunk records one' not in str(error):
                raise
            raise Failure(f'not hyper tables: {name}', ExitStatus.USAGE) from None
        print(f'{name}: registered {len(found)} chunks')


class DbChunks(Application, Database):
    """
    List a hyper table's chunks: state, rows, the time its keys span, and its replica.

    One line a chunk, oldest first. A live chunk has no rows or span recorded yet; an offloaded
    one's rows are only in the backup target.
    """

    name = 'chunks'

    @argument
    def table(self, name: str) -> str:
        """Hyper table, or its model's name."""
        ...

    def run(self) -> None:
        (name,) = self.hyper_tables((self.table,))
        refs = self.store.site.plan(name, None, prune=False).chunks
        for ref in refs:
            rows = f'{ref.rows:>10,}' if ref.rows is not None else f'{"live":>10}'
            if ref.key_min is not None and ref.key_max is not None:
                span = (
                    f'{id_time(ref.key_min):%Y-%m-%d %H:%M:%S} to {id_time(ref.key_max):%H:%M:%S}'
                )
            else:
                span = '-'
            replica = 'fresh' if ref.fresh else ('stale' if ref.replica is not None else 'none')
            dirty = ', dirty' if ref.dirty else ''
            held = 'offloaded' if ref.remote else f'replica {replica}'
            print(f'{ref.id}  {ref.state:<7}{dirty}  {rows} rows  {span}  {held}')
        print(f'{name}: {len(refs)} chunks')


class BackupSettings(Options, section='backup'):
    """
    Backup.

    Where ``db backup`` puts the site's backups: ``backup.target`` is a directory, or
    ``s3://bucket/prefix`` on an S3-compatible store at ``backup.endpoint``, with static keys
    (``backup.access_key`` and ``backup.secret_key``, or ``<PREFIX>_BACKUP_ACCESS_KEY`` and
    ``<PREFIX>_BACKUP_SECRET_KEY`` in the environment). A backup needs put, get, head and list
    on the target, and never deletes.
    """

    @setting
    def backup_target(self, target: str = '') -> str:
        """A directory, or s3://bucket/prefix."""
        return target

    @setting
    def backup_endpoint(self, address: str = '') -> str:
        """The S3-compatible store's address (https://..., or http:// for a local server)."""
        return address

    @setting
    def backup_region(self, region: str = 'us-east-1') -> str:
        """The region requests are signed for."""
        return region

    @setting
    def backup_access_key(self, key: str = '') -> str:
        """The S3 access key id."""
        return key

    @setting
    def backup_secret_key(self, key: str = '') -> str:
        """The S3 secret key (best kept in the environment)."""
        return key

    @setting
    def backup_replicas(self, chosen: bool = True) -> bool:
        """Put each sealed chunk's fresh Parquet replica in the backup too."""
        return chosen

    @setting
    def backup_addressing(self, style: str = 'path') -> str:
        """How objects are addressed on S3: path (endpoint/bucket/key) or virtual
        (bucket.endpoint/key)."""
        return style

    @setting
    def backup_ca_file(self, path: str = '') -> str:
        """A private certificate authority for an https endpoint, as a PEM file."""
        return path

    def backup_to(self) -> Target:
        """The target these settings name."""
        given = self.backup_target
        if not given:
            raise Failure(
                'set backup.target: a directory, or s3://bucket/prefix', ExitStatus.CONFIG
            )
        if not given.startswith('s3://'):
            return Directory(given)
        bucket, _, prefix = given.removeprefix('s3://').partition('/')
        missing = [
            name
            for name, value in (
                ('backup.access_key', self.backup_access_key),
                ('backup.secret_key', self.backup_secret_key),
            )
            if not value
        ]
        if missing:
            raise Failure(f'an S3 target needs {", ".join(missing)}', ExitStatus.CONFIG)
        try:
            return S3(
                bucket,
                prefix=prefix,
                endpoint=self.backup_endpoint,
                region=self.backup_region,
                access_key=self.backup_access_key,
                secret_key=self.backup_secret_key,
                addressing=self.backup_addressing,
                ca_file=self.backup_ca_file or None,
            )
        except (ValueError, OSError) as error:
            raise Failure(f'backup settings: {error}', ExitStatus.CONFIG) from error


def _failed(error: HyperError | OSError) -> Failure:
    return Failure(
        str(error), ExitStatus.IO_ERROR if isinstance(error, OSError) else ExitStatus.DATA
    )


def _size(count: float) -> str:
    for unit in ('B', 'KiB', 'MiB', 'GiB'):
        if count < 1024 or unit == 'GiB':
            return f'{count:.0f} {unit}' if unit == 'B' else f'{count:.1f} {unit}'
        count /= 1024
    return f'{count:.1f} TiB'


class DbBackup(Application, Database, BackupSettings):
    """
    Back up the site to backup.target.

    Sealed chunks the last backup already holds are named again, not copied; the rest go up
    compressed, with this backup's copy of index.db, then its manifest, last. Status 75 while
    another backup of this site is running.
    """

    name = 'backup'

    def run(self) -> int:
        target = self.backup_to()
        try:
            report = self.store.backup(target, replicas=self.backup_replicas)
        except (BackupError, OSError) as error:
            raise _failed(error) from error
        if report is None:
            print('another backup of this site is running')
            return ExitStatus.TEMPORARY
        print(
            f'backup {report.name}: {report.shared} sealed chunks ({report.reused} named again '
            f'from {report.parent or "no parent"}, {report.found} already there), {report.live} '
            f'live, {report.replicas} replicas; {report.uploaded} objects, '
            f'{_size(report.written)} written in {report.seconds:.1f}s'
        )
        limit = f' of {_size(report.limit)} one request takes' if report.limit else ''
        print(f'largest object {_size(report.largest)}{limit}: {report.largest_key}')
        return ExitStatus.SUCCESS


class DbBackups(Application, BackupSettings):
    """List the backups in backup.target, newest first."""

    name = 'backups'

    def run(self) -> None:
        try:
            found = backups(self.backup_to())
        except (BackupError, OSError) as error:
            raise _failed(error) from error
        for item in found:
            print(item.name)
        if not found:
            print('no backups')


class DbVerify(Application, BackupSettings):
    """
    Check a backup in backup.target (default: the newest) against its manifest.

    Every object must be there at its size; with --full every byte is read and checked.
    Exits with status 65 if anything is missing or wrong.
    """

    name = 'verify'

    @argument
    def backup(self, name: str | None = None) -> str | None:
        """The backup to check (default: the newest)."""
        ...

    @option
    def full(self, chosen: bool = False) -> bool:
        """Read every object and check its checksum."""
        ...

    def run(self) -> int:
        try:
            report = verify(self.backup_to(), self.backup, full=self.full)
        except (BackupError, OSError) as error:
            raise _failed(error) from error
        for label, keys in (
            ('missing', report.missing),
            ('wrong size', report.wrong_size),
            ('wrong checksum', report.wrong_checksum),
        ):
            for key in keys:
                print(f'{report.name}: {label}: {key}')
        how = 'read and checked' if report.full else 'present at their sizes'
        if report.ok:
            print(f'{report.name}: ok, {report.objects} objects {how}')
            return ExitStatus.SUCCESS
        return ExitStatus.DATA


class DbRestore(Application, Database, BackupSettings):
    """
    Restore a backup from backup.target (default: the newest) into database.path.

    database.path must hold no site: a missing folder, or an empty one. The site appears only
    when it is whole and every table checks clean. The site is not opened first. Offloaded chunks
    stay in the target, which the site then reads them from; --bring-back downloads them too.
    """

    name = 'restore'

    @argument
    def backup(self, name: str | None = None) -> str | None:
        """The backup to restore (default: the newest)."""
        ...

    @option
    def bring_back(self, chosen: bool = False) -> bool:
        """Download the offloaded chunks too, so the site needs the target no more."""
        ...

    def run(self) -> None:
        try:
            report = restore(
                self.backup_to(), self.database_path, self.backup, bring_back=self.bring_back
            )
        except (BackupError, OSError) as error:
            raise _failed(error) from error
        print(
            f'restored {report.name} into {report.path}: {report.chunks} chunks ({report.live} '
            f'live, {report.offloaded} left in the target), {report.replicas} replicas, '
            f'{_size(report.bytes)} read in {report.seconds:.1f}s'
        )


class DbProbe(Application, BackupSettings):
    """
    Check backup.target before first use: put, head, list and get must work.

    Writes one small object under probe/ and deletes it if delete is allowed (a backup never
    deletes, so a target that refuses it is fine). Exits with status 69 if a needed call fails.
    """

    name = 'probe'

    def run(self) -> int:
        report = probe(self.backup_to())
        for step in ('put', 'head', 'list', 'get', 'delete'):
            done = getattr(report, step)
            why = report.errors.get(step, '')
            if step == 'delete':
                state = 'allowed' if done else 'not allowed (a backup never deletes)'
            else:
                state = 'ok' if done else 'FAILED'
            print(f'{step}: {state}{f" ({why})" if why and not done else ""}')
        return ExitStatus.SUCCESS if report.ok else ExitStatus.UNAVAILABLE


class DbOffload(Application, Database, BackupSettings):
    """
    Offload old sealed chunks to backup.target: their rows are then only there.

    Takes the chunks past their table's offload_after that the last backup is proven to hold,
    and says why of any it leaves. Run it after db backup. The files here go once the table's
    grace has passed (db maintain, or db gc). Status 75 while a backup of this site is running.
    """

    name = 'offload'

    @argument
    def tables(self, *names: str) -> tuple[str, ...]:
        """Hyper tables to offload from (default: every one with offload_after)."""
        ...

    def run(self) -> int:
        chosen = self.hyper_tables(self.tables) if self.tables else [None]
        target = self.backup_to()
        for table in chosen:
            try:
                report = self.store.offload(target, table)
            except ValueError as error:
                raise Failure(str(error), ExitStatus.USAGE) from error
            except (HyperError, OSError) as error:
                raise _failed(error) from error
            if report is None:
                print('a backup of this site is running')
                return ExitStatus.TEMPORARY
            for item in report.skipped:
                print(f'{item.table}: left chunk {item.chunk}: {item.why}')
            print(
                f'offloaded {len(report.offloaded)} chunks to {target!r} (backup '
                f'{report.backup}), {_size(report.bytes)} to free here'
            )
        return ExitStatus.SUCCESS


class DbRestoreChunk(Application, Database, BackupSettings):
    """
    Bring one offloaded chunk's file back from the target.

    It is read with backup.target's settings if they are set, or else from the address the store
    records, with HYPERSQLITE_S3_ACCESS_KEY and HYPERSQLITE_S3_SECRET_KEY. The chunk then
    takes writes again, and is offloaded again only if offload_after lets it go. Status 75 while
    a backup of this site is running.
    """

    name = 'restore-chunk'

    @argument
    def table(self, name: str) -> str:
        """Hyper table, or its model's name."""
        ...

    @argument
    def chunk(self, chunk_id: str) -> str:
        """The chunk's id, as db chunks lists it."""
        ...

    def run(self) -> int:
        (name,) = self.hyper_tables((self.table,))
        try:
            target = self.backup_to() if self.backup_target else None
            done = self.store.restore_chunk(name, self.chunk, target)
        except (KeyError, ValueError) as error:
            raise Failure(str(error.args[0]), ExitStatus.USAGE) from error
        except (OffloadError, OSError) as error:
            raise _failed(error) from error
        if done is None:
            print('a backup of this site is running')
            return ExitStatus.TEMPORARY
        print(f'{name}: chunk {self.chunk} is here')
        return ExitStatus.SUCCESS


class DbRetarget(Application, Database, BackupSettings):
    """
    Record that the target that holds the offloaded chunks is now backup.target.

    For a bucket or folder the operator moved or renamed. Copy the objects first: this copies
    and deletes nothing, and refuses unless every offloaded chunk's objects are there at their
    sizes. --full reads each one and checks its content: do so before the old objects go.
    """

    name = 'retarget'

    @option
    def full(self, chosen: bool = False) -> bool:
        """Download every offloaded chunk's objects, and check their checksums."""
        ...

    def run(self) -> int:
        try:
            report = self.store.retarget(self.backup_to(), full=self.full)
        except (OffloadError, OSError) as error:
            raise _failed(error) from error
        if report is None:
            print('a backup of this site is running')
            return ExitStatus.TEMPORARY
        if not report.chunks:
            print('no chunk is offloaded: there is no address to change')
            return ExitStatus.SUCCESS
        print(f'{report.chunks} offloaded chunks are read from {report.target} now')
        if not report.full:
            print('their objects are there at their sizes; --full reads and checks each one')
        if not report.backup:
            print('the last backup is not there: back up again')
        return ExitStatus.SUCCESS


class DbExtensions(Application):
    """
    Install DuckDB's sqlite and httpfs extensions into a directory, on a host with network.

    The library never installs one on its own. sqlite builds replicas faster; httpfs reads
    offloaded chunks in an S3 target. Name the directory to a store as extension_directory, or
    in HYPERSQLITE_DUCKDB_EXTENSIONS. A host without network takes a copy of the directory,
    from the same platform and version of DuckDB.
    """

    name = 'extensions'

    @argument
    def directory(self, path: str) -> str:
        """Where to put them."""
        ...

    @option
    def repository(self, address: str | None = None) -> str | None:
        """Where to get them (default: DuckDB's own repository)."""
        ...

    def run(self) -> None:
        try:
            done = install_extensions(self.directory, self.repository)
        except (HyperError, OSError) as error:
            raise Failure(str(error), ExitStatus.UNAVAILABLE) from error
        print(f'installed {", ".join(done)} into {self.directory}')


class DatabaseCommand(ApplicationGroup):
    """
    Look after the application's database.

    The site is the application's ``database.path``; its tables are made from the
    application's models, which name tables here as well as their table names do.
    ``maintain``, ``seal`` and ``warm`` take the site's maintenance lease, so no two of them
    run at once, nor with a pass an insert started (``auto`` shows or sets those); ``rotate``,
    ``gc``, ``drop``, ``rebuild`` and ``check --repair`` do not.
    ``backup``, ``backups``, ``verify``, ``restore``, ``probe``, ``offload``, ``restore-chunk``
    and ``retarget`` use ``backup.target``; ``backup``, ``offload``, ``restore-chunk`` and
    ``retarget`` take the site's backup lease, and ``restore`` goes only into an empty
    ``database.path``.
    """

    name = 'db'
    commands = (
        DbInfo,
        DbChunks,
        DbCheck,
        DbMaintain,
        DbAuto,
        DbRotate,
        DbSeal,
        DbWarm,
        DbGc,
        DbDrop,
        DbRebuild,
        DbBackup,
        DbBackups,
        DbVerify,
        DbRestore,
        DbProbe,
        DbOffload,
        DbRestoreChunk,
        DbRetarget,
        DbExtensions,
    )


DbCommand = DatabaseCommand  # the earlier name


# ---------------------------------------------------------------- serving (hypersqlite[server])


class ServerSettings(Options, section='server'):
    """
    Server.

    Where ``serve`` listens, and how tokens are verified. By default the application signs
    its own tokens (``token``) with an Ed25519 key at ``server.key`` (default: server-key.pem
    in the program's lib directory, made on first use, mode 600). Set ``server.public_key``
    (PEM, or a path to one) or ``server.jwks`` (an address) to accept an outside issuer's
    tokens instead. The issuer and audience default to the program's name.
    """

    @setting
    def server_host(self, host: str = '127.0.0.1') -> str:
        """Address to listen on."""
        return host

    @setting
    def server_port(self, port: int = 8000) -> int:
        """Port to listen on."""
        return port

    @setting
    def server_key(self, path: str = '') -> Path:
        """The application's own signing key (default: server-key.pem in the lib directory)."""
        return Path(path).expanduser() if path else self.context.default.lib / 'server-key.pem'

    @setting
    def server_issuer(self, issuer: str = '') -> str:
        """The `iss` every token must carry (default: the program's name)."""
        return issuer or root_of(self).name

    @setting
    def server_audience(self, audience: str = '') -> str:
        """The `aud` every token must hold (default: the program's name)."""
        return audience or root_of(self).name

    @setting
    def server_public_key(self, key: str = '') -> str:
        """An outside issuer's public key: PEM text or a path to it."""
        return key

    @setting
    def server_jwks(self, address: str = '') -> str:
        """An outside issuer's JWKS address."""
        return address

    @property
    def server_own_key(self) -> bool:
        """Whether tokens are the application's own (no outside issuer is configured)."""
        return not (self.server_public_key or self.server_jwks)

    def server_auth(self) -> Auth:
        """How tokens are verified, from these settings."""
        from hypersqlite.server import Auth, make_key

        audience, issuer = self.server_audience, self.server_issuer
        if self.server_public_key and self.server_jwks:
            raise Failure('set one of server.public_key and server.jwks', ExitStatus.CONFIG)
        if self.server_public_key:
            return Auth(public_key=self.server_public_key, audience=audience, issuer=issuer)
        if self.server_jwks:
            return Auth(jwks=self.server_jwks, audience=audience, issuer=issuer)
        make_key(self.server_key)
        return Auth.own(self.server_key, audience=audience, issuer=issuer)


def _roles(app: Any) -> Roles:
    found = roles_of(app)
    if found is None:
        raise Failure(f'{root_of(app).name} declares no roles', ExitStatus.CONFIG)
    return found


class ServeCommand(Application, Database, ServerSettings):
    """
    Serve the application's models over HTTP, as its roles allow.

    One process on one host (``server.host``, ``server.port``): the generated routes for each
    model the roles name, and the routes the application's class lists in ``routes``, whose
    handlers can ask for the narrowed store (hypersqlite.server).
    """

    name = 'serve'

    def app(self) -> Any:
        """The Litestar application to serve; override to build your own."""
        from litestar import Litestar

        from hypersqlite.server import Server

        routes = list(getattr(type(root_of(self)), 'routes', ()) or ())
        plugin = Server(self.db, _roles(self), auth=self.server_auth())
        return Litestar(route_handlers=routes, plugins=[plugin])

    def run(self) -> None:
        import uvicorn

        uvicorn.run(self.app(), host=self.server_host, port=self.server_port, workers=1)


class RoleAdd(Application, Database, ServerSettings):
    """Grant an identity one of the application's roles."""

    name = 'add'

    @argument
    def subject(self, sub: str) -> str:
        """The identity's subject (a token's `sub`)."""
        ...

    @argument
    def role(self, name: str) -> str:
        """The role to grant."""
        ...

    @option
    def issuer(self, iss: str | None = None) -> str | None:
        """The identity's issuer (default: server.issuer)."""
        ...

    def run(self) -> None:
        roles = _roles(self)
        if self.role not in roles:
            raise Failure(
                f'no role {self.role!r} (roles: {", ".join(roles.names())})', ExitStatus.USAGE
            )
        iss = self.issuer or self.server_issuer
        added = self.db.members.add(iss, self.subject, self.role)
        held = 'granted' if added else 'held already'
        print(f'{self.subject} ({iss}): {self.role} {held}')


class RoleDrop(Application, Database, ServerSettings):
    """Take a role away from an identity (with no role named: every role it holds)."""

    name = 'drop'

    @argument
    def subject(self, sub: str) -> str:
        """The identity's subject."""
        ...

    @argument
    def role(self, name: str | None = None) -> str | None:
        """The role to take away (default: all)."""
        ...

    @option
    def issuer(self, iss: str | None = None) -> str | None:
        """The identity's issuer (default: server.issuer)."""
        ...

    def run(self) -> int:
        iss = self.issuer or self.server_issuer
        gone = self.db.members.drop(iss, self.subject, self.role)
        print(f'{self.subject} ({iss}): {gone} dropped')
        return ExitStatus.SUCCESS if gone else ExitStatus.DATA


class RoleShow(Application, Database):
    """Show a role: what it reads and changes in each model, its budget, and who holds it."""

    name = 'show'

    @argument
    def role(self, name: str) -> str:
        """The role."""
        ...

    def run(self) -> None:
        roles = _roles(self)
        if self.role not in roles:
            raise Failure(
                f'no role {self.role!r} (roles: {", ".join(roles.names())})', ExitStatus.USAGE
            )
        role = roles[self.role]
        default = ' (the default)' if roles.default == self.role else ''
        print(f'{self.role}{default}')
        for model, see in role.models.items():
            info = info_of(model)
            chosen = None if see.columns is None else {c.info.name for c in see.columns}
            reads = [n for n, c in info.columns.items() if chosen is None or n in chosen or c.key]
            scope = see.where
            shown = (
                'every row'
                if scope is None
                else ('a function of the identity' if callable(scope) else str(scope.pred))
            )
            print(f'  {model.__name__}: reads {", ".join(reads)}')
            print(f'    rows: {shown}')
            print(f'    update: {", ".join(sorted(c.info.name for c in see.update)) or "none"}')
            print(f'    insert: {", ".join(sorted(c.info.name for c in see.insert)) or "none"}')
        bounds = [f'{k} {v:,}' for k, v in vars(role.budget).items() if v is not None]
        print(f'  budget: {", ".join(bounds) or "none"}')
        held = [(i, s) for i, s, r in self.db.members.all() if r == self.role]
        print(f'  held by: {", ".join(f"{s} ({i})" for i, s in held) or "no one"}')


class RoleList(Application, Database):
    """List every role, and who holds which."""

    name = 'list'

    def run(self) -> None:
        roles = _roles(self)
        members = self.db.members.all()
        for name in roles.names():
            default = ' (the default)' if roles.default == name else ''
            count = sum(1 for _, _, r in members if r == name)
            print(f'{name}{default}: {count} held')
        for iss, sub, role in members:
            unknown = '' if role in roles else '  (no such role in the application)'
            print(f'  {sub} ({iss}): {role}{unknown}')


class RoleCommand(ApplicationGroup):
    """
    Manage who holds the application's roles.

    The roles are code (the application's ``roles``); who holds them is data, kept in the
    site's index.db by issuer and subject.
    """

    name = 'role'
    commands = (RoleAdd, RoleDrop, RoleShow, RoleList)


class TokenCommand(Application, ServerSettings):
    """
    Sign an identity token with the application's own key.

    The token names the subject, issuer and audience, and expires after --ttl; the roles it
    may act as are those the subject holds (``role add``). There is no login endpoint: give
    the token to its holder. Refused when the application accepts an outside issuer's tokens.
    """

    name = 'token'

    @argument
    def subject(self, sub: str) -> str:
        """The identity's subject."""
        ...

    @option
    def ttl(self, ttl: TimeDelta = TTL) -> TimeDelta:
        """How long the token is good for."""
        return ttl

    def run(self) -> None:
        from hypersqlite.server import make_key, sign

        if not self.server_own_key:
            raise Failure('tokens come from the outside issuer configured', ExitStatus.CONFIG)
        if make_key(self.server_key):
            print(f'made a signing key at {self.server_key}', file=sys.stderr)
        print(
            sign(
                self.server_key,
                sub=self.subject,
                issuer=self.server_issuer,
                audience=self.server_audience,
                ttl=self.ttl,
            )
        )
