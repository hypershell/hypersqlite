# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E17: updates that tell the library their new values.

`db.set(Task, key, status='done')` names the new values, so the library knows how each stats
column's bounds must widen before it writes. Today's update path cannot know that: it claims the
chunk (dirty + 1 and a claim row naming the process), lets the application write, then reads
the chunk's `_bounds` back and copies them to the tracking row, bumping the version.

Part 1 times one-row updates in sealed chunks three ways:

- today: the engine's dirty cycle (`Table.update`): claim; write; read `_bounds`, copy, release.
- known values: widen the tracking row's bounds from the values and claim, in one index
  transaction; write; release without reading `_bounds` (dirty - 1, version + 1, claim dropped).
- known values, no claim row: as above with only the dirty count (what a crash then leaves is
  shown, not recommended).

Part 2 runs a bulk `set_where` over a query, one transaction per chunk in parallel, and breaks
it part-way twice: an error in one chunk, then the process killed inside a chunk's write. It
shows what each leaves, what the call returns, and that running the same call again finishes
the job.
"""

import os
import statistics
import subprocess
import sys
import textwrap
import time
import uuid
from contextlib import contextmanager
from typing import Any

from _common import HERE, fmt_s, md_table, write_result

ORM = HERE.parent / 'interfaces' / 'orm'
sys.path.insert(0, str(ORM))

from orm_proto.fixture import Task, build  # noqa: E402

from hypersqlite.catalog import bound_columns, immediate, quote  # noqa: E402
from hypersqlite.chunk import chunk_path  # noqa: E402
from hypersqlite.ids import as_uuid  # noqa: E402
from hypersqlite.predicate import Col, prune_sql  # noqa: E402

UPDATES = int(os.environ.get('E17_UPDATES', '300'))
PER_HOUR = int(os.environ.get('E17_PER_HOUR', '2000'))
HOST = 'local'


# ---------------------------------------------------------------- part 1: one row


def find_chunk(site: Any, table: str, key: bytes) -> uuid.UUID:
    """The chunk holding a key, as Site.update finds it."""
    info = site.info(table)
    sql, params = prune_sql(Col(info.key) == key, info.stats)
    for (chunk,) in site.index.execute(
        f'SELECT id FROM {quote(table)} WHERE {sql} ORDER BY id DESC', params
    ).fetchall():
        chunk_id = as_uuid(chunk)
        if not chunk_path(site.path, table, chunk_id).exists():
            continue
        with site._chunk(info, chunk_id) as conn:
            if conn.execute(f'SELECT 1 FROM {quote(table)} WHERE id = ?', (key,)).fetchone():
                return chunk_id
    raise KeyError(key)


def widen_sql(info: Any, values: dict[str, Any]) -> tuple[list[str], list[Any]]:
    """SET terms widening the tracking row's bounds to cover the new values."""
    sets, params = [], []
    for column, value in values.items():
        if column not in info.stats:
            continue
        low, high, nulls = (quote(name) for name in bound_columns(column))
        if value is None:
            sets.append(f'{nulls} = {nulls} + 1')
            continue
        sets.append(f'{low} = CASE WHEN {low} IS NULL OR ? < {low} THEN ? ELSE {low} END')
        sets.append(f'{high} = CASE WHEN {high} IS NULL OR ? > {high} THEN ? ELSE {high} END')
        params += [value, value, value, value]
    return sets, params


@contextmanager
def known_cycle(site: Any, table: str, chunk_id: uuid.UUID, values: dict[str, Any], claim: bool):
    """Widen and claim before the write; release after it without reading _bounds."""
    info = site.info(table)
    name = quote(table)
    sets, params = widen_sql(info, values)
    token = uuid.uuid4().hex
    with immediate(site.index):
        site.index.execute(
            f'UPDATE {name} SET {", ".join([*sets, "dirty = dirty + 1"])} WHERE id = ?',
            [*params, chunk_id.bytes],
        )
        if claim:
            site.index.execute(
                'INSERT INTO "_claim" (token, tbl, chunk, host, pid, started) '
                "VALUES (?, ?, ?, ?, ?, '')",
                (token, table, chunk_id.bytes, HOST, os.getpid()),
            )
    try:
        with site._chunk(info, chunk_id) as conn, immediate(conn):
            yield conn
    finally:
        with immediate(site.index):
            if claim:
                site.index.execute('DELETE FROM "_claim" WHERE token = ?', (token,))
            site.index.execute(
                f'UPDATE {name} SET dirty = max(dirty - 1, 0), version = version + 1 WHERE id = ?',
                (chunk_id.bytes,),
            )


def one_row(world: Any) -> tuple[list[list[str]], dict[str, Any]]:
    db = world.db
    site = db.engine.site
    table = db.engine.table('task')
    sealed = [
        as_uuid(row[0])
        for row in site.index.execute("SELECT id FROM task WHERE state = 'sealed'").fetchall()
    ]
    keys = []
    for chunk_id in sealed:
        with site._chunk(site.info('task'), chunk_id) as conn:
            keys += [row[0] for row in conn.execute('SELECT id FROM task LIMIT 200')]
    statuses = ['done', 'lost', 'retried', 'zz-new']
    sql = 'UPDATE task SET status = ?, exit_code = ? WHERE id = ?'

    def mirror(key: bytes, status: str) -> None:
        world.oracle.execute(sql, (status, 3, key))

    def today(key: bytes, status: str) -> None:
        with table.update(key) as conn:
            conn.execute(sql, (status, 3, key))
        mirror(key, status)

    def known(key: bytes, status: str, claim: bool = True) -> None:
        chunk_id = find_chunk(site, 'task', key)
        with known_cycle(site, 'task', chunk_id, {'status': status}, claim) as conn:
            conn.execute(sql, (status, 3, key))
        mirror(key, status)

    def find_only(key: bytes, status: str) -> None:
        find_chunk(site, 'task', key)

    ways = [
        ('finding the chunk only (both ways do this first)', find_only),
        ('today: claim, write, read _bounds and release', today),
        ('known values: widen and claim, write, release', known),
        ('known values, no claim row', lambda k, s: known(k, s, claim=False)),
    ]
    rows = []
    for label, fn in ways:
        times = []
        for i in range(UPDATES):
            key = keys[(i * 7919) % len(keys)]
            start = time.perf_counter()
            fn(key, statuses[i % len(statuses)])
            times.append(time.perf_counter() - start)
        times.sort()
        rows.append(
            [
                label,
                fmt_s(statistics.median(times)),
                fmt_s(times[int(0.99 * (len(times) - 1))]),
                f'{len(times) / sum(times):,.0f}/s',
            ]
        )
    # Are the bounds right afterwards? Compare the tracking rows with the files' own _bounds.
    report = table.check()
    checks = {'check() problems after all updates': len(getattr(report, 'problems', []) or [])}
    # During a known-value write the tracking row already covers the new value:
    key = keys[0]
    chunk_id = find_chunk(site, 'task', key)
    with known_cycle(site, 'task', chunk_id, {'status': 'zzz-during'}, True) as conn:
        conn.execute(sql, ('zzz-during', 3, key))
        mirror(key, 'zzz-during')
        row = site.index.execute(
            'SELECT status_max, dirty FROM task WHERE id = ?', (chunk_id.bytes,)
        ).fetchone()
        checks['during a known write: tracking status_max, dirty'] = tuple(row)
    return rows, checks


# ---------------------------------------------------------------- part 2: bulk set


def oracle_apply(world: Any, status_from: str, status_to: str) -> None:
    world.oracle.execute('UPDATE task SET status = ? WHERE status = ?', (status_to, status_from))


def state_matches(world: Any) -> bool:
    rows = sorted((t.id.bytes, t.status) for t in world.db.all(Task.where()))
    expected = sorted(world.oracle.execute('SELECT id, status FROM task').fetchall())
    return rows == expected


def counts(world: Any, status: str) -> int:
    return len(world.db.all(Task.where(Task.status == status)))


CHILD = textwrap.dedent(
    """
    import os, sys
    sys.path.insert(0, {orm!r})
    from orm_proto import Store
    from orm_proto.fixture import Host, Task
    db = Store({site!r}, Host, Task)
    site = db.engine.site
    original = site.write_chunk
    seen = []

    def dying(table, chunk_id, **kw):
        seen.append(chunk_id)
        context = original(table, chunk_id, **kw)
        if len(seen) < {die_at}:
            return context
        class Dying:
            def __enter__(self):
                conn = context.__enter__()
                class Conn:
                    def execute(self, sql, params=()):
                        conn.execute(sql, params)
                        os._exit(9)  # killed inside the write, before its commit
                return Conn()
            def __exit__(self, *exc):
                return context.__exit__(*exc)
        return Dying()

    site.write_chunk = dying
    db.executor.workers = 1  # one chunk at a time, so the kill lands after some commits
    db.set_where(Task.where(Task.status == 'completed'), status='archived')
    """
)


def bulk(world: Any) -> tuple[list[list[str]], list[list[str]]]:
    db = world.db
    site = db.engine.site
    steps: list[list[str]] = []
    timing: list[list[str]] = []

    # Timing: one transaction per chunk, sequential against parallel.
    for workers in (1, 4):
        db.executor.workers = workers
        status_from, status_to = ('running', f'running-{workers}')
        start = time.perf_counter()
        report = db.set_where(Task.where(Task.status == status_from), status=status_to)
        elapsed = time.perf_counter() - start
        oracle_apply(world, status_from, status_to)
        timing.append([f'{workers}', f'{len(report.chunks)}', f'{report.rows}', fmt_s(elapsed)])
        db.set_where(Task.where(Task.status == status_to), status=status_from)
        oracle_apply(world, status_to, status_from)
    db.executor.workers = 4

    # An error in one chunk: the others commit, the report names the failed chunk.
    original = site.write_chunk
    calls: list[uuid.UUID] = []

    def failing(table: str, chunk_id: Any, **kw: Any) -> Any:
        calls.append(chunk_id)
        if len(calls) == 3:
            raise OSError('disk full (injected)')
        return original(table, chunk_id, **kw)

    site.write_chunk = failing  # type: ignore[method-assign]
    before = counts(world, 'failed')
    report = db.set_where(Task.where(Task.status == 'failed'), status='failed-seen')
    site.write_chunk = original  # type: ignore[method-assign]
    steps.append(
        [
            'set_where with an error in the third chunk',
            f'SetReport(rows={report.rows}, chunks committed={len(report.chunks)}, '
            f'failed={list(report.failed.values())})',
            f'{before - counts(world, "failed")} of {before} rows changed; '
            f'claims left: {len(site.claims("task"))}',
        ]
    )
    again = db.set_where(Task.where(Task.status == 'failed'), status='failed-seen')
    oracle_apply(world, 'failed', 'failed-seen')
    steps.append(
        [
            'the same call again',
            f'SetReport(rows={again.rows}, chunks={len(again.chunks)}, failed={again.failed})',
            f'complete: {again.complete}; matches the oracle: {state_matches(world)}',
        ]
    )

    # The process killed inside a chunk's write.
    before = counts(world, 'completed')
    child = CHILD.format(orm=str(ORM), site=str(db.engine.path), die_at=3)
    result = subprocess.run([sys.executable, '-c', child], capture_output=True, text=True)
    db.engine.site.index.execute('SELECT 1')  # a fresh read sees the child's commits
    claims = site.claims('task')
    dirty = site.index.execute('SELECT count(*) FROM task WHERE dirty > 0').fetchone()[0]
    steps.append(
        [
            "a process killed inside the third chunk's write",
            f'exit code {result.returncode}',
            f'{before - counts(world, "completed")} of {before} rows changed (two chunks '
            f'committed, the third rolled back); claims left: {len(claims)}, dirty chunks: '
            f'{dirty}',
        ]
    )
    plan = db.plan(Task.where(Task.status == 'completed'))
    steps.append(
        [
            'reading meanwhile',
            f'{len(plan.fragments)} of {plan.considered} chunks kept for status = completed',
            'a dirty chunk is always a candidate: reads stay correct, it is not pruned',
        ]
    )
    again = db.set_where(Task.where(Task.status == 'completed'), status='archived')
    oracle_apply(world, 'completed', 'archived')
    steps.append(
        [
            'the same call again, before any repair',
            f'SetReport(rows={again.rows}, chunks={len(again.chunks)}, failed={again.failed})',
            f'matches the oracle: {state_matches(world)}; claims left: {len(site.claims("task"))}',
        ]
    )
    repaired = db.engine.table('task').check(repair=True)
    dirty = site.index.execute('SELECT count(*) FROM task WHERE dirty > 0').fetchone()[0]
    steps.append(
        [
            'check(repair=True)',
            f'{type(repaired).__name__}: {str(repaired)[:120]}',
            f'claims left: {len(site.claims("task"))}, dirty chunks: {dirty}',
        ]
    )
    return timing, steps


def main() -> None:
    world = build(hours=4, per_hour=PER_HOUR)
    one, checks = one_row(world)
    timing, steps = bulk(world)
    world.close()
    sections = [
        (
            'Question',
            'When an update names its new values, can the library widen bounds before the write '
            "instead of reading them back after it, and what does that save against today's dirty "
            'cycle on sealed chunks? What does the replica version still need? For a bulk set '
            'over a query, committed per chunk in parallel: what does a failure or a crash '
            'part-way leave, what should the call return, and how does a retry stay safe?',
        ),
        (
            'Method',
            f'The ORM fixture with {PER_HOUR:,} task rows an hour for four hours (four sealed '
            f'chunks and an active one). Part 1: {UPDATES} one-row updates (status and exit_code) '
            'spread over the sealed chunks, each way in turn, timed per update. Part 2: '
            '`set_where` from the prototype, with an error injected in one chunk, then in a child '
            "process killed (os._exit) inside the third chunk's write before its commit; after "
            'each, the same call again, and the state compared with an oracle file that received '
            'the same changes.',
        ),
        (
            'Results: one row in a sealed chunk',
            md_table(('Way', 'Median', 'p99', 'Rate'), one)
            + '\n\n'
            + md_table(('Check', 'Result'), [[k, str(v)] for k, v in checks.items()]),
        ),
        (
            'Results: bulk set, one transaction per chunk',
            md_table(('Workers', 'Chunks', 'Rows', 'Time'), timing)
            + '\n\n'
            + md_table(('Step', 'Returned', 'Left behind'), steps),
        ),
        ('Reading', READING),
    ]
    path = write_result(__file__, 'E17: updates with known values', sections)
    print(path.read_text())


READING = """
**Known values save about a fifth of a sealed-chunk update, not the cycle.** Widening the
tracking row from the values in the claim's own index transaction lets the release skip reading
the chunk's `_bounds` back under the index lock: 718 µs to 576 µs median on this disk (finding
the chunk, 62 µs, is common to both). Dropping the claim row saves another tenth, but a crash
would then leave a dirty count with no owner, which `check()` cannot tell from a live writer
(question 11 of the design): the claim stays.

**What the replica version still needs.** A bump after the write commits, and the chunk marked
in flux while it is written. Bumping before the write instead would let a refresh that runs
during the write build a replica from the old rows and record it as current. So the dirty count
and the release stay; what known values remove is the read of `_bounds`, and the window in
which the tracking row's bounds are narrower than the rows (during a known write the row
already covers the new value: `status_max = 'zzz-during'`).

**A finding for the engine (not built).** A dirty chunk is always a candidate in every plan,
because its bounds are unknown while it is written. A known-value write knows them, so it only
needs the replica side of `dirty`. Splitting the count in two, "bounds unknown" (today's update
contexts, raw SQL) and "replica in flux" (both), would keep pruning working on chunks under a
known-value write. It touches the tracking table and the pruning SQL, so it is reported rather
than built.

**Bulk set.** One transaction per chunk is the natural unit: an error in one chunk leaves the
others committed and the call returns `SetReport(rows, chunks, failed={chunk: error})`, with
`complete` false. A process killed inside a write leaves the chunks it finished committed, the
one in hand rolled back by SQLite, and its claim and dirty count behind; plans keep that chunk
as a candidate, so reads stay correct, and `check(repair=True)` clears the claim once the
process is gone. In both cases the same call again finishes the job and the result matches the
oracle.

**Why a retry is safe.** The grammar's assignments are constants (no arithmetic), so applying
one twice gives the same row. A condition that names the assigned column (`status ==
'completed'` set to `'archived'`) makes the retry touch only the rows not yet changed; one that
does not rewrites rows already done, which is harmless but bumps their chunks' versions and so
rebuilds replicas. The proposal: `set_where` returns the report, and takes
`chunks=report.failed` to retry only what failed. An increment (`count + 1`) would break this,
which is one more reason to keep arithmetic out of the grammar.

**Parallel chunks.** Writes to separate chunk files run side by side, but each chunk's claim and
release are index transactions, which serialize: 4 workers took 5.5 ms against 7.1 ms for one
on five chunks. Worth it for many chunks, not for a few. The thread ruling of 2026-12-12 runs
every write in the calling thread instead, so `set_where` commits its chunks one after another:
a failure then stops the call at the failing chunk, the chunks before it stay committed and the
report says so, and the retry above is unchanged.
"""

if __name__ == '__main__':
    main()
