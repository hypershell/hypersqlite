# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E5: how to measure a chunk's size under a task-like insert-then-update workload."""

import os
import random
import shutil
import stat
import threading
import time
from pathlib import Path

from _common import (
    TASK_DDL,
    connect,
    fmt_bytes,
    fmt_s,
    live_size,
    md_table,
    remove_db,
    scratch,
    task_row,
    write_result,
)

WORK = scratch('e5')

CHECKPOINTS = [
    int(x) for x in os.environ.get('E5_ROWS', '100000,250000,500000,1000000,2000000').split(',')
]
INCREMENTAL_CHECKPOINTS = [c for c in CHECKPOINTS if c <= 1_000_000]
LAGS = (100, 1_000, 5_000)  # rows between a task's insert and its three updates
BATCH = 1_000  # workload steps per transaction


class Workload:
    """Step i inserts task i (queued) and updates tasks i-100, i-1000 and i-5000."""

    def __init__(self, con) -> None:
        self.con = con
        self.ids: list[bytes] = []
        self.rng = random.Random(5)
        self.seconds = 0.0

    def run_to(self, n: int) -> None:
        start = time.perf_counter()
        con, rng, ids = self.con, self.rng, self.ids
        l1, l2, l3 = LAGS
        while len(ids) < n:
            con.execute('BEGIN')
            for _ in range(min(BATCH, n - len(ids))):
                i = len(ids)
                row = task_row(i, rng, status='queued')
                ids.append(row[0])
                con.execute('INSERT INTO task VALUES (?, ?, ?, ?, ?, ?, ?)', row)
                if i >= l1:
                    con.execute(
                        "UPDATE task SET status = 'running', host = ? WHERE id = ?",
                        (f'node-{rng.randrange(1000):04d}', ids[i - l1]),
                    )
                if i >= l2:
                    failed = rng.random() < 0.05
                    con.execute(
                        'UPDATE task SET status = ?, exit_code = ? WHERE id = ?',
                        (
                            'failed' if failed else 'completed',
                            rng.randint(1, 255) if failed else 0,
                            ids[i - l2],
                        ),
                    )
                if i >= l3:
                    con.execute(
                        'UPDATE task SET duration = ? WHERE id = ?',
                        (round(rng.uniform(0.5, 3600.0), 3), ids[i - l3]),
                    )
            con.execute('COMMIT')
        self.seconds += time.perf_counter() - start


def pages(con) -> dict:
    return {
        name: con.execute(f'PRAGMA {name}').fetchone()[0]
        for name in ('page_count', 'freelist_count', 'page_size')
    }


def copy_with_wal(source: Path, target: Path) -> None:
    remove_db(target)
    shutil.copyfile(source, target)
    wal = Path(f'{source}-wal')
    if wal.exists():
        shutil.copyfile(wal, f'{target}-wal')


class DiskWatch:
    """Poll this process's open files every 2 ms during a statement.

    Tracks the WAL size and the bytes held by unlinked open files (SQLite creates its
    temporary databases and unlinks them at once, so they never appear in a directory).
    """

    def __init__(self, wal: Path) -> None:
        self.wal = wal
        self.stop = threading.Event()
        self.max_temp = self.max_wal = self.max_total = 0
        self.thread = threading.Thread(target=self.run)

    def sample(self) -> None:
        temp = 0
        for name in os.listdir('/dev/fd'):
            try:
                st = os.fstat(int(name))
            except OSError, ValueError:
                continue
            if stat.S_ISREG(st.st_mode) and st.st_nlink == 0:
                temp += st.st_size
        wal = self.wal.stat().st_size if self.wal.exists() else 0
        self.max_temp = max(self.max_temp, temp)
        self.max_wal = max(self.max_wal, wal)
        self.max_total = max(self.max_total, temp + wal)

    def run(self) -> None:
        while not self.stop.is_set():
            self.sample()
            time.sleep(0.002)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self.stop.set()
        self.thread.join()
        self.sample()


def vacuum_copy(source: Path) -> dict:
    """Checkpoint, VACUUM and VACUUM INTO on copies of `source`; sizes and costs."""
    copy = WORK / 'vacuum-copy.db'
    copy_with_wal(source, copy)
    con = connect(copy)
    con.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    before = copy.stat().st_size
    wal = Path(f'{copy}-wal')
    with DiskWatch(wal) as watch:
        start = time.perf_counter()
        con.execute('VACUUM')
        seconds = time.perf_counter() - start
    wal_after = wal.stat().st_size if wal.exists() else 0
    start = time.perf_counter()
    con.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    ckpt_seconds = time.perf_counter() - start
    after = copy.stat().st_size
    con.close()
    remove_db(copy)

    copy_with_wal(source, copy)
    into = WORK / 'vacuum-into.db'
    remove_db(into)
    con = connect(copy)
    con.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    with DiskWatch(into) as watch_into:
        start = time.perf_counter()
        con.execute(f"VACUUM INTO '{into}'")
        into_seconds = time.perf_counter() - start
    con.close()
    into_size = into.stat().st_size
    remove_db(copy)
    remove_db(into)
    return {
        'before': before,
        'after': after,
        'seconds': seconds,
        'ckpt_seconds': ckpt_seconds,
        'wal_after': wal_after,
        'peak_temp': watch.max_temp,
        'peak_wal': watch.max_wal,
        'peak': watch.max_total,
        'into_seconds': into_seconds,
        'into_size': into_size,
        'into_peak': watch_into.max_total,
    }


def incremental_copy(source: Path) -> dict:
    copy = WORK / 'incremental-copy.db'
    copy_with_wal(source, copy)
    con = connect(copy)
    con.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    p0 = pages(con)
    start = time.perf_counter()
    con.execute('PRAGMA incremental_vacuum').fetchall()
    seconds = time.perf_counter() - start
    con.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    p1 = pages(con)
    after = copy.stat().st_size
    con.close()
    remove_db(copy)
    return {'before': p0, 'after': p1, 'seconds': seconds, 'size_after': after}


def deletes_variant(source: Path, where: str) -> dict:
    """Delete rows of a copy, then incremental_vacuum (and VACUUM for comparison)."""
    copy = WORK / 'deletes-copy.db'
    copy_with_wal(source, copy)
    con = connect(copy)
    con.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    rows = con.execute('SELECT count(*) FROM task').fetchone()[0]
    start = time.perf_counter()
    con.execute(f'DELETE FROM task WHERE {where}')
    delete_seconds = time.perf_counter() - start
    con.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    p0, size0, live0 = pages(con), copy.stat().st_size, live_size(con)
    start = time.perf_counter()
    con.execute('PRAGMA incremental_vacuum').fetchall()
    seconds = time.perf_counter() - start
    wal_after = Path(f'{copy}-wal').stat().st_size
    con.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    p1, size1 = pages(con), copy.stat().st_size
    con.close()
    vac = vacuum_copy(copy)
    remove_db(copy)
    return {
        'rows': rows,
        'delete_seconds': delete_seconds,
        'before': p0,
        'size_before': size0,
        'live_before': live0,
        'seconds': seconds,
        'wal_after': wal_after,
        'after': p1,
        'size_after': size1,
        'vacuum_after': vac['after'],
        'vacuum_seconds': vac['seconds'],
    }


def grow(path: Path, checkpoints: list[int], incremental: bool) -> tuple[list[dict], float]:
    remove_db(path)
    con = connect(path)
    if incremental:
        con.execute('PRAGMA auto_vacuum=INCREMENTAL')
    con.execute('PRAGMA journal_mode=WAL')
    con.execute(TASK_DDL)
    workload = Workload(con)
    out = []
    for n in checkpoints:
        workload.run_to(n)
        sizes = {'main': path.stat().st_size, 'wal': Path(f'{path}-wal').stat().st_size}
        record = {
            'rows': n,
            **sizes,
            'live': live_size(con),
            **pages(con),
            'workload_seconds': workload.seconds,
        }
        record['vacuum'] = vacuum_copy(path)
        if incremental:
            record['incremental'] = incremental_copy(path)
        out.append(record)
        print(n, 'incremental' if incremental else 'default', record['vacuum']['after'], flush=True)
    con.close()
    return out, workload.seconds


def main() -> None:
    default, default_s = grow(WORK / 'grow.db', CHECKPOINTS, incremental=False)
    inc, inc_s = grow(WORK / 'grow-incremental.db', INCREMENTAL_CHECKPOINTS, incremental=True)
    inc_path = WORK / 'grow-incremental.db'
    deletes = [
        ('every tenth row', deletes_variant(inc_path, 'rowid % 10 = 0')),
        ('oldest tenth', deletes_variant(inc_path, 'rowid <= (SELECT max(rowid) / 10 FROM task)')),
    ]

    def per_delete(fn) -> list:
        return [fn(d) for _, d in deletes]

    delete_rows = [
        ('DELETE time', *per_delete(lambda d: fmt_s(d['delete_seconds']))),
        (
            'main file after DELETE (checkpointed)',
            *per_delete(lambda d: fmt_bytes(d['size_before'])),
        ),
        ('freelist pages after DELETE', *per_delete(lambda d: d['before']['freelist_count'])),
        ('incremental_vacuum time', *per_delete(lambda d: fmt_s(d['seconds']))),
        ('WAL after incremental_vacuum', *per_delete(lambda d: fmt_bytes(d['wal_after']))),
        (
            'pages freed',
            *per_delete(lambda d: d['before']['page_count'] - d['after']['page_count']),
        ),
        ('main file after incremental_vacuum', *per_delete(lambda d: fmt_bytes(d['size_after']))),
        ('full VACUUM instead: size', *per_delete(lambda d: fmt_bytes(d['vacuum_after']))),
        ('full VACUUM instead: time', *per_delete(lambda d: fmt_s(d['vacuum_seconds']))),
    ]

    def pct(a: float, b: float) -> str:
        return f'{100 * (a - b) / b:+.1f}%'

    growth_rows = []
    for r in default:
        v = r['vacuum']
        growth_rows.append(
            (
                f'{r["rows"]:,}',
                fmt_bytes(r['main']),
                fmt_bytes(r['main'] + r['wal']),
                fmt_bytes(r['live']),
                r['freelist_count'],
                fmt_bytes(v['after']),
                pct(r['live'], v['after']),
                pct(r['main'], v['after']),
                pct(r['main'] + r['wal'], v['after']),
            )
        )
    cost_rows = []
    for r in default:
        v = r['vacuum']
        cost_rows.append(
            (
                f'{r["rows"]:,}',
                fmt_bytes(v['before']),
                fmt_s(v['seconds']),
                fmt_bytes(v['wal_after']),
                fmt_s(v['ckpt_seconds']),
                fmt_bytes(v['peak_temp']),
                fmt_bytes(v['peak']),
                fmt_s(v['into_seconds']),
                fmt_bytes(v['into_size']),
                fmt_bytes(v['into_peak']),
            )
        )
    inc_rows = []
    for r, d in zip(inc, default, strict=False):
        i, v = r['incremental'], r['vacuum']
        freed = i['before']['page_count'] - i['after']['page_count']
        inc_rows.append(
            (
                f'{r["rows"]:,}',
                fmt_bytes(r['main']),
                fmt_bytes(r['live']),
                r['freelist_count'],
                fmt_s(i['seconds']),
                freed,
                fmt_bytes(i['size_after']),
                fmt_bytes(v['after']),
                fmt_bytes(d['main']),
            )
        )
    per_step = [
        (
            'default (auto_vacuum=NONE)',
            f'{default[-1]["rows"]:,}',
            fmt_s(default_s),
            f'{1e6 * default_s / default[-1]["rows"]:.1f} µs',
        ),
        (
            'auto_vacuum=INCREMENTAL',
            f'{inc[-1]["rows"]:,}',
            fmt_s(inc_s),
            f'{1e6 * inc_s / inc[-1]["rows"]:.1f} µs',
        ),
    ]
    page_size = default[0]['page_size']
    sections = [
        ('Question', QUESTION),
        (
            'Method',
            METHOD.format(
                lags=LAGS,
                batch=BATCH,
                page_size=page_size,
                checkpoints=', '.join(f'{c:,}' for c in CHECKPOINTS),
                inc=', '.join(f'{c:,}' for c in INCREMENTAL_CHECKPOINTS),
            ),
        ),
        (
            'Results: size measures as the chunk grows',
            'Percentages are relative to the size after `VACUUM`.\n\n'
            + md_table(
                (
                    'Rows',
                    'Main file',
                    'Main + WAL',
                    'Live size',
                    'Freelist pages',
                    'After VACUUM',
                    'Live vs VACUUM',
                    'Main vs VACUUM',
                    'Main+WAL vs VACUUM',
                ),
                growth_rows,
            ),
        ),
        (
            'Results: cost of VACUUM',
            "Both run on a checkpointed copy. A thread polls the process's open files every "
            '2 ms: "peak temp file" is the most bytes held by unlinked open files (SQLite\'s '
            'temporary database, created in the system temporary directory, not beside the '
            'chunk); "peak temp + WAL" adds the WAL at the same instant. The WAL column is its '
            "size right after `VACUUM`; the automatic checkpoint at `VACUUM`'s commit has already "
            'copied it into the main file, so the `TRUNCATE` checkpoint after it only truncates. '
            'For `VACUUM INTO` the extra disk is the output file (plus any temp file seen).\n\n'
            + md_table(
                (
                    'Rows',
                    'File before',
                    'VACUUM',
                    'WAL after VACUUM',
                    'Checkpoint after',
                    'Peak temp file',
                    'Peak temp + WAL',
                    'VACUUM INTO',
                    'INTO file size',
                    'INTO peak extra disk',
                ),
                cost_rows,
            ),
        ),
        (
            'Results: auto_vacuum=INCREMENTAL',
            md_table(
                (
                    'Rows',
                    'Main file',
                    'Live size',
                    'Freelist pages',
                    'incremental_vacuum',
                    'Pages freed',
                    'File after',
                    'After full VACUUM',
                    'Default-mode main file',
                ),
                inc_rows,
            )
            + f'\n\nExtra: copies of the {deletes[0][1]["rows"]:,}-row incremental chunk with '
            'rows deleted, then `incremental_vacuum`:\n\n'
            + md_table(('Measure', *[label for label, _ in deletes]), delete_rows)
            + '\n\nWorkload time:\n\n'
            + md_table(('Mode', 'Rows', 'Workload time', 'Per step'), per_step),
        ),
        ('What this decides', DECIDES),
    ]
    print(write_result(__file__, 'E5: measuring chunk size', sections))


QUESTION = """
Under a uuid7 append workload where every row is inserted and later updated three times, which
size measure tracks what a chunk really holds: `os.stat` of the main file, main plus WAL, the live
size `(page_count - freelist_count) * page_size`, or the size after `VACUUM`? What does `VACUUM`
cost (time, peak extra disk, WAL growth)? What does `auto_vacuum=INCREMENTAL` with
`PRAGMA incremental_vacuum` reclaim, and at what cost? Does live size predict post-VACUUM size
well enough to decide rotation on?
"""

METHOD = """
One chunk with the shared task schema, WAL mode, default page size ({page_size} bytes),
`synchronous` at its default. Workload step i inserts task i with a stdlib uuid7 id as `queued`
(no host, exit code or duration) and updates three older tasks by id: task i-{lags[0]} becomes
`running` and gets a host, task i-{lags[1]} becomes `completed` (5% `failed`) with an exit code,
and task i-{lags[2]} gets its duration. Steps run {batch:,} per transaction. At {checkpoints} rows
the script records the main file, main plus WAL, and the live size from the open connection, then
copies the file (main and WAL), checkpoints the copy with `TRUNCATE`, runs `VACUUM` on it and
checkpoints again, and on a second copy runs `VACUUM INTO` a new file. The same workload then runs
on a chunk created with `PRAGMA auto_vacuum=INCREMENTAL` before the table, to {inc} rows; at each
point a checkpointed copy runs `PRAGMA incremental_vacuum` (no limit) and is checkpointed again.
As an extra beyond the update-only workload, two copies of the final incremental chunk have rows
deleted (every tenth row by rowid; the oldest tenth by rowid), then run `incremental_vacuum`, to
show what that pragma does reclaim.
"""

DECIDES = """
**Decided.**

- **Rotate on live size**, `(page_count - freelist_count) * page_size` read from the open
  connection (two pragmas, no I/O). Under this insert-then-update workload it ran a steady 6.3% to
  7.6% above the size after `VACUUM` from 100k to 2M rows, and the margin narrows as the chunk
  grows. The slack is internal fragmentation, rows growing in place after insert: the freelist
  stayed at 0 throughout. A rotation threshold aimed at the sealed size can apply a fixed factor
  of about 0.94. Main plus WAL overstated by up to 30% on small chunks (the WAL holds up to the
  1,000-page autocheckpoint threshold, and E2 shows it can reach hundreds of MiB behind a long
  reader and never shrink). The main file alone lags whatever is still in the WAL. **Do not rotate
  on `os.stat`.**
- **`VACUUM` in place costs about 0.7 s and about 2x the compacted size in extra disk per
  ~150 MiB chunk (1M rows)**, linear in size. It builds a temporary database (in the system
  temporary directory, not beside the chunk), then writes the whole result through the WAL. The
  WAL file stays at that size until truncated. The automatic checkpoint at `VACUUM`'s commit
  already copies the WAL back inside the `VACUUM` time; the `TRUNCATE` afterwards only shortens the
  file. **`VACUUM INTO` a new file was about 2.3x faster**, needed only the output file (no
  temporary database, no WAL growth) and produced the same size. If a chunk is compacted at seal,
  write a new file with `VACUUM INTO` and swap it in, which suits the one-file-per-chunk layout.
  The gain is about 6% here.
- **`auto_vacuum=INCREMENTAL` is not worth enabling for append-and-update chunks.** It cost
  nothing measurable (11.0 against 11.2 µs per step, same size), but there was nothing for
  `incremental_vacuum` to return: it only truncates whole free pages. With every tenth row deleted
  it freed 1 page. With the oldest tenth deleted (contiguous) it freed 4,024 pages (15.7 MiB) in
  60 ms, leaving 140 MiB against 132 MiB for a full `VACUUM`. It only matters if live chunks see
  range deletes, which dropping whole chunks avoids.

**Not decided.** Page sizes other than 4,096 bytes, workloads that delete inside live chunks, and
a cold OS cache.
"""

if __name__ == '__main__':
    main()
