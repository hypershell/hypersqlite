# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E24: copies for a backup: are two copies of one chunk version the same bytes, which zstd
level, and what does a naive restore of a chunk sealed under the copy do?

A backup copies `index.db` and each chunk with SQLite's backup API, compresses the copy with
zstd, and names a sealed chunk's object by its id, its version and a hash of its content. Three
questions decide the design:

A. **Same bytes.** Two backup-API copies of one chunk at one version, taken at different
   moments (quiet, after the source's WAL is checkpointed, with a reader open on the source,
   after other chunks were written): are they byte-identical? If so, a run with no parent finds
   an object already uploaded by hashing its own copy, and uploads nothing. The copy's header
   is read too: page size, journal mode, auto-vacuum.
B. **zstd level.** Ratio and speed of each level on a sealed chunk of the task fixture, on an
   `index.db` with a few thousand tracking rows, and on a Parquet replica (already zstd).
C. **Sealed under the copy.** `index.db` is copied while a chunk is active; then the chunk is
   rotated and sealed; then the chunk is copied. Put back naively, the index says `active` and
   the file says `sealed`. What does an insert do, and does unsealing the file fix it?

Usage: `uv run python experiments/e24_backup_copies.py`. `E24_ROWS` sizes the chunk (default
200,000); `E24_LEVELS` lists the zstd levels (default 1,3,6,9,12,19).
"""

import hashlib
import io
import os
import shutil
import sqlite3
import time
from compression import zstd
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

from _common import (
    TASK_DDL,
    build_task_chunk,
    fmt_bytes,
    fmt_s,
    md_table,
    scratch,
    write_result,
)

from hypersqlite.errors import HyperError
from hypersqlite.ids import new_id
from hypersqlite.replica import snapshot
from hypersqlite.site import Site

ROWS = int(os.environ.get('E24_ROWS', '200000'))
LEVELS = [int(x) for x in os.environ.get('E24_LEVELS', '1,3,6,9,12,19').split(',')]
WORK = scratch('e24')


def sha(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open('rb') as file:
        while block := file.read(1 << 20):
            digest.update(block)
    return digest.hexdigest()


def plain_copy(source: Path, target: Path) -> None:
    """The backup API alone: no journal-mode change on the copy."""
    for suffix in ('', '-wal', '-shm', '-journal'):
        Path(f'{target}{suffix}').unlink(missing_ok=True)
    with closing(sqlite3.connect(f'{source.resolve().as_uri()}?mode=ro', uri=True)) as src:
        with closing(sqlite3.connect(target)) as dst:
            src.backup(dst)


def header(path: Path) -> dict[str, object]:
    raw = path.read_bytes()[:100]
    return {
        'page size': int.from_bytes(raw[16:18]) or 65536,
        'write/read version': f'{raw[18]}/{raw[19]}',
        'change counter': int.from_bytes(raw[24:28]),
        'auto-vacuum (largest root page, incremental)': (
            int.from_bytes(raw[52:56]),
            int.from_bytes(raw[64:68]),
        ),
        'version-valid-for': int.from_bytes(raw[92:96]),
    }


def differing(a: Path, b: Path) -> list[int]:
    x, y = a.read_bytes(), b.read_bytes()
    if len(x) != len(y):
        return [-1]
    return [i for i in range(len(x)) if x[i] != y[i]][:20]


# ---------------------------------------------------------------- A: same bytes


def same_bytes() -> tuple[list[list[str]], list[str]]:
    folder = WORK / 'a'
    shutil.rmtree(folder, ignore_errors=True)
    folder.mkdir(parents=True)
    site_path = folder / 'site'
    with Site.open(site_path) as site:
        site.index.execute(TASK_DDL)
        site.make_hyper('task', rotation=10**12, stats=['submitted'], grace=0)
        writer = site.writer('task')
        with writer.insert() as conn:
            for i in range(ROWS // 10):
                conn.execute(
                    'INSERT INTO task VALUES (?, ?, ?, ?, ?, ?, ?)',
                    (new_id().bytes, 'completed', f'2026-01-01T{i % 24:02}', 0, 1.0, 'h', '[]'),
                )
        first = site.rotate('task')
        site.seal_due('task')
        (chunk,) = [
            ref.id for ref in site.plan('task', prune=False).chunks if ref.state == 'sealed'
        ]
        path = site_path / 'task' / f'{chunk}.db'
        # a write cycle on the sealed chunk, so it has WAL frames and a version past 0
        with site.write_chunk('task', chunk) as conn:
            conn.execute("UPDATE task SET status = 'failed' WHERE rowid % 97 = 0")
        cases: list[tuple[str, Path]] = []
        one = folder / 'one.db'
        plain_copy(path, one)
        cases.append(('first copy, WAL frames pending', one))
        two = folder / 'two.db'
        plain_copy(path, two)
        cases.append(('again, quiet', two))
        with closing(sqlite3.connect(f'{path.resolve().as_uri()}?mode=ro', uri=True)) as reader:
            reader.execute('BEGIN')
            reader.execute('SELECT count(*) FROM task').fetchone()
            three = folder / 'three.db'
            plain_copy(path, three)
            cases.append(('with a reader holding a snapshot', three))
            reader.execute('COMMIT')
        with closing(sqlite3.connect(path)) as conn:
            conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        four = folder / 'four.db'
        plain_copy(path, four)
        cases.append(('after the source is checkpointed', four))
        with writer.insert() as conn:  # other chunks written: the active one
            conn.execute(
                'INSERT INTO task VALUES (?, ?, ?, ?, ?, ?, ?)',
                (new_id().bytes, 'queued', '2026-01-02', None, None, None, '[]'),
            )
        five = folder / 'five.db'
        plain_copy(path, five)
        cases.append(('after another chunk is written', five))
        six = folder / 'six.db'
        snapshot(path, six)
        cases.append(('snapshot() (journal mode set to DELETE)', six))
        seven = folder / 'seven.db'
        snapshot(path, seven)
        cases.append(('snapshot() again', seven))
        writer.close()
        del first
    rows = []
    base = sha(one)
    for label, copy in cases:
        diff = differing(one, copy)
        rows.append(
            [
                label,
                f'{copy.stat().st_size:,}',
                sha(copy)[:16],
                'yes' if sha(copy) == base else f'no, bytes {diff}',
            ]
        )
    notes = [f'{key}: {value}' for key, value in header(one).items()]
    notes += [f'snapshot() copy {key}: {value}' for key, value in header(six).items()]
    for label, file in (('plain copy', one), ('source', path)):
        with closing(sqlite3.connect(file)) as conn:
            (mode,) = conn.execute('PRAGMA journal_mode').fetchone()
            (vacuum,) = conn.execute('PRAGMA auto_vacuum').fetchone()
        notes.append(f'{label} opens with journal_mode = {mode}, auto_vacuum = {vacuum}')
    return rows, notes


# ---------------------------------------------------------------- B: zstd level


def levels() -> list[list[str]]:
    folder = WORK / 'b'
    folder.mkdir(parents=True, exist_ok=True)
    chunk = folder / 'chunk.db'
    if not chunk.exists():
        build_task_chunk(chunk, ROWS)
    copy = folder / 'chunk.copy.db'
    plain_copy(chunk, copy)
    index = folder / 'index.db'
    if not index.exists():
        with Site.open(folder / 'site') as site:
            site.index.execute(TASK_DDL)
            site.make_hyper('task', rotation=10**12, stats=['submitted', 'status'], grace=0)
            # a few thousand tracking rows, as a site with that many chunks holds
            with closing(sqlite3.connect(folder / 'site' / 'index.db')) as conn:
                conn.execute('BEGIN')
                for i in range(5000):
                    when = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(hours=i)
                    conn.execute(
                        'INSERT INTO task (id, state, created, sealed, version, rows, bytes, '
                        'id_min, id_max, id_nulls, submitted_min, submitted_max, submitted_nulls, '
                        "status_min, status_max, status_nulls) VALUES (?, 'sealed', ?, ?, 0, ?, ?, "
                        '?, ?, 0, ?, ?, 0, ?, ?, 0)',
                        (
                            new_id(when).bytes,
                            when.isoformat(),
                            when.isoformat(),
                            10000,
                            2 << 20,
                            new_id(when).bytes,
                            new_id(when + timedelta(minutes=59)).bytes,
                            when.isoformat(),
                            (when + timedelta(minutes=59)).isoformat(),
                            'completed',
                            'running',
                        ),
                    )
                conn.execute('COMMIT')
        plain_copy(folder / 'site' / 'index.db', index)
    replica = folder / 'chunk.pq'
    if not replica.exists():
        import duckdb
        from _common import duck_config

        duck = duckdb.connect(config=duck_config())
        duck.execute('LOAD sqlite')
        duck.execute(
            f"COPY (SELECT * FROM sqlite_scan('{copy}', 'task') ORDER BY id) TO '{replica}' "
            '(FORMAT parquet, COMPRESSION zstd)'
        )
        duck.close()
    rows = []
    for label, path in (
        ('chunk', copy),
        ('index.db, 5,000 tracking rows', index),
        ('replica', replica),
    ):
        raw = path.read_bytes()
        for level in LEVELS:
            start = time.perf_counter()
            out = io.BytesIO()
            with zstd.ZstdFile(out, 'wb', level=level) as z:
                for i in range(0, len(raw), 1 << 20):
                    z.write(raw[i : i + (1 << 20)])
            packed = time.perf_counter() - start
            data = out.getvalue()
            start = time.perf_counter()
            with zstd.ZstdFile(io.BytesIO(data), 'rb') as z:
                while z.read(1 << 20):
                    pass
            unpacked = time.perf_counter() - start
            rows.append(
                [
                    label,
                    str(level),
                    fmt_bytes(len(raw)),
                    fmt_bytes(len(data)),
                    f'{len(raw) / len(data):.2f}',
                    fmt_s(packed),
                    f'{len(raw) / packed / 1e6:,.0f}',
                    f'{len(raw) / unpacked / 1e6:,.0f}',
                ]
            )
    return rows


# ---------------------------------------------------------------- C: sealed under the copy


def sealed_under_copy() -> list[str]:
    folder = WORK / 'c'
    shutil.rmtree(folder, ignore_errors=True)
    folder.mkdir(parents=True)
    source = folder / 'site'
    lines = []
    with Site.open(source) as site:
        site.index.execute(TASK_DDL)
        site.make_hyper('task', rotation=10**12, stats=['submitted'], grace=0)
        writer = site.writer('task')
        with writer.insert() as conn:
            conn.execute(
                'INSERT INTO task VALUES (?, ?, ?, ?, ?, ?, ?)',
                (new_id().bytes, 'queued', '2026-01-01', None, None, None, '[]'),
            )
        (active,) = [ref.id for ref in site.plan('task', prune=False).chunks]
        copy = folder / 'copy'
        (copy / 'task').mkdir(parents=True)
        plain_copy(source / 'index.db', copy / 'index.db')
        site.rotate('task')
        site.seal_due('task')
        plain_copy(source / 'task' / f'{active}.db', copy / 'task' / f'{active}.db')
        writer.close()
    with closing(sqlite3.connect(copy / 'index.db')) as conn:
        (state,) = conn.execute('SELECT state FROM task WHERE id = ?', (active.bytes,)).fetchone()
    with closing(sqlite3.connect(copy / 'task' / f'{active}.db')) as conn:
        (meta,) = conn.execute("SELECT value FROM _meta WHERE key = 'state'").fetchone()
    lines.append(f'the index copy says {state!r}; the chunk copy says {meta!r}')
    naive = folder / 'naive'
    shutil.copytree(copy, naive)
    with Site.open(naive, create=False) as site:
        writer = site.writer('task')
        start = time.perf_counter()
        try:
            with writer.insert() as conn:
                conn.execute(
                    'INSERT INTO task VALUES (?, ?, ?, ?, ?, ?, ?)',
                    (new_id().bytes, 'queued', '2026-01-02', None, None, None, '[]'),
                )
            lines.append('naive restore: the insert landed')
        except HyperError as error:
            took = fmt_s(time.perf_counter() - start)
            lines.append(f'naive restore: the insert fails after {took}: {error}')
        report = site.check('task')
        lines.append(f'naive restore: check ok = {report.ok}')
        writer.close()
    unsealed = folder / 'unsealed'
    shutil.copytree(copy, unsealed)
    with closing(sqlite3.connect(unsealed / 'task' / f'{active}.db', isolation_level=None)) as conn:
        conn.execute('BEGIN IMMEDIATE')
        for (name,) in conn.execute(
            "SELECT name FROM sqlite_schema WHERE type = 'trigger' AND name LIKE '\\_bounds\\_%' "
            "ESCAPE '\\'"
        ).fetchall():
            conn.execute(f'DROP TRIGGER "{name}"')
        conn.execute('DROP TABLE IF EXISTS _bounds')
        conn.execute("UPDATE _meta SET value = 'active' WHERE key = 'state'")
        conn.execute('COMMIT')
    with Site.open(unsealed, create=False) as site:
        writer = site.writer('task')
        with writer.insert() as conn:
            conn.execute(
                'INSERT INTO task VALUES (?, ?, ?, ?, ?, ?, ?)',
                (new_id().bytes, 'queued', '2026-01-02', None, None, None, '[]'),
            )
        site.rotate('task')
        sealed = site.seal_due('task')
        report = site.check('task')
        count = sum(
            ref.rows or 0 for ref in site.plan('task', prune=False).chunks if ref.state == 'sealed'
        )
        lines.append(
            f'unsealed restore: the insert lands; rotated and sealed {len(sealed)}; '
            f'{count} rows recorded; check ok = {report.ok}'
        )
        writer.close()
    return lines


def main() -> None:
    a_rows, a_notes = same_bytes()
    b_rows = levels()
    c_lines = sealed_under_copy()
    results = '\n'.join(
        [
            '### A. Two copies of one chunk version',
            '',
            md_table(['Copy', 'Bytes', 'sha256 (first 16)', 'Same bytes as the first'], a_rows),
            '',
            *[f'- {line}' for line in a_notes],
            '',
            '### B. zstd levels',
            '',
            md_table(
                [
                    'File',
                    'Level',
                    'Size',
                    'Packed',
                    'Ratio',
                    'Pack time',
                    'Pack MB/s',
                    'Unpack MB/s',
                ],
                b_rows,
            ),
            '',
            '### C. A chunk sealed between the index copy and its own copy',
            '',
            *[f'- {line}' for line in c_lines],
        ]
    )
    print(results)
    write_result(
        __file__,
        'E24: copies for a backup',
        [
            ('Question', QUESTION),
            ('Method', METHOD),
            ('Results', results),
            ('Conclusion', CONCLUSION),
        ],
    )


QUESTION = __doc__.split('\n\n', 1)[1].rsplit('\n\nUsage', 1)[0]
METHOD = f"""**A.** A site with one hyper table (`task`, the fixture's columns) gets {ROWS // 10:,}
rows in its active chunk, which is rotated and sealed; one write cycle on the sealed chunk then
updates about 1% of its rows, so the chunk has a version past 0 and frames in its WAL. The chunk is
copied seven times with the stdlib backup API (`Connection.backup`, the source opened `mode=ro`):
with the write cycle's frames still in the WAL; again with nothing changed; while a second
connection holds a read transaction on the source; after a `wal_checkpoint(TRUNCATE)` of the
source; after a row lands in another chunk; and twice by `hypersqlite.replica.snapshot`, which also
sets the copy's journal mode to DELETE. Each copy's sha256 is compared with the first's, and the
first's 100-byte header is read.

**B.** A {ROWS:,}-row task chunk from the shared fixture, copied by the backup API; an `index.db`
copy from a site whose tracking table holds 5,000 sealed rows with bounds on three stats columns;
and that chunk's zstd Parquet replica. Each file is compressed in memory with the standard
library's `compression.zstd` (`ZstdFile`, written in 1 MiB pieces) at each level, then read back in
1 MiB pieces. One run per level: time to pack and to unpack, and the ratio.

**C.** A site with one row in its active chunk. `index.db` is copied; the chunk is rotated and
sealed (grace 0); then the chunk is copied. The two copies are put in a new folder as they are
("naive"), opened as a site, and a writer inserts one row; `check` runs. In a second folder the
chunk copy is first unsealed (its `_bounds` triggers and table dropped, `_meta.state` set back to
`active`), then the same insert runs, the chunk is rotated and sealed, and `check` runs."""
CONCLUSION = """**Copies of one version are the same bytes.** Five backup-API copies of one chunk
version, taken quiet, with WAL frames pending, with a reader open, after a checkpoint and after
another chunk was written, are byte-identical. The backup API copies page images, and the header it
writes holds nothing that moves: the copy keeps the source's WAL marks (2/2), its page size and its
incremental auto-vacuum, with a change counter of 1. `snapshot()` changes the journal mode and so
four header bytes, but two of its copies agree with each other too. So a hash of the plain copy
names the content: a run with no parent copies and hashes each sealed chunk, finds the object it
would write already in the target, and uploads nothing. Only a different SQLite library (which
writes its version into the header) would make a new copy differ, and then the run uploads a second
object under a second name, which is still right.

**zstd level 3.** On the chunk, level 1 packs 3.5 to 1 at 670 MB/s, level 3 packs 3.9 to 1 at 440
MB/s, level 6 packs 4.2 to 1 at 170 MB/s, and level 19 packs 4.8 to 1 at 4 MB/s. Unpacking runs at
about 1,600 MB/s at every level. Level 3 stores 9% less than level 1 and still packs faster than
most links upload, while level 6 saves another 9% at a third of the speed, about the speed of a
fast link. `index.db` behaves the same way. The replica is already zstd inside, so no level gains
anything: replicas go to the target unchanged.

**A chunk sealed under the copy breaks a naive restore, and `check` does not see it.** The index
copy says `active` and the chunk copy says `sealed`; every insert then rolls back on the sealed
file and the writer gives up ("could not find a writable active chunk"), while `check` reports the
table sound, since it reads sealed chunks only. Unsealing the file, so that it agrees with the
index copy, fixes it: the insert lands, and the chunk rotates and seals again as usual. A restore
therefore makes every live chunk's file agree with its row in the index copy."""


if __name__ == '__main__':
    main()
