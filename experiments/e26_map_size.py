# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E26: what a chunk map costs: its size, the work after each seal, and what every backup
carries, with the pairs in a hyper table of their own and in one table in index.db.

An append-only store of versions under a stable id (`thing`), in three shapes, with chunks of
1,000, 10,000 and 100,000 versions: the pairs against the versions, the bytes a pair costs as
stored and compressed, the map against the data, and the time to list a sealed chunk's distinct
values and write its pairs (how long the write holds the map's active chunk, or index.db). Then
E25's three backups (the first, nothing changed, after one seal) of one store with each design,
and the trade between the size of a map chunk, the map chunks a lookup asks, and the bytes in
every backup.

Usage: `uv run python experiments/e26_map_size.py`. `E26_SIZES` versions a chunk (default
1000,10000,100000), `E26_CHUNKS` sealed chunks a store (4), `E26_BODY` bytes of a version's
body (256), `E26_BACKUP_CHUNKS` and `E26_BACKUP_ROWS` for the backups (24 and 20,000),
`E26_SHAPES` (churn,archive,mixed). `E26_REPORT=1` rewrites the result from saved numbers.
"""

import json
import os
import random
import shutil
import sqlite3
import statistics
import sys
import time
import uuid
from compression import zstd
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import fmt_bytes, fmt_s, md_table, scratch, write_result  # noqa: E402
from chunk_map import ChunkMap, HyperPairs, IndexPairs  # noqa: E402

from hypersqlite import Col, Hyper, Indexed, Store  # noqa: E402
from hypersqlite.backup import Directory  # noqa: E402

SIZES = [int(n) for n in os.environ.get('E26_SIZES', '1000,10000,100000').split(',')]
CHUNKS = int(os.environ.get('E26_CHUNKS', '4'))
BODY = int(os.environ.get('E26_BODY', '256'))
BACKUP_CHUNKS = int(os.environ.get('E26_BACKUP_CHUNKS', '24'))
BACKUP_ROWS = int(os.environ.get('E26_BACKUP_ROWS', '20000'))
SHAPES = os.environ.get('E26_SHAPES', 'churn,archive,mixed').split(',')
START = datetime(2026, 1, 5, 0, 0, tzinfo=UTC)
WORK = scratch('e26')
LEVEL = 3  # the backup's zstd level


class Version(Hyper, rotate='* * * * *', grace='0s'):
    thing: Indexed[uuid.UUID]
    body: Col[bytes]


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


class Shape:
    """Things for each version: churn, 100 things; archive, a new thing but one in sixteen;
    mixed, a quarter from ten hot things, the rest cold things written once or twice."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.rng = random.Random(name)
        self.pool = [self.new() for _ in range(100 if name == 'churn' else 10)]
        self.once: list[uuid.UUID] = []

    def new(self) -> uuid.UUID:
        return uuid.UUID(int=self.rng.getrandbits(128))

    def things(self, k: int) -> list[uuid.UUID]:
        rng, out = self.rng, []
        for _ in range(k):
            if self.name == 'churn':
                out.append(rng.choice(self.pool))
            elif self.name == 'archive':
                if self.once and rng.random() < 1 / 16:
                    out.append(rng.choice(self.once[-50_000:]))
                else:
                    out.append(self.new())
                    self.once.append(out[-1])
            elif rng.random() < 0.25:
                out.append(rng.choice(self.pool))
            elif self.once and rng.random() < 0.3:
                out.append(self.once.pop(rng.randrange(len(self.once))))
            else:
                out.append(self.new())
                self.once.append(out[-1])
                del self.once[:-50_000]
        return out


def insert(db: Store, shape: Shape, rng: random.Random, k: int) -> None:
    for start in range(0, k, 10_000):
        things = shape.things(min(10_000, k - start))
        db.insert_many([Version(thing=t, body=rng.randbytes(BODY)) for t in things])


def on_disk(path: Path) -> int:
    wal = path.with_name(path.name + '-wal')
    return path.stat().st_size + (wal.stat().st_size if wal.exists() else 0)


def packed(data: bytes) -> int:
    return len(zstd.compress(data, LEVEL))


def checkpoint(path: Path) -> None:
    with sqlite3.connect(path) as conn:
        conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    conn.close()


def table_bytes(path: Path, names: list[str]) -> int:
    """Pages of these tables and indexes, from dbstat."""
    conn = sqlite3.connect(f'file:{path}?mode=ro', uri=True)
    try:
        marks = ', '.join('?' * len(names))
        found = conn.execute(f'SELECT sum(pgsize) FROM dbstat WHERE name IN ({marks})', names)
        return found.fetchone()[0] or 0
    finally:
        conn.close()


def index_pairs_file(site: Path, table: str, out: Path) -> Path:
    """The pairs table of index.db, alone in a vacuumed file: what it adds to every copy."""
    if out.exists():
        out.unlink()
    conn = sqlite3.connect(out)
    conn.execute('ATTACH DATABASE ? AS src', (str(site / 'index.db'),))
    sql = conn.execute(
        "SELECT sql FROM src.sqlite_schema WHERE type = 'table' AND name = ?", (table,)
    ).fetchone()[0]
    conn.execute(sql)
    conn.execute(f'INSERT INTO main."{table}" SELECT * FROM src."{table}"')
    conn.commit()
    conn.execute('DETACH DATABASE src')
    conn.execute('VACUUM')
    conn.close()
    return out


def size_and_seal() -> list[dict[str, Any]]:
    """Part 1: per shape and chunk size, the pairs, their bytes, and the work after a seal."""
    results = []
    for name in SHAPES:
        for rows in SIZES:
            folder = WORK / f'{name}-{rows}'
            shutil.rmtree(folder, ignore_errors=True)
            clock = Clock()
            db = Store(folder / 'site', Version, clock=clock)
            shape, rng = Shape(name), random.Random(rows)
            for i in range(CHUNKS + 1):
                clock.now = START + timedelta(minutes=i, seconds=1)
                insert(db, shape, rng, rows)
            db.engine.site.seal_due('version')
            hyper = ChunkMap(db, Version, 'thing', HyperPairs(db, 'pair', rotate='1G'))
            index = ChunkMap(db, Version, 'thing', IndexPairs(db, 'pairs'))
            listing: dict = {}
            h, x = hyper.due(listing=listing), index.due(listing=listing)
            pairs = h.pairs
            hyper.pairs.rotate()  # type: ignore[attr-defined]
            site = folder / 'site'
            data_files = [p for p in (site / 'version').glob('*.db')]
            for path in data_files:
                checkpoint(path)
            data = sum(on_disk(p) for p in data_files)
            data_packed = sum(packed(p.read_bytes()) for p in data_files)
            map_files = [p for p in (site / 'pair').glob('*.db') if p.stat().st_size > 0]
            for path in map_files:
                checkpoint(path)
            sealed = max(map_files, key=lambda p: p.stat().st_size)
            hyper_bytes = on_disk(sealed)
            hyper_parts = {
                'table': table_bytes(sealed, ['pair']),
                'key index': table_bytes(sealed, ['sqlite_autoindex_pair_1']),
                'value index': table_bytes(sealed, ['pair_value']),
            }
            checkpoint(site / 'index.db')
            alone = index_pairs_file(site, 'pairs', folder / 'pairs-alone.db')
            index_bytes = table_bytes(site / 'index.db', ['pairs'])
            probe = probe_times(db, hyper, index, listing)
            per = h.per_chunk
            results.append(
                {
                    'shape': name,
                    'rows': rows,
                    'versions': rows * CHUNKS,
                    'pairs': pairs,
                    'data': data,
                    'data packed': data_packed,
                    'hyper bytes': hyper_bytes,
                    'hyper packed': packed(sealed.read_bytes()),
                    'hyper parts': hyper_parts,
                    'index bytes': index_bytes,
                    'index alone': on_disk(alone),
                    'index packed': packed(alone.read_bytes()),
                    'distinct': statistics.median(c[2] for c in per),
                    'hyper write': statistics.median(c[3] for c in per),
                    'hyper held': h.held / max(h.chunks, 1),
                    'hyper mark': h.mark / max(h.chunks, 1),
                    'index held': x.mark / max(x.chunks, 1),
                    'pairs per chunk': statistics.median(c[0] for c in per),
                    'probe': probe,
                }
            )
            print(results[-1], flush=True)
            db.close()
    return results


def probe_times(db: Store, hyper: ChunkMap, index: ChunkMap, listing: dict) -> dict[str, float]:
    """Seconds to ask the sealed map chunk, and index.db, for one value: cold and warm."""
    values = [v for _, vs in listing.values() for v in vs[:3]][:30]
    out: dict[str, float] = {}
    for label, cmap in (('hyper', hyper), ('index', index)):
        for state in ('cold', 'warm'):
            samples = []
            for value in values:
                sources = cmap.pairs.sources(db, value)
                if state == 'cold':
                    db.executor.close()
                start = time.perf_counter()
                for _, ask in sources:
                    list(ask())
                samples.append(time.perf_counter() - start)
            out[f'{label} {state}'] = statistics.median(samples)
    return out


def backups() -> list[list[Any]]:
    """Part 2: E25's three backups with each design."""
    base = WORK / 'backup-base'
    shutil.rmtree(base, ignore_errors=True)
    clock = Clock()
    db = Store(base / 'site', Version, clock=clock)
    shape, rng = Shape('mixed'), random.Random(26)
    for i in range(BACKUP_CHUNKS):
        clock.now = START + timedelta(minutes=i, seconds=1)
        insert(db, shape, rng, BACKUP_ROWS)
    clock.now = START + timedelta(minutes=BACKUP_CHUNKS, seconds=1)
    insert(db, shape, rng, BACKUP_ROWS // 2)
    db.engine.site.seal_due('version')
    db.close()
    rows: list[list[Any]] = []
    designs = [('none', None), ('index.db', None), ('hyper, 64M', '64M'), ('hyper, 4M', '4M')]
    for label, rotate in designs:
        folder = WORK / f'backup-{label.replace(", ", "-").replace(".", "")}'
        shutil.rmtree(folder, ignore_errors=True)
        shutil.copytree(base, folder)
        clock = Clock()
        clock.now = START + timedelta(minutes=BACKUP_CHUNKS, seconds=1)
        db = Store(folder / 'site', Version, clock=clock)
        cmap = None
        if label == 'index.db':
            cmap = ChunkMap(db, Version, 'thing', IndexPairs(db, 'pairs'))
        elif rotate is not None:
            cmap = ChunkMap(db, Version, 'thing', HyperPairs(db, 'pair', rotate=rotate))
        if cmap is not None:
            cmap.due()
        target = Directory(folder / 'target')
        for step in ('first', 'nothing changed', 'after one seal'):
            if step == 'after one seal':
                clock.now += timedelta(minutes=1)
                insert(db, shape, random.Random(27), BACKUP_ROWS // 2)
                db.engine.site.seal_due('version')
                if cmap is not None:
                    cmap.due()
            before = {key for key, _ in target.list('')}
            report = db.backup(target, replicas=False)
            assert report is not None
            new = [(key, size) for key, size in target.list('') if key not in before]
            map_bytes = sum(size for key, size in new if '/pair/' in key)
            share = report.index_bytes / report.written if report.written else 0.0
            rows.append(
                [
                    label,
                    step,
                    str(report.uploaded),
                    fmt_bytes(report.written),
                    f'{fmt_bytes(report.index_bytes)} ({share:.0%})',
                    fmt_bytes(map_bytes) if rotate else '—',
                ]
            )
            print(rows[-1], flush=True)
        db.close()
    return rows


def pull(results: list[dict[str, Any]]) -> tuple[str, str]:
    """The trade, from the measured cost of a pair and of asking a map chunk."""
    biggest = [r for r in results if r['rows'] == max(SIZES)]
    hyper_bpp = statistics.median(r['hyper packed'] / r['pairs'] for r in biggest)
    index_bpp = statistics.median(r['index packed'] / r['pairs'] for r in biggest)
    cold = statistics.median(r['probe']['hyper cold'] for r in biggest)
    warm = statistics.median(r['probe']['hyper warm'] for r in biggest)
    index_cold = statistics.median(r['probe']['index cold'] for r in biggest)
    raw = statistics.median(r['hyper bytes'] / r['pairs'] for r in biggest)
    keyed_raw = statistics.median(r['index alone'] / r['pairs'] for r in biggest)
    rows = []
    for pairs in (10**6, 10**7, 10**8):
        for size_mb in (4, 16, 64, 256):
            cells = []
            for per_pair in (raw, keyed_raw):
                holds = int(size_mb * 2**20 / per_pair)  # pairs a map chunk holds at rotation
                chunks = max(1, -(-pairs // holds))
                cells.append((chunks, holds))
            (sketched, s_holds), (keyed, k_holds) = cells
            rows.append(
                [
                    f'{pairs:,}',
                    f'{size_mb}M',
                    f'{sketched:,} / {keyed:,}',
                    f'{fmt_s(sketched * cold)} / {fmt_s(keyed * cold)}',
                    f'{fmt_s(sketched * warm)} / {fmt_s(keyed * warm)}',
                    f'{fmt_bytes(min(pairs, s_holds) / 2 * hyper_bpp)} / '
                    f'{fmt_bytes(min(pairs, k_holds) / 2 * index_bpp)}',
                    fmt_bytes(pairs * index_bpp),
                ]
            )
    table = md_table(
        [
            'Pairs',
            'Map chunk rotated at',
            'Map chunks',
            'Asking every one, cold',
            'Asking every one, warm',
            'Map in every backup (half an active chunk, packed)',
            'Pairs in index.db, in every backup (packed)',
        ],
        rows,
    )
    note = (
        'Each pair of figures is for a map chunk as sketched (keyed by a minted id, the value '
        'indexed) / keyed (value, top, chunk) without a rowid, as the index.db table is. '
        f'From the largest chunks above: a pair costs {hyper_bpp:.0f} bytes packed in a map chunk '
        f'and {index_bpp:.0f} in index.db; asking one map chunk costs {fmt_s(cold)} cold and '
        f'{fmt_s(warm)} warm, and one search of index.db {fmt_s(index_cold)} cold.'
    )
    return table, note


CONCLUSION = """
- **Pairs against versions depend on the shape.** Churn: the things times the chunks, a tenth of
  the versions in chunks of 1,000 and almost none in chunks of 100,000. Archive: nearly one a
  version (0.95 to 0.97). Mixed: about two thirds.
- **A pair as sketched costs 131 to 236 bytes stored and 38 to 55 packed**, and 43% of it sits in
  two indexes: the minted key's, which no lookup uses, and the value's. Keyed (value, top,
  chunk) without a rowid, as the index.db table is, a pair costs 55 to 82 bytes stored and 7 to
  17 packed. Beside versions with 256-byte bodies, an archive map is 27% of the data as
  sketched and 11% keyed so.
- **After a seal,** listing a chunk's distinct values through its index took 2.9 ms (churn) to
  24 ms (archive) for 100,000 versions. Writing them took 1.6 s for 95,000 pairs into the map's
  active chunk as typed rows, holding that chunk's write lock (reads go on, in WAL), and 146 ms
  into index.db with the mark, holding index.db's write lock, which rotations, seals and every
  ordinary write wait on. The mark alone holds it for 0.06 to 0.18 ms.
- **Backups.** In index.db, 246,567 pairs added 5.7 MiB to every backup: two thirds of one with
  nothing changed (8.6 MiB against 2.9 MiB with no map), and it grows with every pair. In a
  hyper table rotated at 64M the whole map was still one active chunk, so every backup carried
  all of it (17.4 MiB), more than index.db: until a map outgrows its first chunk it costs a
  backup what index.db does, or more as sketched. Rotated at 4M, a backup carried the active map
  chunk alone (0.6 to 1 MiB); the sealed ones were stored once.
- **The pull.** A map chunk's size trades the map chunks a lookup asks against the bytes every
  backup carries. Keyed (value, top, chunk), 10 million pairs at 64M are 9 map chunks: 1.7 ms
  cold to ask every one, and about 9 MiB of map in every backup, against 148 MiB for the same
  pairs in index.db. At 100 million pairs 64M gives 83 map chunks, past the 64 connections a
  thread keeps (E27): merging sealed map chunks, or a larger size, is needed before a map
  reaches about 50 chunks.
"""


def main() -> None:
    saved = WORK / 'results.json'
    if os.environ.get('E26_REPORT') == '1':
        results, backup_rows = json.loads(saved.read_text())
    else:
        results = size_and_seal()
        backup_rows = backups()
        saved.write_text(json.dumps([results, backup_rows], indent=1))
    size_rows = []
    for r in results:
        size_rows.append(
            [
                r['shape'],
                f'{r["rows"]:,}',
                f'{r["pairs"]:,} of {r["versions"]:,} ({r["pairs"] / r["versions"]:.2f})',
                f'{r["hyper bytes"] / r["pairs"]:.0f} / {r["hyper packed"] / r["pairs"]:.0f}',
                f'{r["index alone"] / r["pairs"]:.0f} / {r["index packed"] / r["pairs"]:.0f}',
                f'{fmt_bytes(r["data"])} / {fmt_bytes(r["data packed"])}',
                f'{r["hyper bytes"] / r["data"]:.1%} / {r["index alone"] / r["data"]:.1%}',
            ]
        )
    parts_rows = []
    for r in results:
        if r['rows'] == max(SIZES):
            p = r['hyper parts']
            total = sum(p.values())
            parts_rows.append(
                [r['shape']] + [f'{p[k] / r["pairs"]:.0f} ({p[k] / total:.0%})' for k in p]
            )
    seal_rows = []
    for r in results:
        seal_rows.append(
            [
                r['shape'],
                f'{r["rows"]:,}',
                f'{r["pairs per chunk"]:,.0f}',
                fmt_s(r['distinct']),
                fmt_s(r['hyper write']),
                fmt_s(r['hyper mark']),
                fmt_s(r['index held']),
            ]
        )
    pull_table, pull_note = pull(results)
    sections = [
        (
            'Question',
            'What does a chunk map cost in bytes, in work after each seal, and in every backup? '
            'Its pairs in a hyper table of their own, or in one table in index.db?',
        ),
        (
            'Method',
            f"""`Version(Hyper)` with `thing: Indexed[UUID]` (the stable id) and a body of {BODY}
random bytes. Three shapes: **churn**, 100 things; **archive**, every version a new thing but
one in sixteen, a later version of an earlier one; **mixed**, a quarter of the versions from ten
hot things, the rest cold things written once or twice. Per shape and chunk size
({', '.join(f'{s:,}' for s in SIZES)} versions), a store of {CHUNKS} sealed chunks and an active
one. The prototype's pass (`chunk_map.py`) lists each sealed chunk's distinct values through its
index and writes them: into a hyper table (`value: Indexed[UUID]`, `chunk: Col[UUID]`,
`top: Stat[UUID]`, keyed by its minted uuid7 `id` like every hyper table), then sealed; and into
one WITHOUT ROWID table in index.db keyed (value, top, chunk), written in the transaction that
sets the mark. Bytes as stored are the sealed map chunk's file, and the pairs table of
index.db copied alone into a vacuumed file, which is also what a map chunk laid out the same
way (WITHOUT ROWID, keyed (value, top, chunk)) would hold; packed is zstd level {LEVEL}, as a
backup stores them. The map's share of the data is bytes as stored.

Backups: one store of the mixed shape, {BACKUP_CHUNKS} sealed chunks of {BACKUP_ROWS:,} versions
and an active chunk of {BACKUP_ROWS // 2:,}, copied four times: no map, pairs in index.db, pairs
in a hyper table rotated at 64M, and at 4M. On each, E25's three backups to a directory: the
first, a second with nothing changed, and a third after the active chunk sealed (and the pass
wrote its pairs). Replicas left out.""",
        ),
        (
            'Results: size',
            'Pairs against versions; bytes a pair costs, as stored / packed; the data, as stored '
            '/ packed; the map against the data as stored, hyper / index.db.\n\n'
            + md_table(
                [
                    'Shape',
                    'Versions a chunk',
                    'Pairs of versions',
                    'Hyper, bytes a pair',
                    'index.db (or a map chunk keyed so), bytes a pair',
                    'Data',
                    'Map of data',
                ],
                size_rows,
            )
            + "\n\nWhere a pair's bytes go in a hyper map chunk (largest chunks):\n\n"
            + md_table(['Shape', 'table', 'key index', 'value index'], parts_rows),
        ),
        (
            'Results: after a seal',
            "Medians over the sealed chunks: listing one chunk's distinct values, and the time "
            "the write of its pairs holds a lock (the map's active chunk, or index.db).\n\n"
            + md_table(
                [
                    'Shape',
                    'Versions a chunk',
                    'Pairs a chunk',
                    'List distinct',
                    'Hyper: pairs written (map chunk locked)',
                    'Hyper: mark (index.db locked)',
                    'index.db: pairs and mark (index.db locked)',
                ],
                seal_rows,
            ),
        ),
        (
            'Results: backups',
            md_table(
                [
                    'Design',
                    'Backup',
                    'Objects put',
                    'Written',
                    'of which index.db',
                    'of which map chunks',
                ],
                backup_rows,
            ),
        ),
        ('Results: the pull', pull_note + '\n\n' + pull_table),
    ]
    sections.append(('Conclusion', CONCLUSION))
    write_result(__file__, 'E26: what a chunk map costs', sections)


if __name__ == '__main__':
    main()
