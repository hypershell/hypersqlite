# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Worked example 2: an append-mostly event stream. Runs against the prototype (proto.py).

An injected clock drives six hours. Results are checked against a plain SQLite oracle.
Nothing here is a sketch. Step 5 also shows route by id refusing a late insert whose id falls
in an archived chunk.
"""

from __future__ import annotations

import random
import sqlite3
import sys
import tempfile
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import proto as hypersqlite  # noqa: E402 -- the prototype stands in for the package
from proto import col  # noqa: E402

SCHEMA = """CREATE TABLE alert (
    id BLOB PRIMARY KEY,
    source TEXT NOT NULL,
    ra REAL NOT NULL,
    dec REAL NOT NULL,
    mag REAL NOT NULL,
    score REAL
) STRICT"""
INSERT = 'INSERT INTO alert VALUES (:id, :source, :ra, :dec, :mag, :score)'
SET_SCORE = 'UPDATE alert SET score = ? WHERE id = ?'
SOURCES = ('survey-north', 'survey-south', 'followup')
START = datetime(2026, 3, 2, 0, 0, tzinfo=UTC)


class Clock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


def make_alerts(
    conn: hypersqlite.Connection, rng: random.Random, hour: float, count: int
) -> list[dict[str, Any]]:
    """Faint alerts, with a burst of bright ones (mag < 12) in the third hour only."""
    return [
        {
            'id': hypersqlite.new_id(conn).bytes,
            'source': rng.choice(SOURCES),
            'ra': rng.uniform(0, 360),
            'dec': rng.uniform(-90, 90),
            'mag': rng.uniform(10.5, 11.9) if 2 <= hour < 3 and i < 5 else rng.uniform(13, 21),
            'score': None if i % 7 == 0 else round(rng.random(), 3),
        }
        for i in range(count)
    ]


# Every alert by hour of its id, for step 6. DuckDB SQL: uuid_extract_timestamp reads a uuid7.
HOURLY = (
    'SELECT (epoch_ms(uuid_extract_timestamp(id)) - ?) // 3600000 AS hour, count(*), avg(mag) '
    'FROM alert GROUP BY hour ORDER BY hour'
)


def oracle_hourly(oracle: sqlite3.Connection, start_ms: int) -> list[tuple[int, int, float]]:
    buckets: defaultdict[int, list] = defaultdict(lambda: [0, 0.0])
    for raw, mag in oracle.execute('SELECT id, mag FROM alert'):
        bucket = buckets[(int.from_bytes(raw[:6], 'big') - start_ms) // 3_600_000]
        bucket[0] += 1
        bucket[1] += mag
    return [(hour, n, total / n) for hour, (n, total) in sorted(buckets.items())]


def same_rows(got: list[tuple], want: list[tuple]) -> bool:
    """Equal row by row, floats to 1e-9 (sums run in another order in DuckDB)."""
    return len(got) == len(want) and all(
        len(a) == len(b)
        and all(
            abs(x - y) < 1e-9 if isinstance(x, float) else x == y for x, y in zip(a, b, strict=True)
        )
        for a, b in zip(got, want, strict=True)
    )


def main() -> None:
    rng = random.Random(42)
    clock = Clock(START)
    oracle = sqlite3.connect(':memory:')
    oracle.execute(SCHEMA)
    tmp = tempfile.TemporaryDirectory()
    conn = hypersqlite.connect(Path(tmp.name) / 'alerts', clock=clock)

    # 1. Mark alert hyper: hourly chunks, stats on mag, archived once its ids are 2 hours old.
    conn.execute(SCHEMA)
    hypersqlite.make_hyper(conn, 'alert', rotation='@hourly', stats=['mag'], archive_after='2h')

    # 2. 20,000 alerts in 40 batches of 500, one batch every 9 minutes for six hours. Sealing
    # runs after every batch, as the application's own scheduler would call it.
    for step in range(40):
        clock.now = START + timedelta(minutes=9 * step, seconds=30)
        batch = make_alerts(conn, rng, step * 9 / 60, 500)
        with hypersqlite.inserting(conn, 'alert') as chunk:
            chunk.executemany(INSERT, batch)
        oracle.executemany(INSERT, batch)
        hypersqlite.seal(conn, 'alert')

    # 3. Archive what is due: chunks whose whole id range is older than two hours.
    clock.now = START + timedelta(hours=6)
    archived = hypersqlite.archive(conn, 'alert')['alert']
    states = [chunk.state for chunk in hypersqlite.plan(conn, 'alert')]
    print(f'chunks: {len(states)}; archived now {len(archived)}; states {states}')

    # 4a. The latest 10 alerts, newest first, reading as few chunks as possible.
    opened = []

    def newest_rows(c: sqlite3.Connection, chunk: hypersqlite.Chunk) -> list[Any]:
        opened.append(chunk.id)
        sql = f'SELECT id, source, mag FROM alert WHERE {chunk.where} ORDER BY id DESC LIMIT 10'
        return c.execute(sql, chunk.params).fetchall()

    latest = hypersqlite.newest(conn, 'alert', 10, newest_rows)
    expected = oracle.execute('SELECT id, source, mag FROM alert ORDER BY id DESC LIMIT 10')
    assert latest == expected.fetchall()
    print(f'latest 10: read {len(opened)} of {len(states)} chunks; newest {tuple(latest[0][1:])}')

    # 4b. Mean mag per source over a window that spans archived and live chunks: partial sums
    # per chunk, in a thread pool (each chunk read opens its own connection), added up here.
    low, high = START + timedelta(hours=1, minutes=30), START + timedelta(hours=4, minutes=30)
    window = hypersqlite.plan(conn, 'alert', col('id').time_between(low, high))

    def partial(chunk: hypersqlite.Chunk) -> list[tuple[str, float, int]]:
        with chunk as c:
            sql = (
                f'SELECT source, sum(mag), count(*) FROM alert WHERE {chunk.where} GROUP BY source'
            )
            return c.execute(sql, chunk.params).fetchall()

    sums: defaultdict[str, list[float]] = defaultdict(lambda: [0.0, 0])
    with ThreadPoolExecutor(4) as pool:
        for rows in pool.map(partial, window):
            for source, total, count in rows:
                sums[source][0] += total
                sums[source][1] += count
    means = {source: total / count for source, (total, count) in sorted(sums.items())}
    lo_id, hi_id = hypersqlite.id_floor(low).bytes, hypersqlite.id_floor(high).bytes
    for source, mean, n in oracle.execute(
        'SELECT source, avg(mag), count(*) FROM alert WHERE id >= ? AND id < ? '
        'GROUP BY source ORDER BY source',
        (lo_id, hi_id),
    ):
        assert abs(means[source] - mean) < 1e-9 and sums[source][1] == n
    mixed = sorted({chunk.state for chunk in window})
    print(f'mean mag {low:%H:%M}-{high:%H:%M} over {mixed} chunks: ', end='')
    print(', '.join(f'{source} {mean:.3f}' for source, mean in means.items()))

    # 4c. Alerts brighter than mag 12, anywhere. Stats on mag prune the other hours.
    bright = hypersqlite.plan(conn, 'alert', col('mag') < 12)
    found = []
    for chunk in bright:
        with chunk as c:
            found += c.execute(f'SELECT id, mag FROM alert WHERE {chunk.where}', chunk.params)
    expected = oracle.execute('SELECT id, mag FROM alert WHERE mag < 12 ORDER BY id')
    assert sorted(found) == expected.fetchall()
    print(f'mag < 12: {len(found)} alerts from {len(bright)} of {bright.considered} chunks')
    print(hypersqlite.explain(conn, 'alert', col('mag') < 12))

    # 5. Rewrite one archived alert's score. The plain update path refuses it.
    with hypersqlite.plan(conn, 'alert')[0] as c:
        (old_id,) = c.execute('SELECT id FROM alert ORDER BY id LIMIT 1').fetchone()
    try:
        with hypersqlite.updating(conn, 'alert', old_id) as chunk:
            chunk.execute(SET_SCORE, (0.999, old_id))
    except hypersqlite.ArchivedChunkError as error:
        print(f'update refused: {error}')
    began = time.perf_counter()
    with hypersqlite.rewrite(conn, 'alert', old_id) as chunk:
        chunk.execute(SET_SCORE, (0.999, old_id))
    rewrite = time.perf_counter() - began
    oracle.execute(SET_SCORE, (0.999, old_id))
    with hypersqlite.plan(conn, 'alert')[-1] as c:
        (new_id,) = c.execute('SELECT id FROM alert LIMIT 1').fetchone()
    began = time.perf_counter()
    with hypersqlite.updating(conn, 'alert', new_id) as chunk:
        chunk.execute(SET_SCORE, (0.5, new_id))
    update = time.perf_counter() - began
    oracle.execute(SET_SCORE, (0.5, new_id))
    for chunk in hypersqlite.plan(conn, 'alert', col('id') == old_id):
        with chunk as c:
            row = c.execute(f'SELECT score FROM alert WHERE {chunk.where}', chunk.params)
            if (score := row.fetchone()) is not None:
                assert score[0] == 0.999
    print(
        f'rewrote one archived alert in {rewrite * 1000:.1f} ms '
        f'(an update in a live chunk: {update * 1000:.2f} ms)'
    )

    # Route by id: a late alert whose id falls in an archived chunk is refused, nothing is
    # written, and the error names the chunk so the caller can decide to rewrite it.
    late = make_alerts(conn, rng, 0, 1)[0] | {'id': hypersqlite.new_id(conn, START).bytes}
    fresh = make_alerts(conn, rng, 6, 1)[0]
    try:
        with hypersqlite.inserting(conn, 'alert') as chunk:
            chunk.executemany(INSERT, [fresh, late])
    except hypersqlite.ArchivedChunkError as error:
        print(f'late insert refused: {error}; chunks {[str(c) for c in error.chunks]}')
    total = 0
    for chunk in hypersqlite.plan(conn, 'alert'):
        with chunk as c:
            total += c.execute('SELECT count(*) FROM alert').fetchone()[0]
    assert total == oracle.execute('SELECT count(*) FROM alert').fetchone()[0]  # nothing written

    # 6. Analytics through duckdb() (the replica ruling): DuckDB SQL, explicitly. The view holds
    # exactly the window's rows, so the query carries no WHERE of its own.
    with hypersqlite.duckdb(conn, window) as duck:
        got = duck.execute(
            'SELECT source, avg(mag), count(*) FROM alert GROUP BY source ORDER BY source'
        ).fetchall()
        print(duck.explain().splitlines()[0])
    want = oracle.execute(
        'SELECT source, avg(mag), count(*) FROM alert WHERE id >= ? AND id < ? '
        'GROUP BY source ORDER BY source',
        (lo_id, hi_id),
    ).fetchall()
    assert same_rows(got, want)
    # Every alert by hour, archived and live chunks together, in one statement.
    start_ms = int(START.timestamp() * 1000)
    with hypersqlite.duckdb(conn, 'alert') as duck:
        by_hour = duck.execute(HOURLY, [start_ms]).fetchall()
    assert same_rows(by_hour, oracle_hourly(oracle, start_ms))
    print('alerts by hour: ' + ', '.join(f'{h}h {n}' for h, n, _ in by_hour))
    # live=False: only the chunks that already have a replica.
    with hypersqlite.duckdb(conn, 'alert', live=False) as duck:
        (cached,) = duck.execute('SELECT count(*) FROM alert').fetchone()
        print(f'live=False: {cached} alerts; ' + duck.explain().splitlines()[0])
    archived_rows = 0
    for chunk in hypersqlite.plan(conn, 'alert'):
        if chunk.state == 'archived':
            with chunk as c:
                archived_rows += c.execute('SELECT count(*) FROM alert').fetchone()[0]
    assert cached == archived_rows
    conn.close()
    tmp.cleanup()


if __name__ == '__main__':
    main()
