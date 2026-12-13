# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0
# Written against the engine, hypersqlite.tables, beneath the typed surface (examples/scenarios.py
#   is the typed surface). Whether the engine is public is not ruled.

"""Worked example 2: an append-mostly event stream.

Every read is checked against a plain single-file SQLite database that
receives the same writes. Data is invented.
"""

import math
import random
import sqlite3
import tempfile
import time
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path

import hypersqlite.tables

SCHEMA = """
CREATE TABLE alert (
    id BLOB PRIMARY KEY,
    source TEXT NOT NULL,
    ra REAL NOT NULL,
    dec REAL NOT NULL,
    mag REAL NOT NULL,
    score REAL
) STRICT;
"""
START = datetime(2026, 3, 1, 0, 0, tzinfo=UTC)


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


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


def main(folder: Path) -> None:
    clock = Clock()
    rng = random.Random(11)
    oracle = sqlite3.connect(folder / 'oracle.db', isolation_level=None)
    oracle.executescript(SCHEMA)

    # 1. Hourly chunks, stats on source and mag, Parquet replicas warmed once a chunk's newest
    #    row is two hours old.
    store = hypersqlite.tables.Store(folder / 'site', clock=clock)
    store.index.executescript(SCHEMA)
    alerts = store.table('alert')
    alerts.make_hyper('@hourly', stats=['source', 'mag'], columnar_after='2h')

    # 2. 20,000 alerts in batches of 500 over six hours. A burst of bright alerts (mag < 12)
    #    arrives in the third hour only.
    for _ in range(40):
        bright = 2 <= clock.now.hour < 3
        rows = [
            {
                'source': rng.choice(['survey-a', 'survey-b', 'survey-c']),
                'ra': rng.uniform(0, 360),
                'dec': rng.uniform(-30, 60),
                'mag': rng.uniform(10, 12)
                if bright and rng.random() < 0.05
                else rng.uniform(14, 20),
                'score': None if rng.random() < 0.1 else rng.random(),
            }
            for _ in range(500)
        ]
        ids = alerts.insert(rows)
        oracle.executemany(
            'INSERT INTO alert VALUES (:id, :source, :ra, :dec, :mag, :score)',
            [{'id': i.bytes, **r} for i, r in zip(ids, rows, strict=True)],
        )
        clock.now += timedelta(minutes=9)
    print(f'inserted 20000 alerts; clock at {clock.now:%H:%M}; chunks {alerts.info()["chunks"]}')

    # 3. One maintenance pass: rotate, seal, warm the replicas that are due, gc. Every chunk
    #    keeps its .db; a replica is a Parquet copy beside it.
    clock.now += timedelta(minutes=2)
    report = store.maintain()
    print(
        f'maintenance: sealed {len(report["alert"]["sealed"])}, '
        f'warmed {len(report["alert"]["warmed"])}; chunks {alerts.info()["chunks"]}'
    )

    # 4a. The latest 10 alerts, newest first, reading as few chunks as the bounds allow.
    everything = alerts.plan()
    latest = everything.latest(
        10, 'SELECT id, source, mag FROM alert WHERE {where} ORDER BY id DESC'
    )
    expected = oracle.execute(
        'SELECT id, source, mag FROM alert ORDER BY id DESC LIMIT 10'
    ).fetchall()
    assert latest == expected
    print(
        f'latest 10: read {everything.chunks_read} of {len(everything)} chunks; '
        f'newest mag {latest[0][2]:.2f} from {latest[0][1]}'
    )

    # 4b. Mean mag per source over 03:30-05:30, across sealed and live chunks:
    #     partial sums per chunk in threads, combined here.
    low, high = START + timedelta(hours=3.5), START + timedelta(hours=5.5)
    window = alerts.plan(alerts.c.id.time_between(low, high))
    template = 'SELECT source, sum(mag), count(*) FROM alert WHERE {where} GROUP BY source'
    parts = window.map(lambda conn, chunk: conn.execute(*chunk.render(template)).fetchall())
    totals: dict = defaultdict(lambda: [0.0, 0])
    for part in parts:
        for source, total, count in part:
            totals[source][0] += total
            totals[source][1] += count
    means = {source: total / count for source, (total, count) in sorted(totals.items())}
    bounds = [
        hypersqlite.predicate.Col('id').time_between(low, high).items[i].values[0].bytes
        for i in (0, 1)
    ]
    expected = dict(
        oracle.execute(
            'SELECT source, avg(mag) FROM alert WHERE id >= ? AND id < ? GROUP BY source', bounds
        )
    )
    assert means.keys() == expected.keys()
    assert all(math.isclose(means[s], expected[s], rel_tol=1e-12) for s in means)
    states = sorted({chunk.state for chunk in window})
    print(
        f'mean mag 03:30-05:30 over {len(window)} chunks ({", ".join(states)}): '
        + ', '.join(f'{s} {m:.3f}' for s, m in means.items())
    )

    # 4c. Bright alerts anywhere: the bounds on mag prune every chunk without the burst.
    bright = alerts.plan(alerts.c.mag < 12)
    found = sorted(bright.query('SELECT id, source, mag FROM alert WHERE {where}'))
    expected = oracle.execute('SELECT id, source, mag FROM alert WHERE mag < 12 ORDER BY id')
    assert found == expected.fetchall()
    print(f'mag < 12: {len(found)} alerts; chunks kept {len(bright)} of {bright.considered}')
    for line in bright.explain().splitlines()[5:]:
        print(line)

    # 5. Correct one alert's score. A write to a sealed chunk is an ordinary update (the
    #    library claims the chunk for the transaction); the chunk's replica goes stale.
    target = found[0][0]
    began = time.perf_counter()
    with alerts.update(target) as conn:
        conn.execute('UPDATE alert SET score = 1.0 WHERE id = ?', (target,))
    update_time = time.perf_counter() - began
    oracle.execute('UPDATE alert SET score = 1.0 WHERE id = ?', (target,))
    one = alerts.plan(alerts.c.id == target)
    (score,) = next(one.query('SELECT score FROM alert WHERE {where}'))
    assert score == 1.0
    [held] = [chunk for chunk in one if chunk.state == 'sealed']  # live chunks have no bounds
    print(
        f'update of one alert in a {held.state} chunk: {update_time * 1000:.2f} ms; '
        f'replica {"fresh" if held.ref.fresh else "stale"}'
    )

    # 6. Analytics through .duckdb() (the replica ruling): DuckDB SQL, explicitly.
    #    live=False first: only replicas already built, the stale one as it stands.
    with alerts.duckdb(live=False) as duck:
        (cached,) = duck.execute('SELECT count(*) FROM alert').fetchone()
        (old,) = duck.execute('SELECT score FROM alert WHERE id = ?', [target]).fetchone()
        print(f'live=False: {cached} alerts; ' + duck.explain().splitlines()[0])
    replicated = 0
    for chunk in alerts.plan():
        if chunk.ref.replica is not None:
            with chunk as conn:
                replicated += conn.execute('SELECT count(*) FROM alert').fetchone()[0]
    assert cached == replicated and old != 1.0
    #    The view holds exactly the window's rows, so the query carries no {where} of its own.
    with window.duckdb() as duck:
        got = duck.execute(
            'SELECT source, avg(mag), count(*) FROM alert GROUP BY source ORDER BY source'
        ).fetchall()
        print(duck.explain().splitlines()[0])
    want = oracle.execute(
        'SELECT source, avg(mag), count(*) FROM alert WHERE id >= ? AND id < ? '
        'GROUP BY source ORDER BY source',
        bounds,
    ).fetchall()
    assert same_rows(got, want)
    # Every alert by hour, all chunks together, in one statement; the stale replica is rebuilt.
    start_ms = int(START.timestamp() * 1000)
    with alerts.duckdb() as duck:
        by_hour = duck.execute(HOURLY, [start_ms]).fetchall()
        (new,) = duck.execute('SELECT score FROM alert WHERE id = ?', [target]).fetchone()
        print(duck.explain().splitlines()[0])
    assert same_rows(by_hour, oracle_hourly(oracle, start_ms)) and new == 1.0
    print('alerts by hour: ' + ', '.join(f'{h}h {n}' for h, n, _ in by_hour))
    assert alerts.check().ok
    store.close()
    oracle.close()


if __name__ == '__main__':
    with tempfile.TemporaryDirectory() as scratch:
        main(Path(scratch))
