# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Worked example 2: an append-mostly event stream. Runs against the prototype (proto.py).

An injected clock drives six hours. Results are checked against a plain SQLite oracle.
"""

from __future__ import annotations

import random
import sqlite3
import sys
import tempfile
import time
import uuid
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import proto as hypersqlite  # noqa: E402 -- the prototype stands in for the package

SCHEMA = """CREATE TABLE alert (
    id BLOB PRIMARY KEY,
    source TEXT NOT NULL,
    ra REAL NOT NULL,
    dec REAL NOT NULL,
    mag REAL NOT NULL,
    score REAL
) STRICT"""
INSERT = 'INSERT INTO alert VALUES (:id, :source, :ra, :dec, :mag, :score)'
SOURCES = ('survey-north', 'survey-south', 'followup')
START = datetime(2026, 3, 2, 0, 0, tzinfo=UTC)


class Alert(hypersqlite.Record, table='alert'):
    id: uuid.UUID | None = None
    source: str
    ra: float
    dec: float
    mag: float
    score: float | None = None


class Clock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


def make_alerts(rng: random.Random, hour: float, count: int) -> list[Alert]:
    """Faint alerts, with a burst of bright ones (mag < 12) in the third hour only."""
    return [
        Alert(
            source=rng.choice(SOURCES),
            ra=rng.uniform(0, 360),
            dec=rng.uniform(-90, 90),
            mag=rng.uniform(10.5, 11.9) if 2 <= hour < 3 and i < 5 else rng.uniform(13, 21),
            score=None if i % 7 == 0 else round(rng.random(), 3),
        )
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

    with tempfile.TemporaryDirectory() as tmp, hypersqlite.open(Path(tmp), clock=clock) as db:
        # 1. Mark alert hyper: hourly chunks, stats on mag, archived two hours after sealing.
        with db.index() as conn:
            conn.execute(SCHEMA)
        db.make_hyper(Alert, rotation='@hourly', stats=[Alert.mag], archive_after='2h')

        # 2. 20,000 alerts in 40 batches of 500, one batch every 9 minutes for six hours.
        # Sealing runs as cron would, after every batch.
        for step in range(40):
            clock.now = START + timedelta(minutes=9 * step, seconds=30)
            batch = make_alerts(rng, step * 9 / 60, 500)
            with db.insert(batch) as conn:
                conn.executemany(INSERT, [hypersqlite.values(alert) for alert in batch])
            oracle.executemany(INSERT, [hypersqlite.values(alert) for alert in batch])
            db.seal(Alert)

        # 3. Archive what is due: chunks sealed more than two hours ago become Parquet.
        clock.now = START + timedelta(hours=6)
        archived = db.archive(Alert)['alert']
        states = [chunk.state for chunk in db.plan(Alert)]
        print(f'chunks: {len(states)}; archived now {len(archived)}; states {states}')

        # 4a. The latest 10 alerts, newest first, reading as few chunks as possible.
        plan = db.plan(Alert)
        latest = plan.latest(
            10,
            lambda conn, chunk: conn.execute(
                f'SELECT id, source, mag FROM alert WHERE {chunk.where} ORDER BY id DESC LIMIT 10',
                chunk.params,
            ),
        )
        expected = oracle.execute(
            'SELECT id, source, mag FROM alert ORDER BY id DESC LIMIT 10'
        ).fetchall()
        assert latest == expected
        print(f'latest 10: read {plan.opened} of {len(plan)} chunks; newest {latest[0][1:]}')

        # 4b. Mean mag per source over a window that spans archived and live chunks: partial
        # sums per chunk, in threads, added up here.
        low, high = START + timedelta(hours=1, minutes=30), START + timedelta(hours=4, minutes=30)
        window = db.plan(Alert, Alert.id.time_between(low, high))
        parts = window.map(
            lambda conn, chunk: conn.execute(
                f'SELECT source, sum(mag), count(*) FROM alert WHERE {chunk.where} GROUP BY source',
                chunk.params,
            ).fetchall(),
            workers=4,
        )
        sums: defaultdict[str, list[float]] = defaultdict(lambda: [0.0, 0])
        for rows in parts:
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
        bright = db.plan(Alert, Alert.mag < 12)
        found = []
        for chunk in bright:
            with chunk as conn:
                sql = f'SELECT id, mag FROM alert WHERE {chunk.where}'
                found += conn.execute(sql, chunk.params).fetchall()
        assert (
            sorted(found)
            == oracle.execute('SELECT id, mag FROM alert WHERE mag < 12 ORDER BY id').fetchall()
        )
        print(f'mag < 12: {len(found)} alerts from {len(bright)} of {bright.raw.considered} chunks')
        print(bright.explain())

        # 5. Rewrite one archived alert's score. The plain write path refuses it.
        oldest = db.plan(Alert).chunks[0]
        with oldest as conn:
            (alert,) = hypersqlite.records(
                Alert, conn.execute('SELECT * FROM alert ORDER BY id LIMIT 1')
            )
        alert.score = 0.999
        set_score = 'UPDATE alert SET score = :score WHERE id = :id'
        try:
            with db.write(alert) as conn:
                conn.execute(set_score, hypersqlite.values(alert))
        except hypersqlite.ArchivedChunkError as error:
            print(f'write refused: {error}')
        began = time.perf_counter()
        with db.rewrite(alert) as conn:
            conn.execute(set_score, hypersqlite.values(alert))
        rewrite = time.perf_counter() - began
        oracle.execute(set_score, hypersqlite.values(alert))
        live = db.plan(Alert).chunks[-1]
        with live as conn:
            (recent,) = hypersqlite.records(Alert, conn.execute('SELECT * FROM alert LIMIT 1'))
        began = time.perf_counter()
        with db.write(recent) as conn:
            conn.execute(set_score, hypersqlite.values(recent))
        update = time.perf_counter() - began
        check = db.plan(Alert, Alert.id == alert.id)
        for chunk in check:
            with chunk as conn:
                row = conn.execute(f'SELECT score FROM alert WHERE {chunk.where}', chunk.params)
                if (score := row.fetchone()) is not None:
                    assert score[0] == 0.999
        print(
            f'rewrote {alert.id} score -> 0.999 in {rewrite * 1000:.1f} ms '
            f'(an update in a live chunk: {update * 1000:.2f} ms)'
        )

        # 6. Analytics through .duckdb() (the replica ruling): DuckDB SQL, explicitly. The view
        # holds exactly the window's rows, so the query carries no WHERE of its own.
        with window.duckdb() as duck:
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
        with db.duckdb(Alert) as duck:
            by_hour = duck.execute(HOURLY, [start_ms]).fetchall()
        assert same_rows(by_hour, oracle_hourly(oracle, start_ms))
        print('alerts by hour: ' + ', '.join(f'{h}h {n}' for h, n, _ in by_hour))
        # live=False: only the chunks that already have a replica.
        with db.duckdb(Alert, live=False) as duck:
            (cached,) = duck.execute('SELECT count(*) FROM alert').fetchone()
            print(f'live=False: {cached} alerts; ' + duck.explain().splitlines()[0])
        archived_rows = 0
        for chunk in db.plan(Alert):
            if chunk.state == 'archived':
                with chunk as conn:
                    archived_rows += conn.execute('SELECT count(*) FROM alert').fetchone()[0]
        assert cached == archived_rows


if __name__ == '__main__':
    main()
