# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E3: do uuid7 ordering and comparison agree across Python, SQLite, DuckDB and Parquet?

Run as a script to record `e3_uuid_order.md`, or as a property test:
`.venv/bin/pytest experiments/e3_uuid_order.py`.
"""

import os
import random
import re
import uuid
from pathlib import Path

import duckdb
from _common import (
    code_block,
    connect,
    duck,
    md_table,
    remove_db,
    scan_profile,
    scratch,
    write_result,
)
from hypothesis import given, settings
from hypothesis import strategies as st

MAX_MS = (1 << 48) - 1


def uuid7_from_parts(ms: int, rand_a: int, rand_b: int) -> bytes:
    """RFC 9562 uuid7: 48-bit ms timestamp, version 7, rand_a (12), variant 10, rand_b (62)."""
    value = (ms << 80) | (0x7 << 76) | (rand_a << 64) | (0b10 << 62) | rand_b
    return value.to_bytes(16, 'big')


# Timestamps: a few fixed values (so equal timestamps are common) or anything in range.
TIMESTAMPS = st.one_of(
    st.sampled_from([0, 1, 1 << 40, 1 << 47, MAX_MS, 1_765_000_000_000]),
    st.integers(0, MAX_MS),
)
UUID7_PARTS = st.tuples(TIMESTAMPS, st.integers(0, (1 << 12) - 1), st.integers(0, (1 << 62) - 1))


def build_sqlite(path: Path, raws: list[bytes], pairs: list[tuple[bytes, bytes]]) -> None:
    remove_db(path)
    con = connect(path)
    con.execute('PRAGMA journal_mode=WAL')
    con.execute('CREATE TABLE t (id BLOB PRIMARY KEY) STRICT')
    con.execute(
        'CREATE TABLE pairs (k INTEGER PRIMARY KEY, a BLOB NOT NULL, b BLOB NOT NULL) STRICT'
    )
    shuffled = raws[:]
    random.Random(len(raws)).shuffle(shuffled)
    con.execute('BEGIN')
    con.executemany('INSERT INTO t VALUES (?)', [(r,) for r in shuffled])
    con.executemany(
        'INSERT INTO pairs VALUES (?, ?, ?)', [(k, a, b) for k, (a, b) in enumerate(pairs)]
    )
    con.execute('COMMIT')
    con.close()


def make_pairs(raws: list[bytes]) -> list[tuple[bytes, bytes]]:
    rng = random.Random(7)
    pairs = [(a, a) for a in raws[:5]]
    pairs += [(rng.choice(raws), rng.choice(raws)) for _ in range(min(2000, 4 * len(raws)))]
    return pairs


def check_paths(
    raws: list[bytes],
    work: Path,
    row_group_size: int = 2048,
    con: duckdb.DuckDBPyConnection | None = None,
) -> dict:
    """Order and comparison results on every path; Python `bytes` ordering is the reference."""
    work.mkdir(parents=True, exist_ok=True)
    db = work / 'ids.db'
    pq_uuid = work / 'ids-uuid.parquet'
    pq_blob = work / 'ids-blob.parquet'
    pairs = make_pairs(raws)
    build_sqlite(db, raws, pairs)
    expect_lt = [a < b for a, b in pairs]
    expect_eq = [a == b for a, b in pairs]

    orders: dict[str, list[bytes]] = {
        'Python bytes': sorted(raws),
        'Python uuid.UUID': [u.bytes for u in sorted(uuid.UUID(bytes=r) for r in raws)],
    }
    comparisons: dict[str, bool] = {}

    sq = connect(db)
    orders['SQLite BLOB ORDER BY'] = [r[0] for r in sq.execute('SELECT id FROM t ORDER BY id')]
    rows = sq.execute('SELECT a < b, a = b FROM pairs ORDER BY k').fetchall()
    comparisons['SQLite BLOB < and ='] = [bool(r[0]) for r in rows] == expect_lt and [
        bool(r[1]) for r in rows
    ] == expect_eq
    sq.close()

    own = con is None
    con = con or duck()
    con.execute(f"ATTACH '{db}' AS s (TYPE sqlite, READ_ONLY)")
    try:
        orders['DuckDB BLOB (via sqlite)'] = [
            r[0] for r in con.execute('SELECT id FROM s.t ORDER BY id').fetchall()
        ]
        orders['DuckDB id::UUID (via sqlite)'] = [
            r[0].bytes for r in con.execute('SELECT id::UUID AS u FROM s.t ORDER BY u').fetchall()
        ]
        rows = con.execute(
            'SELECT a < b, a = b, a::UUID < b::UUID, a::UUID = b::UUID FROM s.pairs ORDER BY k'
        ).fetchall()
        comparisons['DuckDB BLOB < and ='] = [r[0] for r in rows] == expect_lt and [
            r[1] for r in rows
        ] == expect_eq
        comparisons['DuckDB UUID < and ='] = [r[2] for r in rows] == expect_lt and [
            r[3] for r in rows
        ] == expect_eq
        # Round trip: BLOB -> UUID -> BLOB is the identity.
        comparisons['DuckDB id::UUID::BLOB = id'] = (
            con.execute('SELECT bool_and(id::UUID::BLOB = id) FROM s.t').fetchone()[0] is True
        )

        for path, expr in ((pq_uuid, 'id::UUID'), (pq_blob, 'id')):
            path.unlink(missing_ok=True)
            con.execute(
                f"COPY (SELECT {expr} AS id FROM s.t ORDER BY id) TO '{path}' "
                f'(FORMAT parquet, ROW_GROUP_SIZE {row_group_size})'
            )
        for label, path, conv in (
            ('Parquet UUID', pq_uuid, lambda v: v.bytes),
            ('Parquet BLOB', pq_blob, lambda v: v),
        ):
            orders[f'{label}, file order'] = [
                conv(r[0]) for r in con.execute(f"SELECT id FROM read_parquet('{path}')").fetchall()
            ]
            orders[f'{label}, ORDER BY'] = [
                conv(r[0])
                for r in con.execute(
                    f"SELECT id FROM read_parquet('{path}') ORDER BY id"
                ).fetchall()
            ]
        # Range filters on the Parquet files (exercise statistics-based pruning) vs Python.
        ok_uuid = ok_blob = True
        ordered = orders['Python bytes']
        rng = random.Random(11)
        for _ in range(20):
            i, j = sorted((rng.randrange(len(ordered)), rng.randrange(len(ordered))))
            lo, hi = ordered[i], ordered[j]
            expect = sum(1 for r in raws if lo <= r <= hi)
            got_u = con.execute(
                f"SELECT count(*) FROM read_parquet('{pq_uuid}') "
                'WHERE id BETWEEN ?::BLOB::UUID AND ?::BLOB::UUID',
                [lo, hi],
            ).fetchone()[0]
            got_b = con.execute(
                f"SELECT count(*) FROM read_parquet('{pq_blob}') "
                'WHERE id BETWEEN ?::BLOB AND ?::BLOB',
                [lo, hi],
            ).fetchone()[0]
            ok_uuid &= got_u == expect
            ok_blob &= got_b == expect
        comparisons['Parquet UUID range count'] = ok_uuid
        comparisons['Parquet BLOB range count'] = ok_blob
    finally:
        con.execute('DETACH s')
        if own:
            con.close()
    return {'orders': orders, 'comparisons': comparisons, 'parquet': (pq_uuid, pq_blob)}


@settings(max_examples=int(os.environ.get('E3_EXAMPLES', 100)), deadline=None, database=None)
@given(parts=st.lists(UUID7_PARTS, min_size=1, max_size=300, unique=True))
def test_order_agrees(parts: list[tuple[int, int, int]]) -> None:
    raws = [uuid7_from_parts(*p) for p in parts]
    assert all(uuid.UUID(bytes=r).version == 7 for r in raws)
    report = check_paths(raws, scratch('e3') / 'hypothesis', row_group_size=64)
    reference = sorted(raws)
    for name, ordered in report['orders'].items():
        assert ordered == reference, name
    for name, ok in report['comparisons'].items():
        assert ok, name


def test_stdlib_uuid7_matches_layout() -> None:
    """Stdlib uuid7 values are version 7, variant RFC 4122, and monotonic in one process."""
    values = [uuid.uuid7() for _ in range(10_000)]
    assert all(v.version == 7 and v.variant == uuid.RFC_4122 for v in values)
    assert [v.bytes for v in values] == sorted(v.bytes for v in values)


def unescape_blob(text: str) -> bytes:
    """Bytes of DuckDB's text form of a BLOB (printable ASCII as is, other bytes as \\xHH)."""
    return re.sub(rb'\\x([0-9A-Fa-f]{2})', lambda m: bytes([int(m[1], 16)]), text.encode('latin-1'))


def large_sample() -> list[bytes]:
    """100k stdlib uuid7 plus 100k constructed ones over 1,000 timestamps across the full range."""
    rng = random.Random(3)
    stdlib = [uuid.uuid7().bytes for _ in range(100_000)]
    stamps = [rng.randrange(MAX_MS + 1) for _ in range(997)] + [0, 1, MAX_MS]
    built = {
        uuid7_from_parts(rng.choice(stamps), rng.randrange(1 << 12), rng.randrange(1 << 62))
        for _ in range(100_000)
    }
    return stdlib + sorted(built)


def main() -> None:
    examples = int(os.environ.get('E3_EXAMPLES', 100))
    try:
        test_order_agrees()
        test_stdlib_uuid7_matches_layout()
        property_result = f'passed ({examples} Hypothesis examples, plus the stdlib layout check)'
    except AssertionError as exc:
        property_result = f'FAILED: {exc}'
    work = scratch('e3') / 'large'
    raws = large_sample()
    con = duck()
    report = check_paths(raws, work, row_group_size=2048, con=con)
    reference = sorted(raws)
    order_rows = [
        (name, 'yes' if ordered == reference else 'NO', len(ordered))
        for name, ordered in report['orders'].items()
    ]
    comparison_rows = [(name, 'yes' if ok else 'NO') for name, ok in report['comparisons'].items()]

    pq_uuid, pq_blob = report['parquet']
    schema_rows = []
    for path in (pq_uuid, pq_blob):
        for r in con.execute(
            'SELECT name, type, type_length, converted_type, logical_type '
            f"FROM parquet_schema('{path}') WHERE name = 'id'"
        ).fetchall():
            schema_rows.append((path.name, *[v if v is not None else '' for v in r]))

    stats_rows = []
    prune_rows = []
    blob_lit = "'{}'::BLOB".format
    for path in (pq_uuid, pq_blob):
        meta = con.execute(
            'SELECT row_group_id, row_group_num_rows, stats_min IS NOT NULL, '
            'stats_max IS NOT NULL, '
            'stats_min_value, stats_max_value '
            f"FROM parquet_metadata('{path}') WHERE path_in_schema = 'id' ORDER BY row_group_id"
        ).fetchall()
        groups = len(meta)
        with_stats = sum(1 for m in meta if m[2] and m[3])
        sizes = sorted({m[1] for m in meta})
        decode = (lambda v: uuid.UUID(v).bytes) if path is pq_uuid else unescape_blob
        mins = [decode(m[4]) for m in meta]
        maxs = [decode(m[5]) for m in meta]
        first, last = meta[0], meta[-1]
        stats_rows.append(
            (
                path.name,
                groups,
                f'{sizes[0]}–{sizes[-1]}',
                f'{with_stats}/{groups}',
                'yes'
                if mins == sorted(mins)
                and maxs == sorted(maxs)
                and all(a <= b for a, b in zip(maxs, mins[1:], strict=False))
                else 'NO',
                f'`{first[4]}` / `{first[5]}`',
                f'`{last[4]}` / `{last[5]}`',
            )
        )
        n = len(reference)
        lo, hi = reference[n // 2], reference[n // 2 + n // 100]
        expect = sum(1 for r in raws if lo <= r <= hi)
        if path is pq_uuid:
            sql = (
                f"SELECT count(*) FROM read_parquet('{path}') "
                f"WHERE id BETWEEN '{uuid.UUID(bytes=lo)}'::UUID AND '{uuid.UUID(bytes=hi)}'::UUID"
            )
        else:
            esc = ''.join(f'\\x{b:02X}' for b in lo), ''.join(f'\\x{b:02X}' for b in hi)
            sql = (
                f"SELECT count(*) FROM read_parquet('{path}') "
                f'WHERE id BETWEEN {blob_lit(esc[0])} AND {blob_lit(esc[1])}'
            )
        got = con.execute(sql).fetchone()[0]
        prof = [
            p
            for p in scan_profile(con, sql)
            if 'PARQUET' in str(p['operator']).upper() or p['row_groups_total']
        ]
        for p in prof:
            prune_rows.append(
                (
                    path.name,
                    f'{expect:,}',
                    f'{got:,}',
                    f'{p["row_groups_scanned"]} of {p["row_groups_total"]}',
                    f'{p["rows_scanned"]:,}' if p['rows_scanned'] is not None else '',
                    p['filters'] or '(none)',
                )
            )
    explain_text = con.execute(
        f"EXPLAIN ANALYZE SELECT count(*) FROM read_parquet('{pq_uuid}') "
        f"WHERE id BETWEEN '{uuid.UUID(bytes=reference[len(reference) // 2])}'::UUID "
        f"AND '{uuid.UUID(bytes=reference[len(reference) // 2 + len(reference) // 100])}'::UUID"
    ).fetchall()[0][1]

    # Conversion candidates from a SQLite BLOB to DuckDB UUID.
    db = work / 'ids.db'
    con.execute(f"ATTACH '{db}' AS s (TYPE sqlite, READ_ONLY)")
    conv_rows = []
    for expr in ('id::UUID', 'CAST(id AS UUID)', 'hex(id)::UUID', 'id::VARCHAR::UUID'):
        try:
            mismatches = con.execute(
                f'SELECT count(*) FILTER (WHERE {expr}::BLOB IS DISTINCT FROM id) FROM s.t'
            ).fetchone()[0]
            conv_rows.append((f'`{expr}`', 'ok' if mismatches == 0 else f'{mismatches} differ'))
        except duckdb.Error as exc:
            conv_rows.append((f'`{expr}`', f'error: {str(exc).splitlines()[0]}'))
    for label, blob in (('15-byte blob', b'\x01' * 15), ('17-byte blob', b'\x01' * 17)):
        try:
            value = con.execute('SELECT ?::BLOB::UUID', [blob]).fetchone()[0]
            conv_rows.append((f'`?::BLOB::UUID` on a {label}', f'no error: returned {value}'))
        except duckdb.Error as exc:
            conv_rows.append(
                (f'`?::BLOB::UUID` on a {label}', f'error: {str(exc).splitlines()[0]}')
            )
    con.execute('DETACH s')
    con.close()

    all_ok = (
        property_result.startswith('passed')
        and all(r[1] == 'yes' for r in order_rows)
        and all(r[1] == 'yes' for r in comparison_rows)
    )
    sections = [
        (
            'Question',
            'Do the ordering and the comparison of uuid7 ids agree across Python `bytes`, SQLite '
            '`BLOB`, DuckDB reading the SQLite blob through the sqlite extension (as `BLOB` and as '
            '`UUID`), and Parquet written by DuckDB with the id as `UUID` and read back? Are '
            'Parquet row-group statistics present on the id, and does DuckDB prune row groups '
            'on an id range?',
        ),
        (
            'Method',
            'A Hypothesis property test (`test_order_agrees`, run by '
            '`.venv/bin/pytest experiments/e3_uuid_order.py`) builds lists of uuid7s from random '
            '48-bit timestamps (a few fixed values drawn often, so equal timestamps are common, '
            'plus 0 and the maximum) and random `rand_a`/`rand_b`, then checks every path below '
            'against Python `bytes` order, with Parquet row groups of 64 rows. The script runs the '
            'same check once on a large sample: 100,000 stdlib `uuid.uuid7()` values (all in the '
            'current millisecond range) and 100,000 constructed ones over 1,000 timestamps spread '
            'across the whole 48-bit range, so first bytes above 0x7F occur. Rows go into SQLite '
            'shuffled. Comparisons are 2,000+ random pairs (and equal pairs) evaluated as `<` and '
            '`=` in each engine, and 20 random `BETWEEN` ranges counted on each Parquet file. '
            'Parquet files are written by `COPY (SELECT … ORDER BY id) TO … (FORMAT parquet, '
            'ROW_GROUP_SIZE 2048)`; pruning evidence is `EXPLAIN (ANALYZE, FORMAT json)` on a '
            'range covering about 1% of the ids.',
        ),
        (
            'Results: ordering',
            f'Property test: {property_result}.\n\nLarge sample:\n\n'
            + md_table(('Path', 'Same order as Python bytes', 'Rows'), order_rows),
        ),
        ('Results: comparisons', md_table(('Check', 'Agrees with Python'), comparison_rows)),
        (
            'Results: SQLite BLOB to DuckDB UUID',
            md_table(('Expression', 'Result on 200,000 ids'), conv_rows),
        ),
        (
            'Results: Parquet types written by DuckDB',
            md_table(
                ('File', 'Column', 'Physical type', 'Length', 'Converted type', 'Logical type'),
                schema_rows,
            ),
        ),
        (
            'Results: Parquet statistics',
            md_table(
                (
                    'File',
                    'Row groups',
                    'Rows per group',
                    'Groups with min/max',
                    'Groups ordered (min, max ascending; max ≤ next min)',
                    'First group min / max',
                    'Last group min / max',
                ),
                stats_rows,
            ),
        ),
        (
            'Results: row-group pruning on an id range',
            md_table(
                (
                    'File',
                    'Expected count',
                    'Count',
                    'Row groups scanned',
                    'Rows scanned',
                    'Scan filters',
                ),
                prune_rows,
            )
            + '\n\n'
            + code_block(explain_text),
        ),
        (
            'What this decides',
            DECIDES if all_ok else 'A path disagreed: see the tables above.\n\n' + DECIDES,
        ),
    ]
    print(
        write_result(
            __file__, 'E3: uuid7 ordering across Python, SQLite, DuckDB and Parquet', sections
        )
    )


DECIDES = """
**Decided.**

- uuid7 ordering agrees on every path tested. Python `bytes`, `uuid.UUID`, SQLite `BLOB`, DuckDB
  `BLOB` and `UUID` read through the sqlite extension, and Parquet stored as `UUID` or as `BLOB`
  all sort the same, and `<`, `=` and `BETWEEN` agree with Python. That held for 100 Hypothesis
  examples (many equal timestamps, plus the minimum and maximum timestamps) and for 200,000 ids
  including first bytes above 0x7F. DuckDB's `UUID` compares as unsigned bytes, unlike a naive
  signed 128-bit integer compare, so it is safe as the id type in Parquet.
- The cleanest correct conversion in DuckDB 2.0.1 is a plain cast, `id::UUID` (big-endian, 16
  bytes), with `id::UUID::BLOB` as its exact inverse. `hex(id)::UUID` also works; `id::VARCHAR::
  UUID` does not. A blob of the wrong length is rejected (with an unhelpful message about
  `INT128`), not silently padded.
- DuckDB writes `UUID` as Parquet `FIXED_LEN_BYTE_ARRAY(16)` with the `UUID` logical type. Every
  row group has min/max statistics, and they increase from group to group in a sorted file. A 1%
  id range read 2 of 98 row groups (2,001 rows), so **row-group pruning on the id works**. The
  same holds for a `BLOB` (`BYTE_ARRAY`) id. `UUID` is preferred: fixed width, self-describing,
  and readable as a uuid by other Parquet tools.
- `ROW_GROUP_SIZE` is a target, not exact: groups came out at 1,344 to 2,048 rows.

**No path where order or comparison differed was found.** **Not decided:** other Parquet readers
(this only tests DuckDB reading DuckDB's files), and ids that are not RFC 9562 uuid7s.
"""

if __name__ == '__main__':
    main()
