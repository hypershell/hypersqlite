# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E7: the cost of per-column min, max and NULL count when a chunk is sealed."""

import os
import statistics
from pathlib import Path

from _common import (
    TASK_COLUMNS,
    bench,
    build_task_chunk,
    cached_task_chunk,
    connect,
    copy_db,
    fmt_bytes,
    fmt_s,
    md_table,
    scratch,
    timed,
    write_result,
)

SIZES = [int(x) for x in os.environ.get('E7_ROWS', '100000,1000000,5000000').split(',')]
SETS = {
    '1': ['id'],
    '4': ['id', 'submitted', 'status', 'exit_code'],
    'all': list(TASK_COLUMNS),
}


def fixture(n: int) -> Path:
    if n in (1_000_000, 5_000_000):
        return cached_task_chunk(n)[0]
    path = scratch('e7') / f'base-{n}.db'
    build_task_chunk(path, n)
    return path


def separate(con, column: str) -> tuple[float, float, float, tuple]:
    """Time `min`, `max` and the NULL count of one column as three statements."""
    t_min, lo = timed(lambda: con.execute(f'SELECT min({column}) FROM task').fetchone()[0])
    t_max, hi = timed(lambda: con.execute(f'SELECT max({column}) FROM task').fetchone()[0])
    t_null, nulls = timed(
        lambda: con.execute(f'SELECT count(*) FROM task WHERE {column} IS NULL').fetchone()[0]
    )
    return t_min, t_max, t_null, (lo, hi, nulls)


def time_separate(con, column: str, repeat: int = 3) -> tuple[float, list[float], tuple]:
    """First-run total, then warm medians of min / max / NULL count, and the bounds found."""
    runs = [separate(con, column) for _ in range(1 + repeat)]
    medians = [statistics.median(r[k] for r in runs[1:]) for k in range(3)]
    return sum(runs[0][:3]), medians, runs[-1][3]


def combined_sql(columns: list[str]) -> str:
    parts = []
    for c in columns:
        parts += [f'min({c})', f'max({c})', f'count(*) - count({c})']
    return f'SELECT {", ".join(parts)} FROM task'


def plan(con, sql: str) -> str:
    return '; '.join(r[3] for r in con.execute(f'EXPLAIN QUERY PLAN {sql}'))


def measure(n: int) -> dict:
    path = copy_db(fixture(n), scratch('e7') / f'chunk-{n}.db')
    con = connect(path)
    con.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    size0 = path.stat().st_size
    out: dict = {'rows': n, 'size0': size0, 'per_column': {}, 'combined': {}, 'index': {}}

    # Separate statements, no secondary indexes (the primary-key index on id always exists).
    for c in TASK_COLUMNS:
        first, medians, bounds = time_separate(con, c)
        out['per_column'][c] = {
            'noidx_first': first,
            'noidx': medians,
            'bounds': bounds,
            'plan_noidx': plan(con, f'SELECT min({c}) FROM task'),
        }

    # One full scan computing every aggregate of a set.
    for name, columns in SETS.items():
        sql = combined_sql(columns)
        b = bench(lambda sql=sql: con.execute(sql).fetchone(), repeat=3)
        out['combined'][name] = {'first': b['first'], 'median': b['median'], 'row': b['result']}
    out['combined_plan'] = plan(con, combined_sql(SETS['all']))

    # Build one index per column (id already has its primary-key index), at seal time.
    for c in TASK_COLUMNS:
        if c == 'id':
            continue
        seconds, _ = timed(lambda c=c: con.execute(f'CREATE INDEX task_{c} ON task ({c})'))
        con.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        out['index'][c] = {'seconds': seconds, 'size_after': path.stat().st_size}

    for c in TASK_COLUMNS:
        first, medians, bounds = time_separate(con, c)
        out['per_column'][c]['idx'] = medians
        out['per_column'][c]['idx_first'] = first
        out['per_column'][c]['idx_bounds'] = bounds
        out['per_column'][c]['plan_idx'] = plan(con, f'SELECT min({c}) FROM task')
        out['per_column'][c]['plan_null_idx'] = plan(
            con, f'SELECT count(*) FROM task WHERE {c} IS NULL'
        )
    con.close()
    return out


def main() -> None:
    results = [measure(n) for n in SIZES]

    per_col_rows = []
    for r in results:
        prev = r['size0']
        for c in TASK_COLUMNS:
            p = r['per_column'][c]
            idx = r['index'].get(c)
            build = fmt_s(idx['seconds']) if idx else '(primary key)'
            growth = fmt_bytes(idx['size_after'] - prev) if idx else ''
            if idx:
                prev = idx['size_after']
            per_col_rows.append(
                (
                    f'{r["rows"]:,}',
                    c,
                    ' / '.join(fmt_s(x) for x in p['noidx']),
                    ' / '.join(fmt_s(x) for x in p['idx']),
                    build,
                    growth,
                )
            )

    set_rows = []
    for r in results:
        size_all_idx = max([r['size0']] + [v['size_after'] for v in r['index'].values()])
        for name, columns in SETS.items():
            sep_noidx = sum(sum(r['per_column'][c]['noidx']) for c in columns)
            sep_idx = sum(sum(r['per_column'][c]['idx']) for c in columns)
            build = sum(r['index'][c]['seconds'] for c in columns if c in r['index'])
            prev, growth = r['size0'], 0
            for c in TASK_COLUMNS:
                if c in r['index']:
                    if c in columns:
                        growth += r['index'][c]['size_after'] - prev
                    prev = r['index'][c]['size_after']
            comb = r['combined'][name]
            set_rows.append(
                (
                    f'{r["rows"]:,}',
                    f'{name} ({len(columns)})',
                    fmt_s(sep_noidx),
                    fmt_s(comb['median']),
                    fmt_s(comb['first']),
                    fmt_s(build),
                    fmt_s(sep_idx),
                    fmt_s(build + sep_idx),
                    f'{fmt_bytes(growth)} ({100 * growth / r["size0"]:+.0f}%)',
                )
            )
        set_rows.append(
            (
                f'{r["rows"]:,}',
                'file size',
                fmt_bytes(r['size0']),
                '',
                '',
                '',
                '',
                '',
                f'all indexes: {fmt_bytes(size_all_idx)}',
            )
        )

    agree = []
    for r in results:
        bad = []
        comb = r['combined']['all']['row']
        for k, c in enumerate(TASK_COLUMNS):
            expect = tuple(comb[3 * k : 3 * k + 3])
            if r['per_column'][c]['bounds'] != expect or r['per_column'][c]['idx_bounds'] != expect:
                bad.append(c)
        agree.append((f'{r["rows"]:,}', ', '.join(bad) or 'all three methods agree'))

    plan_rows = []
    r = results[-1]
    for c in TASK_COLUMNS:
        p = r['per_column'][c]
        plan_rows.append((c, p['plan_noidx'], p['plan_idx'], p['plan_null_idx']))
    plan_rows.append(('one scan, all columns', results[-1]['combined_plan'], '', ''))

    sections = [
        ('Question', QUESTION),
        ('Method', METHOD.format(sizes=', '.join(f'{n:,}' for n in SIZES))),
        (
            'Results: per column',
            'Warm medians of `min` / `max` / NULL count as separate statements. Index growth '
            "is the main-file growth after building that column's index and checkpointing.\n\n"
            + md_table(
                (
                    'Rows',
                    'Column',
                    'No index: min / max / nulls',
                    'With index: min / max / nulls',
                    'Index build',
                    'Index growth',
                ),
                per_col_rows,
            ),
        ),
        (
            'Results: per stats set',
            '"Separate" sums the warm per-statement medians above (3 statements per column). '
            '"One scan" is a single `SELECT min(c), max(c), count(*) - count(c), …` over the set. '
            '"Indexed total" is building the set\'s indexes at seal plus the separate statements '
            'on them.\n\n'
            + md_table(
                (
                    'Rows',
                    'Stats columns',
                    'Separate, no index',
                    'One scan (warm)',
                    'One scan (first)',
                    'Index build',
                    'Separate, indexed',
                    'Indexed total',
                    'Index growth',
                ),
                set_rows,
            )
            + '\n\nAgreement of the bounds:\n\n'
            + md_table(('Rows', 'Columns that differ'), agree),
        ),
        (
            f'Results: query plans at {results[-1]["rows"]:,} rows',
            md_table(
                ('Column', 'min(), no index', 'min(), indexed', 'NULL count, indexed'), plan_rows
            ),
        ),
        ('What this decides', DECIDES),
    ]
    print(write_result(__file__, 'E7: column bounds at seal', sections))


QUESTION = """
When a chunk is sealed, `index.db` needs each stats column's min, max and NULL count. What does
it cost to compute them as separate `SELECT min(c)` / `SELECT max(c)` statements with an index on
each column, without indexes, or in one full scan computing every aggregate at once, for 1, 4 or
all columns and 100k, 1M and 5M rows? What do the indexes cost to build at seal, and how much do
they grow the chunk?
"""

METHOD = """
Task chunks of {sizes} rows (the shared fixture: STRICT, uuid7 blob primary key inserted in id
order, WAL, no secondary index). Stats sets: 1 column (`id`), 4 (`id`, `submitted`, `status`,
`exit_code`) and all 7. For each column, three separate statements: `SELECT min(c)`,
`SELECT max(c)`, `SELECT count(*) WHERE c IS NULL`, timed on their own (first run, then the median
of 3 warm runs). Then one statement per set computing `min`, `max` and `count(*) - count(c)` for
every column of the set in a single scan. Then one index per column is built (`id` already has
the primary-key index), each timed, with the main file size measured after a `TRUNCATE`
checkpoint, and the separate statements are timed again. The OS file cache is warm (the fixture
was just copied); the SQLite page cache is the default 2 MB, so a full scan of the larger chunks
reads through the OS cache.
"""

DECIDES = """
**Decided.**

- **Do not build per-column indexes to compute bounds at seal.** For all 7 columns at 5M rows,
  building the indexes took about 12.6 s and nearly doubled the chunk (+96%, 755 MiB to 1.4 GiB).
  Once they exist, the bounds queries take microseconds, but the build is about five times the
  cost of computing the same bounds in one scan (about 2.4 s). For 4 columns it is about four
  times: 5.3 s and +41% against 1.3 s.
- **Compute bounds in one full scan** that returns `min`, `max` and `count(*) - count(c)` for
  every stats column. It is cheaper than separate statements without indexes: for all columns,
  2.4 s against 4.1 s at 5M rows, because each separate `min` or `max` is its own full scan. The
  cost is linear in rows: about 0.47 µs per row for 7 columns and 0.27 µs per row for 4 at 1M and
  5M rows, so a sealed 5M-row chunk costs seconds, not minutes.
- **Take the id's bounds from the primary-key index** (`min(id)` and `max(id)` in a few µs at any
  size) and leave `id` out of the scan. For `id` alone, the one-scan method is the wrong choice
  (585 ms at 5M). Columns declared `NOT NULL` (and the STRICT primary key) need no NULL count:
  SQLite answers `IS NULL` on them in µs, and the schema says 0.
- All three methods returned identical bounds.

**Not decided.** Whether some column deserves an index for query reasons (E1: `ATTACH` does
push text equality into SQLite, and SQLite then uses a matching index); that is a separate cost
from bounds. Times assume a warm OS cache; a cold 750 MiB chunk adds its read time to the single
scan.
"""

if __name__ == '__main__':
    main()
