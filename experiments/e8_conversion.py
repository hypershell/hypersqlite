# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E8: SQLite chunk to Parquet and back through DuckDB, type inference, and a mixed view.

The stdlib connection to a chunk is always closed before DuckDB attaches it and the other way
round (E2 shows why two SQLite libraries must not hold one file open in the same process).
"""

import os
import sqlite3
from pathlib import Path

import duckdb
from _common import (
    TASK_COLUMNS,
    TASK_DDL,
    build_task_chunk,
    cached_task_chunk,
    code_block,
    connect,
    duck,
    fmt_bytes,
    fmt_s,
    md_table,
    remove_db,
    scan_profile,
    scratch,
    task_rows,
    timed,
    write_result,
)

SIZES = [int(x) for x in os.environ.get('E8_ROWS', '1000000,5000000').split(',')]
WORK = scratch('e8')
SELECT_AS_UUID = 'SELECT id::UUID AS id, status, submitted, exit_code, duration, host, args'


def to_parquet(db: Path, pq: Path, codec: str) -> float:
    pq.unlink(missing_ok=True)
    con = duck()
    con.execute(f"ATTACH '{db}' AS s (TYPE sqlite, READ_ONLY)")
    seconds, _ = timed(
        lambda: con.execute(
            f"COPY ({SELECT_AS_UUID} FROM s.task ORDER BY id) TO '{pq}' "
            f'(FORMAT parquet, COMPRESSION {codec})'
        )
    )
    con.close()
    return seconds


def new_chunk(path: Path) -> None:
    remove_db(path)
    con = connect(path)
    con.execute('PRAGMA journal_mode=WAL')
    con.execute(TASK_DDL)
    con.close()


def back_via_duckdb(pq: Path, db: Path) -> float:
    """DuckDB reads the Parquet file and inserts into the attached (empty, STRICT) SQLite chunk."""
    new_chunk(db)
    con = duck()
    con.execute(f"ATTACH '{db}' AS d (TYPE sqlite)")
    seconds, _ = timed(
        lambda: con.execute(
            'INSERT INTO d.task '
            'SELECT id::BLOB, status, submitted, exit_code, duration, host, args '
            f"FROM read_parquet('{pq}') ORDER BY id"
        )
    )
    con.execute('DETACH d')
    con.close()
    return seconds


def back_via_stdlib(pq: Path, db: Path) -> float:
    """DuckDB reads the Parquet file; stdlib sqlite3 inserts the fetched batches."""
    new_chunk(db)

    def run() -> None:
        con = duck()
        cur = con.execute(
            'SELECT id::BLOB, status, submitted, exit_code, duration, host, args '
            f"FROM read_parquet('{pq}') ORDER BY id"
        )
        out = connect(db)
        out.execute('BEGIN')
        while batch := cur.fetchmany(100_000):
            out.executemany('INSERT INTO task VALUES (?, ?, ?, ?, ?, ?, ?)', batch)
        out.execute('COMMIT')
        out.close()
        con.close()

    seconds, _ = timed(run)
    return seconds


def compare(a: Path, b: Path) -> dict:
    """Row-by-row equality (values and storage classes) of two task chunks, in stdlib sqlite3."""
    con = sqlite3.connect(a)
    con.execute(f"ATTACH '{b}' AS b")
    differs = ' OR '.join(
        f'x.{c} IS NOT y.{c} OR typeof(x.{c}) != typeof(y.{c})' for c in TASK_COLUMNS if c != 'id'
    )
    # Ids are unique (primary key), so equal counts and no unmatched or differing row
    # means the two tables hold the same rows with the same storage classes.
    missing = con.execute(
        'SELECT count(*) FROM main.task AS x LEFT JOIN b.task AS y ON y.id = x.id '
        f'WHERE y.id IS NULL OR typeof(x.id) != typeof(y.id) OR {differs}'
    ).fetchone()[0]
    extra = con.execute(
        'SELECT count(*) FROM b.task AS y LEFT JOIN main.task AS x ON x.id = y.id '
        'WHERE x.id IS NULL'
    ).fetchone()[0]
    counts = (
        con.execute('SELECT count(*) FROM main.task').fetchone()[0],
        con.execute('SELECT count(*) FROM b.task').fetchone()[0],
    )
    order = con.execute(
        'SELECT count(*) FROM b.task AS x JOIN b.task AS y ON y.rowid = x.rowid + 1 '
        'WHERE y.id <= x.id'
    ).fetchone()[0]
    con.close()
    return {'missing': missing, 'extra': extra, 'counts': counts, 'out_of_order': order}


def conversions() -> list[tuple]:
    rows = []
    for n in SIZES:
        db, _ = cached_task_chunk(n)
        size_db = db.stat().st_size
        for codec in ('snappy', 'zstd'):
            pq = WORK / f'task-{n}-{codec}.parquet'
            seconds = to_parquet(db, pq, codec)
            rows.append(
                (
                    f'{n:,}',
                    f'.db to .pq ({codec})',
                    fmt_s(seconds),
                    fmt_bytes(pq.stat().st_size),
                    f'{100 * pq.stat().st_size / size_db:.0f}% of {fmt_bytes(size_db)}',
                    '',
                )
            )
        pq = WORK / f'task-{n}-zstd.parquet'
        for label, fn in (
            ('.pq to .db (DuckDB INSERT INTO attached SQLite)', back_via_duckdb),
            ('.pq to .db (DuckDB fetch, stdlib executemany)', back_via_stdlib),
        ):
            out = WORK / f'back-{n}.db'
            try:
                seconds = fn(pq, out)
                c = compare(db, out)
                ok = c['missing'] == 0 and c['extra'] == 0 and c['counts'][0] == c['counts'][1]
                check = (
                    f'{"equal" if ok else "DIFFERENT"}: {c["counts"][1]:,} rows, '
                    f'{c["missing"]} missing, {c["extra"]} extra, {c["out_of_order"]} out of order'
                )
                con = connect(out)
                con.execute('PRAGMA wal_checkpoint(TRUNCATE)')
                con.close()
                rows.append(
                    (f'{n:,}', label, fmt_s(seconds), fmt_bytes(out.stat().st_size), '', check)
                )
            except Exception as exc:
                rows.append((f'{n:,}', label, 'error', '', '', f'{type(exc).__name__}: {exc}'))
            remove_db(out)
    return rows


# ---------------------------------------------------------------------------- type inference

STRICT_DDL = (
    'CREATE TABLE strict_types (i INTEGER, r REAL, t TEXT, b BLOB, a ANY, '
    'null_i INTEGER, null_t TEXT, null_a ANY) STRICT'
)
STRICT_ROWS = [
    (1, 1.5, 'one', b'\x00\x01', 7, None, None, None),
    (2, 2.25, 'two', b'\xff', 'text in ANY', None, None, None),
    (3, -0.0, 'three', b'', 3.75, None, None, None),
    (None, None, None, None, b'\x01\x02', None, None, None),
]
LOOSE_DDL = (
    'CREATE TABLE loose (dt DATETIME, v10 VARCHAR(10), untyped, mixed_int INTEGER, '
    'num NUMERIC, flag BOOLEAN, dec DECIMAL(10,2), dbl DOUBLE, all_null_untyped)'
)
LOOSE_ROWS = [
    ('2026-01-01 12:00:00', 'short', 1, 1, 10, 1, 1.25, 1.0, None),
    (
        '2026-01-02T08:30:00.123',
        'longer than ten characters',
        'text',
        'abc',
        '12.5',
        0,
        '3.14',
        2,
        None,
    ),
    (1767225600, 'x', 2.5, 2.5, 'n/a', 'yes', 7, 'three', None),
    (None, None, b'\x00\xff', None, None, None, None, None, None),
]


def type_inference() -> tuple[list[tuple], list[tuple]]:
    db = WORK / 'types.db'
    remove_db(db)
    con = connect(db)
    con.execute(STRICT_DDL)
    con.executemany(f'INSERT INTO strict_types VALUES ({", ".join("?" * 8)})', STRICT_ROWS)
    con.execute(LOOSE_DDL)
    con.executemany(f'INSERT INTO loose VALUES ({", ".join("?" * 9)})', LOOSE_ROWS)
    declared = {}
    stored = {}
    for table in ('strict_types', 'loose'):
        for _, name, decl, *_ in con.execute(f'PRAGMA table_info({table})'):
            declared[(table, name)] = decl or '(none)'
            stored[(table, name)] = ', '.join(
                r[0] for r in con.execute(f'SELECT typeof({name}) FROM {table} ORDER BY rowid')
            )
    con.close()

    rows = []
    rows_all_varchar = []
    for all_varchar in (False, True):
        d = duck()
        if all_varchar:
            d.execute('SET sqlite_all_varchar = true')
        d.execute(f"ATTACH '{db}' AS s (TYPE sqlite, READ_ONLY)")
        for (table, name), decl in declared.items():
            try:
                kind = d.execute(f'DESCRIBE SELECT {name} FROM s.{table}').fetchall()[0][1]
            except duckdb.Error as exc:
                kind = f'error: {str(exc).splitlines()[0]}'
            try:
                values = [r[0] for r in d.execute(f'SELECT {name} FROM s.{table}').fetchall()]
                shown = ', '.join(repr(v) for v in values)
            except duckdb.Error as exc:
                shown = f'error: {str(exc).splitlines()[0]}'
            target = rows_all_varchar if all_varchar else rows
            target.append((f'{table}.{name}', decl, stored[(table, name)], kind, shown))
        d.close()
    return rows, rows_all_varchar


# ---------------------------------------------------------------------------- mixed view


def mixed_view() -> dict:
    """An older Parquet chunk without `priority` and a newer SQLite chunk with it, as one view."""
    old_db = WORK / 'old.db'
    new_db = WORK / 'new.db'
    old_pq = WORK / 'old.parquet'
    build_task_chunk(old_db, 100_000, seed=1)
    to_parquet(old_db, old_pq, 'zstd')
    remove_db(new_db)
    con = connect(new_db)
    con.execute('PRAGMA journal_mode=WAL')
    con.execute(TASK_DDL.replace('args TEXT NOT NULL)', 'args TEXT NOT NULL, priority INTEGER)'))
    con.execute('BEGIN')
    con.executemany(
        'INSERT INTO task VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
        [(*row, i % 5) for i, row in enumerate(task_rows(50_000, seed=2))],
    )
    con.execute('COMMIT')
    con.close()

    d = duck()
    d.execute(f"ATTACH '{new_db}' AS c1 (TYPE sqlite, READ_ONLY)")
    pq_types = d.execute(f"DESCRIBE SELECT * FROM read_parquet('{old_pq}')").fetchall()
    sq_types = d.execute('DESCRIBE SELECT * FROM c1.task').fetchall()
    explicit = (
        'CREATE VIEW task_explicit AS\n'
        f'SELECT id, status, submitted, exit_code, duration, host, args, NULL::BIGINT AS priority\n'
        f"FROM read_parquet('{old_pq}')\n"
        'UNION ALL\n'
        'SELECT id::UUID AS id, status, submitted, exit_code, duration, host, args, priority\n'
        'FROM c1.task'
    )
    by_name = (
        'CREATE VIEW task_by_name AS\n'
        f"SELECT * FROM read_parquet('{old_pq}')\n"
        'UNION ALL BY NAME\n'
        'SELECT * REPLACE (id::UUID AS id) FROM c1.task'
    )
    naive = (
        'CREATE VIEW task_naive AS\n'
        f"SELECT * FROM read_parquet('{old_pq}')\n"
        'UNION ALL BY NAME\n'
        'SELECT * FROM c1.task'
    )
    out: dict = {'pq_types': pq_types, 'sq_types': sq_types, 'views': []}
    for sql in (explicit, by_name, naive):
        name = sql.split()[2]
        try:
            d.execute(sql)
            schema = d.execute(f'DESCRIBE {name}').fetchall()
            stats = d.execute(
                f'SELECT count(*), count(*) FILTER (WHERE priority IS NULL), '
                f'count(DISTINCT id), typeof(any_value(id)) FROM {name}'
            ).fetchone()
            out['views'].append((name, sql, schema, stats, ''))
        except duckdb.Error as exc:
            out['views'].append((name, sql, [], None, str(exc).splitlines()[0]))
    # A range on id across both chunks: what gets pruned or pushed.
    lo = d.execute(
        f"SELECT id FROM read_parquet('{old_pq}') ORDER BY id LIMIT 1 OFFSET 50000"
    ).fetchone()[0]
    hi = d.execute('SELECT id::UUID FROM c1.task ORDER BY id LIMIT 1 OFFSET 100').fetchone()[0]
    q = f"SELECT count(*) FROM task_explicit WHERE id BETWEEN '{lo}'::UUID AND '{hi}'::UUID"
    out['range_count'] = d.execute(q).fetchone()[0]
    out['range_profile'] = scan_profile(d, q)
    out['range_sql'] = q
    d.close()
    return out


def main() -> None:
    conv = conversions()
    types, types_varchar = type_inference()
    view = mixed_view()

    def schema_table(rows):
        return md_table(('Column', 'DuckDB type'), [(r[0], r[1]) for r in rows])

    view_text = []
    for _name, sql, schema, stats, error in view['views']:
        view_text.append(code_block(sql, 'sql'))
        if error:
            view_text.append(f'Result: error: `{error}`')
        else:
            view_text.append(
                f'Result: {stats[0]:,} rows, {stats[1]:,} with `priority` NULL, '
                f'{stats[2]:,} distinct ids, `id` is `{stats[3]}`. Schema: '
                + ', '.join(f'`{c} {t}`' for c, t, *_ in schema)
                + '.'
            )
    prof_rows = [
        (
            p['operator'],
            p['filters'] or '(none)',
            p['rows_out'],
            f'{p["row_groups_scanned"]} of {p["row_groups_total"]}'
            if p['row_groups_total']
            else '',
        )
        for p in view['range_profile']
    ]
    sections = [
        ('Question', QUESTION),
        ('Method', METHOD.format(sizes=', '.join(f'{n:,}' for n in SIZES))),
        (
            'Results: conversion',
            md_table(('Rows', 'Step', 'Time', 'Output size', 'vs .db', 'Round-trip check'), conv),
        ),
        (
            'Results: type inference (default settings)',
            md_table(
                (
                    'Column',
                    'Declared',
                    'SQLite storage classes by row',
                    'DuckDB type',
                    'Values DuckDB returned',
                ),
                types,
            ),
        ),
        (
            'Results: type inference with sqlite_all_varchar = true',
            md_table(
                (
                    'Column',
                    'Declared',
                    'SQLite storage classes by row',
                    'DuckDB type',
                    'Values DuckDB returned',
                ),
                types_varchar,
            ),
        ),
        (
            'Results: one view over a Parquet chunk and a SQLite chunk',
            'Older chunk as Parquet (100,000 rows, no `priority`), newer chunk as SQLite '
            '(50,000 rows, `priority INTEGER`). Types each side presents to DuckDB:\n\n'
            '**Parquet**\n\n'
            + schema_table(view['pq_types'])
            + '\n\n**SQLite (through the extension)**\n\n'
            + schema_table(view['sq_types'])
            + '\n\n'
            + '\n\n'.join(view_text)
            + f'\n\nAn id range across both chunks (`{view["range_count"]:,}` rows):\n\n'
            + md_table(('Scan', 'Filters', 'Rows out', 'Row groups'), prof_rows),
        ),
        ('What this decides', DECIDES),
    ]
    print(write_result(__file__, 'E8: conversion between SQLite and Parquet chunks', sections))


QUESTION = """
How long does it take, and how big is the result, to convert a sealed SQLite chunk to Parquet
through DuckDB (id as `UUID`, rows in id order), and to convert it back into a fresh STRICT SQLite
chunk with nothing lost? What DuckDB types does the sqlite extension infer from STRICT columns,
NULL-only columns and loosely declared non-STRICT columns, and where does it fail or change values?
How is one SQLite chunk and one Parquet chunk of the same table read as one relation when the
older chunk lacks a column?
"""

METHOD = """
Task chunks of {sizes} rows (the shared fixture). Forward: `ATTACH … (TYPE sqlite, READ_ONLY)`
then `COPY (SELECT id::UUID AS id, … FROM s.task ORDER BY id) TO '….parquet' (FORMAT parquet,
COMPRESSION snappy|zstd)` with DuckDB's default row-group size. Back, from the zstd file, two
routes into a fresh chunk created by stdlib `sqlite3` with the STRICT DDL in WAL mode: DuckDB
`INSERT INTO d.task SELECT id::BLOB, … FROM read_parquet(…) ORDER BY id` into the attached SQLite
file, and DuckDB `fetchmany(100000)` batches inserted by stdlib `executemany` in one transaction.
The round trip is checked in stdlib `sqlite3`: equal row counts, every original row matched by id
with equal values and equal `typeof()` in every column, no unmatched row in the copy, and rowid
order equal to id order. Type inference: a STRICT table with
INTEGER, REAL, TEXT, BLOB and ANY columns (ANY holding mixed values) and NULL-only columns, and a
non-STRICT table with `DATETIME`, `VARCHAR(10)`, untyped, `INTEGER` holding text, `NUMERIC`,
`BOOLEAN`, `DECIMAL(10,2)` and `DOUBLE` columns holding mismatched values; each column is read on
its own through `ATTACH`, with default settings and with `sqlite_all_varchar = true`. Timings are
single runs with a warm OS cache.
"""

DECIDES = """
**Decided.**

- **Conversion to Parquet is cheap, and zstd beats snappy on both counts.** A 5M-row chunk
  (755 MiB) became 102 MiB of zstd Parquet (13%) in 0.54 s, against 150 MiB (20%) in 1.1 s with
  snappy. 1M rows scaled linearly.
- **Both routes back to a STRICT SQLite chunk are exact**: values, storage classes and id order.
  DuckDB inserting into the attached SQLite file took 6.0 s for 5M rows; DuckDB fetching and stdlib
  `executemany` took 10.1 s. The DuckDB route is faster. Per E2 it must target a file that no
  stdlib connection in the same process holds while DuckDB has it attached. A new file satisfies
  that if stdlib closes it after creating the table and opens it again only after `DETACH`.
- **Type inference.** STRICT columns with concrete types map cleanly: INTEGER→BIGINT,
  REAL→DOUBLE, TEXT→VARCHAR, BLOB→BLOB. NULL-only columns keep their declared type. STRICT `ANY`
  becomes VARCHAR, and the scan fails on the first non-text value (`Mismatch Type Error`). In
  non-STRICT tables, the declared type decides and any mismatched stored value fails the whole
  query (INTEGER holding `'abc'`, NUMERIC or DOUBLE holding text, BOOLEAN→BIGINT holding
  `'yes'`). Silent changes: an untyped column becomes BLOB, and numbers become their text bytes
  (`1` → `b'1'`). DATETIME becomes TIMESTAMP: text is parsed, integers are read as Unix seconds.
  `VARCHAR(10)` length is not enforced. DECIMAL(10,2) becomes DOUBLE. `sqlite_all_varchar` avoids
  the errors but fails on BLOBs (invalid unicode) and drops all types. **Chunks must be STRICT
  with concrete column types (no `ANY`), and the DuckDB-side types should come from the schema
  HyperSQLite records, not from the extension's inference.**
- **One view over both formats needs one cast.** Parquet presents `id` as UUID and SQLite as
  BLOB; every other column already agrees (BIGINT, DOUBLE, VARCHAR). The SQLite side needs
  `id::UUID`; the column the older chunk lacks needs `NULL::BIGINT AS priority`. `UNION ALL BY
  NAME` fills the missing column with NULL by itself, and in DuckDB 2.0.1 it even cast the BLOB id
  to UUID implicitly (the naive view gave 150,000 distinct UUID ids). Generating explicit casts
  from the recorded schema is still the safer choice than relying on implicit union casting.
- **An id range through the view is pruned only on the Parquet side.** The Parquet scan received
  the filter (its upper bound dropped as redundant given the file's statistics). The SQLite scan
  received none and returned all 50,000 rows, as in E1. Chunk selection by id must happen before
  the view is built (from the bounds in `index.db`).

**Not decided.** Row-group size, schema changes other than an added nullable column (type
changes, renames, drops), and storing `submitted` as a TIMESTAMP (kept as TEXT here).
"""

if __name__ == '__main__':
    main()
