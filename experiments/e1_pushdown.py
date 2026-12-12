# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E1: does DuckDB's sqlite extension push WHERE predicates into SQLite and use its indexes?"""

import os
import sqlite3

from _common import (
    bench,
    cached_task_chunk,
    code_block,
    connect,
    debug_queries,
    duck,
    fmt_s,
    md_table,
    scan_profile,
    sql_literal,
    sql_sent_to_sqlite,
    write_result,
)

ROWS = int(os.environ.get('E1_ROWS', 5_000_000))


def id_at(path, rowid: int) -> bytes:
    con = connect(path)
    try:
        return con.execute('SELECT id FROM task WHERE rowid = ?', (rowid,)).fetchone()[0]
    finally:
        con.close()


def main() -> None:
    path, built = cached_task_chunk(ROWS, status_index=True)
    point = id_at(path, ROWS // 2)
    lo, hi = id_at(path, ROWS // 3), id_at(path, ROWS // 3 + ROWS // 100 - 1)

    cases = [
        ('point lookup by id', 'SELECT * FROM {t} WHERE id = ?', [point]),
        (
            'id range, 1% of rows',
            'SELECT count(*), max(submitted) FROM {t} WHERE id BETWEEN ? AND ?',
            [lo, hi],
        ),
        (
            "indexed status = 'queued' (2%)",
            "SELECT count(*), max(submitted) FROM {t} WHERE status = 'queued'",
            [],
        ),
        (
            "unindexed host = 'node-0042' (0.1%)",
            "SELECT count(*), max(submitted) FROM {t} WHERE host = 'node-0042'",
            [],
        ),
        ('full count', 'SELECT count(*) FROM {t}', []),
    ]

    def sqlite_engine():
        con = sqlite3.connect(f'file:{path}?mode=ro', uri=True, autocommit=True)
        return con, 'task', lambda sql, params: con.execute(sql, params).fetchall()

    def duck_scan():
        con = duck()
        return con, f"sqlite_scan('{path}', 'task')", lambda sql, p: con.execute(sql, p).fetchall()

    def duck_attach(remote: bool = False):
        def make():
            con = duck()
            if remote:
                con.execute('SET sqlite_enable_remote_pushdown = true')
            con.execute(f"ATTACH '{path}' AS s (TYPE sqlite, READ_ONLY)")
            return con, 's.task', lambda sql, p: con.execute(sql, p).fetchall()

        return make

    attach = f"ATTACH '{path}' AS s (TYPE sqlite, READ_ONLY)"
    remote_on = 'SET sqlite_enable_remote_pushdown = true'
    engines = [
        ('sqlite3', sqlite_engine),
        ('DuckDB sqlite_scan', duck_scan),
        ('DuckDB ATTACH', duck_attach()),
        ('DuckDB ATTACH, remote pushdown', duck_attach(remote=True)),
    ]
    setups = {
        'DuckDB sqlite_scan': [],
        'DuckDB ATTACH': [attach],
        'DuckDB ATTACH, remote pushdown': [remote_on, attach],
    }

    timing_rows = []
    evidence_rows = []
    plans = []
    answers: dict[str, dict[str, object]] = {}
    for case, template, params in cases:
        for engine, make in engines:
            con, table, run = make()
            sql = template.format(t=table)
            try:
                b = bench(lambda run=run, sql=sql, params=params: run(sql, params))
                result = b['result']
                error = ''
            except Exception as exc:  # record, do not hide
                b, result, error = None, None, f'{type(exc).__name__}: {exc}'
            answers.setdefault(case, {})[engine] = result
            if b:
                timing_rows.append(
                    (case, engine, fmt_s(b['first']), fmt_s(b['median']), len(b['runs']))
                )
            else:
                timing_rows.append((case, engine, 'error', error, 0))
            con.close()

            # Evidence on a fresh connection, not timed.
            con, table, run = make()
            sql = template.format(t=table)
            if engine == 'sqlite3':
                plan = con.execute(f'EXPLAIN QUERY PLAN {sql}', params).fetchall()
                evidence_rows.append((case, engine, '; '.join(r[3] for r in plan), '', ''))
            elif not error:
                sent = sql_sent_to_sqlite(debug_queries(sql, params, setups[engine]))
                prof = scan_profile(con, sql, params)
                scans = [p for p in prof if 'SQLITE' in str(p['operator']).upper()]
                rows_out = ', '.join(str(p['rows_out']) for p in scans) or 'no scan operator'
                filters = '; '.join(p['filters'] for p in scans if p['filters'])
                evidence_rows.append(
                    (case, engine, ' / '.join(sent) or '(none)', filters or '(none)', rows_out)
                )
                if case == 'point lookup by id' and engine == 'DuckDB ATTACH':
                    text = con.execute(f'EXPLAIN ANALYZE {sql}', params).fetchall()[0][1]
                    plans.append(('DuckDB ATTACH, point lookup, EXPLAIN ANALYZE', text))
            con.close()

    # Do the engines agree?
    agree_rows = []
    for case, by_engine in answers.items():
        values = {
            engine: [tuple(r) for r in res] if res is not None else None
            for engine, res in by_engine.items()
        }
        reference = values['sqlite3']
        agree_rows.append(
            (case, ', '.join(e for e, v in values.items() if v != reference) or 'all agree')
        )

    # Blob key parameter forms in DuckDB (ATTACH, with and without remote pushdown).
    hexkey = point.hex()
    escaped = ''.join(f'\\x{b:02X}' for b in point)
    forms = [
        ('`id = ?` with Python `bytes`', 'SELECT * FROM {t} WHERE id = ?', [point]),
        (
            '`id = from_hex(?)` with a hex `str`',
            'SELECT * FROM {t} WHERE id = from_hex(?)',
            [hexkey],
        ),
        (
            "`id = from_hex('…')` literal",
            f'SELECT * FROM {{t}} WHERE id = from_hex({sql_literal(hexkey)})',
            [],
        ),
        ("`id = '\\x…'::BLOB` literal", f"SELECT * FROM {{t}} WHERE id = '{escaped}'::BLOB", []),
    ]
    types = "['BLOB', 'VARCHAR', 'VARCHAR', 'BIGINT', 'DOUBLE', 'VARCHAR', 'VARCHAR']"
    passthrough = [
        (
            "`sqlite_query('s', '… WHERE id = ?', params=row(?))`",
            "SELECT * FROM sqlite_query('s', 'SELECT * FROM task WHERE id = ?', params=row(?))",
            [point],
        ),
        (
            '`sqlite_query(…, params=row(?), column_types=[…])`',
            "SELECT * FROM sqlite_query('s', 'SELECT * FROM task WHERE id = ?', params=row(?), "
            f'column_types={types})',
            [point],
        ),
    ]
    blob_rows = []
    for mode, label, template, params in (
        [('ATTACH', *f) for f in forms]
        + [('remote pushdown', *f) for f in forms]
        + [('ATTACH', *f) for f in passthrough]
    ):
        remote = mode == 'remote pushdown'
        con, table, run = duck_attach(remote)()
        sql = template.format(t=table)
        try:
            b = bench(lambda run=run, sql=sql, params=params: run(sql, params), repeat=3)
            ok = [tuple(r) for r in b['result']] == [
                tuple(r) for r in answers['point lookup by id']['sqlite3']
            ]
            setup = ([remote_on] if remote else []) + [attach]
            sent = ' / '.join(sql_sent_to_sqlite(debug_queries(sql, params, setup)))
            blob_rows.append((mode, label, fmt_s(b['median']), 'yes' if ok else 'NO', sent))
        except Exception as exc:
            message = str(exc).splitlines()[0]
            blob_rows.append((mode, label, 'error', '', f'{type(exc).__name__}: {message}'))
        con.close()

    threads = duck().execute("SELECT current_setting('threads')").fetchone()[0]
    sections = [
        (
            'Question',
            "On a large chunk, does DuckDB's sqlite extension push WHERE predicates into the "
            "SQLite scan and let SQLite use the chunk's indexes (the primary-key index on `id`, "
            "an index on `status`)? How do DuckDB's two access paths compare with stdlib "
            '`sqlite3`, and how should a blob key be passed?',
        ),
        (
            'Method',
            f'One {ROWS:,}-row task chunk (shared fixture: STRICT, ids from stdlib `uuid.uuid7()` '
            'as 16-byte blobs inserted in id order, an index on `status`, WAL mode, checkpointed; '
            f'{"built for this run" if built else "reused from the scratch fixtures"}). '
            'Five queries run through stdlib `sqlite3` (read-only URI), DuckDB '
            "`sqlite_scan(path, 'task')`, DuckDB `ATTACH … (TYPE sqlite, READ_ONLY)`, and "
            '`ATTACH` with `sqlite_enable_remote_pushdown = true` (a setting of this extension '
            'version, off by default). Each engine/query pair gets a fresh connection: "first" '
            'is the first execution on it (SQLite page cache and DuckDB state empty), "warm '
            'median" the median of 5 further runs (3 when the first run took over 1 s). The OS '
            'file cache was not dropped (that needs root), so "first" is process-cold, not '
            'disk-cold. Evidence comes from a separate, untimed run: the SQL DuckDB sent to '
            'SQLite (`SET sqlite_debug_show_queries = true`, printed to stderr and captured '
            'from a child process), the scan '
            "operator's filters and output rows from `EXPLAIN (ANALYZE, FORMAT json)`, and "
            f"SQLite's `EXPLAIN QUERY PLAN`. DuckDB ran with {threads} threads.",
        ),
        (
            'Results: timings',
            md_table(('Query', 'Engine', 'First', 'Warm median', 'Warm runs'), timing_rows)
            + '\n\nResult agreement with `sqlite3`:\n\n'
            + md_table(('Query', 'Engines that differ'), agree_rows),
        ),
        (
            'Results: what reached SQLite',
            'For `sqlite3` the "SQL sent" column is its query plan. For DuckDB it is the data '
            'query the extension prepared (metadata queries dropped; `?` there are the rowid '
            'bounds of each parallel range). "Rows out of scan" is what the SQLite scan '
            'operator handed to DuckDB.\n\n'
            + md_table(
                (
                    'Query',
                    'Engine',
                    'SQL sent to SQLite / plan',
                    'DuckDB scan filters',
                    'Rows out of scan',
                ),
                evidence_rows,
            )
            + ''.join(f'\n\n{title}:\n\n{code_block(text)}' for title, text in plans),
        ),
        (
            'Results: blob key forms in DuckDB',
            md_table(
                ('Mode', 'Key form', 'Warm median', 'Correct row', 'SQL sent to SQLite'),
                blob_rows,
            ),
        ),
        ('What this decides', DECIDES),
    ]
    out = write_result(
        __file__, "E1: predicate pushdown through DuckDB's sqlite extension", sections
    )
    print(out)


DECIDES = """
**Decided.**

- With this extension build, DuckDB never pushes a predicate on the `BLOB` id into SQLite,
  whatever form the key takes (Python `bytes` parameter, `from_hex`, escaped literal). The SQL it
  prepares is a bare `rowid BETWEEN ? AND ?` range scan; DuckDB filters afterwards. So a point
  lookup by id through DuckDB reads the whole chunk: about 1.1 s against about 4 µs for stdlib
  `sqlite3` on 5M rows. A 1% id range takes about 170 ms against 4 ms. Results are correct, only
  slow. **Id lookups and id ranges on SQLite chunks go through stdlib `sqlite3`, not DuckDB.**
  Pruning chunks by id must happen in `index.db`, before DuckDB is involved.
- `ATTACH … (TYPE sqlite, READ_ONLY)` pushes simple comparisons on text columns into SQLite (as
  `"col" COLLATE BINARY = 'v'` next to the rowid range), and SQLite then uses a matching index:
  `status = 'queued'` ran in about 79 ms through DuckDB and through `sqlite3` alike. `sqlite_scan`
  pushes nothing. **When DuckDB reads a SQLite chunk, use `ATTACH`, not `sqlite_scan`.**
- On unindexed filters and full scans, `ATTACH`'s parallel rowid ranges beat single-threaded
  `sqlite3` (about 160 ms against 247 ms for the 0.1% `host` filter). A bare `count(*)` loses to
  `sqlite3`, which counts from the small `status` index (14 ms against 160 ms).
- `sqlite_enable_remote_pushdown` sends the whole query to SQLite when it can (`count(*)` in 15 ms,
  `status` filter via the index). But any prepared parameter disables it (`Remote pushdown:
  expression not supported: $1`), blob literals don't go through either, and an unindexed filter
  runs single-threaded (247 ms). It is not a fix for keyed lookups.
- `sqlite_query('s', 'SELECT … WHERE id = ?', params=row(?), column_types=[…])` runs the SQL as
  written in the bundled SQLite and uses the primary-key index (under 1 ms). Without
  `column_types` it fails: the `BLOB` id is inferred as text (`Invalid unicode`). This is a
  workable escape hatch if a DuckDB-side query must do a keyed lookup. The SQL then runs in the
  bundled SQLite (3.38.1, see the environment table), so it cannot use newer functions such as
  `unhex`.

**Not decided.** Behaviour with a cold OS cache (not dropped here), on network filesystems, or
in later releases of the extension: re-run this script when the DuckDB pin moves. Parquet chunks
are E3's question.
"""

if __name__ == '__main__':
    main()
