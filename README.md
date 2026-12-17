# HyperSQLite

SQLite with time-chunked hyper tables, typed by msgspec models, and Parquet replicas of sealed
chunks for analytics.

HyperSQLite is a Python library, not a server. A database is a directory. Its `index.db` holds
your ordinary tables. Each *hyper* table keeps its rows in time-ordered SQLite chunk files named
by a UUIDv7, and the index records per-column bounds for each sealed chunk, so a read visits only
the chunks that can match. A model class is the table, the row and the wire type at once; queries
are built from its typed columns, and a planner decides which chunks to read, what to run on each
and how to combine the parts. Sealed chunks get Parquet replicas that DuckDB reads for the
aggregates SQLite cannot split per chunk. The SQLite chunk stays the source of truth.

**Status:** alpha, `0.1.0a1`, the first working release on PyPI. The library runs and is
tested, and its interfaces may still change.

```python
import msgspec

from hypersqlite import NULL, Col, Hyper, Stat, Store, avg, count


class Task(Hyper, rotate='@daily', columnar_after='7d'):  # chunked by its uuid7 key, `id`
    status: Stat[str]  # bounds per sealed chunk: conditions on it prune chunks
    exit_code: Col[int | None] = NULL
    duration: Col[float | None] = NULL


class Summary(msgspec.Struct):
    status: str
    n: int
    mean: float | None


with Store('data/site', Task) as db:  # creates what is missing
    tasks = db.insert_many([Task(status='queued') for _ in range(100)])  # ids minted
    done = db.set(Task, tasks[0].id, status='done', exit_code=0, duration=12.5)  # Task | None
    assert done is not None and db.get(Task, done.id) == done

    queued = db.all(Task.where(Task.status == 'queued').newest(10))  # list[Task]
    summary = db.all(
        Task.where(Task.id.since('1h'))
        .group(Task.status)
        .agg(n=count(), mean=avg(Task.duration))
        .into(Summary)
    )  # list[Summary]
    print(db.explain(Task.where(Task.status == 'queued').newest(10)))

    failed = Task.where(Task.status == 'failed')
    p50 = db.duck(t'SELECT median({Task.duration}) FROM {failed}')  # DuckDB SQL, values bound

    db.maintain()  # rotate, seal, build replicas, collect files (or `db maintain` from cron)
```

pyright and mypy type all of it: `Task.status` is a `Column[str]`, `db.get` returns `Task |
None`, and a query `into(Summary)` returns `list[Summary]`. `db.scoped(condition)` narrows a
store for one caller (reads filtered, writes checked, inserts stamped), and
`hypersqlite.aio.Store` has the same names, awaited. Roles (`Role`, `See`) say what each caller
may read and change, in-process with `db.as_role`, or over authenticated HTTP with the optional
Server (`hypersqlite[server]`).

## Documentation

- [docs/guide.md][guide] is the user guide: models, writing, reading, how a query runs, the rules
  that keep answers the same on every route, scoped stores, the DuckDB hatch, the awaitable
  store, and backup and restore.
- [docs/reference.md][reference] covers every public name, its arguments and what it raises.
- [docs/server.md][server] covers roles and the Server: a service in one file
  ([examples/tasks.py][tasks]), the generated routes, tokens and the commands.
- [docs/layout.md][layout] describes the files on disk and the guarantees the library keeps
  between them.
- [docs/engine-guide.md][engine-guide] and [docs/engine-reference.md][engine-reference] describe
  the engine beneath the typed surface, `hypersqlite.tables`, and the `db` commands.
- [examples/][examples] holds worked examples: nine scenarios on the typed surface, a task
  service in one file, and a task queue, an event stream and operations on the engine. Each
  checks its answers against a plain SQLite database.
- [experiments/][experiments] holds the measurements behind the design (E1 to E34), each with its
  script.
- [interfaces/][interfaces] holds the interface proposals and prototypes that preceded the
  library, kept as the record of the choice.
- [docs/later.md][later] lists possible later features, unscheduled.
- [CHANGELOG.md][changelog] lists what each release holds.

[guide]: https://github.com/hypershell/hypersqlite/blob/main/docs/guide.md
[reference]: https://github.com/hypershell/hypersqlite/blob/main/docs/reference.md
[server]: https://github.com/hypershell/hypersqlite/blob/main/docs/server.md
[tasks]: https://github.com/hypershell/hypersqlite/blob/main/examples/tasks.py
[layout]: https://github.com/hypershell/hypersqlite/blob/main/docs/layout.md
[engine-guide]: https://github.com/hypershell/hypersqlite/blob/main/docs/engine-guide.md
[engine-reference]: https://github.com/hypershell/hypersqlite/blob/main/docs/engine-reference.md
[examples]: https://github.com/hypershell/hypersqlite/tree/main/examples
[experiments]: https://github.com/hypershell/hypersqlite/tree/main/experiments
[interfaces]: https://github.com/hypershell/hypersqlite/tree/main/interfaces
[later]: https://github.com/hypershell/hypersqlite/blob/main/docs/later.md
[changelog]: https://github.com/hypershell/hypersqlite/blob/main/CHANGELOG.md

## Requirements

- Python 3.14 or newer.
- msgspec 0.23 and DuckDB 2.0 (installed with the package).
- CmdKit 3.0 (installed with the package): rotation and duration types, and the commands.
- For the Server, the `server` extra: Litestar 2.25 (with JWT), PyJWT 2.15 and Uvicorn 0.56.
- One host. Many processes may share a store, with many readers and one writer at a time per
  chunk, on a local filesystem. SQLite's WAL mode needs shared memory, so a store must not be
  shared across hosts over a network filesystem.

Apache-2.0.
