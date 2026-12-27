# E40: reads of offloaded chunks, through the library

Recorded by `experiments/e40_offloaded_reads.py` on 2026-12-26.

## Question

With half of a store's chunks offloaded, what does each kind of read cost and ask of the target, beside the same read with every chunk local, and does it return the same rows?

## Method

A store of one hyper table, `job`, rotated hourly, `E40_ROWS` rows in each of `E40_CHUNKS` chunks,
backed up with replicas; the older half of its chunks is then offloaded with `db.offload` and
their files here replaced by stubs. Three copies of the store: one with every chunk local, one
offloaded to a directory, one offloaded to an S3-compatible server on the loopback address
(`E40_S3_ENDPOINT`, bucket `E40_S3_BUCKET`, throwaway keys `E40_S3_ACCESS_KEY` and
`E40_S3_SECRET_KEY`). DuckDB's extensions are read from `HYPERSQLITE_DUCKDB_EXTENSIONS`; nothing
is installed.

Every read goes through the typed store (`db.all`, `db.get`), and must return the same rows on
all three:

- an aggregate over every chunk, offloaded and local;
- the same over the local chunks alone, by a bound on the key: it should ask the target nothing;
- a `get` by a key in an offloaded chunk, and one by a key in a local chunk;
- the newest 100 rows, which are local, and the oldest 100, which are offloaded;
- rows by a bound on a `Stat` column with a limit.

For each: the first read on a store just opened (it loads `httpfs` and reads each object's
footer), the median of `E40_REPS` later ones, and the HTTP requests and bytes each asked for
(DuckDB's own HTTP log, on a run of its own). Also what `offload` and `restore_chunk` themselves
take, a chunk.

The server is on this host: a request here costs well under a millisecond, and on a bucket
a round trip. Read the requests, not the times, for what a bucket would take.

The store: 8 chunks of 100,000 rows, 4 of them offloaded; a replica is 1.7 MiB.

## Environment

| Item | Value |
|---|---|
| CPU | Apple M2 Pro (10 cores) |
| OS | Darwin 27.2.0 (arm64) |
| Storage | local disk |
| Python | 3.14.6 |
| SQLite (stdlib sqlite3) | 3.53.1 |
| DuckDB | 2.0.1 |
| DuckDB sqlite extension | ce0987fda4 |
| SQLite (bundled in the DuckDB sqlite extension) | 3.38.1 |

## Reads

Every read returned the same rows on all three stores. Requests are the S3 store's.

| Read | Local, first | later | Directory, first | later | S3 on this host, first | later | Requests, first | later |
|---|---|---|---|---|---|---|---|---|
| aggregate, every chunk | 18.67 ms | 18.37 ms | 26.06 ms | 18.25 ms | 58.95 ms | 24.69 ms | 8 (6.7 MiB) | 4 (0 B) |
| aggregate, the local chunks | 15.50 ms | 14.67 ms | 14.80 ms | 14.94 ms | 15.09 ms | 14.91 ms | 0 | 0 |
| `get`, an offloaded row | 1.06 ms | 154 µs | 10.49 ms | 2.96 ms | 34.60 ms | 4.44 ms | 2 (1.7 MiB) | 1 (0 B) |
| `get`, a local row | 1.07 ms | 157 µs | 1.10 ms | 146 µs | 922 µs | 145 µs | 0 | 0 |
| newest 100 | 1.76 ms | 385 µs | 1.28 ms | 369 µs | 1.49 ms | 368 µs | 0 | 0 |
| oldest 100 | 5.27 ms | 987 µs | 25.09 ms | 14.50 ms | 60.17 ms | 19.95 ms | 8 (6.7 MiB) | 4 (0 B) |
| oldest 20 of a status and host | 20.26 ms | 16.04 ms | 64.21 ms | 50.90 ms | 106.39 ms | 61.91 ms | 12 (6.7 MiB) | 8 (0 B) |

## Offloading and bringing back

| Target | Chunks | `offload`, a chunk | Freed here | `restore_chunk` |
|---|---|---|---|---|
| directory | 4 | 282.84 ms | 44.2 MiB | 25.05 ms |
| s3 | 4 | 299.63 ms | 44.2 MiB | 27.54 ms |

## Conclusion

- **The rows are the same** with every chunk local, half of them in a directory, and half in an
  S3-compatible server.
- **A read that prunes the offloaded chunks asks the target nothing.** An aggregate bounded by the
  key to the local chunks, a `get` of a local row and the newest 100 made no request, and cost what
  they cost with every chunk local.
- **A first read of a chunk makes two requests:** one for the footer, one for the columns it needs
  or, for a replica of this size (one row group), nearly the whole object. A later read by the
  same open store makes one small request a chunk, which checks that the object is unchanged,
  and takes the bytes from DuckDB's memory.
- **A `get` in an offloaded chunk reads a row group to find one row.** It costs twenty to
  thirty times a local one here once the object is in memory; on a bucket, a round trip for each
  request.
- **A read of the oldest rows with a limit asks every offloaded chunk it keeps.** Newest first, the
  walk stops at the first chunk that fills the limit; oldest first, the library merges all the
  chunks the condition keeps, as it does on local files, where a chunk that gives no row costs
  little. Bound such a read by the key.
- **`offload` downloads both of a chunk's objects and compares every row** before it lets the file
  go, so its time grows with the chunk, and on a bucket with the bandwidth too. The bytes freed
  are the chunk's file and its local replica, less a stub of a few pages.
- These are figures of a server on this host. On a bucket, a first read waits for its requests one
  after another in a chunk, so the requests are what to count.
