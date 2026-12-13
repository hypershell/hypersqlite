# E17: updates with known values

Recorded by `experiments/e17_known_updates.py` on 2026-12-12.

## Question

When an update names its new values, can the library widen bounds before the write instead of reading them back after it, and what does that save against today's dirty cycle on sealed chunks? What does the replica version still need? For a bulk set over a query, committed per chunk in parallel: what does a failure or a crash part-way leave, what should the call return, and how does a retry stay safe?

## Method

The ORM fixture with 2,000 task rows an hour for four hours (four sealed chunks and an active one). Part 1: 300 one-row updates (status and exit_code) spread over the sealed chunks, each way in turn, timed per update. Part 2: `set_where` from the prototype, with an error injected in one chunk, then in a child process killed (os._exit) inside the third chunk's write before its commit; after each, the same call again, and the state compared with an oracle file that received the same changes.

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

## Results: one row in a sealed chunk

| Way | Median | p99 | Rate |
|---|---|---|---|
| finding the chunk only (both ways do this first) | 62 µs | 82 µs | 15,549/s |
| today: claim, write, read _bounds and release | 718 µs | 1.01 ms | 1,360/s |
| known values: widen and claim, write, release | 576 µs | 784 µs | 1,699/s |
| known values, no claim row | 517 µs | 715 µs | 1,876/s |

| Check | Result |
|---|---|
| check() problems after all updates | 0 |
| during a known write: tracking status_max, dirty | ('zzz-during', 1) |

## Results: bulk set, one transaction per chunk

| Workers | Chunks | Rows | Time |
|---|---|---|---|
| 1 | 5 | 459 | 7.05 ms |
| 4 | 5 | 459 | 5.53 ms |

| Step | Returned | Left behind |
|---|---|---|
| set_where with an error in the third chunk | SetReport(rows=533, chunks committed=4, failed=['OSError: disk full (injected)']) | 533 of 725 rows changed; claims left: 0 |
| the same call again | SetReport(rows=192, chunks=5, failed={}) | complete: True; matches the oracle: True |
| a process killed inside the third chunk's write | exit code 9 | 3109 of 6190 rows changed (two chunks committed, the third rolled back); claims left: 1, dirty chunks: 1 |
| reading meanwhile | 5 of 5 chunks kept for status = completed | a dirty chunk is always a candidate: reads stay correct, it is not pruned |
| the same call again, before any repair | SetReport(rows=3081, chunks=5, failed={}) | matches the oracle: True; claims left: 1 |
| check(repair=True) | CheckReport: CheckReport(table='task', bad_bounds=[], orphans=[], dirty=[], stale_claims=[], unclaimed=[], missing=[], repaired=[UUID | claims left: 0, dirty chunks: 0 |

## Reading

**Known values save about a fifth of a sealed-chunk update, not the cycle.** Widening the
tracking row from the values in the claim's own index transaction lets the release skip reading
the chunk's `_bounds` back under the index lock: 718 µs to 576 µs median on this disk (finding
the chunk, 62 µs, is common to both). Dropping the claim row saves another tenth, but a crash
would then leave a dirty count with no owner, which `check()` cannot tell from a live writer
(question 11 of the design): the claim stays.

**What the replica version still needs.** A bump after the write commits, and the chunk marked
in flux while it is written. Bumping before the write instead would let a refresh that runs
during the write build a replica from the old rows and record it as current. So the dirty count
and the release stay; what known values remove is the read of `_bounds`, and the window in
which the tracking row's bounds are narrower than the rows (during a known write the row
already covers the new value: `status_max = 'zzz-during'`).

**A finding for the engine (not built).** A dirty chunk is always a candidate in every plan,
because its bounds are unknown while it is written. A known-value write knows them, so it only
needs the replica side of `dirty`. Splitting the count in two, "bounds unknown" (today's update
contexts, raw SQL) and "replica in flux" (both), would keep pruning working on chunks under a
known-value write. It touches the tracking table and the pruning SQL, so it is reported rather
than built.

**Bulk set.** One transaction per chunk is the natural unit: an error in one chunk leaves the
others committed and the call returns `SetReport(rows, chunks, failed={chunk: error})`, with
`complete` false. A process killed inside a write leaves the chunks it finished committed, the
one in hand rolled back by SQLite, and its claim and dirty count behind; plans keep that chunk
as a candidate, so reads stay correct, and `check(repair=True)` clears the claim once the
process is gone. In both cases the same call again finishes the job and the result matches the
oracle.

**Why a retry is safe.** The grammar's assignments are constants (no arithmetic), so applying
one twice gives the same row. A condition that names the assigned column (`status ==
'completed'` set to `'archived'`) makes the retry touch only the rows not yet changed; one that
does not rewrites rows already done, which is harmless but bumps their chunks' versions and so
rebuilds replicas. The proposal: `set_where` returns the report, and takes
`chunks=report.failed` to retry only what failed. An increment (`count + 1`) would break this,
which is one more reason to keep arithmetic out of the grammar.

**Parallel chunks.** Writes to separate chunk files run side by side, but each chunk's claim and
release are index transactions, which serialize: 4 workers took 5.5 ms against 7.1 ms for one
on five chunks. Worth it for many chunks, not for a few. The thread ruling of 2026-12-12 runs
every write in the calling thread instead, so `set_where` commits its chunks one after another:
a failure then stops the call at the failing chunk, the chunks before it stay committed and the
report says so, and the retry above is unchanged.
