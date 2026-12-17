# Possible later features

Ideas the library may take up one day. Each is unscheduled: nothing here is built, measured or
promised, and an entry may change or go before anything is made of it.

## Compaction: a store rewritten to its settings

**What it is.** A pass over a whole store that leaves it as its settings would make it today.
The compacted store gives every query the same rows in the same order as the store it came
from, and its sealed chunks are the ones today's `rotate=` and `map_rotate=` would have made.
Compaction chooses no size of its own: the operator sets the sizes, and compaction makes the
store follow them.

**Why an operator would want it.** A store drifts from its settings:

- a table rotated on a schedule makes a chunk each period, however few rows it holds, and a
  quiet table makes small or empty chunks;
- a change to `rotate=` applies from the next rotation, so the chunks made before it keep their
  old size;
- the right size of a chunk depends on what one more file costs, which differs widely between a
  local disk and a network or parallel filesystem, so a store moved from one to the other wants
  other sizes;
- a map's chunks hold pairs in the order they were written, so a lookup asks each of them, and
  pairs written again after a sealed chunk changes stay beside the old ones.

Fewer, fuller chunks mean fewer files to open for a read that spans many, and fewer map chunks
to ask for a lookup. They also mean larger files to copy again when one changes, so the size
remains the operator's choice.

**Its shape: through backup and restore.** The store is not in use while it is compacted, and
the rewrite rides on a restore:

1. Stop the writers, then take a backup, which is incremental.
2. Ask for a plan, read from the backup's copy of `index.db` alone: chunks before and after,
   bytes to rewrite, and what the next backup would upload.
3. Restore with compaction into an empty folder, on this filesystem or another. A sealed chunk
   that already fits its setting is carried over byte for byte, keeping its id and version, so
   the next backup uploads nothing for it. Neighbouring chunks that do not fit are written
   again as one chunk, made as a seal makes one. Sealed chunks with no rows are left out.
4. The restore checks every table, and compares the copy with the source, before the store
   appears at the new path.
5. Point the application at the new store, and back it up.

The old store and the backup are untouched, and they are the way back. The price is a second
copy of what was rewritten: in the target, and on disk until the old folder is removed. Whether
that copy is worth the faster reads is the operator's call.

**A map sorted by value.** A compacting restore would write each map afresh, its pairs in order
of value and each once, with bounds on `value` recorded for each map chunk. A lookup then asks
the one sorted map chunk whose range holds its value, and the map chunks written since. A map
holds only derived pairs, so this part might also run on a store in use, under the maintenance
lease.

**Not proposed: merging sealed chunks in place.** Rewriting a table's rows while readers and
writers use the store would meet a plan made before the swap, a write that found a chunk
before it, a lost `index.db` while the old files wait for deletion, and a backup running across
it. A rewrite through a restore meets none of these.

**Open.** How a rewritten chunk gets an id that sorts where its sources did; what order a query
that states none gives across a merged chunk; whether a table rotated on a schedule may merge
across periods; how a restore takes the new settings; how fast a rewrite runs on each kind of
filesystem; and how a long rewrite resumes after a stop.
