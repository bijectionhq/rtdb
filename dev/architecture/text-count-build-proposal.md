# Proposal: maintenance counts the rows of a new text index

**This is a proposal. Only the refusals of step 0 and step 3 are built.** It was written on 2026-12-23 from the source.
Nothing was compiled, run or measured, and every size is an estimate.

## The larger limit: the head holds the counts of every row

`Sources` in `rtdb-text-epochs` keeps the counts of each row in the head, and each checkpoint writes them.
100,000 rows with 100 different terms each are about 400 MiB in the memory of the writer and of each follower.
Nothing on this page removes that. The build below removes the limit of one log record, and [its budget](#the-budget-of-the-head) only stops a build before the head is too large.
To remove it, the counts of single rows have to leave the head and be read from the text sections, which is a larger design.
Decide that one first, because it also decides what a batch of the build has to write.

## What fails today

A text index needs counts for its ranks: documents, their length, and how often each term occurs.
The first write to a place without counts reads every row of the place, or of the whole table for SQL, and records the counts of each row in its own log record.
So a text index on a full table cannot be written to. Its definition is refused, before any write can fail.

### What is refused now

- **A definition, or the stage that prepares it,** where the counts of the rows that are there would not fit one record. 1 MiB of the record is left for the first write.
  The refusal is `rtdb/log-record-too-large`, nothing is applied, and it names the bytes found and the bytes allowed. An empty or smaller table works.
- **A write** to a table that is in this state all the same. Three ways lead there:
  1. The index was defined by an older build.
  2. The database was restored, or it is a fork. Neither keeps counts, so the first write counts every row again, and a table that grew with its index can be far over the limit.
     The restore and the fork themselves succeed, because the rows are readable and the index can be dropped.
  3. A build gives the index another name, because its analyzer changed.

Dropping the index needs no counts, and writes work again at once. Defining it again is then refused, until the owner decides.

The definition reads every row of the table, as the first write did before. A table whose rows do not fit the memory for reads is refused as overloaded, and not by this limit.

| Limit | Where | What the caller sees |
|---|---|---|
| 4 MiB for one append, after compression | `rtdb_log::segment_log::record_excess` | `rtdb/log-record-too-large` on the definition, or on every write in the state above |
| 64 MiB for the rows that one replay reads | `INDEX_READ_BYTES` in `tx/src/transact/state.rs` | an overload refusal, on the writer or on a follower |

A row with 100 different terms needs about 4 KiB of counts, and most of that is digests, which do not compress.
About 750 such rows reach the first limit at a definition.
An index that gets another name, because its analyzer changed, meets the same limits.

A SQL row that begins or ends by valid time no longer meets the second limit when it falls due: the writer reads only the rows that are due (`EpochRows::Due`).

### Why the writer cannot simply record no counts

A head without counts for a place is allowed, and ranks are exact there. But no record can say so without a new stored form:

- **A record without a `TextWriteUpdates` section already means "count the rows yourself".** Every follower then reads the rows and holds counts that the writer does not hold.
  An empty section is refused by every reader.
- **A section that leaves one place out means two things.** Typed replay skips that place, and SQL replay counts its rows.
  A follower of an earlier build that has counted the place would keep those counts through the next record that skips it. Its ranks would be wrong without a sign, and a later `Seed` would stop its replay.
- **Counting from the rows on both sides is not safe either.** A replay from an older root reads the rows under the erases that came later, so it counts fewer rows than the writer did.
  The correction of such an erase is compared with the counts held (`check_source_erasure`), and the database would not open.
  This is why a record carries the counts.

It would also be slow: each write to such a place reads all its rows and counts them, only to find again that they do not fit, and above 64 MiB of rows it still fails.
Step 1 needs one stored form as well, and it reads no rows. So it is the smallest step that ends the failed writes.

## The states of one index

The head holds one state for each text index of a table generation, under the identity of the index.

| State | A write to the table | A search |
|---|---|---|
| **building** | reads no other row. It records the new counts of the rows that it changes, and puts their ids into the set `touched` | counts exactly, as for an index without counts today |
| **counted** | as today | as today |

- A definition that begins an index sets **building**, in the record that carries the definition.
  A table that the same record creates has no rows, so its index begins as **counted**, and small databases keep today's path.
- A new name for an index is a new index. The old name's counts stay until the new one is counted, and then go.
- `Seed` and `Initialize` are no longer written. Their decoders stay until the next format break, because logs hold them.

## The record

A new section family `rtdb.fold.TextCountBatch`, admitted by its first use. A build that does not know it refuses the database as `BehindSchema`.

| Field | Meaning |
|---|---|
| `index` | table, identity and generation |
| `from`, `to` | a range of row ids. `from` is where the last batch ended. An absent `to` means the end |
| `read_at` | the cut at which the rows were read |
| `ledger` | the newest erase that the builder had seen, as `PlannedMark` states it for other publications |
| `rows` | for each row version: place, label, counts and deadlines, in the form `SourceDeltas` has today |

A batch holds at most 1 MiB of encoded rows, so it always fits one append.
The checkpoint of the head gains the state, the end of the last batch, and `touched`.

## Who builds, and how a batch is checked

The maintenance job that builds missing sections plans the next batch for each index in **building**.
It reads hot files, cold runs and the live rows at one pinned cut, in the order of row ids, within the memory of the job, and sends the batch to the writer as it sends a publication.

The writer accepts a batch at its place in the log only if all of these hold. It reads no row for that.

1. The index is still maintained, with this identity and generation, and it is in **building**.
2. `from` is the end of the last batch. So two builders cannot both add one range, and a repeated batch is refused.
3. `read_at` is not before the record that began the index, and lies in this incarnation of the log.
4. No erase of the table is newer than `ledger`. Otherwise the job reads the range again, and no counts of an erased row enter the log.

The fold then adds the rows of the batch, **except those in `touched`**: a later write already recorded these.
That rule is the reason why the order of writes and batches does not matter.
The last batch turns the state into **counted**, publishes the first sample of each place at its own cut, and drops `touched`.

- **Erase during the build.** The erase removes the counts of the row and puts its id into `touched`.
- **Deadlines.** A row that ended before the last batch is taken out when the first sample is made, from the deadlines in its counts.
- **Crash.** A batch is in the log or it is not. The next job reads the end of the last batch from the head and goes on there.
- **Takeover.** The new writer has the same head, so the same rules hold. A batch of the old epoch is refused like every other append of it.
- **Restore.** A restore to a cut inside the build returns to the state at that cut. One before the definition removes the state.
- **Fork.** A child inherits the state and goes on with its own job. A filtered child starts again from the first row id.

## What a search answers meanwhile

Ranks stay exact. They cost more, because the counts are made for each search, and a search that needs too much memory is refused as today.
A ranked search under row visibility can answer `Unsupported`, and cold rows without a section answer `rtdb.index/section-missing`, both as today.
The refusal should say that the index is being built.

## What an operator sees

- A row for each building index in the index listing: state, rows counted, rows estimated from the file records, and the time of the last batch.
- One log line when a build begins, one when it ends, and one when it has not moved for ten minutes, with the cause.
- Two gauges: `rtdb_text_builds` and the age of the oldest last batch. The second is the one to alert on.

A build that cannot go on stays in **building**: writes go on and ranks stay exact. Two causes are named: one row whose counts exceed a batch, and the budget below.

## The budget of the head

The build stops when the counts of all text indexes in a head pass a budget, proposed at 256 MiB, and says so.
Without it, a build that works would end the writer by memory instead.
Beyond it the counts of single rows have to leave the head, as [the first section](#the-larger-limit-the-head-holds-the-counts-of-every-row) says.

## Steps

| Step | What | Stored form | Size |
|---|---|---|---|
| 0 | the refusal names the table, the index and the limit, and says to drop the index | none | small |
| 1 | the state **building**: the first write to a full table no longer reads or records its rows | the state | medium |
| 2 | the job, the batch and its checks, and what the operator sees | the family above | large |
| 3 | a due SQL row is found by the deadlines in the counts, not by reading the table. **Built** | none | medium |

Step 1 alone ends the failed writes. An index on a full table then has exact ranks until step 2 fills it.
Steps 1 and 2 touch `rtdb-fold-persisted`, `rtdb-text-epochs`, `rtdb-tx`, `rtdb-maintenance` and the writer's publication path.

## The tests

- **Just above the limit:** a table whose counts are a little over one append, once as typed table and once as SQL table. The index is created, the next write succeeds, the build ends after at least two batches, and the ranks before and after are those of a table that was indexed while empty.
- The same with a write, an erase and a deadline between two batches, for a row on each side of the last `to`.
- Refused batches: a gap, a repeat, another generation, and an erase newer than `ledger`.
- A writer that stops between two batches, and a follower that opens from a root taken there.
- One row whose counts exceed a batch, and the budget: writes go on, and the listing names the cause.

## Questions for the owner

1. Is step 1 wanted at once, before step 2? Recommendation: yes. It ends the outage with one small stored form.
2. Is 256 MiB of counts for each database the right budget? Recommendation: measure one real table first.
3. Do steps 1 and 2 go into [the one format break](format-changes-before-first-data.md)? Recommendation: yes, if it comes soon. They do not depend on it.
