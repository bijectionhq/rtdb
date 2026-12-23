# Proposal: text counts leave the head, and maintenance builds them

**This is a proposal. Only the refusals and the due rows ([Steps](#steps)) are built.** It was written on 2026-12-23 from the source.
Nothing was compiled, run or measured, and every size is an estimate.

**About 950 rows with 100 different terms each are the end of a text index today.**
Such a table takes no write after a fork or a restore until its text indexes are dropped, and at about 750 of these rows a text index cannot be defined on it at all.
The recommended form has no limit in rows, and [no text index can stop a database](#no-text-index-stops-a-database). An index that is too large for the head loses its sums, and writes go on.
[The working](#where-the-950-rows-come-from) is below.

1. **Today** the head holds the counts of every row of a text index: about 400 MiB for 100,000 rows with 100 terms, in the writer and in each follower.
   Each version of a row counts here, also a replaced or deleted one, until an erase removes it (`Sources` in `rtdb-text-epochs`). A raised history floor does not trim them.
2. **Today** a text index on a table with more than about 750 such rows is refused, and after a fork or a restore a larger indexed table takes no write until its index is dropped.
3. **Proposed:** the head keeps only the sums of each place. The counts of one row are computed from the row where they are needed, and are stored nowhere.
4. **Proposed:** an index without sums is in the state **building**. Writes go on, ranks stay exact, and a maintenance job adds the sums.
5. **The two belong together:** the sums of many rows are small enough for the log, and a place that loses its sums only has to be built again.
6. **One question for the owner:** may both go in as one change of the stored forms? Recommendation: yes, with the format break if that comes soon.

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

An operator learns of such a table before anybody forks or restores the database: `rtdb_text_counts_outgrown_total` counts it once for each writer, and a log line names it.
The writer adds up the sums of the places that a write changed (`rtdb_tx::text_room`), so it reads nothing. A table that takes no write is not told of.

Dropping the index needs no counts, and writes work again at once. Defining it again is then refused, until the owner decides.

The definition reads every row of the table, as the first write did before. A table whose rows do not fit the memory for reads is refused as overloaded, and not by this limit.

| Limit | Where | What the caller sees |
|---|---|---|
| 4 MiB for one append, after compression | `rtdb_log::segment_log::record_excess` | `rtdb/log-record-too-large` on the definition, or on every write in the state above |

A row with 100 different terms needs about 4 KiB of counts, and most of that is digests, which do not compress.
About 750 such rows reach the first limit at a definition.
An index that gets another name, because its analyzer changed, meets the same limit.

### Where the 950 rows come from

| Step | Bytes |
|---|---|
| One record as stored (`RecordRoom::STORED`: 4 MiB less 64 KiB for the frame) | 4,128,768 |
| Less 1 MiB, which a definition leaves for the first write (`FIRST_WRITE_BYTES`) | 3,080,192 |
| The least that a row with 100 different terms takes: 100 digests of 32 bytes and its 16-byte id | 3,216 |
| Rows that fit by that least size | **957** |
| The same with about 4 KiB for each row, as its counts, label, version and boundaries make it | **about 750** |

- **A definition** is judged by the whole encoded record with the 1 MiB left free, so it stops nearer to 750.
- **The first write after a fork or a restore** has the whole record. By the 4 KiB it stops at about 1,000 such rows, and at fewer if it brings many rows itself.
- **The alert** `rtdb_text_counts_outgrown_total` compares the least size with the 3,080,192 bytes, so it comes at 957.
- The digests do not compress, unless the rows share most of their terms. Rows with 20 different terms reach the limit at about five times as many, and rows with 1,000 terms at under 100.

In the recommended form no record carries the counts of rows that it does not write. Three limits are left:

| Limit | In the recommended form |
|---|---|
| Rows that an index can be defined over, or that a fork or a restore can have | none. A larger table only takes longer to build |
| Counts in the head | a budget of 2.5 million, about 256 MiB. An index that would pass it loses its sums, and writes go on ([the rules](#no-text-index-stops-a-database), not on the branch yet) |
| One write | the terms that it changes, about 40 bytes for each: about 100,000 different terms in one commit. Today it is the same order |

A SQL row that begins or ends by valid time no longer meets the second limit when it falls due: a write reads only rows that are due, and counts about 1 MiB of them (`due_rows_with_room`).
The rest stays due for later writes, and reads count from the rows until none is left.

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
So the head has to say that an index is not counted yet, and that is a stored form.

## The stored form

A text index has sums for each place and visibility label: the number of documents, their length, and for each term the number of documents that have it.
From these it publishes the samples that a ranked search uses. The sums stay in the head.
The counts of each single row (`Sources` in `rtdb-text-epochs`) leave it. They have three uses today, and each has another source:

| Use | Where the counts come from instead |
|---|---|
| A write replaces or deletes a row | the row before the write. The decision holds it already, because it retracts the row's postings |
| A row begins or ends by valid time | the head keeps the id and the next boundary of each row that has one, and the decision reads the rows that are due, as it does now |
| An erase takes a row out of the sums and out of the retained samples | the retained versions of the erased row, read by the decision of the erase before their bytes go |

The counts of a row depend only on its text, its label, the identity of the index and the key of the lineage. The identity names the analyzer of the build, so another analyzer is another index.
**A replay never computes them.** The record carries the changes of the sums, as it carries the changes of each row today, so a replay under later erases reaches the same sums.

If the versions of an erased row cannot be read any more, the place goes back to **building**. This happens in a fork whose parent has emptied the page.
Today such a fork needs the counts in the head, and that is the one thing that the proposed form gives up.

### Compared with two others

For 100,000 rows with 100 terms each and 200,000 different terms:

| | **Computed from the row** (recommended) | An entry for each row in the text sections | A map of row counts in its own pages below the root |
|---|---|---|---|
| In the memory of each node | about 20 MiB of sums, and at most 10 MiB of boundaries | the same | the same, and the pages in use |
| Stored besides the sums | nothing | about 60 MiB as terms, 320 MiB as digests | about 330 MiB, and a new path of pages for each write until collection |
| A write reads | nothing more than today | one section lookup for each changed row, or the row where the file has no section | one or two pages for each changed row |
| A cold open reads | the sums, about 10 MiB | the same | the same, and the root of the map |
| An erase reads | each retained version of the erased rows | their entries | their pages |
| An erase must rewrite | the sums in the head | the sums, and the entries with the row's postings, whose files it rewrites anyway | the sums, and each page with one of the rows, in every retained root |
| When the bytes are gone or missing | building again | building again, also where only a section is missing | does not happen while the root is readable |
| New stored forms | the state, and one record | these, and a new kind of entry with a rebuild of every text section | these, and a paged map with its own collection and erase |

The second stores what the row says already. The third is the only one that never reads a row for an erase, and it pays for that with a second store that every erase and every collection has to know.

### What stays in the head

On the branch `prep/text-counts` the head keeps a sum for each different term, about 110 bytes in memory and 60 in the root. Each place and each visibility label has its own, because the digest of a term is keyed by its place.
So the head grows with the vocabulary of each place, and not with the rows or their versions.
A rewrite that leaves the text, the label and the times of a row as they are changes no sum, and the head keeps its size.
A row with an expiry or a later boundary of valid time also takes one entry of about 100 bytes until the boundary has passed.

The table estimates the different words by Heaps' law (44 · words^0.49, 700 words in a row of which 500 differ). Numbers, links and ids in the text come on top, and one id in each row adds one term for each row.

| Rows and places | Terms in the head | Memory |
|---|---|---|
| 17,000 rows at one place | 130,000 | 14 MB |
| 17,000 rows at 170 places | 1.8 million | 195 MB |
| 1,000,000 rows at one place | 1 million, between 0.8 and 2.6 million for other texts | 90 to 290 MB |
| 1,000,000 rows at 100 places | 10 million | 1.1 GB |
| 1,000,000 rows at 1,000 places | 32 million | 3.5 GB |

**So the vocabulary is a real limit, and many places reach it first.** The form changes only once, so it should not have this limit:

**Recommended: a sum only for a term in 4096 or more rows of a place.** A search counts every rarer term from its postings already, so no answer changes.
A row with 500 terms gives each of them one posting, and 4096 postings make one sum. So 1,000,000 such rows have at most 122,000 sums, about 13 MB, at however many places.

- A term without a sum means "count it from the postings", and never "zero" or "rare". So a term that has just become frequent gives right ranks before anybody has noticed it.
- The build finds the frequent terms. Later the same job looks again when a place has grown by a quarter, and adds the sums of the new ones as a build of one term.
- A term that falls below the threshold loses its sum.
- The record of a write names only the terms with a sum, so it is also far smaller than on the branch.
- The build counts the terms in several passes, each for a range of digests, so it needs no memory for the whole vocabulary.

This is not on the branch.

### Finding a wrong sum

Today a replay compares an erase with the counts that it holds for the row. Without them it can only see a sum below zero.
So the maintenance job also compares the sums with the text sections at one cut, now and then, and sets a place that differs back to **building**, with an alert.

## The states of one place of an index

| State | A write to the table | A search |
|---|---|---|
| **building** | reads no other row, and records the change of the sums since the cut of the build | counts exactly, as for an index without counts today |
| **counted** | as today, without the counts of single rows | as today |

These begin as **building**: an index that is defined or staged on a table with rows, each index of a fork and of a restored database, an index with a new name, and a place whose evidence was lost.
An index on a table without rows begins as **counted**, so small databases keep today's path.
The first write no longer counts rows that were there before it, so nothing on this page is refused any more.

## The build

Sums can be added in any order. So the build needs no ranges of rows and no list of rows that changed meanwhile:

1. **Begin.** The job sends a record that names the index and place. The cut of this record is the cut of the build, and the change of the sums starts at zero there.
2. **Read.** The job adds up all rows at that cut, from the text sections and hot files, under one pin and within its memory.
3. **Send.** It sends the sums in parts of at most 1 MiB, by ranges of terms. 200,000 terms are about seven parts.
4. **End.** The last part adds the sums and the changes since the cut, publishes the first sample at its own cut, and turns the state into **counted**.

| Field of a part | Meaning |
|---|---|
| `index`, `place` | the table, identity, generation and place |
| `cut` | the cut of the build. Parts of another build are refused |
| `ledger` | the newest erase that the job had seen, as `PlannedMark` states it for other publications |
| `from`, `to` | a range of term digests. `from` is where the last part ended, and an absent `to` ends the build |
| `sums` | for each label: documents, length, terms, and boundaries of valid time with the rows that have them |

The boundaries of rows are parts of their own, before the terms, so that each part fits one append.
The writer checks a part against the head alone, and reads no row for it: the state, the cut, `from`, and that no erase of the table is newer than `ledger`.

- **Valid time.** The build and each change during it count at the clock of the cut. Boundaries that pass meanwhile stay noted, and the first write after the end applies them.
  Otherwise a row that ends and is then deleted during the build would stay in the sums.
- **Erase.** It takes out what the row's changes after the cut added. What the row had at the cut is not in a part that the job reads after the erase, and parts from before it are refused, so the job begins again.
  A table that is erased more often than one build takes stays in **building**. Its ranks stay exact, and the listing says so.
- **Crash and takeover.** Parts are in the log or they are not. The next job goes on at the last `to` while the cut is still readable, and begins again otherwise.
- **Restore.** Every place begins as **building** at the restored cut. **Fork.** The same at its birth, whole or filtered.
- **Several owners of one place.** Each owner builds the sums of its own rows, as each holds its own partial today.

## What a search answers meanwhile

Ranks stay exact. The rows and the frequencies are counted from the postings that the search has opened anyway, so at a typed table without visibility by rows the search costs about as much as with sums.
A subscription and a guard on a ranked read are evaluated again more often, because no published sample keeps them stable.

**A search of a very large index does not answer, with sums or without them.** For each file it fetches the whole section of the index, and holds everything from the list of rows to the last term that it asks for.
A posting is charged with about 700 bytes there (`entry_read_bytes`). 17,000 rows with 500 terms are 8.5 million postings or about 6 GB, and 1,000,000 rows are 500 million or about 350 GB. A search holds the part up to its last term.
Above the memory for reads the search is refused as overloaded. That is a search that does not answer, and not a database that stops: writes and other reads go on.
The cure is to read only the pages of the terms that are asked for. It is a change of its own, and neither form of the sums helps or hinders it.

A ranked search under row visibility can answer `Unsupported`, and cold rows without a section answer `rtdb.index/section-missing`, both as today.
The refusal should say that the index is being built.
After a fork or a restore this holds for every text index until its build ends. Today the first write ends it, where the counts fit.

## What an operator sees

- A row for each building index in the index listing: state, cut of the build, parts sent, and the time of the last part.
- One log line when a build begins, one when it ends, and one when it has not moved for ten minutes, with the cause.
- Two gauges: `rtdb_text_builds` and the age of the oldest last part. The second is the one to alert on.

A build that cannot go on stays in **building**: writes go on and ranks stay exact. Two causes are named: erases that keep coming, and the budget below.

## No text index stops a database

**The branch `prep/text-counts` does not hold this yet.** Its budget of 2.5 million counts (`HELD_COUNTS`) covers only builds that are under way.
An index that is counted, or that began on an empty table, grows without a limit. Two things then stop a database:

- A page of its root passes 480 MiB (`ROOT_PAGE_BYTES`). No root is stored any more, and in the end the database takes no write.
- A record cannot hold what one write changes. That is at about 38,000 different counts, or 76 rows of 500 words that no other row has. A caller can split a write, but not the erase of a unit or the page of an expiry sweep.
  Rows that begin or end by valid time are all counted by the next write there, so enough of them refuse every write. `main` no longer has this fault for SQL rows.

The rules that close both:

1. **The budget covers everything that text indexes hold in the head:** sums, samples, noted boundaries and builds. It is part of the head and is changed by an ordered entry. It starts at 2.5 million counts.
2. **A write never fails for it.** If the head would pass the budget, the same record says that an index loses its sums, and which.
   It is the largest one, also where the write goes to another table. Dropping the index that is written to can free nothing, and then a small index would lose its sums for a large neighbour.
   A build that would pass the budget ends itself, and takes no sums from an index that is counted.
3. **The index is then too large for the budget.** This is a state of its own beside building and counted, with the number of counts that it had. No job counts it again.
   It ends when an ordered entry raises the budget, or orders a new count after rows were deleted. A smaller index, by other columns or another analyzer, is another index and starts anew.
   The index listing shows the state and the number, and an incident tells an operator once.
4. **The author decides, and the record carries the decision.** The author judges by the head alone, and a replay does what the record says.
   So an entry replays in the same way under a build with another limit. On the branch the fold itself compares a part of a build with a constant, and that has to change too.
5. **A change that does not fit the record is left out in this order:** first rows that wait for valid time, then the counts of erased rows, whose places are then built again, and last the whole change. The index is then built again.

With sums for frequent terms alone, the budget is reached only by a very large number of places, labels or rows with a boundary. The rules stay, because a limit that is seldom reached must not stop a database either.

## Steps

| Step | What | Stored form | Size |
|---|---|---|---|
| 0 | the refusal of a write names the table, the index and the limit, and a definition that no write could count is refused. **Built** | none | small |
| 1 | the states, and sums without the counts of rows. A new index on a full table takes writes, and has exact ranks | the state, the changes in a record, and the head without `Sources` | large |
| 2 | the job, its parts and their checks, the comparison with the sections, and what the operator sees | the family `rtdb.fold.TextSums` | large |
| 3 | a due SQL row is found without reading the table. **Built** | none | medium |

Steps 1 and 2 are one decision and two landings. Step 1 alone ends the failed writes and the memory of the rows.
Both touch `rtdb-fold-persisted`, `rtdb-text-epochs`, `rtdb-tx`, `rtdb-maintenance` and the writer's publication path.

- **Before the first data** the forms with counts of rows are removed (`SourceDeltas` in `TextWriteUpdates`, `Seed`, `Initialize`, `Sources`).
- **After it** a head that holds them has the sums as well, so the first write drops the counts of rows, under a feature name that an older build refuses. The old decoders then stay until the next break.

## The tests

- **Just above today's limit:** a table whose counts are a little over one append, once as typed table and once as SQL table. The index is created, the next write succeeds, the build ends after at least two parts, and the ranks before and after are those of a table that was indexed while empty.
- The same with a write, an erase, and a row that ends by valid time and is then deleted, each between two parts.
- Refused parts: a gap, a repeat, another cut, another generation, and an erase newer than `ledger`.
- A writer that stops between two parts, and a follower that opens from a root taken there.
- An erase of a row with several retained versions gives each retained sample the values that it has when the row was never there.
- A fork whose parent emptied the page of an erased row builds the place again and opens.
- A table that grew with its index, then a restore: the next write succeeds.

## The question for the owner

**May the counts of single rows leave the head, and an index have the state building, as one change of the stored forms?**
Recommendation: yes, and in [the one format break](format-changes-before-first-data.md) (row 24) if it is ready in time. It does not depend on the break.
[The rules that let no text index stop a database](#no-text-index-stops-a-database) and the sums for frequent terms alone belong to this form, so both are built before it lands.
**The sums can move to pages of their own later without another break.** The records carry changes of sums and do not say where the sums lie, so only the checkpoint gets a new family.

What a no means: the limits in [What fails today](#what-fails-today) stay, and a text index is for tables of some hundred rows, or for tables that had it from the start and are never forked or restored.
