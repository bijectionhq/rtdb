# Proposal: how a large index is cut into objects, and one later form of a section

**This is a proposal.** Of its steps only the second is built: a read fetches the pages of its ranges ([index](index.md)). It was written on 2026-12-23 from the source.
Nothing was measured, and every number is an estimate.

## The answer

- Runs of an index that are disjoint in key bring most of the gain, and need no new stored form.
- Reading single pages of a run brings the rest, and needs none either.
- A new form of the section can come at any later time without a reset. It is worth it only once a measurement shows that finding the pages is slow.

## What stands today

A merge and a backfill cut the runs of an index by row, so nearly every word is in every run.
A search fetches each run whole, checks its digest from the catalog and keeps the ranges that it asked for.

An object is sealed in pages of 64 KiB, and each page opens and is checked by itself.
Its tag covers the name of the object, the digest of the page table, the number of the page and whether it is the last.
A read of single pages cannot check the digest from the catalog. It does not have to, because one name never holds two contents:

- each producer draws a random id and counts up from it (`ObjectAllocator`), and so do the flush, the merge, the backfill and the patch of an erase;
- a write creates the object, and under a name that is taken it is refused unless the content is the same (`UnitStore::put_unit`).

## What a word costs

One word at one place, in one file, when the reader already knows the directory and the bounds of each run.
A piece has 230 different words of 130 stored bytes each, a run has 30 MB, a place has 1,000 pieces, and the word is in one piece of ten.

| Pieces | Index | Runs | Cut by row, whole runs (today) | Cut by row, pages | Cut by key, whole runs | Cut by key, pages |
|---|---|---|---|---|---|---|
| 10,000 | 0.3 GB | 10 | 10 fetches, 0.3 GB | 10 or more, 0.6 MB | 1 or 2, 30 to 60 MB | 1 or 2, about 0.1 MB |
| 100,000 | 3 GB | 100 | 100 fetches, 3 GB | 100 or more, 6 MB | 1 or 2, 30 to 60 MB | 1 or 2, about 0.1 MB |
| 1,000,000 | 30 GB | 1,000 | 1,000 fetches, 30 GB | 1,000 or more, 64 MB | 1 or 2, 30 to 60 MB | 1 or 2, about 0.1 MB |

A key begins with its place, so all words of one place lie together, in about one run. The further words of a search cost no further run.
The list of the rows of the place adds two or three pages.
The directory of a run holds no keys. Until a reader has seen the pages, it finds a range by about nine more fetches, one after another.

## The bounds of a run

They can be read without a new field: the first page holds the first key, and the directory at the end leads to the last.
That is about four fetches for each run, side by side, and then about 200 bytes that the reader keeps for as long as the run exists.
For 1,000 runs this is 4,000 fetches once after a start of the node or after a merge.
A field in the descriptor would save them. It closes every database until [admission by name](format-changes-before-first-data.md#row-1-admission-by-name) is built, so it can wait.

The reader compares the bounds and opens the runs that can hold its range.
Runs that are cut by row overlap, so all of them are opened, and the answer is right for both kinds.

## The steps

1. A merge and a backfill sort their runs once more, with one page of each run in memory, and cut the result by key. Each entry is written twice, the first time best on the local disk.
2. A read finds the runs by their bounds and fetches the pages of its ranges.
3. Only after a measurement, one new form of the section, with four parts.

| Part | What it saves | Worth it for places of 1,000 pieces |
|---|---|---|
| The first key of each page in the directory | the nine fetches in a row | yes, first |
| The first and the last key, and the highest commit position, in the last page | three of the four fetches for the bounds. With the position, a read at the latest cut passes over a run of finished pairs (row 68) | yes, with the first part |
| The number of rows and their total length for each block, with the bounds in time that say when they hold | the list of rows of a place, and the lists of words that are only counted | hardly, two or three pages. It pays for one place with very many rows |
| A digest for each page | nothing: the tag of the page does the same | no |

## Old and new files side by side

A section begins with the number of its form, and a build knows one form.
A section with another number counts as damaged today. The read derives it again from the rows of the file: the answer is right but dear.
A merge does not carry such a section, and its output is backfilled in the new form.

A file that no merge touches is not found by itself, because the catalog does not name the form.
The projection identity can carry it. A new analyzer already works in this way: the sections of the old identity count as missing, and the backfill makes them again.
So a build has one read path, no database is reset, and searches are dear until the backfill is through.

Open: records in the log name the identity too, so a change of it needs the same care in a replay as a new analyzer.
What the state of an active index says while the backfill runs is not checked.

## Limits

- An object holds at most 65,536 pages, 4 GiB. A run of 64 MiB in memory stays far below it.
- A cold manifest holds at most 512 KiB, so a file with thousands of runs cannot go cold. Larger runs, or fewer, are the way out, since a reader of pages does not mind a large run.
