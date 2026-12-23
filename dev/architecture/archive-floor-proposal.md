# Proposal: a raised history floor and the cold archive

**This is a proposal. The rule in the first section is built, and nothing else here is.**
It was written from the source. Nothing was compiled, run or measured for it.

- **Asked:** two additions to stored forms, best in [the one break before the first data](format-changes-before-first-data.md) (row 25).
- **It repairs** two things that no build can repair today: a database whose floor was raised keeps some of its old files in hot storage for ever, and a run that was archived before the raise keeps its old versions for ever.
- **It concerns** only databases with `domainStorage.coldTier` on, which is off by default, and an explicit `RaiseFloor`.

## The rule

A run owes a raise nothing once it holds no version that ended before the floor. There are two ways to know it:

1. **Its first version starts at the floor or after it.** What starts there cannot end before it. The summary of each run and of each manifest already says when the first version starts.
2. **It was pruned at that floor or a later one.** The catalog says this for each table (`pruned_through`), but only of the live files.

The first way is built (`rtdb_catalog::holds_none_below`, COLD-SKIP-5 in the Verus area `cold_skip`). The offload asks it before a run leaves, the writer asks it again when it orders the offload, and the collection asks it before it certifies that the old history is gone.
It needs no new form, and it settles each later raise that also lies below the run.

The newest instant at which a version of a run can stand (`max_recency`) proves nothing here. It is the earlier of the end in valid time and the end in system time, so a read at the present that asks for an old valid time can still show such a version.

## What stays open

| Case | What happens today |
|---|---|
| A pruned run in which some version started before the floor and still stood at it | it is clean, but nothing in the archive could say so, so it stays hot. A table whose rows are often updated has such a row in most runs |
| A run with such a version that was archived before the raise | no rewrite reaches it. It keeps its old versions, and `collected_before` stays below the raise while a root names it |
| The live versions of a row that such an archived run also holds, where the table has an index | the pruning keeps the whole row, because the archived index section can name any of its versions |

`RetainedFloor` answers truthfully in all three: it reports the last certified boundary, not the raise.

## What would settle them

**1. A run says at which floor it was pruned.** `ColdRunEntry` and `ColdManifestSummary` get an optional `pruned_through`. The summary holds the least of its runs, or nothing if one run has none.
The offload copies it from the catalog of its planning root. It copies nothing while the archive of the table holds a run that is not settled for that floor, because the pruning then left whole rows in the live files.
The rule becomes: the first version starts at the floor or after it, or the run was pruned at the floor or later.

**2. An archived run can come back.** A third kind of `ColdSuccession` takes a manifest out of the archive and names its runs as live files again, in one ordered record. No bytes are copied.
The plans that exist then do the rest: the pruning takes the runs with all others, and they go cold again under the first addition.
The planner offers it for a manifest that a raise does not find settled.
The same record settles two more limits: a run that was archived before a drop of its table, and one with receipts that lapse.

What the second one has to answer before it is built:

- The catalog remembers each file that it retired, and refuses a name that comes again. A returned run needs an admission of its own.
- A live file may have taken the trie key of the run. The run then needs an epoch above it.
- An erase of an archived run is a chain of successors and not an edit of its descriptor. The returned file has to be read through the same chain.
- The caps of a restore or fork that came after the offload hold the whole archive. They must hold the returned file too.

## What was considered and left out

- **To rewrite a run inside the archive.** Whether a version ended before the floor is often written in another run or in a live file, so the rewrite needs all files of the table all the same. The returned run uses the pruning that exists.
- **To drop a run that lies whole below the floor.** Only system time can show that, and a run records no bound for the end of its versions in system time. After the second addition the pruning leaves such a run without a row, and nothing is written for it.

## Cost

One pruning rewrites every file of a table, now with the runs that came back. A raise is an order of a person, so this happens once for each of them.
Between the return and the next offload the runs count as hot files in the catalog.
Size: the first addition is small. The second is medium: the record, the fold, its replay, one planner and the four answers above.
