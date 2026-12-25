# Compaction subsystem

Spec: [compaction.allium](../../spec/compaction.allium) · Lean namespace: `RTDB.Reclaim.Compaction` · Crates: `rtdb-maintenance`.

## Scope and invariants

`rtdb-maintenance` selects jobs via `available_jobs` in priority order: erasure rewrites first, then the cap rewrites that go first (`DbHead::uncaps_first`: of indexed tables, and after a restore in place of unit index entries), standard L0/L1/Ln compactions, horizon rewrites, and remaining cap rewrites.
The history floor fold stages one replacement manifest before retiring feed edits.
Inline runs join each original slot to its origin, sample and first displacement before sorting distinct starts.
Packing and partial purge both emit through `from_slots`, assigning each bitmap index as the corresponding row is emitted.
Repeated later touches add no visibility information because rewind discards a suffix.
A physical creation can exceed an origin only through the retained floor, so every admitted cut sees both creations or neither.
After purge the upper bound can outlive its newest row.
Rewind truncates whole blocks and suffix masks, then rebuilds evidence when the latest view no longer applies.
The passive inline index rebuild starts empty and inserts only slots without a base bit or displacement at the block’s last change.
At a repeated start, admission checked the preceding mask at the newer creation, so that preceding slot was already omitted.
Incremental transactions still remove displaced ranges before appending, and late physical masks still check the tail identity.
A replacement at 2 followed by deletion at 3 leaves no leaf, but a reader at 2 must still find the replacement.
Consequently even an entirely masked block advances the index boundary, and an earlier cut uses the physical chains.
An expired replacement also hides its predecessor, so expiry belongs to selection after staging and cannot restore a previous leaf.
A staged put followed by a point can leave the same digest as the point alone while adding a closure dependency.
Two identical puts at the same instant in one retained commit add only one leaf but owe two hold occurrences.
The reverse edit walk consumes the winning image once and gives the earlier occurrence its original ordinal plus one.
Equivalence requires the same admitted cuts, retained feed positions, closure and reader policy, plus sufficient resources for each walk.
The selected pre-floor base must include masked bodies for capture even when every legal range answer would be unchanged without them.
Packing targets 16,384 rows and 8 MiB of estimated input per run, passing larger individual blocks through with masks compacted.
This bounds run inputs independently of the full replacement manifest, retained masks and per-block decode scratch.
The source and replacement coexist until installation.
Flush and floor advancement use the same whole-manifest fold, preserving a cursor partway through the floor commit.
The read floor settles a series as well, at the newest edit commit before it (`InstantSeriesManifest::compact_below`), when a head takes a root with a higher floor and when a root records its head.
A series that the new floor reaches nothing of keeps its blocks, and none of them is decoded.
On reopen, the manifest supplies its floor, which lies at the raised floor or above it and never above the head, and lineage supplies the open intervals removed by restores.
The anchored head bounds every surviving registration, edit, creation and delta even without a restore.
A repeated physical identity within one series refuses the checkpoint before replay can combine unrelated bitmap histories.
A missing self-consistent root cannot be discovered by checking its surviving descriptors.
Sorted caps and prefix maxima of their markers handle nested intervals in logarithmic time per lookup.
Reopen groups retained edits by address and version in ordinal order and uses the transaction reducer on each group.
At the floor, it inspects the mixed block for every remaining put and requires displaced older slots to be sealed.
Below that block, admitted starts and base bits suffice unless the creation interval crosses a restore hole.
Each later nonempty reduction consumes one block, comparing every row and carrying its first retraction until the displacing edit arrives.
An unmatched retraction or an unconsumed block refuses the head.
A series absent after purge may still have point edits but cannot owe a surviving put.
This comparison requires the selected pre-floor base and retained feed, and cannot detect joint omission of both sources.
Scratch includes one reference per retained edit, grouped keys, one series of live starts, one reduction and block decode at a time, and a slot end per decoded row.
Tree work is logarithmic per insertion or removal, in addition to decoding, bitmap traversal and payload comparison.
The per-store block identity index costs one entry per block and is rebuilt on rewind, replacement and reopen.
A native seek uses the same named columns as admission and purge.
For a fixed query and policy, compare successful reads at a budget covering the larger of the two measured workspace peaks.
Packing can increase the largest decoded block even when the visible rows, cursor and custody agree.

**A merge keeps the delete of a row even where it hides no older version.** A reader gets the same of a deleted row and of one that was never there, so leaving such a delete out looks safe. It is not while the file does not say whether a rewrite emptied the delete.
An erase by unit finds its rows by the postings in `<table>$units`, and a posting is taken away only by way of a stored version of its row. These two orders would leave the key of an erased row in the postings, and the erase would still count as resolved:

1. A row is put with the unit `u` and deleted, and the delete names `u`. An erase closes `u` and leaves the row to a later part. A merge of every file empties the delete by its mask and would then take it for one without units. The part finds the posting and no version.
2. A delete names `v` and `w`. An erase closes `v`, and a rewrite empties the delete before a part of the erase names it, so `w` is gone from it too. The part names what is left and takes the posting of `v` only. The entry of that erase retires. Now no erase is open and no entry names the delete. A merge would leave it out, and an erase of `w` would find the posting and no version.

To wait until no erase is open stops the first order and not the second. Every typed table posts units, so no table is safe by its kind. Whoever wants to leave such deletes out has to store with an emptied delete that it was emptied, and keep each one that says so.
The gain is small: only a merge of every live file can tell that no older version stays. That is a small table, or one after a raised floor.
The mark of an erase stays for the same reasons.

A single-stream database's explicit floor raise offers a complete-table horizon rewrite even if ordinary compaction would leave one or more live files untouched.
The pruning publication consumes every live file and uses the existing answer-preserving horizon merge.
Its horizon is the raised floor its planning root records, and that root was published only with every row through its cut in a file.
A row after the cut starts at or after the floor, so it closes no version before the horizon.
A file flushed after the root was planned refuses the publication with `HorizonInputMissing`.
The catalog persists the resulting per-table horizon in its root and stops offering that rewrite once the horizon covers the raise.
The history window alone never offers it. Without a raised floor an old version goes only when an ordinary merge happens to take every live file of its table, which a table of many files never sees.
The repair would be to offer the same rewrite when a large enough share of a table's versions lies behind the horizon. It is not built.
Collection still has to settle the superseded copies and the log.
After a raise the offload to the cold archive takes only runs whose first version starts at the floor or after it, and the collection boundary passes an archived run by the same rule (`rtdb_catalog::holds_none_below`, Verus area `cold_skip`).
A run with an older version stays hot also after it was pruned, and one that is already archived holds the boundary back. [What would settle both](archive-floor-proposal.md) needs a stored form.
Ordinary compaction never picks an input admitted before the table's latest erase; erasure rewrites apply recorded erase masks and witness the latest erase.
Reads, frozen flushes and compaction use one event mask for direct unit closures.
`fold-core/src/erasure/mask_step.rs` decides it, and a version stored under one mask reads the same under every later mask.
A merge applies only closures that last: a family erase the member has not resolved withholds receipts from reads, and the merge keeps their bodies until the resolution says which tables it reached.
The redaction retains any existing position or origin and its valid-time slice, and carries no put payload.
Earlier compactions that wrote closed-unit puts as deletes already discarded the distinction between an erased assertion and an ordinary delete.
The physical erasure planner evaluates deadlines and throttle standing from the keeper-witnessed lower bound for the catalog's owning database.
The maintenance worker reads wall time only for the separate projection of live index preparation leases.
Compaction rewrites a legacy closed assertion with neither position nor origin using a content-derived origin.
The origin is stable across attempts over the same file and persists through later rewrites.
The input remains subject to ordinary catalog admission and physical retirement, and deadline standing uses the projected completion of outstanding rewrites.
Horizon rewrites drop versions fully superseded strictly before the safe time horizon, which stays at or below live pins and the history floor.
`SegmentCompactor::masked_page` applies the fork cap before `MergeStep::visit` considers supersession.
For a put at 10, replacement at 20, delete at 30 and reinsert at 40, a reader at 15 still needs the first put, a fork at 20 needs the replacement and a read at 35 must see absence.
A frozen reader with an older observation horizon needs its original backing because a later erase may change a fresh retry.
`Catalog.CoversPieces` compares the surviving clipped spans to the actual output and the output to the selected inputs.
`CatalogAt.retry_row_iff` compares that representation plus a physical suffix with rows from the full positional fold.
It assumes faithful decoding and file coverage, and does not establish that the Rust polygon calculator or the pin inventory satisfies those obligations.
An exact cut at the horizon can still see a version superseded later at the same time.
The rewrite keeps erase markers until all older inputs have been rewritten.
Row removal settles deadlines before history collection, which reclaims superseded versions and preserves the settled head's deadline roots.

## Rows of a dropped table

A drop hides the rows of its table and deletes none, because a read of an earlier instant can still ask for them.
They go once the compaction horizon has passed the drop: the history window is over, and no pin, hold or restore point holds an earlier instant.
A new definition of the table counts the same for the rows before it.

1. `DbHead::dead_below` gives the version below which no admitted read shows a row of the table.
2. Every job of the table that takes an older file carries it (`CompactionJob::dropped_below`). At most four quiet files per plan are rewritten alone for it (`JobRank::DroppedTable`).
3. The merge leaves the rows out under a reason of their own, and the erases with them. Index sections of an ended generation are not carried.
4. The writer and every replay compare the bound of the record with what their own head gives (`drops_only_dead`).
5. A file left with no row is not written again. Collection deletes the replaced files and their keys as it does for any other rewrite. A fork, an image or a retained root that still names a file keeps it.

The window is measured from the newest commit, so a database that takes no write after the drop keeps the rows, and its reads can still show them.
With `domainStorage.coldTier` enabled, a run that was archived before the drop stays, because no rewrite reaches the archive.

## Historical fragmentation

When no L0 roll-up or current split is planned, ordinary compaction can offer one four-file historical merge per table.
For example, consecutive L1 files through 11, 12, 13 and 14 in the same date and IID partition with data lengths 10, 12, 20 and 15 MiB can replace those four inputs at 14 in the next naming epoch.
A 21 MiB file in place of the 20 MiB file breaks this size window.
Among eligible windows prefer the fewest unknown metadata lengths, then the least known data and metadata bytes, then the earliest in scan order.
For five equal data files with metadata lengths 50, 10, 10, 10 and 10 KiB, rewrite the last four.
These are descriptor lengths, excluding auxiliary objects, replication and output size.
The prior generation can remain entirely resident during and after publication.
The size rule limits repeated rewriting of larger runs alongside small additions.
A different partition, date, level or current file intervening in scan precedence breaks the window even if four matching files exist elsewhere in that order.
A missing erase witness that excluded any input disables this selection.
Keeping the last scan position preserves the maximum through position and avoids moving the group across an outside source on a time tie.
The existing preserve merge carries row recency or its conservative partition ceiling.
The date alone grants no permission to prune, expire rows or release input objects.
A restore or a fork below the root can hide the version that closed a row, so the row is current again past its file's date.
`compact/fate_step.rs` leaves a version out only when no read from the horizon on finds it current.
It gives a row to a dated file only when the date passes every time at which the row is current, and otherwise keeps it with the current rows.
`compact/kept_date.rs` refuses to copy a date from a capped file, and `redate_capped` plans such a file as a partitioning merge of its whole slot.
The normal complete-input horizon gate, ledger checks, catalog publication and independent lineage collection still apply.

## Layout and representation independence

Stage 1 merges input pages by ascending IID and descending system time with bitemporal resolution under bounded memory and sealed disk spill; Stage 2 normalises page sizes (~1024 rows) and writes data before metadata.
Historical outputs (`r<date>`) store run-end encoded `_iid` and computed `_recency` bounds with optional recency cells (6 h / 24 h ladder); current outputs (`rc`) store plain 16-byte `_iid` without `_recency`.
Every output preserves query answers at all admitted bases (`CompactionPreservesAnswers`).

## Cold-tier Parquet promotion and compartment-aligned runs

`rtdb-maintenance::compact::cold_tier` governs graduation from warm Arrow IPC to cold Parquet (`ColdTierPolicy`, `ColdTarget`, re-exporting canonical `rtdb_format::DataFormat`).
Level-0 and current (`rc`) runs always remain Arrow IPC at the warm page size, and historical (`r<date>`) runs stay warm in Arrow IPC until their newest recency bound ages strictly past `ColdTierPolicy::warm_window`.
When enabled, aged historical runs graduate to cold Parquet with a validated 128–256 MiB target file size and profile-selected Row Group granularity: `INDEXED_COLD_ROW_GROUP_ROWS` (16,384 rows) for indexed tables and `ARCHIVE_COLD_ROW_GROUP_ROWS` (65,536 rows) for append-heavy archive and series runs.
A Row Group ends earlier where its rows reach 4 MiB (`PAGE_BYTES`).
Compaction input reading (`merge/input_io.rs`) opens mixed Arrow IPC and Parquet inputs behind `rtdb_format::EventFile`, while Stage 2 normalization (`merge/layout.rs`) writes through sealed `EventFileWriter` (`ArrowFileWriter` vs `ParquetEventWriter`), sealing cold Parquet outputs under `rtdb_format::parquet::PARQUET_FILE` in `key_tables.rs` and offloading aged runs into immutable `ColdManifest` objects via `publish_cold_manifest_offload`.
The library's `MergeConfig` has no cold policy by default, and host `maintenance::merge_config` gives it the configured option, disabled by default.
A worker plans and writes with the policy of its own configuration, because a job request carries none, so nodes and workers need the same `domainStorage.coldTier`.
`DomainJobs::cold_promotion_now` uses an explicit override or the head's witnessed lower bound.
An analytical reader endpoint does not enable offload.
`plan_cold_graduation_jobs` offers bounded (`COLD_GRADUATION_REWRITES_PER_PLAN`) single-file `JobRank::ColdGraduation` rewrites for aged warm Arrow IPC historical (`r<date>`) runs carrying a `run_index`, stopping once the replacement cold Parquet output clears `run_index`.
`DomainJobs::cold_offload_requests` and `JobDispatcher::pass_at` then schedule per-table `JobKind::ColdOffload` work over aged compacted cold runs, call `publish_cold_manifest_offload` to seal and store the immutable `ColdManifest` under the job's publication keyring, and commit `JobReply::ColdOffloaded` via `JobWriter::publish_cold_offload`.
Offload carries each run's index sections on its descriptor and keeps a run that still owes a maintained key's section hot until its backfill lands; a manifest whose runs owe a later index's section gets them through `JobKind::ColdSections` (see `index.md`).

The live compactor observes the units on every final row in `merge/layout.rs`.
Only a Parquet output whose rows all name the same single unit qualifies for an isolated keyring.
`key_tables.rs` seals its data and metadata together under a scope derived from the unit and fresh data name.
Unattached rows, multiple units or changing owners force shared custody.
The clustering helpers do not establish which key sealed a file.

Offload charges the complete encoded singleton including the original descriptor before accepting a run.
The selection stops at 256 entries and skips candidates exceeding the remaining 512 KiB.
The ordered publication binds that manifest to the exact retiring inputs.
The erasure executor follows scoped successors and writes replacement Parquet files for surviving rows.
A detached row-group patch plan cannot change a committed archive.

## Owner record for the private Redacted format cut

The never-placed Arrow event validation changed in `acd189d5459d5be0bc0655a59c9dc5b7eb76e54f`.
A redacted row requires a nonempty valid slice and a position or authenticated origin.
The legacy redaction origin is SHA-256 over the ASCII domain `rtdb/legacy-redaction-origin/v1`, the descriptor's 32-byte input data SHA-256 and the zero-based input page and row ordinals as big-endian unsigned 64-bit integers.
The rewrite writes the result in the existing nullable event-origin column.
A merge with positioned and pre-R70 input layouts uses the same derivation for every retained legacy row that lacks an origin.
The mixed output stores both identity columns and makes `_event_position` nullable across every page of the file.
A null position requires an event origin and decodes as an absent position, with the original legacy ordering semantics.
Positioned rows retain their positions and any existing origin.
Later compactions recognize mixed files by the position field's nullability and retain their existing identities.
Readers predating mixed layouts refuse the nullable position field, so readers must support the mixed layout before workers publish it.
The retired `rtdb.error.v1.ErrorKind.ERROR_KIND_INCORRECT_UNIDENTIFIED_REDACTION` name and number 172 are reserved.
A positioned redaction can omit the entity key and origin columns.
Binaries from before the change reject files with those newly admitted redactions on follower reads, rollback, restore and worker reads.
The E0 deployment record for this cut is zero users and a clean reinstall at cutover.
The cut allocated no public wire numbers.
At `da19c298e53d64e416731350fad1e01349b4d042`, readers without table-wide row authority began projecting both already persisted and newly masked redactions to ordinary delete coverage across the serving routes.

## Hosted simulation observations

On the attached writer, `simulated_instants` submits two interleaved batches through the typed writer, with the supplied series id in a dedicated companion table.
`simulated_pack_through` requests an exact floor, refuses a clamp and reports the registered root after local maintenance.
Only the applied manifest counts and `simulated_instant_rows` after opening that database can evidence the physical reduction and the surviving committed origins.
The correction retains the bytes at 20 while changing its position, so restore must recover the earlier position as well as remove 50.
`InstantSeriesManifest::retained_samples` sorts selected block images by series, original version and signed start before matching the feed.
A sorted prefix and one match flag per image replace the second address tree.
Reverse edit traversal consumes the last matching Put once and preserves earlier equal Puts with their edit ordinals.
This matters because family capture and the typed erase judge preserve encounter order when emitting held copies.
For example, packing starts 20 and 40 from one commit with −10 from the next reverses their physical order.
Masking 20 at a later commit removes it from the read but leaves its earlier image available to the hold.
Closure removes the body and keeps the negative edit.
Neither equivalent replay nor a successful capture authorizes a retired witness or settles a disposal obligation.
Witness generation is sampled separately from the head.
`simulated_purge_answers` selects every ephemeral body for the database and reports the observed fence after the walk.
This is simulated custody loss, independent of logical erasure and payload disposal.
A lost tenure or cancelled await can leave ordered effects without an observation.

## Selection under repeated refusal

A serving seat owns three atomic ordinals, one each for compaction, sectioning and offload.
The passive dispatcher reserves only the phase it enters.
The worker receives the scheduling coordinate with its job root and reopens the catalog and ledger before building.
It never receives an authoritative file list from the scheduler.
Four concurrent tables remain the limit, one operation per table through publication.
A returned publication error drains the remaining finite plan and still reports failure.
A stuck operation still occupies its slot.

For N stable raw files or manifests a continuously eligible singleton gets the first slot within N consecutive stage reservations without counter wrap.
The ordinal advances before filtering, so changing eligibility elsewhere cannot consume that first slot.
Offload uses two turns per ordinal to separate a run from a failing companion.
Historical consolidation alternates the cost preference described above with nominations of complete contiguous windows over an N-2 turn cycle.
Current level splits retain the ordered prefix because moving a later file to a deeper level across retained files changes scan precedence on ties.
No scheduling change bypasses pruning, exclusive removal or a pending root publication.
Changes in raw position or length, a new seat and counter wrap restart the bound.
Repeated loss of the same reserved turn before a worker polls gives no attempt guarantee.
A durable journal of failed compaction jobs is unnecessary for safety because only applied publications change the catalog.
