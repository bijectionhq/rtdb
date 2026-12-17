# Compaction subsystem

Spec: [compaction.allium](../../spec/compaction.allium) · Lean namespace: `RTDB.Reclaim.Compaction` · Crates: `rtdb-maintenance`.

## Scope and invariants

`rtdb-maintenance` selects jobs via `available_jobs` in priority order: erasure rewrites first, then cap rewrites of indexed tables, standard L0/L1/Ln compactions, horizon rewrites, and remaining cap rewrites.
A single-stream database's explicit floor raise offers a complete-table horizon rewrite even if ordinary compaction would leave one or more live files untouched.
The pruning publication consumes every live file while the table has no unflushed writes and uses the existing answer-preserving horizon merge.
The catalog persists the resulting per-table horizon in its root and stops offering that rewrite once the horizon covers the raise.
Collection still has to settle the superseded copies and the log.
Ordinary compaction never picks an input admitted before the table's latest erase; erasure rewrites apply recorded erase masks and witness the latest erase.
Reads, frozen flushes and compaction use one event mask for direct unit closures.
The redaction retains any existing position or origin and its valid-time slice, and carries no put payload.
Earlier compactions that wrote closed-unit puts as deletes already discarded the distinction between an erased assertion and an ordinary delete.
The physical erasure planner evaluates deadlines and throttle standing from the keeper-witnessed lower bound for the catalog's owning database.
The maintenance worker reads wall time only for the separate projection of live index preparation leases.
Compaction rewrites a legacy closed assertion with neither position nor origin using a content-derived origin.
The origin is stable across attempts over the same file and persists through later rewrites.
The input remains subject to ordinary catalog admission and physical retirement, and deadline standing uses the projected completion of outstanding rewrites.
Horizon rewrites drop versions fully superseded strictly before the safe time horizon, which stays at or below live pins and the history floor.
An exact cut at the horizon can still see a version superseded later at the same time.
The rewrite keeps erase markers until all older inputs have been rewritten.
Row removal settles deadlines before history collection, which reclaims superseded versions and preserves the settled head's deadline roots.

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
The normal complete-input horizon gate, ledger checks, catalog publication and independent lineage collection still apply.

## Layout and representation independence

Stage 1 merges input pages by ascending IID and descending system time with bitemporal resolution under bounded memory and sealed disk spill; Stage 2 normalises page sizes (~1024 rows) and writes data before metadata.
Historical outputs (`r<date>`) store run-end encoded `_iid` and computed `_recency` bounds with optional recency cells (6 h / 24 h ladder); current outputs (`rc`) store plain 16-byte `_iid` without `_recency`.
Every output preserves query answers at all admitted bases (`CompactionPreservesAnswers`).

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
