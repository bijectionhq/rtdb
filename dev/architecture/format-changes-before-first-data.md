# Proposal: one format break before the first data

**This is a proposal. Only row 23 is built, and the owner decides each row.**
It was written on 2026-12-23 from the source, the other proposals and one question to each lane that owns a format.
Nothing was compiled, run or measured for it, and every size is an estimate.

- **Asked:** admission by name (row 1), and one break of the stored formats with the removals and the small repairs. The other questions stand in the table below.
- **It costs** one reset: every test database is deleted and made again, on one day, together with the pin of Bijection.
- **It saves** the same reset later, when it would close every database with data. After row 1 a field that only adds something closes none.
- **It makes sense until** the first database with real data. After that day no row is worth a reset, and row 1 needs none.

## The questions for the owner, in the order in which they have to be answered

| | Question | Recommendation |
|---|---|---|
| 1 | Is there a break at all, with admission by name first (row 1)? | yes |
| 2 | The removals and the small repairs, which need no choice (second table) | yes, all in the one break |
| 3 | Encryption of the digests in heads and roots (row 9) | yes, if anybody except nodes of the same installation may ever read heads or roots; otherwise no |
| 4 | May a node read the clock policy of its cell's pools without Control (row 23)? | built as yes, open to a veto: Control writes a copy where nodes read already, so no grant is added ([control outage](control-outage-proposal.md), part A) |
| 5 | The repaired descendants in the record of a lost erase mark (row 20) | yes, if the proposal in [control plane](control-plane.md) is accepted |
| 6 | Labels of erases (rows 10 and 11) | yes, but after row 1, and not as a reason to wait |
| 7 | May the counts of single rows leave the head, and a text index have a build state (row 24)? One question for both | yes, if it is ready in time; it does not depend on the break |
| 8 | Row commitments for audits (row 13) | only if somebody needs proofs offline |
| 9 | What a reader of labels may learn from positions (last section). It closes no database, but its date is the same | give the event key a served form before the first reader of labels has data; leave the feed positions |

The break holds only what a name cannot repair later: removed forms, bytes with a new meaning, and what must never have been written in clear text.
A field that only adds something can come later, for no reset.

## Row 1: admission by name

**Today.** The id of a family is the digest of its message file and of every file that it imports (`rust/crates/fold-persisted/build.rs`).
A database admits the ids, and a build opens it only if it has the same ones.
So one new optional field closes every database that admitted a family whose file imports it, and even a renamed field does.
[The schema proposal](schema-admission-proposal.md) lists 63 such commits for the transaction batch in one week.

**Proposed.** A family has a name and a generation that a person writes. The first generation keeps the id of today, and a later one has the digest of name and generation as its id.
The digest of the message files stays, but as a check: a table in the repository pins it for each family, and a test fails when a file changes without a decision.
The decision is one of three.

| Change of the message | What the author does | Databases that exist |
|---|---|---|
| A name or a comment | pins the new digest | open, and older builds open them too |
| A new optional field whose absence means what the record says today | pins the new digest, and gives the field a **feature name**, for example `rtdb.fold.TxBatch/ended-by-table` | open; older builds refuse them from the first use on |
| A field that is removed, required, or means something else | raises the generation | refused, as today |

- A feature name is admitted like a lazy family (`SchemaInventory::add_lazy`): the first write that uses it appends its admission before it.
  An older build does not know the name and refuses the database as `BehindSchema`, so it never skips a field that it cannot read, and never writes a record again without it.
- The stored shape of `SchemaAdmitted` and of a framed value does not change, and the ids of today need not change either: a build only compares them.
  So each family keeps today's digest as the id of its first generation, and row 1 closes no database. It can land before the break ([the plan](format-break-plan.md)).
- Who may enable a name during an upgrade is the rest of the schema proposal, and it can follow later without a reset.
- **The danger is a wrong decision:** a field that is pinned as harmless and is not. Today nobody can make that mistake.
  The test must therefore print the field and ask for a feature name, and only a change of names or comments may pin without one.

Size: small to medium. It changes `build.rs` of `rtdb-fold-persisted`, the ids of the other families, the pinned table that exists for the families of an open (`placed-only-descriptors-frozen.json`), one new test, and the path by which a write admits a feature.
Everything else on this page depends on it.

## The changes

"Later" says what the change costs once databases exist and row 1 is built.

The numbers are names and not an order.

### What the owner chooses

| # | Change | What it repairs | Size | What depends on it | Later | Recommendation |
|---|---|---|---|---|---|---|
| 1 | Admission by name | the next field closes every database | small to medium | every family | the same: it keeps today's ids and needs no reset | **in, first** |
| 9 | Audience digest and owed erases encrypted in heads and roots | the digests have no salt, so a reader of the bucket can check a guessed audience or a guessed unit. `EndedAccess` has the same weakness with the database id as its only salt | medium to large: one more key for the storage domain | head frame, durable roots, region recovery, every reader of a root | an ended head is never written again and keeps the old form | **the owner's answer above** |
| 23 | A copy of each pool's registered clock policy, written by Control, that nodes may read ([control outage](control-outage-proposal.md), part A) | a node cannot start while Control is down, because only Control may read the policy (`CellControlOnly`). If all nodes of a pool restart then, the pool is down | small: one new record family in a class that nodes read already, no new grant | node start, control records | a new record beside the others: no reset, and a node that finds none asks Control | **built** outside the break; the owner can veto it |
| 20 | The record of a lost erase mark names the repaired descendants, each with the version of its erase | a descendant cannot refuse by itself after a ledger was lost ([control plane](control-plane.md)) | medium | lineage records, the published erase call | a new record format | **in, if the owner accepts that proposal** |
| 10 | `ended_by_table` in the transaction record, and a column of the batch row | a reader of labels is told of an erase in another table of the same commit ([erase labels](erase-labels-proposal.md), part 1) | medium | `rtdb-tx`, `rtdb-fold-persisted`, both judges of an erase | a feature name | **in if the break waits for nothing**, otherwise later |
| 11 | Labels in the mark of an erased sample | every reader of labels of a table is told when any sample in it goes (part 3). The mark names no place and could name no label either, since each can name a person | small to medium | instant series, both feeds | a feature name | as row 10 |
| 24 | A head without the counts of each text row, a build state for each text index, and the records of its build | the head holds about 4 KiB for each indexed row, and a text index on a full table is refused ([text counts](text-count-build-proposal.md), steps 1 and 2) | large, twice | `rtdb-fold-persisted`, `rtdb-text-epochs`, `rtdb-tx`, maintenance | a feature name | as row 10 |
| 25 | A cold run says at which history floor it was pruned, and a publication brings an archived run back among the live files ([archive and floor](archive-floor-proposal.md)) | after a raise of the history floor some runs stay hot for ever, and an archived one keeps its old versions for ever | small, then medium | `rtdb-catalog`, `rtdb-fold-persisted`, maintenance | a new manifest version and a feature name | **in** for the first half; the second as row 10 |
| 13 | Row commitments for audits | no commitment binds a row as it stands after a write ([audited reads](read-audit-proposal.md), part b) | large | log, writer, SQL writes, client verifier | a feature name, two releases | **out**, unless proofs are wanted |

### What goes into the break without a further question

| # | Change | What it repairs | Size | What depends on it | Later | Recommendation |
|---|---|---|---|---|---|---|
| 2 | Old forms with no writer: `LossStage` (always `Decided`), `HeldEnrollment::Legacy`, `EnrollmentCutover::IndexedThrough`, the head annex forms before the current one | read arms that no test database needs; the old annex also holds the principal and retry key of a suspension in clear text | small | control records, head decoder | a reset or arms for ever | **in** |
| 3 | Page directories `RTDBDIR1` and `RTDBDIR2`, and the run index `RTDBIDX1` | two old forms that are still read. `write_slot_overlay` still writes `RTDBIDX1` for a file without membership blocks, so that writer has to change first | small, the index medium | `rtdb-format` | a rewrite of files | **in**, after a check of every writer |
| 22 | Arrow metadata without a page directory, and a file descriptor without the length of its metadata | an old form that is still read. Without the length a read does not ask for the page directory, so it checks no page digest and cannot tell that the file has more pages than leaves. A merge already refuses such a file, so a database that holds one can never compact it | small: the length becomes required in the descriptor and in the page reader | `rtdb-catalog`, page reader, scans, point reads, merge, erase patch | a rewrite of files, which today's merge refuses | **in**, with row 3, after a check that every writer gives the length |
| 4 | Leftovers of the placed runtime | see below | small to medium | transaction record, catalog | a reset | **in**, only what no table with `_place` uses |
| 5 | `ErasedAddress` in the action enum of the embedded snapshot | no engine stores this action any more, but the snapshot stores actions by their place in the enum, so the arm stays in every match | small | `rtdb-typed`, `rtdb-typed-memory`, conformance | a new snapshot format | **in**, and store actions by a written number from then on |
| 6 | `LossRecord` gets the pool that holds the End of the lost database | when the successor is lost too, nobody finds that head | small | `rtdb-cell-records` | an optional field for ever | **in** |
| 7 | `EndedDatabase.{at, access}` and `DropRecord.admitted_at_micros` become required | they are optional only for records of earlier builds, and with them go the cases that tell an end to no grant | small | control records, lifecycle answers | not possible | **in** |
| 8 | `cancelled_deadlines` of a receipt gets a bound and the number left out | a transaction that drops a table stores the row key of every deadline of that table in its receipt, without a bound of its own | small | receipts, native and typed answers | a feature name | **in** |
| 17 | Spatial recipe v3 | a cell that is missed, and the box of a short arc | the fix is written on a held branch | spatial sections | three steps and two recipes at once ([recipe](spatial-recipe-proposal.md)) | **in**: with no archive its only cost is this reset |
| 18 | A suspension names the drop or rebuild that relies on it (`Service::Suspended.relied_on`) | an operator cannot read which order ended a database, and the alert about a Drop that stopped (`rtdb_drop_unfinished_total`) cannot name who ordered it: the order is stored only with the End | small | head annex | a new annex form | **in** |
| 21 | Time bounds of a page leaf in whole microseconds and not in floating-point seconds | the reader widens each bound to be safe | small | `rtdb-format`, page reader, scans, merge | both forms are read for ever | **in**, though today's rounding is safe |

### What stays out

| # | Change | What it repairs | Size | What depends on it | Later | Recommendation |
|---|---|---|---|---|---|---|
| 12 | Labels of an inherited erase in the ledger | a restart that some readers of a fork do not need | medium | erase ledger | a feature name | **out**: the label would outlive its erase |
| 14 | Bytes of an audited row (part c) | different values share bytes | small | client verifier | nothing until the first audited file is written | **out**, but before that file |
| 15 | `permit_digest` of a native or SQL erase | the field is always empty there | small | the request, which the record keeps, so a filled value makes a retry another request | a new meaning under a feature name | **out**: remove nothing, fill nothing until an audit asks for it |
| 16 | Page count and page digests in the metadata of cold files | a reader cannot tell that the last pages are missing from this file alone | medium | compaction, `rtdb-format` | a new file form beside the old one | **in only if somebody has time**; files can carry both forms |
| 19 | What a rebuild of fences keeps: the replaced lineage and the operator's statement | a declared loss that no stamp can close | medium | control records | a new record | **out** until the owner takes the open decision in [control plane](control-plane.md) |
| 26 | Evidence of kept counts in the entry of an erase | the totals with `keeps_erased` of a fork stay too low for ever where the purge emptied the images, or a compaction left the row out, before the fork recorded the erase | medium: about 170 bytes for each erased row with one plain total | erase ledger, erasure job, mask records of forks | an optional field under a feature name, but an erase recorded before it never gets the evidence | **out**: it is one line for each erased row with its place in clear, where the entry holds only keyed digests, and it outlives the deadline of the erase. `keeps_erased` stays the lower bound that `spec/index.allium` states |
| 27 | The version since which a table outside `app` and `sys` has each column and type | `SELECT *` at an older cut shows a column that a later write added; typed tables take theirs from the definition | medium: one entry for each change of a column's type | table catalog pages (`SchemaPage`), flush, merge, restore, fork | an optional field under a feature name; the columns that exist then have no version and stay as they are | **out**: it only adds, so it needs no reset |

Rows 2, 3, 6, 7, 16 and 18 to 23 are not families with a schema id.
They have a format number or refuse unknown fields, so row 1 does not make them free later.

**The same date settles one constant.** `LAPSES_COUNT_AS_ERASURE_EVERYWHERE` is `false` only because an older server may still be in the pool.
After a reset with no older server it can become `true`.
A suspended database then settles its lapsed turns, and a later erase does not wait for the resume.

### Row 4: what is a leftover and what is not

A table with `_place` in its key is in use. `placed_by_key_place`, `DeletePlaced` and `ErasePlaced` belong to it and stay.
These are leftovers. A decoder reads each of them today only to refuse it:

| Where | What goes |
|---|---|
| `outcome.proto`, `Effect` | `anchor` (12), `marker` (13), `closure` (14) |
| `outcome.proto`, the record | `text_erase` (10), `row_addresses` (11) |
| `rtdb-tx` | the receipt namespaces of anchors and hold copies, and the section name `rtdb.fold.AnchorAttempts` |
| `rtdb-fold-persisted`, `catalog/placed.rs` | the retired admission names and `DbHead::placed`, together |
| the top page of the catalog | the two retired formats, the two retired slots after the frontier, the anchor table reference, `extension_refs`, and the second field of the version line, which must equal the database id |
| `registers.proto`, the kept count | `origin_shard` (8), `origin_version` |
| the log | `FrameHeader::Extension` and `Record::Extension`, if the lanes of these crates agree |

With new databases no old record can meet a decoder, so the refusal by hand can go, and an unknown family or field is refused in the general way.
The anchor place in a request is no leftover: a native client names it, and a recorded request stores it.
The owner corrections go too: `TextEpochsSnapshot` 8 and 9, `ErasureSnapshot` 6 (`settled_corrections`) and the record `TextSamplePublished`.
Their writers came on 2026-12-10, and the last callers in production went on 2026-12-13 (`5dc3964398`, `e0e7935039`, `a84d5fbc74`), so no database of a supported format, the first of which is `db9b5d302f`, holds them.
This is from the history and by reading; nothing was run.
They wait for the reset, because a changed proto changes the descriptor digest that every root admits.
With them go the partials in `text_epochs.rs`, `text_sample.rs`, `OwnerPartial` in `rtdb-text-epochs`, the partial branches in `rtdb-tx` (`text_erase.rs`, `index_derive.rs`, `typed/derive.rs`), and the shell rules `partials-sum` and `kept-settlement`.
A `PlaceEpochs` without source records comes only from a stored owner partial or a stored `TextSamplePublished`, and nothing in production writes either, so its sources can become a plain field.
A restored image keeps its sources and loses only its clock.
`unbacked`, `retire_unbacked` and `with_restored_successor` serve that case and stay.

## The order

1. The owner answers the questions above, in their order. The first two are enough to start.
2. Row 1, with the generations of today's families all at 1.
3. The removals: rows 2 to 5 and 22.
4. The repairs: rows 6 to 8, 17, 18 and 21, and rows 9, 20 and 23 if they are wanted.
5. Rows 10, 11, 24 and 25, if they are ready. The break does not wait for them.
6. The pinned digests, `tools/crate-graph/persisted-names.json` and the golden bytes are made again once, at the end.
7. One entry in the release notes, one build, one reset.

Row 1 lands on `main` first and closes nothing. All that closes a database is written on a branch and lands in one push, so there is one moment at which old databases stop opening.
[The plan of the break](format-break-plan.md) says which lane does what, what depends on what, and how an old database is refused.

## What "reset" means

It means new databases. Nothing is migrated.

- **A cell of the test installations:** stop its pools, delete the heads, the segments, the stored data and the register entries of its databases, and create the databases again. Then start the new build.
- **Keepers stay as they are** if the break changes no Logkeeper format. If a Logkeeper pin with a new format is due, take it in the same reset, because that one needs fresh media for every keeper ([the release guide](../../rust/release/README.adoc)).
- **Control records of row 2, 6 and 7** are in the registers of the cell and not of one database. The cell's registers are therefore emptied, and the configuration that Terraform holds is applied again.
- **Snapshots of the embedded engine** are deleted. An older one is refused by its format number, and the tests that store one make it again.
- **Certified images, backups and forks** of the old databases do not open either.
- **Retry keys, receipts and feed cursors** that a client kept belong to the old databases. The client has to drop them.
- Bijection moves its pin and starts from new databases on the same day.

Before the reset, list the databases of each cell and ask their owners once. This page does not know which test databases exist.

## What a reader of labels learns from positions

This belongs on the page because clients keep these numbers.
None of it is a stored format of the server, so none of it closes a database.

**The ordinal in the event key.**
`ChangeWriterReceipt.event_key` holds the ordinal of the change in its commit in bytes 1 to 8, in plain form (`change_event_key`).
A reader who may see one change of a commit reads from it how many changes came before, hidden ones included.
The message calls the key opaque, so no client may depend on these bytes.

- **Form:** the stored key stays. For a reader with labels the server replaces the ordinal by the number of that change among the changes of the commit that the reader may see, and signs or resolves it when it comes back in a cursor.
- **Cost:** a cursor inside a commit needs the visible changes of that commit counted again. An erase between two pages can change that count, so the cursor also needs the digest of the key, which stays the same, and the server looks for the digest and not for the number.
- **Embedded engine:** `ChangeReceipt.ordinal` counts the hidden changes too and needs the same rule.
- **Recommendation:** build it before the first reader of labels has data. It is medium in size, and later it breaks the cursors that clients hold.

**The feed positions.**
Pages, heartbeats and receipts of the typed feed state positions of the log.
A reader of labels sees from their gaps how many commits it was not shown.
SQL gives such a reader scoped numbers instead: the count of the batches that concern its labels (`projected_basis`, `scoped_number`).

- **Form:** the same scoped numbers in `after`, `through`, the commit of each event, and in the receipts, holds and wakes of a caller with labels.
- **Cost:** large. A sealed page names the frame of the log, and a seal cannot hide the position that it proves. A caller also compares the position of its own write with the feed, so all surfaces have to change together.
- **Recommendation:** leave it. Say in the contract that a reader of labels learns how many commits there were. If that is ever not acceptable, add scoped cursors as a second mode; new wire fields close no database.

## What was not found

- No lane named a change of the log frame, of epochs or of lineage that is wanted and not built.
- No lane named a change of the section cursors or read tokens.
- Every row comes from reading. The lanes that own the formats named them, and nobody has tried a build without the leftovers.
