# Proposal: one format break before the first data

**This is a proposal. Of its rows only row 23 is built, and the owner decides each row.**
Three stored records outside its rows have changed already ([below](#what-has-landed-already)).
It was written on 2026-12-23 from the source, the other proposals and one question to each lane that owns a format.
Nothing was compiled, run or measured for it, and every size is an estimate.

- **Asked:** admission by name (row 1), and one break of the stored formats with the removals and the small repairs. The other questions stand in the table below.
- **It costs** one reset: every test database is deleted and made again, on one day, together with the pin of Bijection.
- **It saves** the same reset later, when it would close every database with data. After row 1 a field that only adds something closes none.
- **It makes sense until** the first database with real data. After that day no row is worth a reset, and row 1 needs none.

## What has landed already

`0fd24b69b9` moved three records to format 3, with the number of items in front of each list. An earlier format is refused, and nothing converts it.

| Record | What changed | What would happen without the refusal at the opening |
|---|---|---|
| The list of the forks of a database (`lineage`, `custody.rs`) | the page ends with a counted list of forks | A new fork, the close of old fork cuts and every erase in its fork family would be refused with `rtdb/lineage-manifest-format` |
| The index of archived log (`reclaim-ledger`, `seal_archive.rs`) | `RTDB-SEAL-INDEX` 3, a counted list of packs | Each read of the index would be refused with `rtdb/seal-index-format`. A writer that owes a pack and every collection read it, so an erase would not end |
| The custody of a staged payload (`reclaim-ledger`, `staged_payload.rs`) | the number of units has eight bytes in place of four, and units out of order are refused | Where such a record is left, no writer would start and no disposal would end, with `rtdb/staged-payload-format` |

**An existing database is refused when it opens.** The fold encoder was 8 with this change and is 23 now, and every root of an earlier build names a lower one, so the answer is `rtdb/fold-encoder` and the head stays as it is ([version fence](version-fence.md#the-fence-at-the-opening)).
This also closes a database that never forked, never archived log and has no staged payload open. To tell it apart, each opening would have to read all three kinds of record, and there is no production data to save.
Databases that a build before `3872593b5c` wrote were refused already, because that commit had advanced the encoder an hour before these records changed.
All need the reset that this page asks for: let each open erase end under the old build, take its receipt, and start from new databases. The release notes say the same.
This comes from reading. Nobody opened an old database with the new build.

**The census of a database.** The totals of a census are kept for each table, by its keyed id, and no longer for the groups of a declared register.

| Record | What changed | What would happen without the refusal at the opening |
|---|---|---|
| The aggregate of a census (`rtdb.fold.CensusAggregate`), in the live rows, in a filtered birth and in each census root | one entry for each table with a live row, in place of a declaration and its groups | The totals of an earlier root would be read as those of no table |
| The register of the census (`rtdb.fold.CensusFoldSnapshot`) | the history of declarations is gone, and `filtered_birth` and `persisted` have the numbers 1 and 2 | The persisted pages of an earlier root would not be found |
| The edit of the register (`rtdb.fold.CensusRegisterEdit`) | gone | A log that holds one is refused as an unknown section |

**Later changes to the persisted fold.**
The following changes supersede the filtered birth entry above and change the identities checked at an ordinary open.
Reset databases written with the previous forms.

| Record | Change | What the previous form could contain |
|---|---|---|
| `CensusFoldSnapshot` (`fed3e8e9556`) | Only persisted pages remain at field 2 | A filtered fork's birth totals at field 1 |
| `RestoreEntry` and `LineageSnapshot` (`fed3e8e9556`) | Removed the kept child, the names and their count | A restore that retained a named fork |
| `ErasureSnapshot` (`fc67ca8a07e`) | Reserved fields 7 and 9 | Copies held for an erase and their count |
| `BranchTableEntry` (`bf8485cc5d9`) | Writes primary key columns at field 20 and drops staged side indexes at field 15 | An index declaration awaiting activation |
| Ordinary admission inventory (`1792720c188`) | Removed `GenerationFloorSection` with the switch to opaque scope keys | A wrapping generation floor that the new inventory cannot admit |

**The versions of tables.** Dependency domains are gone, and each table has a version that no definition asks for.

| Record | What changed | What would happen without the refusal at the opening |
|---|---|---|
| The history of versions (`rtdb.fold.TableVersionHistory`, before `StructuralEpochHistory`), in the head and in a filtered birth | each cut holds the version of each table by name, in place of an epoch for each domain and 64 buckets | A table that was written would answer version 0, so an expectation of 0 would hold for it |
| A table's definition (`rtdb.tx.TypedTableDef`) | it names no domain | A domain that was declared would be passed over |

The root format is 26, the page format 39 and the census snapshot format 5, so an earlier root is refused by its format.

**Pages of events.** Two later changes of a page's bytes need the reset too. The opening does not tell such a page.

- A page that a build before `a4255c9082` wrote can hold bytes under a null. A read or an erase that meets such a page is refused with the name of the file.
- A page that a build before the area `patch_room` wrote has no bitmap for the evidence of its events where no event lacks it. An erase that needs that room is refused as `rtdb.format/patched-page-outgrown`, counts `rtdb_patch_outgrown_total` with the name of the file, and waits.

A later change raised the fold encoder to 9. Some fields of these records could not say that they were missing, so a field that was lost was read as zero or as false.

| Record | What changed | What a lost field did before |
|---|---|---|
| The erasure snapshot (`rtdb.fold.ErasureSnapshot`): `SettledEvent`, `SettledCorrection`, `HeldCopies` | each field has presence and is required | A settled event without its time was one from 1970, so the next compaction forgot it and the event could settle twice |
| The fence floors (`rtdb.fold.FenceFloors`) and the fence edits (`rtdb.fold.FenceEdits`), with the enrollment tags | the epoch and the generation of an issuer, `enrolled`, `active_enrollment` and `ledger_stamp` have presence and are required | An issuer without its epoch was one from before the register was rebuilt, and an active enrollment became an inactive one |

The changes below raised the fold encoder to 15, for the same reason. Encoder 16 came with spatial recipe v3, and encoder 17 when each publication came to say which erases its files were masked under. Encoder 18 came when the box of a spatial cell counted the rounding of its sides. Encoder 19 came when the summary of a cold manifest came to state each of its bounds, encoder 20 when a grouped expiry and a custody dependency came to state each field, encoder 21 when every other stored record did, encoder 22 when the stored type of a column came to follow from its own cells, and encoder 23 when a series block lost its room for nulls and for a mask of its own.

| Record | What changed | What a lost field did before |
|---|---|---|
| The binding of a unit in a stored submit (`rtdb.tx.Mutation.BindingRef`) | `must_exist` and `attach_only` are always written and are required | A row that asked for a live binding made a new one, and a unit that was only to be attached was adopted |
| The removal of history in a stored submit (`rtdb.tx.Mutation.Retract`) | `from` and `to` have the numbers 7 and 8 and are required; `unbounded` says that there is no limit | A replay removed the whole history of the row on that side |
| The erase in a stored submit (`rtdb.tx.Mutation.EraseUnits`) | `hold` is an arm of the required choice `spared`; `no_hold` says that there is none | A replay erased without the copies that the hold asks for |
| The delete in a stored transaction (`rtdb.tx.Write.Delete`) | the required choice `valid` in place of `all_valid_time` and an optional interval | A delete of a past interval, or of the whole row, ended the row from the commit on |
| A valid time (`rtdb.tx.TypedValidTime`) | `to` is an arm of the required choice `end`; `unbounded` says that there is none | A row that ended was valid for ever |
| The removal of samples in a series (`InstantSeriesEdit.Span`, `instant_series.proto`) | `from_micros` has presence and is required, and `to_micros` is an arm of the required choice `end` | Every later sample of the series was removed |
| The valid time in a stored request (`rtdb.tx.ValidTime` of `RequestRow` and `RowEffect.Delete`, `DeletePlaced`) | it is always written and is required; `from_commit` says that none was asked for | A put or a delete of a named interval ran from the commit on |
| A table's definition (`rtdb.tx.TypedTableDef`) | `placed_by_key_place` is always written and is required | Rows were looked for in the wrong place |
| The label column in a table's definition (`rtdb.tx.TypedTableDef`) | it is an arm of the required choice `visible_by`; `none_named` says that there is none | Every reader saw the rows of the table |
| A total in a definition (`rtdb.tx.TypedIndexDef.Total`) | the bound is an arm of the required choice `limit`; `keeps_erased`, `overflow`, `on_expire` and the bound's `max` are always written and are required | The total had no bound, and an erase took its part out of kept sums |
| The version guard of a stored request (`rtdb.tx.Guard.Version`) | `valid_at` says a time or `transaction_time` and is required | The guard looked at the row at the time of the transaction and let through what it was set against |
| The range that a guard or a constraint counts (`rtdb.tx.CountRange`, `rtdb.fold.CountRangeEntry`) | `lower` and `upper` say a key or `unbounded`, `valid_at` as above, and all three are required | Another range was counted, at another time |
| A grouped constraint (`rtdb.tx.GroupedCount`, `rtdb.fold.GroupedCountEntry`) | `width` says a prefix or `whole_value` in place of `prefix_bytes`, `valid_at` as above, and both are required | The rows of one prefix were counted in many groups, so more of them were let in |
| The index of the cold archives (`rtdb.fold.ColdArchiveIndex`), encoder 19 | the times, the counts and the two versions of each summary, and the generation of each section, have presence and are required | A summary without its newest version was one that ends at version zero, so every read passed over its runs |
| The grouped expiries (`rtdb.fold.GroupedExpiryCarries`), encoder 20 | every field that is written has presence and is required | A grouped expiry without its time was one from 1970, so a total at an earlier time counted it and the next compaction dropped it |
| The series (`rtdb.fold.InstantSeriesManifest`, `InstantSeriesDelta`, `InstantSeriesEdit`), the structural epochs (now the table versions), the owner counters, the text records, and in `rtdb.tx` the event of a kept total, the refusal of a full bound and the scale of a decimal, encoder 21 | each field whose zero, false or empty value means something has presence and is required. A partitioned domain states no whole epoch, and a changed whole domain no buckets | A manifest without its retained floor claimed the whole history, a change of the epochs without its erase flag left a reader with rows that an erase took, and a decimal without its scale was another number |
| A derived file of a publication (`rtdb.format.trie.ArtefactRecord`), encoder 21 | `scope` is written and required | A file of a group without it was looked for under one trie |
| The columns of a page of puts, encoder 22 | each is typed by its own cells: null where it holds only nulls, and nullable only where it holds one | A column of nulls was stored as null or as the type that the query declared, by whether the column beside it began with a null, and a later write of another type then made it a union or not |
| The trie key of a file (`trie_key` of a publication, and the name in the catalog), encoder 22 | `-s<ordinal>` stands before the epoch when it is not zero, and is part of the file's position | A second file of one date and slot had the position of the first, so no reader could open the table after both were live |
| The lists of the register snapshots (`rtdb.fold.LineageSnapshot`, `RetentionSnapshot`, `ErasureSnapshot`), of the fence floors (`FenceFloors`) and of an inherited erase (`LineageMask`, `MaskedSubjectEntry`), encoder 22 | the number of its entries stands beside each list whose loss leaves a duty undone or gives a right, and is required | A list that got lost was an empty one: no hold, no pin, no open erase, no fence, no fork cap, and a version that an erase had named stayed readable |
| The lists of a transaction in the log (`rtdb.tx.TypedRow`, `Write.Delete`, `Write.Erase`, `Effect.Delete`, `DeletePlaced`, `EraseVersions`, `FamilyErase`, `TransactionRecord`), encoder 22 | the number of its entries stands beside the units, versions, expiry entries and ended labels, and is required; `part` and `more` of `FamilyErase` are always written | A row without its units, or an erase without its versions, was left out by every later erase, and a part that lost `more` settled the erase |
| A table's definition in the fold (`rtdb.fold.BranchTableEntry`), encoder 22 | the label column is an arm of the required choice `visible_by`; `none_named` says that there is none. The constraints are counted | Every reader saw the rows of a table that had lost its label column, and a lost constraint bound nobody |
| The erase marks of the series (`rtdb.fold.InstantSeriesManifest.erased`), encoder 22 | they are counted | A feed did not tell its reader that samples had gone |
| A series block in a head (`RTDBTS04`, 35 bytes of header), encoder 23 | the header has no byte for a mask of the block, and a column no mask of nulls. A block of `RTDBTS03` is refused by name | Nothing was lost: no writer filled either place, and the head refused a block that did |

Four records of the cell name the fence of a suspension by its version too, and two name the end of a declared loss by it, since the versions of an imported database are not its log positions. The new field is required, and nothing converts an earlier record. A cell is made anew for the move of Bijection, so none should meet one.

| Record | What changed | What an operator sees if an earlier record is left |
|---|---|---|
| The annex of a head (`rtdb/head-annex/v11`), the record frame (`RTE` and `RTZ`, tag 5), the evidence of an End or a suspension and the retirement of an unborn database (`log`, `history`) | one annex of at most 4096 bytes, a masking byte in the frame, evidence named by its digest under `registers/rtdb/keepers/`, and RTDB's own tombstone at the head key. Logkeeper writes log format 35. The root object has layout 24 and its frame format 3 | Nothing of an earlier build opens. Every head, segment and annex record is refused, so a cell needs a reset |
| The standing in the annex of a head (`log`, `cell-records`) | `rtdb/standing/v5`: a cut of a suspension has `cut_version`, the kept seals are named by digest, `unbound` says that a birth was not published yet, and each byte field is one Base64 text. A Move and each record that holds one of these values write the same form | A head that was ever suspended, resumed, moved or quarantined, or that ended, refuses `Suspend`, `Resume`, `Drop`, `Restore`, a census and each wake with `rtdb.directory/format-unsupported`. A head without a standing of its own opens |
| The drop order of a database (`DropRecord`, with the statement of its owner) | `basis` in place of `holds`, and a `coverage` in place of the decision about holds | The disposal of that database stops with an error on each attempt. An order that cannot be read is never taken for no order |
| The drop order of a database (`DropRecord`) | `counters`: whether the owed owner counters are given up, and how many were lost | The disposal of a database that was dropped before stops with an error on each attempt |
| The receipt of a lifecycle order | the kept seals with their frames, and no `resumed_position` | A repeat of that `Suspend`, `Resume` or `Drop` is refused with an error, and nothing is ordered again |
| The record of a declared loss in the End's annex (`log`, `cell`) | `start_version` beside the position where the successor starts | The collector refuses the lost log with an error on each pass, and everything of it stays |
| What a declared loss lost (`collection/lost-cut`, before `collection/loss-holds`) | The successor, the end in both numbers and the lost pins, in place of a decision about holds | Each pass over a lost database records it anew. The old record is never read and never deleted |
| The retention holds that an ended database left (`lineage/<ended>/unconfirmed-holds`, `unconfirmed_holds.rs`) | new, format 1: whether a caller may have been told, whether the retention authority decided, and each hold with the digests of its units | A database that an earlier build ended has no such record. Its closed mark without a record gates every write of its descendants until the retention authority decides |
| The last word on an erase of an ended issuer (`erase-unproven/<domain>/<issuer>/<position>`, `unproven.rs`), beside the published receipt at `erase-receipt/<domain>/<issuer>/<position>`, which outlives its issuer in the same way and says `GivenUp` where this record stands. That register holds `{owed, receipt, late}` now: the count of the roots that relatives owed, the receipt or its state, and who owed one after it was given up | new, format 1: the erase's cut, its times, its operations, what it took from the holds, and each line of the receipt that has no proof | The status of that erase fails with an error. Nothing is deleted by that |
| The fence slot of a family (`lineage/<family>/fork-fence`, `fork_fence.rs`) | format 7: the publication of a retention hold's erase names the units of the hold (`HeldUnits::AllFor`), and one without them is refused. `closed` names the ended databases of the family that place nothing any more | Every write of a fork, and every hold and restore of the family, fails with an error |
| The evidence of a terminal seal or a split (`TerminalSealEvidenceRecord`, also in the annex of the ended head) | the cut by its version (`cut_version`), and the kept seal with the frame at the cut. The digest is `rtdb/terminal-seal-evidence/v3` | A database that an earlier build ended this way answers neither its receipt nor a fork, and a repeat of the order is refused. Nothing is deleted by that |
| The lineage register of a database (`lineage`, `lineage.rs`), and the entries of its child index | format 10, bytes of a fixed form in place of JSON (`lineage/body/stored.rs`): `born_on` says which root's rows the database was born with, or that it had none, and which catalog it borrows. A root has its owner, position and digest | Every fork, disposal, collection and erase in the family of that database is refused with `rtdb/lineage-manifest-format` |

Five changes moved identities after the pins of 2026-12-23: a new value in the release of a staged publication, a new value in the transaction batch, the marks of erased samples in the manifest of the instant series, the forms of the instant series that no build wrote, and a field that left the publication of a catalog. The identity of a family covers every file that its own file imports, so the last one moves 16 families.

| Record | What changed | What an operator sees with a database of an earlier build |
|---|---|---|
| The transaction batch, the fold and the deadline index, encoder 24 | A wakeup enrollment, its lanes and its retirements are gone, a [change interest](control-plane.md#declared-change-interests-r73) stands in their place, and a signed row address has no coordinate of a declared column | An older database is refused by name when it opens. Reset it |
| The marks of erased samples in the manifest of the instant series (`instant_series.proto`, `ErasedTable`) | `spans` in place of `erased_at`: every erase above the feed's floor in place of the newest | The database is refused when it opens, because the identity of the family moved. The new identity is not pinned yet |
| Forms of the instant series that no build wrote (`rtdb.fold.InstantSeriesManifest`, `BlockEntry.object_key` (2); `rtdb.fold.InstantSeriesDelta`, `register_table` (1), `append_block` (2), `retract_block` (3) and `compact_through` (4)) | deleted, and their numbers and names are reserved. They were series blocks in the object store, a table registered alone and a floor raised by a log entry. No build wrote them outside a test. A delta is the one transaction (5), with the same bytes as before | The database is refused when it opens, because the identity of both families moved. The new identities are not pinned yet |
| The publication of a catalog (`rtdb.fold.CatalogPublish`) and every other family whose file imports `publication.proto`: `RootCovered`, `RootPublish`, `Removed`, `FlushCut`, `SketchesDropped`, `HeadCutSnapshot`, `HeadWitnessSnapshot`, `LineageSnapshot`, `DefinitionsSnapshot`, `RetentionSnapshot`, `ErasureSnapshot`, `CatalogHeadSnapshot`, `TableDefinitions`, `ScopedHoldEdit` and `TxBatch` | `5cc87514af` and `74adf2913e`: the account of the rows of a source (`Publication.RowAccount`) has no count `unowned` (5) any more, because no file is read under a cell mask. A publication has no `drop_markers_below` (6) any more, which no job ever set. Both numbers and names are reserved. No other field changed | The same: the database is refused with `BehindSchema` when it opens, and the 16 new identities are not pinned yet |
| The files that a catalog forgets (`rtdb.fold.Removed`, `catalog.proto`), and with it every family of the row above whose file imports `catalog.proto`; the top page of a catalog | the record names its table (`table_oid`, 1) before the files (`names`, 2), and the top page keeps for each table the highest version at which a forgotten file was taken, and no longer when the table was retired, nor a floor of the table | The same as above. No earlier build wrote a `Removed`. The identities are not pinned yet |
| The staging root and its edit (`rtdb.fold.StagingRoot`, `rtdb.fold.StagingRootEdit`, `staging.proto`) | `70ab462aaf`: the release of a publication can say that the lease of a part ended, `LAPSED` (4). No earlier value changed | The database is refused with `BehindSchema` when it opens, because the identity of both families moved |

**The identities pinned on 2026-12-28.** The pins of an ordinary open follow the descriptors again, so the identities that the rows above call not pinned yet are pinned, except those of the instant series, which an ordinary open does not admit.
33 identities moved since 2026-12-23. The rows above give the reason for the catalog, the root, the head snapshots, the census, the staging root and the grouped expiries, and the table below for the others.
A database of an earlier build is refused with `BehindSchema` when it opens. Reset it.

| Record | What changed since the pins of 2026-12-23 |
|---|---|
| The history of row addresses (`rtdb.fold.RowAddressHistory`) | `signed_from` (2) says from which version the addresses of a line are signed, and `continued` (3) names the lines that a replacement continues (`af997d3ad6`). It imports the row addresses, so it moves with them too |
| The row addresses (`rtdb.fold.RowAddresses`) | a keyed address has no coordinates of declared columns (5) any more |
| The birth of a database (`rtdb.history.Birth`) | a created database states no class (3), and a fork names the database and the version of its parent (`Branch`) in place of a position, a time and a filter |
| The control messages of a history (`rtdb.history.ForkMaterialized`, `rtdb.history.Restored`) | a restore keeps no fork (`Restored.kept`, `RestoreScopeChange.kept_database`), and the pin and the release of a fork left the file |
| The erased subjects of a history (`rtdb.fold.Punctured`, `rtdb.fold.LineageMask`) | the mask states the number of its rows, of its subjects and of the exact entries of each subject |
| The text records (`rtdb.fold.TextEpochsSnapshot`, `TextEraseCorrections`, `TextSamplePublished`, `TextWriteUpdates`) | each field whose empty value means something has presence |
| The transaction batch (`rtdb.fold.TxBatch`) | rows, deletes and adds name a row by its primary key in place of a place and an id; a table names the column that partitions it, or `home`; a read of many keys is one `KeyIn`; a guard carries a query witness; an erase names scope keys; fences, permits and their refusals are gone |
| The families of an ordinary open | `rtdb.fold.GenerationFloors` and `rtdb.format.WriteAdmission` are not among them any more |

**No refusal here deletes anything.** The head stays as it is, and the build that wrote it still reads it. A cell never runs nodes of both builds across this step.

The other records that took the derived codec kept their bytes and close nothing.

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
- An import alone moves an id too: `TableDefinitions` and `ScopedHoldEdit` got new ones in December 2026, and `edits.proto` had not changed.
  With row 1 this ends, because an id then moves only with its generation.
  If row 1 is refused, the ids should be taken over the messages that a family reaches and not over whole files. That moves every id once, so it can come only with the reset.
- The pins of 2026-12-23 are the base. From then on a moved id is a break: it needs a row on this page and `!` in the commit, and nobody pins it again without them.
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
| 9 | Owed erases encrypted in roots | the digest has no salt, so a reader of the bucket can check a guessed unit. The audience digest has a salt since 2026-12-25. `EndedAccess` has the same weakness with the database id as its only salt | medium to large: one more key for the storage domain | head frame, durable roots, region recovery, every reader of a root | an ended head is never written again and keeps the old form | **the owner's answer above** |
| 23 | A copy of each pool's registered clock policy, written by Control, that nodes may read ([control outage](control-outage-proposal.md), part A) | a node cannot start while Control is down, because only Control may read the policy (`CellControlOnly`). If all nodes of a pool restart then, the pool is down | small: one new record family in a class that nodes read already, no new grant | node start, control records | a new record beside the others: no reset, and a node that finds none asks Control | **built** outside the break; the owner can veto it |
| 20 | The record of a lost erase mark names the repaired descendants, each with the version of its erase | a descendant cannot refuse by itself after a ledger was lost ([control plane](control-plane.md)) | medium | lineage records, the published erase call | a new record format | **in, if the owner accepts that proposal** |
| 10 | `ended_by_table` in the transaction record, and a column of the batch row | a reader of labels is told of an erase in another table of the same commit ([erase labels](erase-labels-proposal.md), part 1) | medium | `rtdb-tx`, `rtdb-fold-persisted`, both judges of an erase | a feature name | **in if the break waits for nothing**, otherwise later |
| 11 | Labels in the mark of an erased sample | every reader of labels of a table is told when any sample in it goes (part 3). The mark names no place and could name no label either, since each can name a person | small to medium | instant series, both feeds | a feature name | as row 10 |
| 24 | No counts of text rows in the records and the head | the head holds about 4 KiB for each version of each indexed row, and a text index on a full table is refused ([text counts](text-count-build-proposal.md)) | medium, mostly removal | `rtdb-fold-persisted`, `rtdb-text-epochs`, `rtdb-tx` | a feature name | as row 10 |
| 25 | A cold run says at which history floor it was pruned, and a publication brings an archived run back among the live files ([archive and floor](archive-floor-proposal.md)) | after a raise of the history floor some runs stay hot for ever, and an archived one keeps its old versions for ever | small, then medium | `rtdb-catalog`, `rtdb-fold-persisted`, maintenance | a new manifest version and a feature name | **in** for the first half; the second as row 10 |
| 68 | An index section in two objects: the standing entries, and the pairs of a put and its retraction (`IndexSection` in `publication.proto`). The second names the highest commit position in it | no merge can drop such a pair while an older cut may ask for it, so a read at the latest cut loads the entries of every row that ever stood in its range. For a million finished tasks this is about 1.3 GB by calculation, not measured | medium: the split in a merge and in an erase, one optional number, and the choice in the reader. A read opens the second object unless its cut, and the cap of a forked or restored file, are both at or after the number | `rtdb-catalog`, `rtdb-maintenance`, `rtdb-fold-persisted`, `rtdb-index` | with row 1 a feature name and no reset. Before row 1 the new field closes every database. An older build refuses the descriptor, since it takes only its own encoding | **after row 1**, once a measurement shows the gain; it does not need the break |
| 63 | The older signed row addresses in pages that a root names, with a short list of runs in the head ([row address pages](row-address-pages-proposal.md)) | the head grows by about 155 bytes for each commit of one row, and only a raised history floor trims it. At one commit each second this is 13 MB a day in each root | medium: one section, one kind of page, and the readers of feeds load pages | `rtdb-fold-persisted`, `rtdb-database`, `rtdb-writer` | a new family that is admitted by its own record before the first move. No reset, and an older build refuses the database | **the code is written and waits for this answer**; it does not depend on the break |
| 69 | [Series value pages](storage.md#instant-series-value-pages) | The visibility and feed indexes still grow with sample count | large | rtdb-fold-persisted | Catalog format 35 separates binary values from those indexes | Index partitioning remains open |
| 66 | A table declares that each of its rows carries a unit, and a put without one is refused ([erasure](erasure.md#a-unit-covers-the-versions-that-carry-it)) | a version written before its row had a unit is reached by no erase. With the declaration no such version arises | small to medium: one optional field of `TableDef`, the check in the judge of a submission, and the rule for a table that has rows already: each version that its history still holds needs a unit, or the declaration is refused | `rtdb-typed-model`, `rtdb-query`, `rtdb-fold-persisted` (`typed_definition.rs`), the wire | no reset, and it does not need row 1. A definition is JSON behind a version byte, and an older build **skips** a field that it does not know. So a definition with the field needs a new version byte, which older builds refuse, and one without it keeps today's bytes | **later is possible**; first of the two, as it prevents the gap. Easiest for a new table |
| 67 | An option on an erase by unit: also the versions without any unit that lie before the first one with the erased unit | the same gap, where such versions are stored already | medium: the option in the committed record and in the ledger entry, since forks and restored cuts find the rows through the unit, and the count of the additional versions in the receipt | `rtdb-tx`, `rtdb-erase-ledger`, `rtdb-erasure`, the resolution in a fork | no reset with row 1: a feature name for the record. Before row 1 a new field of the record closes every database. An older build refuses a ledger entry with an unknown field, so all builds that serve the family have to know the option before its first use | **out**: not needed, Bijection prefers row 66. It stays possible after row 1, and never as the default |
| 13 | Row commitments for audits | no commitment binds a row as it stands after a write ([audited reads](read-audit-proposal.md), part b) | large | log, writer, SQL writes, client verifier | a feature name, two releases | **out**, unless proofs are wanted |
| 28 | The units under a retention hold (`HeldUnits::Units` and `HeldUnits::AllFor` in `lineage/<family>/fork-fence`, and `UnconfirmedHold.units` in `lineage/<ended>/unconfirmed-holds`) as an HMAC under a key derived from the lineage secret, as the names of content-addressed objects are | the digests are plain while a hold is taken, so a reader of the bucket can check a guessed unit | the same 32 bytes a unit; the record keeps its shape and its bytes mean something else, so it takes a new format number | erasure, holds, the append gate of every fork. Still to check: that each place that compares a unit has the secret, and what a gate does with an instance in the old form at the switch | possible at first use without a reset, once no hold stands: the family's one record is written again at each hold, and every node must read both forms first | **in** with the second reset, not built; waits for the owner. A pause of every fork write instead of the units needs no new form and is refused: it has no end while the issuer has no writer |
| 29 | The units of a staged payload (`StagedPayloadKey.units`), sealed with a unit key | the same, from the staging until the key is settled | under 100 bytes a record (estimate) | writer, collection, erasure | possible at first use without a reset: a record is short-lived, new ones take the new form, and every node must read both first | **in**; waits for the owner |
| 30 | The erases that a recovery activation still owes (`put_owed` in `durable_roots.rs`), sealed with a unit key | the same, until the erases are resolved | under 100 bytes a record (estimate) | region recovery | possible at first use without a reset, as row 29 | **in**; waits for the owner |
| 31 | The place in the id of a vector router generation (`RouterScope.place`) as a digest with a key of the lineage | the place stands in clear in the id of the generation and of its models, and a retired row stays after an erase | not estimated: the calibration that seeks by place has to take it from its scan | `rtdb-index`, vector maintenance, Bijection, which asks for it | every router is trained again | **in**, says the value lane |
| 32 | The row ids of the samples in each stored vector model | an erase by row id could leave a model that never saw the row | small, but up to 64 KiB for each model | `router_models_table` | a new optional column | optional: it saves work and makes nothing safer |
| 34 | Scoped holds removed: `ScopedHoldEdit`, the `hold` field of the transaction metadata, `RetentionSnapshot.scoped`, and the hold steps in `outcome.proto` | nothing has made one since `bfe64cbb92` (2026-12-08), but each reader still knows them | medium | `rtdb-fold-persisted`, `rtdb-tx`, the specs of history, reclamation and erasure | a reset | **in**, with row 4, if no hold of this kind is planned |
| 35 | Compact log framing: a staged batch names its schema by 24 bytes after the first batch of that schema in a segment (`WalBatchCodec`) | about 1.5 KB for each batch, by the comments in the code and not measured | medium: the codec exists and no production path calls it. Missing are the calls in append, replay and followers, a new start of the schema table at each roll, reopen and recovery from a root, and an admission that makes an older node refuse | `rtdb-tx`, log readers | a feature name | **out of the break** until somebody measures it. A replay that starts inside a segment lacks the schema and cannot read the batch, so the second missing part decides |
| 53 | The rows of a bound's ledger (`rtdb.bounds`, `rtdb.bound_blocks`, `rtdb.bound_times`) are put and ended over all valid time, and no longer from the commit on | the next version closes only the rest of valid time, so a compaction never drops the piece before it: each charge and each refund leaves a stored version for ever | small: the lowering in `rtdb-tx` (`lowering.rs`), its check at replay (`check_bound_put`), and fold encoder 8 to 9 | `rtdb-tx`, `rtdb-fold-persisted`, the captured files of the writer (`writer/tests/fixtures/shard-n1`), which only a compiled run can capture again | the same reset, because replay lowers a recorded write again and compares it | **in, waits for the owner** |
| 59 | The finding of an image review in the record of an erase's progress: for each member what holds it and since when, as `held_frames` does for log frames | the erase status names only what stands in the issuer's head now. With this it also names what a review established: a wake that only an older checkpoint keeps, a kept root, an upload, and all of it for every member | small: one map in the progress record, written where a review ends | `rtdb-erasure`, erase status | an older node refuses the record, so its passes of that erase stop during a rolling release | **in, waits for the owner** |

### What goes into the break without a further question

| # | Change | What it repairs | Size | What depends on it | Later | Recommendation |
|---|---|---|---|---|---|---|
| 2 | Old forms with no writer: `LossStage` (always `Decided`), `HeldEnrollment::Legacy`, `EnrollmentCutover::IndexedThrough`, the head annex forms before the current one | read arms that no test database needs; the old annex also holds the principal and retry key of a suspension in clear text | small | control records, head decoder | a reset or arms for ever | **in** |
| 3 | Page directories `RTDBDIR1` and `RTDBDIR2`, and the run index `RTDBIDX1` | two old forms that are still read. `write_slot_overlay` still writes `RTDBIDX1` for a file without membership blocks, so that writer has to change first | small, the index medium | `rtdb-format` | a rewrite of files | **in**, after a check of every writer |
| 22 | Arrow metadata without a page directory, and a file descriptor without the length of its metadata | an old form that is still read. Without the length a read does not ask for the page directory, so it checks no page digest and cannot tell that the file has more pages than leaves. A merge already refuses such a file, so a database that holds one can never compact it | small: the length becomes required in the descriptor and in the page reader | `rtdb-catalog`, page reader, scans, point reads, merge, erase patch | a rewrite of files, which today's merge refuses | **in**, with row 3, after a check that every writer gives the length |
| 4 | Leftovers of the placed runtime | see below | small to medium | transaction record, catalog | a reset | **in**, only what no table with `_place` uses |
| 5 | `ErasedAddress` in the action enum of the embedded snapshot | no engine stores this action any more, but the snapshot stores actions by their place in the enum, so the arm stays in every match | small | `rtdb-typed-model`, `rtdb-query`, `rtdb-typed-memory`, conformance | a new snapshot format | **in**, and store actions by a written number from then on |
| 6 | `LossRecord` gets the pool that holds the End of the lost database | when the successor is lost too, nobody finds that head | small | `rtdb-cell-records` | an optional field for ever | **in** |
| 7 | `EndedDatabase.{at, access}` and `DropRecord.admitted_at_micros` become required | they are optional only for records of earlier builds, and with them go the cases that tell an end to no grant | small | control records, lifecycle answers | not possible | **in** |
| 8 | `cancelled_deadlines` of a receipt gets a bound and the number left out | a transaction that drops a table stores the row key of every deadline of that table in its receipt, without a bound of its own. An erase that closes a unit of such a row redacts the receipt, so an erase answered as purged leaves no key there | small | receipts, native and typed answers | a feature name | **in** |
| 17 | Spatial recipe v3 | a cell that is missed, and the box of a short arc | **built 2026-12-25** with fold encoder 16 | spatial sections | three steps and two recipes at once ([recipe](spatial-recipe-proposal.md)) | **in**: with no archive its only cost is this reset |
| 18 | A suspension names the drop or rebuild that relies on it (`Service::Suspended.relied_on`) | an operator cannot read which order ended a database, and the alert about a Drop that stopped (`rtdb_drop_unfinished_total`) cannot name who ordered it: the order is stored only with the End | small | head annex | a new annex form | **in** |
| 59 | The index of archived log in parts: closed parts of a fixed number of packs, and a small head that names them (`seal_archive.rs`) | one object names every pack. While the history floor stands still it only grows, by about 48 bytes for every 256 log records. At one record per second all year that is about 123,000 packs and 6 MB, read and written whole for each new pack, about every four minutes | medium: the head and its parts have to change in an order that a stopped writer can resume | `rtdb-reclaim-ledger`, writer, collection | both forms are read, and the first new pack splits the index | **out for now**, says the cell lane: after a year it is slow and not unsafe. An earlier build refuses the new form with `rtdb/seal-index-format` |
| 60 | Names of the recovery history that can end (`log/src/recovery_history/segments.rs`) | one object for each 16 log records, and after the drop of the segment an empty one under the same name for ever. At one record per second about 2 million a year, whatever the floor does. Each takes a read and two writes in its life. No pass was found that lists them, so they cost storage and no work | large: it rests on the rule that a late create must never succeed, so another fence has to come first | `rtdb-log`, writer | the old names stay | **out**: a design question |
| 61 | Key tombstones that can end (`keys/src/bucket.rs`, `keyrings`) | each publication makes a keyring and each segment a key, and both leave a tombstone in both regions for ever. The packs alone make about 123,000 a year in each region at one record per second, and the flushes come on top. | large: the same rule, and here it also carries the proof that a key is gone | `rtdb-keys`, Logkeeper, Bijection | the old tombstones stay | **out**: a design question |
| 62 | Object admissions that can end (`collection/object-admission`) | each file, pack, catalog page, patch, ledger entry and root leaves a register of 26 bytes for ever. How many a flush makes is not counted. A pass no longer reads the settled ones, but it lists them, one request for each 1,000 names | large: the same rule. A smaller step is a stored position below which every root is settled, so that the listing starts there | `rtdb-unit-store`, collection, catalog | the old registers stay | **out**: a design question |
| 64 | The list `CatalogHead.punctured` goes (`registers.proto`) | each exchange of a keyring for an erase adds an entry of about 30 bytes to every later root, nothing takes one out, and only a test reads the list. The log record `Punctured` stays, because the erase reads it from there | small: one repeated field. A build can't stop writing it before, because replay compares the image of each root that a build before it published | `rtdb-fold-persisted` | a reset, or the entries stay | **in** |
| 65 | Older versions of a named global leave the head (`GlobalGenerations`) | the head keeps the version of every `SetGlobal` for good, about 5 bytes each, and not even a raised history floor drops one. One a second is about 160 MB a year. A read at an older cut and a restore need the older ones | small once row 63 is built: the newest version of each key stays, and the others become one more list in its runs. A raised floor should drop those that it passes, which needs no new form | `rtdb-fold-persisted`, the read of globals at a cut | the same family as row 63 | **after row 63**, and only if an application sets globals often |
| 21 | Time bounds of a page leaf in whole microseconds and not in floating-point seconds | the reader widens each bound to be safe | small | `rtdb-format`, page reader, scans, merge | both forms are read for ever | **in**, though today's rounding is safe |
| 54 | The register family `ControlFamily::LifecycleRetry` | Nothing writes `lifecycle-retry` since `c4d91bdbd8` (2026-12-23), but the authority cut still lists it | small | `rtdb-cell-records` | a reset | **in** |
| 55 | The JSON records of a lineage in the derived codec: the manifest (format 8), the lost mark (1), the owed erase (4), the unread mark (3), the slot and the lease of the hold fence (5 and 2), the destroyed region (2) | their readers are written by hand. Nothing is unsafe | medium | `rtdb-keys`, erasure, reclaim | both forms for ever | **in only because the break happens anyway**, together with rows 9 and 20 |

### What stays out

| # | Change | What it repairs | Size | What depends on it | Later | Recommendation |
|---|---|---|---|---|---|---|
| 12 | Labels of an inherited erase in the ledger | a restart that some readers of a fork do not need | medium | erase ledger | a feature name | **out**: the label would outlive its erase |
| 70 | One new form of an index section: the first key of each page, the bounds of the run, its highest position, and the number of rows and their length for each block ([section form](index-section-form-proposal.md)) | finding a range in a large run takes about nine fetches in a row, and the bounds of a run four | medium: `rtdb-index` and its reader, and the projection identity | index sections, which are derived from the rows | the build knows only the new form, and the backfill makes the old sections again. No reset | **out**: it can come at any time, after a measurement |
| 14 | Bytes of an audited row (part c) | different values share bytes | small | client verifier | nothing until the first audited file is written | **out**, but before that file |
| 15 | `permit_digest` of a native or SQL erase | the field is always empty there | small | the request, which the record keeps, so a filled value makes a retry another request | a new meaning under a feature name | **out**: remove nothing, fill nothing until an audit asks for it |
| 16 | Page count and page digests in the metadata of cold files | a reader cannot tell that the last pages are missing from this file alone | medium | compaction, `rtdb-format` | a new file form beside the old one | **in only if somebody has time**; files can carry both forms |
| 19 | What a rebuild of fences keeps: the replaced lineage and the operator's statement | a declared loss that no stamp can close | medium | control records | a new record | **out** until the owner takes the open decision in [control plane](control-plane.md) |
| 26 | Evidence of kept counts in the entry of an erase | the totals with `keeps_erased` of a fork stay too low for ever where the purge emptied the images, or a compaction left the row out, before the fork recorded the erase | medium: about 170 bytes for each erased row with one plain total | erase ledger, erasure job, mask records of forks | an optional field under a feature name, but an erase recorded before it never gets the evidence | **out**: it is one line for each erased row with its place in clear, where the entry holds only keyed digests, and it outlives the deadline of the erase. `keeps_erased` stays the lower bound that `spec/index.allium` states |
| 27 | The version since which a table without a typed definition has each column and type | `SELECT *` at an older cut shows a column that a later write added; typed tables take theirs from the definition | medium: one entry for each change of a column's type | table catalog pages (`SchemaPage`), flush, merge, restore, fork | an optional field under a feature name; the columns that exist then have no version and stay as they are | **out**: it only adds, so it needs no reset |
| 36 | The keyring in the derived codec (`rtdb-keys`, `keyring/format.rs`, format 3) | its reader and writer are written by hand and not proved. All its lists count with four bytes and its names with two, where the derive writes eight | medium | every read of protected data | both forms for ever, because a keyring that nobody can read is lost data | **out**: a proof of the form that stands gives the same and changes no byte |
| 37 | The blocks of a bound in the derived codec (`rtdb-typed-model`, `bound/ledger.rs`) | its numbers have the least significant byte first and its list has no count, so the derive cannot write it | small | bounds of typed tables | a new version byte | **in only with another change of that row**: nothing is wrong with it |
| 38 | The ledger of held votes in the derived codec (`VoteLedger`, `rtdb-log`, `held_votes.rs`) | a loop written by hand reads it, and no proof says that it has one form. The number of sets would stand in front, and the length of the votes gets eight bytes | small | the takeover of an open segment, which reads it as a hint | an old ledger reads as none | **in only if the break happens anyway** |
| 39 | The proof of a frame in the derived codec (`rtdb-log`, `sealed_frame.rs`, version 1) | the same. Lengths and the number of siblings get eight bytes | small to medium: the bound of 64 siblings and all checks stay by hand | whoever keeps or sends a frame proof; the readers are not listed yet | two versions are read | **out**, unless something else changes that form |
| 40 | The sealed birth in the derived codec (`SealedBirth`, the same file) | little. Its length gets eight bytes, and the leading zero that is refused today needs another place | small | heads, archived births | both forms are read | **out** |
| 56 | The signed records of trust in the derived codec: `Delegation`, `Leaf`, `RotationStatement`, `CopyPublication` | nothing: their CBOR has one form already, because a decode must encode to the same bytes | medium, with the wire vectors that Bijection's issuer follows | every issued chain and each stored rotation | a new signing domain | **out** |
| 57 | The receipts of destroyed keys in the derived codec: `CertificateBody`, `BirthBinding`, `DestroyedRegion`, `ReplacedRegions` | the same | medium | every receipt that is kept for good | both forms are read | **out**, unless row 36 goes in |
| 71 | The sweep of the deadline index stores the names that it found unreached | a round of the sweep waits five minutes between its listing and its deletes, and the listing lies in memory. A database that is awake for less than about six minutes at a time never gets to the deletes, so each edit of its index leaves at least two objects for ever | small: one object of up to 8,192 names, about 0.5 MB, that each round replaces | `rtdb-row-deadlines` | a new object that an older build does not read. No reset | **out**: it needs no break, and nobody has measured such databases |
| 72 | A permanent empty object under the name of a root whose upload got no answer, so that a late root can't be stored after the disposal of its database | after the receipt such a root stays: it shows ids, log positions, times, chain digests and, in a root born with them, the plain digests of the audience and of owed erases. It shows no row, table name, range or statistic, and no reader takes it | small: one object of 0 bytes for each such name, for ever | `rtdb-unit-store`, collection, disposal | it only adds, and can come at any later time without a reset | **out**: once row 9 seals the digests, what is left names nobody |
| 73 | A small marker for each settled erase: every erase of the ledger through its position X is settled ([proposal](settled-erases-proposal.md)) | the masks of all erases stay in memory for ever, and a full ledger refuses new erases | one small object, with its key, for each settled erase until the database is disposed. It names the clean roots of each database of the family, about 100 bytes for each root. In memory a row falls from 960 to about 225 bytes | erase ledger, collection, the opening, feeds and guards that start before an old erase | it only adds: a missing marker means that nothing is settled, so it can come at any later time without a reset | **built** on 2026-12-24 under `erase-ledger/settled/`. Openings use it. The first markers were empty and are refused now, so an installation that has one is reset |
| 74 | The units of the settled erases in runs of pages, with a filter and an empty marker for each run | every closed unit stays in memory for ever, 192 bytes for each subject | about 34 bytes for each unit and one filter, written about once for each doubling of the ledger. The older runs stay until the database is disposed | erase ledger, collection, the opening, writes that name a unit | it only adds: without a marker the entries of the ledger answer, so it can come at any later time without a reset | **built** on 2026-12-24 under `erase-ledger/closed/` and `erase-ledger/closed-pages/`. Only the retirement of an entry asks it yet |

These records of the crate `rtdb-format` could take the derived codec too, but only with new bytes: their numbers have the least significant byte first, and a count would get eight bytes.
None is needed for a correct read, and each one closes the files that hold the old form. So all are **out of the break unless files are written again anyway**.
The format lane named them by reading and did not check each field against the limits of the derive.

| # | Record | What the derive would close |
|---|---|---|
| 41 | `trie/filter_frame` | its own proof of the frame |
| 42 | header of `series_pack/float_frame`; the packed body stays | its own proof |
| 43 | the 33-byte entries of `dod/directory` | its own proof |
| 44 | header of `series_pack/stream` | its own proof |
| 45 | headers of `timeseries/{block_frame, column_frame, retraction_frame}` | their own proofs |
| 46 | headers of `run_index` and `timeline_segments` | a reader written by hand |
| 47 | directory rows and page references of `entity_history` | a reader written by hand |
| 48 | records of `zone_map` | a reader written by hand |
| 49 | footer of `page_directory`, headers of `segment_bitmap`, `bloom` and `alp` | readers written by hand |
| 50 | `RouterCalibration` of `index`: list counts of one byte become eight | a writer and a reader written by hand, with their own round trip |

Rows 41 to 44 belong together, because they share the lemmas of `format/src/field.rs`.

Rows 2, 3, 6, 7, 16, 18 to 23, 28, 29 and 36 to 40 are not families with a schema id.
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

## The records of regional recovery change outside this break

No shipped build writes a record of regional recovery, because its gate is closed: the witness records, the certified images and their buckets, the family states, and `replaced-regions`, `recovery` and the destroyed regions under a founder.
A running node looks for some of them and finds none.
So their form changes at will until the gate opens, and closes no database.

- `replaced-regions` is format 3 and the image base is version 13: each lost region names the end of its images, and the base names the open erases of its source. That list is format 2: it also names the open erases of other databases that the source resolved. An import records them at `erase-carried/<domain>/<issuer>/<position>` (new, format 1). The lineage key of an imported family waits that long for a sibling that is still to come.
- The manifest of a Cell is `v3` and the barrier record names databases that could not be read. A database that a pass missed keeps its cut, with the time of the census that certified it.
- The Cell record of the witness holds no time and counts the barriers. The barrier record and the manifest name the time of their census, by the keepers.
- The settled fence of a lost Cell holds no expiry. The end of the reader grant stands beside it in the Cell record of the witness alone, so the signed birth, the import record and the exposure lose that field.

## What was not found

- No lane named a change of the log frame, of epochs or of lineage that is wanted and not built.
- No lane named a change of the section cursors or read tokens.
- Every row comes from reading. The lanes that own the formats named them, and nobody has tried a build without the leftovers.
