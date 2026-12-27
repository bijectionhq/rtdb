# Evidence types

A step that cannot be undone takes a value that proves the step is allowed.
The steps are acknowledging a write, publishing a root, trimming or sealing a log, deleting stored bytes and serving a prefix.
Such a value is an evidence type.
Queries, codecs and ordinary code do not use one.

## The shape

1. The fields are private, and one function of the owning module decides the value. No other function makes one. A test fixture is `#[cfg(test)]`, or behind the crate's `test-fixtures` feature when another crate's tests need it.
2. The deciding function has a Verus contract that says exactly what was checked and when the value forms: `out.is_some() == (...)`. What the function cannot see, such as a register read, is a parameter, and its caller is listed as a premise.
3. The value names its database as a `DatabaseId`. It names its segment and its writer epoch where the fact depends on them. A consumer reads them from the value and takes no second copy from its caller.
4. The step takes the value. A step that has a proof about one value has the proof about every caller.

A caller that cannot supply the evidence reports a gap in the design. There is no constructor for that case.

## Two kinds

**Permanent** evidence stays true once it is true: a quorum acknowledged this group, this put was confirmed, this cut was applied.
It says what happened, not what is stored now. A trim takes a group out of the log and a retirement takes a pack out of the archive, and neither changes the fact that was recorded.
A step that needs the bytes to be there still must rest on the rule that keeps them.
Its name is a participle or a noun, such as `Settled`, `Released` or `TrimBasis`.
It may be `Clone` or `Copy`, except where it permits a deletion.
A stored fact that is read from a register is permanent only when a law shows that later register writes keep it.
`rtdb_log::TrimBasis` is the model: `basis::stands` in `rtdb-reclaim-ledger` is that law.

**Perishable** evidence was true when it was taken, and another party can end it: a seat owns the group, an epoch is current, a lease has time left.
Its name ends in `Now`.
It is never `Clone` or `Copy`, and it is not stored.
The step consumes it, or checks again at use what can have ended it.
It keeps the deadline or epoch that ends it, so that the check at use is possible.
A perishable value becomes permanent only through a step whose contract says so.

## What the types do not give

- `Lsn`, `Version`, `WriterEpoch` and `DatabaseId` stop a swap between two kinds of number. They do not stop a swap of two positions or of two epochs. The contract of the function does that.
- Versions of two databases are not comparable. A version without its database is no evidence.
- A value can be dropped, so evidence never proves that a cleanup finishes.
- Nothing in memory survives a crash. Recovery decides its evidence again from stored facts.
- Evidence ends at the log. A writer forms a record from evidence, and a node that replays the log has only the record, so what it may conclude rests on the record. A step that both of them run asks the folded state, not a value that only the writer had. The model is `coverage::Leaving`: the step that lets rows leave the live tables asks the catalog, and `KeptRows` is asked for where the writer forms the file record.
- `Now` marks a fact that can end. The name does not check it.

There is no common trait. The rule is the name, the private fields and the contract.

## Facts that a child inherits

A fork child and a replacement keep facts that an ancestor recorded, and each keeps the database that issued it.
The check for such a fact is "on this history, and at or below the end".
"The same database" is wrong here, because it refuses what the child rightly inherited.
A version alone is wrong too, because the ancestor went on after the fork, and its later versions are numbers that the child's own line also reaches.
`rtdb_fold_core::ancestry::Ancestor::contains_origin` decides whether a database and a version are on this history, and `answer::AcknowledgedEnd::holds` is the model of its use.
A fact that a database decides about itself, such as an acknowledged group or a claim, is never inherited. Its check is the same database.

## The writer's acknowledgement

| Type | Made by | Kind | Taken by |
| --- | --- | --- | --- |
| `acknowledged::Acknowledged` | `acknowledged::bind`, through `submitted::bind_settled` | permanent, consumed by apply | the fold and `Acknowledged::settled` |
| `acknowledged::Settled` | `Acknowledged::settled` | permanent: a quorum acknowledged the group | `publish_order::owned` |
| `rtdb_log::seat::PacketsHeldNow` | `SeatedLog::require_settlement` | perishable | `publish_order::owned` |
| `publish_order::OwnedNow` | `publish_order::owned` | perishable | `OwnedNow::installed`, `PacksKept::confirmed` |
| `publish_order::Installed` | `OwnedNow::installed` | permanent | `Installed::authorized` |
| `publish_order::AuthorizedNow` | `Installed::authorized` | perishable | `AuthorizedNow::due` |
| `publish_order::Due` | `AuthorizedNow::due` | permanent | `Due::kept` |
| `packs::ArchivedPacks` | `packs::archived` | permanent: the archive was complete for the span once | `RolledEvidence::kept`, `FullEvidence::kept` |
| `packs::RolledEvidence` | `RolledEvidence::kept` | permanent | `Due::kept` |
| `packs::FullEvidence` | `FullEvidence::kept`, or `FullEvidence::held` from the owed work | permanent | `Due::kept` |
| `publish_order::PacksKept` | `Due::kept` | permanent | `PacksKept::confirmed`, with a second `OwnedNow` |
| `publish_order::ConfirmedNow` | `PacksKept::confirmed` | perishable | `ConfirmedNow::acknowledge` checks the serving epoch again; `ConfirmedNow::released` |
| `publish_order::Released` | `ConfirmedNow::released` | permanent | `Answer::acknowledged` |
| `answer::AcknowledgedEnd` | `AcknowledgedEnd::of` | permanent | `Answer::unappended`, `Unsent::awaits` and `open_judged` |

`Settled` carries the offset between a position and a version of its log, so a receipt is placed on the line of its own group.
A stored receipt can name an ancestor, because a fork child and a replacement keep the receipts they inherit.
`AcknowledgedEnd::holds` therefore asks whether the receipt's database and version are on this history, and `covers` asks for this very database.

Every stage carries the whole `Settled`, so a stage cannot name another database, interval or epoch than the log's acknowledgement did.
The pack evidence names the segment it was kept for, and `Due` names the segment it was decided on, so a roll between the two cannot match them wrongly.
`Settled` names no segment: the positions of a log continue over a roll, and one group can lie on both sides of it.

## A stored receipt

| Type | Made by | Kind | Taken by |
| --- | --- | --- | --- |
| `rtdb_log::ends::FreshEnd` | `FreshEnd::answered`, by one register round | permanent | `cursor::claimed`, `ReceiptsNow::of_log` |
| `rtdb_log::ends::SettledEnd` | `SettledEnd::settled`, by a quorum round or a roll | permanent | `cursor::kept` |
| `cursor::Opening` | `cursor::opening`, from the image and the oldest kept segment | permanent | `Claim::opens` |
| `cursor::Claim` | `cursor::claimed` | permanent | `Claim::opens`, `cursor::kept` |
| `cursor::Kept` | `Claim::opens`, `cursor::kept` | permanent | `Kept::serving` |
| `rtdb_tx::replay::Replayed` | `Visited::replayed` | permanent | `Kept::serving` |
| `cursor::Serving` | `Kept::serving` | permanent, held only by the seat's serving mode | `Serving::starts`, `WriterMode::serves_now` |
| `seat::ServesNow` | `WriterMode::serves_now`, from the seat's mode | perishable: it borrows the mode, so it ends before the writer recovers or leaves the seat | `ReceiptsNow::of_owner` |
| `rtdb_log::seat::HeadOwnedNow` | `HeadOwnedNow::judged`, by the lease or one register read | perishable | `ReceiptsNow::of_owner`, `confirm_step::leased` |
| `rtdb_log::seat::NoneOwedNow` | `OwedRows::lend` | perishable | `ReceiptsNow::of_owner` |
| `confirm_step::ReadThrough` | `confirm_step::confirm`, `confirm_step::leased` | permanent, not copied: the head was at this position or below at one instant after the request | `ReceiptsNow::of_read`, `SeatLifecycle::confirmed_head` and `read_index_at`, which ask it of the prefix that they read |
| `receipt_evidence::ReceiptsNow` | `of_log`, `of_read`, `of_settled`, `of_owner` | perishable | `Recorded::open`, which compares the whole prefix |
| `receipt_evidence::Recorded` | `Recorded::at` | permanent; it names what was read and proves nothing alone | `Recorded::open` |

`Serving` says that one round answered a head at an epoch and that a replay reached it.
That stays true after a successor takes the log, so `Serving` is not present authority and its name has no `Now`.
Whoever acts on it asks again: a receipt takes `ServesNow` and `HeadOwnedNow`, and the keepers refuse an append on a fenced segment.
`ServesNow` says that the writer on this seat serves, and `HeadOwnedNow` that no other seat took the head. Neither says the other.
The opening, the settlement and the replay must each name the database that the round answered for.

`ReceiptsNow::of_owner` compares the database of each value with the database of the prefix.
It does not compare a segment: the token behind `ServesNow` keeps the segment of its opening round, and the seat can roll off that segment while it serves.

## A record that is applied

`transact::checked::Checked` is made by `Checked::after`, and `TransactState` takes it to apply a record, to adopt a decision and to adopt each frame of a group.
It borrows the record, so the record that is installed is the one that was checked.
The head it was checked against is one argument, so its cut, census floor and folded state cannot come from two prefixes.
It has no Verus contract: the head and the record are not modelled there. `Records`, which it carries, has one for the cuts (area `decided_once`).
The caller still says which head that is.

## A publication

| Type | Made by | Kind | Taken by |
| --- | --- | --- | --- |
| `coverage::Leaving` | `coverage::decide`, on the catalog after a file record | permanent, consumed at once, on the writer and on every replaying node | `LiveIndex::leave`, the one exit of a live row, which compares its database with that of the head |
| `coverage::Covered` | `coverage::decide`, `coverage::rebuilt` | permanent | `RootImage::publish`, which compares its database with that of the fold metadata, and `Rebuilt::write`, which compares both with the database that the root is for |
| `masking_mark::decision::ToldThrough` | `decision::told_through`, on a fresh read of the masking mark for the newest erase that the state folded | permanent: the mark only rises, and later erases lie above the position | `RootImage::publish` and `boundary_root`, which compare its database and position with those of the root |
| `masking_mark::decision::ProvedMark` | `decision::proved_mark`, on the listed ledger of a lost mark, the erases that the head names, open or closed, and what `told_before` shows | permanent: each erase through it was told, and the mark only rises | `MaskingMarkRegisters::restore`, which compares its database and refuses it while it owes an erase |
| `collection::StagedRoot` | a landed edit of the root register that holds the root: `stage_boundary`, `register_writer_roots` | permanent as a fact about that edit; a later edit can let the root go | `put_root`, which asks the register again under its claim |
| `publication::CertifiedRoot` | `CertifiedRoot::of`, on a checkpoint over the root's own bytes that names the records the image folded | permanent | `put_root`, which compares it with the `StagedRoot` |
| `publication::Stored` | `put_root`, `FileRecords::claimed` | permanent: the put was confirmed under this claim | `Stored::outlasting` |
| `publication::PublishableNow` | `Stored::outlasting`, by the upper bound of a fresh keeper round | perishable: the claim ends at its deadline or with its writer epoch | `PublishableNow::append_by`, in `RecordSections::files` and `RecordSections::root` |
| `collection::ParkedObject` | `CollectionRecords::store_parked` | permanent; it names its database, epoch and checkpoint | the registration of a parked root |

`publication::Claim` describes the claim: its database, writer epoch and deadline. It is no evidence.
`append_by` opens the value for the claim's own database and writer only, and returns the deadline. The records carry it as their last admission time.

## A deletion

A wrong permanent fact deletes, so the rule is stricter here.
The value names the database, the object and the time to which the store was looked at. It is never `Clone` or `Copy`, although it does not end, and the deletion uses it up.

| Type | Made by | Kind | Taken by |
| --- | --- | --- | --- |
| `rtdb_reclaim::Unneeded` | `Unneeded::decide`, called by the decisions of `rtdb_reclaim::removal` only | permanent once the name is closed, not copied | `RetirementProbe::close_after` or `close_ended`, which close the name, or `Unneeded::abandoned` |
| `logkeeper_contract::StoreDestroyed` | `StoreDestroyed::sign`, by the operator command in `rtdb-deploy` | permanent statement for one cell, keeper and store incarnation | `DatabaseLog::attest_store_destroyed`, which hands it to Logkeeper. A trim or a disposal uses it only for a store that gives no answer |
| `rtdb_reclaim::CondemnedSeries` | `CondemnedSeries::decide`, called by `disposal_verdict` only | permanent: the database is gone, not copied | `DatabaseKeys::destroy_series` |
| `rtdb_reclaim::CondemnedFamily` | `CondemnedFamily::decide`, from a list of members read after the last import ended | permanent for an ended family, not copied | `birth_records::destroy_last_member` |
| `keyrings::CondemnedRing` | `RingInventory::condemn`, which asks `rtdb_reclaim::RingEnded::decide` | one keyring at the revision that was read, not copied | `CondemnedRing::retire`, which writes only over that revision |
| `rtdb_reclaim::Abandoned` | `decide_abandoned`, from an `Unneeded` and the tombstone of its database | permanent: a tombstone goes only after the last sweep, not copied | `ObjectRetirement::retire_ungated`, for a family that closes no name |
| `retirement::Retired` | `ObjectRetirement::retire`, on a closed name, and `retire_ungated`, on the evidence it uses up, after the provider answered | permanent for a closed name; it names its object | `UploadTag::release_retired` and `Reclamation::puncture_retired`, which end the claims on that object only |
| `publication::LandedSwaps` | `LandedSwaps::commit`, which sends the swap itself and counts its uploads where both regions have the edits | permanent: a landed swap is not taken back | `UploadTag::release_landed`, less what a swap of unknown outcome needs |
| `collection::rooted::Rooted` | `Reachability::takes_custody`, `Reclamation::root_custody` and `in_published_roots`, each on a root it read | the root may be dropped later; its retirement record then takes the object | `Reclamation::release_rooted`, which refuses claims on another object |
| `rtdb_reclaim::Superseded` | `superseded_roots`, from the kernel ranking | proves nothing alone; it names what was ranked | `Superseded::unneeded`, with the readings after the probe |

A register has no such permission yet. `rtdb_store::register::RemovableKey` says only that the family of the record is declared with deletion and that the key lies in that family.
`RemovableFamily::removable_key` makes it, or `RemovableRoot::removable_key` for the two directories from before the families, and `RegisterStore` deletes by nothing else.
Why the record goes now is still the word of its owner. `RegisterSpace::delete_tagged` below the store takes any key. In production it is called by `RegisterStore`, behind that key, and by the two deletions of `UnitStore`.
`UnitStore::delete` and `UnitStore::delete_tagged` take a plain key, because their records have no `RegisterFamily`. They ask the declaration of the record themselves (`CollectionKind::on_disposal`), and refuse a `collection/` record that is `Kept` or of no declared kind.
A record of `lineage/`, `family/` or `~rtdb-v1/` has no such declaration, so nothing there tells one that has to stay.

The time is a place in one order of the process (`rtdb_blob::ReadSince`), not a clock.
A caller can add a reading with `Unneeded::earliest`, which only moves the place back.
A protection that comes after the readings must admit the object's name first. The close compares the name with the state that the probe saw, so it fails then.
The closed name is stored, and it is what `ObjectRetirement::retire` asks for. A crash between the close and the deletion needs no new evidence.

What holds each rule:

| Rule | Held by | Its controls or planted errors |
| --- | --- | --- |
| No deletion without the value | the private fields and the by-value parameters | the `compile_fail` examples of `CondemnedSeries`, `CondemnedFamily` and `RingEnded`, and the shell `deletion-sites` |
| The value exists only if nothing keeps the object | areas `reclaim_kernel_step`, `family_end` and `ring_end` | `evidence_for_a_kept_object`, `a_series_condemned_before_its_database_is_gone`, `a_living_database_abandons_its_names`, `a_family_with_a_member`, `another_upload_has_a_claim`, `a_stored_object_is_no_reason`, `the_last_name_is_not_asked` |
| What is not known keeps it | areas `ring_end` and `family_end`; `rtdb_reclaim::NobodyElse`, which only `OtherMember::judge` makes | `an_unread_name_is_no_reason`, `a_member_that_nobody_can_judge_is_nobody` |
| The value is good for one object | area `reclaim_kernel_step` | `evidence_about_any_object` |
| The value is good for one state | areas `reclaim_kernel_step`, `family_end` and `ring_end` | `evidence_older_than_the_probe`, `evidence_takes_the_later_place`, `the_list_from_before_the_wait`, `names_from_before_the_claims` |
| What stays names what it waits for | `FamilyKept` and `RingKept`, which `family_end` and `ring_end` prove true of what was read | `a_family_with_open_imports`, `the_refusal_names_another_object` |

No law says that an owed deletion happens in the end. The passes repeat it, and only tests show that.
For a keyring the claims are read before the names, because an uploader is named before its claim goes. The caller of `condemn` answers for each name whether its object is missing or given up, and a name without an answer keeps the keyring.

## Premises

These parts are premises that the contracts do not check:

- `SeatedLog::require_settlement` checks the seat and its packets outside Verus. `PacketsHeldNow` records the database, epoch and end that it checked.
- `acknowledged::bind` and the fields of `acknowledged::Cut` are open to the crate. That a `Settled` comes from a log's acknowledgement rests on the one production caller, `submitted::bind_settled`.
- `PacksKept::confirmed` takes any `OwnedNow` of the same group. That it is a second one, read after the packs were kept, is the caller's order.
- `Answer::projected` takes any `Cut`. Its one caller passes the cut that the caller's labels may see.
- `AppendAuthority::prepare` copies the stream offset from the prefix it appends to. `submitted::bind_settled` checks that offset against each frame's granted version, so a wrong offset acknowledges nothing.
- `AcknowledgedEnd::of` reads the writer's applied state and its ancestors outside Verus.
- `Replayed` names the database of the head that the replay opened. That each folded record came from the log of that database is a premise.
- `SettledEnd::settled` takes the database from the seat's stand, and `cursor::opening` takes it from the log handle.
- `packs::archived` takes the first position that the archive lacks from its caller, which reads it from the archive's index. The reader is `seal_archive::first_missing`, which has its own contract.
- `RolledEvidence::kept` takes the fenced segments and their ends from the seat's stand.
- The birth copy that a fenced segment owes is written before the evidence forms, but the evidence does not name it.
- `FullEvidence` also forms while the work that keeps the packs still holds them. That work can be dropped, and the roll that fences the segment asks for every pack again.

- The claim that `FileRecords::claimed` takes is the one the objects were put under. A flush reads it from its upload tag. For a worker's objects, `PreparedPublication::bind_job` compares the job's epoch with the writer's and takes the job's deadline.
- No keeper judges the claim's deadline. `Authority::send` asks the keepers for the time and sends only while the claim cannot have ended, and `Prepared::acknowledge` asks the same again after the quorum answered (`ClaimWatch`), on the clock that counts a suspend. A writer that was stopped for longer can still make the record durable, and nobody is told of it. So whoever deletes an object under an ended claim must first know that no such record can still land, which a fence of the writer's segment shows. No type asks the collection of a lapsed upload lease for that.
- `Unneeded::decide` takes what `rtdb_reclaim::removal` read from the roots, the births and the claims. That they are those of this database and object is checked by reading the source.
- A family that closes no name has no fence, so a creation after the readings is not seen. The registers of the collection are such a family.
- A record that protects an object needs no evidence from its caller where the fact stands in a register. `lineage::close_edge`, `lineage::release_birth_root` and `CollectionRecords::release_disposed_child` read that register and decide themselves (`Membership::settles_edge`, `Membership::settles_reference`, the settled receipt), and change nothing otherwise. A spent id, a decided birth and a recorded parent last until the id is spent, so the read before the write is enough. A register that records no birth is not enough. A lost register reads like one that was never written, and a later fork of the database writes it again without the birth. `release_birth_root` therefore releases such a child's reference only where the birth record says that it founded its family, and it asks the same of a lost database where the walk to the catalog owner ends. That record is create-only and every attempt writes it before its reference, so a founder has no reference that it reads through. A birth record of any other kind, or none, keeps the reference. One that cannot be read fails the call.
- `lineage::settle_birth` is the one maker of `SettledBirth`, and `drop_edge` takes it by value. It answers from the child's register alone, which it decides itself: borne where a root object is stored, refused for good where the deadline of the edge has passed. A failed attempt and a missing object are no such answer, because a put with no known outcome may still land. `ForkRootPin::cancel` drops an edge without it, and only one that never admitted a root. `durable_roots::born_object` is what a caller that reports a birth reads.
- `rtdb_reclaim::reach` takes a member without a root (`ReachEvidence::unborn`) for no reader only if its `Dated` reading began after the reading of every visited member with a root had ended. Otherwise it asks for that member again. The order is a property of the evidence, so it does not matter where a walk started or which walk read a member first. A list of births counts only if it was read after every birth on it that had ended (`ReachEvidence::ended`), because the successor of a lost database that never flushed is named beside it, by the same owner.
- Only a finished `rtdb_reclaim::OutsideWalk` makes the `PunctureScope` that every puncture of an erase asks. The walk takes an answer from each database that it reaches, and a birth that is open ends it without a scope.
- `lineage::refuse_birth` takes a database for an unborn attempt when its register records no birth and no root object of it is stored. A fork that lost its register and every root object is not told apart from one. A reference that is kept because a register was lost stays until the register is repaired: no pass finds the birth again.
- An upload claim ends in one of three places. `CollectionRecords::commit_log_tail` writes the claim that takes over before it removes the old one. The erase swap deletes an object before it releases the claim, or releases the objects of a swap that landed. Collection releases what a current root holds. `Retired`, `LandedSwaps` and `Rooted` name the last two. That a log-tail claim is written is named by no type, and `UploadTag::release_objects` takes the names from its caller. That the uploads given to `LandedSwaps::commit` are those its edits lead to is stated by `RingSwap::ordered`, and that the roots behind a `Rooted` were read after the claims were listed is stated by the order in the collection pass.
- `rtdb_reclaim::decide_retired_erase` rests on the stored retirement record of an erase alone. That the object is a unit of that erase follows from its name, which `rtdb_erase_ledger::retirement::remove` derives from the erase's position.
- `rtdb_reclaim::decide_late_birth` rests on the prepared completion of a disposal without a tombstone alone. That the object is the birth root of that database, or a copy of one, follows from its name, which `CollectionRecords::withdraw_late_birth` checks.

## The rows of a rewrite and of a flush

A rewrite retires its input files, and the log may end below the tail of a flush. A row that no published file holds is then lost.

| Type | Made by | Kind | Taken by |
| --- | --- | --- | --- |
| `account::Accounted` | `Accounted::none`, then `Accounted::settle` for each source | permanent | `Accounted::written` |
| `account::Written` | `Accounted::written`, or `Written::of_flush` | permanent | `Written::recorded` |
| `account::KeptRows` | `Written::recorded` | permanent | `PublishRecord::rewrite` and `PublishRecord::flush` |

The module is `rtdb_catalog::account`.
A source is an input file's object name, or the tail of versions that a flush takes.
The publication reads its inputs or its tail from `KeptRows`, with the count of what became of the rows of each.
The evidence itself does not cross the wire from the worker to the writer. The counts do.
A `PublishRecord` exists only when its counts close, also when it is decoded, and the catalog decides each input again: its own entry must record the rows read, and the catalog, the head and the planned ledgers must know of each reason used.
`PublishRecord` has three constructors without `KeptRows`: `offload` moves files and reads no row, `absorbing` replaces nothing but the erase that a second upload of a flush absorbed, and the derived records retire no row.
`Written::recorded` compares the database with the one that the store's upload claims name, so `KeptRows` does not carry it further.

The birth of a filtered fork or of a replacement, and the boundary root of a lost database (`fork/boundary.rs`), publish rows without `KeptRows`.
They write no record that retires a file, so their counts stay in the process, in `rebuild_account::RebuildAccount`.
Its sources are the live index and each file that the table's catalog and archive list.
A source is settled only when as many rows were read as it records, and each was kept or left out for a reason: the cap of a fork or a restore, a cell that another file is read for, the erasure mask, a place above the cut, the filter of a fork, or a live copy of the same version.
Only a fork with a filter may leave rows unselected, and no mask excuses a missing receipt.
`rewritten::Rewritten` takes the account with the rows of each table, and refuses a file that does not hold as many as were kept.
A whole rebuild also looks for every live version of the head among them.
A fork's parent keeps its files. A replacement takes the place of its source, and the successor of a loss starts from the boundary root, so a row missed there would be lost.
A filtered fork counts in a walk over the whole of each file and takes its rows in a second one over the selected keys, and compares the two by their number.

These parts are premises:

- What the merge finds of a row is true of it: `row_fate::judge` decides the reason and counts it, but the cap, the mask of cells, the receipt's horizon, the erasure mask and the walk of an entity are read by its callers.
- A row is written only where its fate says so. One written or dropped against its fate leaves the counts open.
- The writer checks numbers. A wrong row with the right count passes, and so does a row left out for a reason that is open but does not fit it.
- Outside `rtdb$receipts` the writer leaves the reason of an erase marker open, because the catalog does not say which pages an erase patched.
- A rebuild takes the files of a table from its catalog and its archive. A file that neither lists is missed by the walk and by the count alike.
- The counts are those of the pages, and a frozen table's `row_count` is the number of its rows.
- A store that makes no upload claim names no database. Tests publish through one.
