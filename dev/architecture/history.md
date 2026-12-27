# History subsystem

The [base persisted-family carrier freeze](history-codec-baseline.md) records the inputs to the exact codec dispatch migration.

Spec: [history.allium](../../spec/history.allium) · Lean namespace: `RTDB.Core.History` · Crates: `rtdb-derivation`, `rtdb-history`, `rtdb-format`, `rtdb-cow-tree`, `rtdb-fold-core`, `rtdb-fold-persisted`.

## Hosted publication

The [publication state](../../rust/crates/history/src/archive/publication.rs) belongs to one installation family and one permanent birth.
Every participant must address the same private conditional register.
The host enters a capture before sampling the writer.
The claim names the request, writer epoch, authority, destination, operation and committed versions.
The host replaces that exact claim with its observed writer, birth, timed cut and closure revision before any destination effect.
It retains the replacement tag through the synchronous transfer.
A dynamically planned successor must be persisted in destination custody before selection.
Settlement consumes the original attempt plus authenticated evidence from the fencing authority and the effect owner.
A receipt naming another transfer or a different committed successor cannot free the family.
Changes include linked erasures, grant rotation and ordinary commits.
They take the same register before dispatch and invalidate older grants on completion.
An interrupted claim remains recorded until the prior holder is independently fenced and its exact operation is settled.
No local timeout proves that a disconnected host stopped.
An installation that cannot exclude all relevant changes cannot derive release authority from a signed capture.

## Portable row archives

The passive [archive index](../../rust/crates/history/src/archive.rs) binds absolute sequence, time and cut digest, including when a checkpoint repeats its predecessor's cut.
The [portable archive](../../rust/crates/derivation/src/archive.rs) accepts complete sealed rows and ordered changes and reads or writes immutable SHA-256 objects through the caller's media port.
The passive planners `plan_create`, `plan_append` and `Redacted::plan_checkpoint` produce a candidate index and its exact bytes before any external write.
An owner that tracks custody must record the candidate before dispatching those bytes.
The index becomes authoritative only after selection by the provider.
The archive writes tagged binary bases and commits with fixed-width little-endian lengths and limits each object to 256 MiB.
Physical segments use the decision journal with the prior object as seed.
The logical chain starts at the initial base digest and advances once per ordered commit, independently of physical segmentation.
Resolve opens at most one segment, including the suffix after an interior cut.
Replay requires the selected base and all intervening segments, folds overwrites before filtering denied units, and exposes rows only after the caller supplies the current denial predicate.
A new checkpoint omits denied units while retaining the source cut.
The caller authenticates the index, publishes candidate changes conditionally, supplies all live pins, and applies clearance and custody at release.
This is a portable projection of an admitted row stream.
Its source must provide complete commits and subject assignments.
Reopening a local database directory still requires its typed recovery records, and a hosted restore still requires its authenticated history.

## Fenced checkpoints

[VerifiedFence](../../rust/crates/history/src/fence_evidence.rs) binds a canonical sealed checkpoint to the expected database, cut, chain and cell and verifies its quorum under the supplied identities.
RTDB supplies the writer epoch independently of the keeper signatures.
Audit answers use the verified segment and position, and parked readers compare the digest of the root and the proof of its cut against the same checkpoint.
Structural binding alone suffices only where another owner verifies the evidence.

## Commit proof limits

[CommitProof](../../rust/crates/history/src/commit_proof.rs) counts the seals from the original batch to the voted batch and those from the voted batch to the highest selected vote.
Logkeeper supplies the second count through `HeldVotes::link_count`.
Both the decoder and the verifier enforce the same total of at most 64 seals, independently of the 64 KiB limit on encoded votes.

## Comparing an occupied receipt across recovery modes

`RTDB.System.Multi.RecoveredImage.SnapshotComparison.retry_iff` compares the standalone receipt decoder with the installed directory at a ready turn.
The standalone owner in `typed-memory/src/memory/snapshot.rs` stores a fingerprint and recorded answer.
The replicated model uses a symbolic comparison request and a decision.
For an unmasked, unexpired ordinary key, agreement requires equality to the original to have the same truth value on this presentation.
This leaves the native normalization, authenticated codecs, identity and disclosure checks with their owners.
It does not identify a history floor with a retry deadline or confer a current grant.

In `acknowledged_retry`, the retained claim and a reporting keeper’s pair supply the prefix through three before trim.
The packet carries the outcome sections for both members.
The comparison uses their checked decoding and the same ordered frames, without inferring the outcome from a bare batch or equating the two modes’ fingerprints.
The replacement receives only the selected catalog pages, opened header and suffix four through six.
The catalog write barrier, keeper synchronization and register publication remain separate.
The nonempty put at physical position two has version 42 on the imported basis.
The comparison covers its receipt after the last grant at 46, even when standalone collection has retired historical reads at 42.
It does not reconstruct the application table from the receipt, identify a native adapter call with an embedded submission, or simulate a linked export.

## Replay of a decoded suffix

[NonemptySuffix](../../verification/rtdb/RTDB/System/Multi/NonemptySuffix.lean) factors guarded installation at the actual intermediate material and receipt directory.
The version interval counts controls, and the application fold takes the operations of each transaction in order, even when two decisions agree.
The [transaction owner](transaction.md) supplies the direct outcome opening used with an intact entry and its installed stamp.
The [history rules](../../spec/history.allium) still require the authenticated stream and legal packet endpoints.
The six-member example uses an untrimmed delivery from birth and gives no right to reopen a trimmed prefix.

## A change of what a fold keeps needs a record

A replay derives the state of the database from the log and compares it with each root that the log publishes (`Committed::admit_image`).
A root that names other bytes is refused: "The publication names a catalog root other than the applied one".
So whatever changes the bytes of the derived state changes what the log means: a trim, a bound on a section, another order, a field that is left out.
Such a rule cannot simply go into the fold.
In a rolling release the writer runs one build and a follower another. The follower would refuse the next root of the writer, and a new writer would refuse a root in the log of the old one.

The state changes only where a record says so.
The writer decides, for instance that addresses below a version go, and it orders a record with that version. Each build that reads the record does the same thing at the same place.
A new kind of record is admitted first (`SchemaInventory::add_lazy`). An older build then refuses the database by name, `rtdb.history/behind-schema`, and does not call it corrupt.
An existing record may carry the rule if every build already treats it so: `HistoryFloorRaised` trims the signed addresses, a `RootPublish` does not.

## Scope and invariants

The whole-packet recovery model in [CheckpointCuts](../../verification/rtdb/RTDB/System/Multi/CheckpointCuts.lean) separates the writer partition from page boundaries.
At a direct restart, each required position needs a live key and a member whose trim floor and accepted end bracket that position.
An earlier reader can instead keep a verified delivery across trim.
The history witness identifies the occurrences at a common retained target and never enters the installer.
The model assumes the actual packet partition, authenticated interpretation and producer correspondence.
It supplies no native delivery or progress guarantee.
The [replacement law](../../verification/rtdb/RTDB/System/Multi/CutReplacement.lean) uses the [reclamation owner](../../spec/reclamation.allium) for reader admission and trim safety.
The [log contract](../../spec/log.allium) keeps LK-4 and X-3 protection of the reporting file separate from application pins.
Embedded retry agreement additionally requires the same occupied comparison on a retained, ready turn.

`rtdb-history` owns ordered entry sections, passive register contracts, canonical `SignedBirth` (created, forked, declared-loss), and `ForkBirthProof`, the authenticated opening of a fork's filter (schema `rtdb.history.ForkFilterOpening`), under domain-separated derived sub-salts (`salt_r` for restore openings, `salt_f` for fork-filter openings, never revealing the record salt).
`rtdb-history` owns the fork selection, feed pin policy and physical erasure time bounds shared by the durable fold and the portable typed engine.
Its `row_deadline` module supplies both engines with the same slot transitions, restore reconciliation, and fired-index keys.
The durable row-deadline slot root supports automatic expiry entries in two key orders (R69).
The deadline order supports a bounded page through the owner's witnessed cutoff.
The row order lets a row or table removal retire its deadlines from both orders in one root transition.
Application deadline cursors keep their own fired root.
`rtdb-value` owns `DatabaseId`, `SpaceId`, `LogId` and the `LogCut` carried by both the embedded and durable typed submitters.
Its `coord::Cut` carries a database ID and the history version of a read or receipt basis.
`rtdb-value` owns the generic `Schema` and `SchemaId` framing, and `rtdb-history` owns `SchemaAdmitted`.
Each family advertises and admits its current signed descriptor.
Opening a frame or admitting a database that names a superseded descriptor refuses with `rtdb.history/behind-schema` before decoding its payload.
A pin using the current descriptor can omit its cursor fields.
An incompatible activation requires authenticated replacement of still-required pin openings with their original cut and continuity obligations, or terminal discharge by their owner.
A persisted name can be removed through schema evolution only when the owning family's identity changes, the previous identity leaves the inventory, and admission and frame decoding still enforce the typed refusal. [Persisted-name check](../../tools/crate-graph/persisted.py)
Open admits the current `rtdb.fold.TxBatch` descriptor for every database.
Every transaction entry frames its batch under that descriptor after its metadata sections.
`rtdb-format` owns trie encodings, copy-on-write page decoding and plaintext log record encoding.
`rtdb-cow-tree` traverses pages by key and writes empty summary bytes for newly allocated references.
Its structural diff compares two roots range by range and skips any subtree whose page descriptor both trees share, so comparing a checkpoint with a later root costs the change between them.
The `RTDBCOW2` root reference and the Arrow branch page retain their existing summary fields, with the original bytes carried forward for reused child references.
The ordered temporal operator takes an already selected domain, a basis and a window.
IID selection retains each selected history through admission, including applicable erases above the read cut.
A later nonmatching put still sets the older put's ceiling.
Query predicates consume the projected winners.
The trace selects the IID explicitly before comparing the sorted fold with the captured reference.
For a point system window, the exclusive cap leaves every surviving overwrite through that point.
Coverage therefore tests the same ceiling as the general scan, and the first covering delete ends a point seek without a value.
An applied full erase makes the remaining ceiling irrelevant, even with a pending reinsert.
The resolver still checks coordinates on every supplied event.
A point seek that skips the remaining IID relies on the page and merge owners for order and complete mask evidence in the skipped suffix.
Streaming callbacks are provisional until the caller finishes the domain and disclosure checks.
A failed callback can consume its event, so discarding the staged result requires restarting from the captured domain.

`rtdb-fold-core` computes pure fold, temporal visibility, and erase-mask decisions; `rtdb-fold-persisted` applies them to `IndexHead` and `DbHead`.
`IndexHead` holds registers only.
The installed `HeadState` holds the rows it reads (`IndexRows`: the live index over the resident files of the folded catalog, and that catalog) beside the head at the same cut; a holder whose metadata runs ahead of the installed rows (speculation, a candidate, a staged or pending cut, a flush command, an image reader) holds a rowless head at its own cut.
`DbHead = Head<HostRegisters>` adds the host census and the dedicated-turn journal to the index head.
The fold driver installs the census alongside the transition that names its persisted root.
For an inherited mask, it reads the ordered issuer suffixes above the applied predecessor's represented prefixes and checks the replacement root against the canonically encoded derived fold before publishing.
No shard runtime exists: `BaseHead` is the one installed `HeadExtension`.
It refuses a checkpoint that carries a placement, purge or other placed family with `BehindSchema` before a register opens.
The dedicated-turn journal retains its own section and byte budget.

At a fork, `rtdb-fold-persisted` records the inherited catalog boundary in `catalog::publish::ForkEdge`, carrying the predecessor's space, the log position and the version of the inherited root, and its evidence digest.
`rtdb-unit-store` records the pending or opened fork's collection pins in `crypt::lineage::ForkEdge`, keyed by child name in the parent's lineage manifest.
The child's lineage manifest records the inherited version through which its source history agrees with the parent.
Manifest format 6 also records the keeper-witnessed upper bound at fork or declared-loss birth publication, which remains after the fork edge closes.
The installed child fold uses that selected version for its ancestor prefix when it reads a later catalog checkpoint under a cap.
For a declared-loss successor of an unflushed fork, it records the lost fork's selected cut even when the pinned checkpoint extends further.

## Recovery and restore

The passive [historical cut verifier](../../rust/crates/history/src/historical_cut.rs) admits floors and restore caps against one cell and database.
The head supplies floor authority and any reading absent from a signed frame.
A historical segment keeps its original pool after a move.
The physical source bound applies to the log position, separately from the version and committed time.
A branch birth cannot establish a declared loss. That case requires the independent regional observation bound to its replacement pool.

A hot RootPublish names the frozen image and a later RootCovered names that exact record after erase work ran or was armed.
RootHistory folds those positions and preserves first coverage on re-publication.
The certified RootRef contains a checkpoint through the image cut, including the last publication reference for coverage crossing the cut.
Opening reapplies every subsequent frame, including writes between the cut and publication.
Every base a log is opened from names the fold encoder that wrote it, `sections::FOLD_ENCODER`: a publication carries it, and an empty or fork birth root holds it beside its format.
A node whose encoder differs refuses the base with `rtdb/fold-encoder` before it folds a record, and a writer appends only to a log whose base it opened, so one encoder wrote all records above a base.
A recovery that finds no root it can open reports that refusal too, and not `rtdb/root-damaged`: the object is whole and the build is the wrong one.
The decoders take a base's contents only from `sections/catalog/encoder.rs`, whose contract and consequences are the Verus area `fold_encoder`.
Advance the constant with any change to the state a prefix folds to or to the bytes of that state, also when no page or section format changes.
Advance it too when a build stops reading the stored form of a record that lies beside the log, as the fork list, the index of archived log or the custody of a staged payload.
Replay still recomputes and compares both root digests, which is what catches a change that did not advance it.
RootHistory::projection selects the latest covered cut and required physical boundaries for both frozen checkpoints and the live register.
The checkpoint carries the evidence needed to answer historical visibility queries.
RootRegister::for_writer reduces a covered entry to its position, catalog digest and an explicit choice between catalog publication and a particular sealed image.
Version 4 of the register drops the publication and coverage times and the distinction between logged and imported coverage.
To distinguish two such projections, request a single differing cut on a fresh register and ask whether it accepts a particular image.
The live register also retains the positions of the newest and staged candidates.
At a contested position it takes the installed seal first.
Collection derives fork genesis release from the nonempty published set.
A fork below its parent's root cannot use the parent's census, so its genesis carries a CensusSnapshot of the inherited cut, and creating the fork still reads no rows.
The broader protected set can veto deletion through reachability and keyring custody without releasing a claim.
Each conditional register edit selects winners and pending boundary uploads from its own tagged input, since a writerless recovery may operate under the same epoch.
Only sealed observations can supplement the restored hot history on takeover or same-seat recovery.
The register codec refuses duplicate identities, overlap between pending and covered identities and conflicting winners before any observation or conditional replacement.
A fork checks publication or an admitted edge when projecting the selected checkpoint, at fresh birth admission and after taking a borrowed reference.
A pending upload remains visible to collection even when a sibling wins.
The fork and restore paths bind the database, physical through position and catalog digest to the same root register or fork edge that K11 walks.
A parked fork chooses a published inventory entry before fetching its root object by position.
For ordinary retirement, SegmentScan checks Committed::contains_root_publish and RootHistory::covers before requesting the checkpoint and rechecks the winner before dropping.
When the register carries a seal, PublishedCheckpoint resolves its complete object digest, checks the requested catalog or publication on those bytes and rechecks the digest at retirement.
A restored register with missing object bytes cannot authorize that drop.
A synthetic opening can wait for the next applied boundary publication.
Park and both restore paths take the registered identity from the installed Cold head.
A wake uses the same decoder on the exact object that its checkpoint names.
A cold restore verifies the catalog of the checked predecessor head against the inventory and promotes the newly sealed root after storing its checkpoint object.
Loss checks the annex again at the head CAS and before a loss successor can become writable.
The private cold restore claim checks the annex at the exact base it would replace.
Fork replay installs an exact registered birth catalog until the child publishes its own replacement.
A catalog owned by another database has a reverse reference that names the exact physical root.
A head fork or checkpointed loss uses the frontier of the registered image opened through its predecessor checkpoint.
The signed checkpoint and catalog publication carry the same physical position on the Home log.
A retry with an identical published birth image uses the version already recorded by the birth in its lineage manifest.
An unflushed loss successor checks the lost child's registered birth before opening a new edge or reusing its projected catalog.
Embedded read, fork and restore use the passive `History::open_basis` decision with the admitted in-memory history map.
The returned `OpenedBasis` binds the selected database and version and its recorded time to borrowed coverage from the same observation.
Exact opening tests the version floor and strict restore interval before opening the retained entry.
For local collection, `RetentionPolicy::Window` requests the last surviving cut in the elapsed prefix or its first cut for incremental work.
Eligibility requires the recorded stamp plus the entire unsigned interval to fit under the witnessed lower bound.
A missing witness keeps the floor in place, an unclocked or fresh cut closes the prefix, and a restore marker cannot advance the witness.
`LocalDatabase::reclaim_window` runs this selection before the ordinary pin, fork and wakeup clamps.
A durable submission resolves its policy on the post-decision proposal after installing the witness.
The WAL binds the request, floor and clamp to that history, so replay can check the same observation without the original host policy.
A caller can supply a separate time floor, which judges the selected version's recorded time.
The floor clamp, backup pin admission and restorable floor projection resolve time-based holds through the same surviving version map as AsOf.
A hold strictly inside a refused AsOf interval protects the cap carried by the refusal, so a version floor cannot advance past that cap while the hold lives.

Each owner folds an optional custody-sequencer version independently of the RTDB history version.
A transaction with a qualifying committed write, erase or closure carries `rtdb.fold.CustodyEdep` as a lazy owner section.
`IndexHead::edep_at` reads the last observation or strict increase at or below the selected version.
Joining observations takes the maximum of present values, with zero preserved as the first observation.
A checkpoint writes `rtdb.fold.CustodyEdepHistory` when enrolled and authenticates schema admission before it installs the retained increases.
A fork or restore caps the selected register at its data cut, and a raised floor keeps the value in force at that floor.
A stamped head restore binds the scalar and retry digest to one non-rewinding Beacon.
A family mask advances on its own authenticated line and contributes even to a read at an older data cut.
D5 retires the R123 coverage floor, survivor prefixes, signature admission and cover history families.

R84 stores tenure fences in the optional `rtdb.fold.FenceFloors` checkpoint section.
In-place restore and replica restore retain the head's entries, seals and local enrollment bits and clear all confirmations.
A new database joins fence floors from the latest source listings and owes enrollment for every inherited ledger.
The fence admission token binds the database identity and the latest logical restore marker, including when a name resolves to a different database.
The checkpoint carries the highest issued generation and lineage per namespace, plus the latest complete lineage stamp.
These records survive confirmation reset and supply authority evidence to a cell rebuild.

Fold-Persisted shares the passive reads of original Home frames and archived birth evidence across Writer and Cell.
The observed segment chain or retained archive locates the original proof.

SealsAfter receives a typed database, upper cut and genesis or seal anchor.
The history route binds a seal anchor to the authorized log and its feed key.
SealsAfter compares its physical start with the authenticated floor LSN and checks undone intervals against the signed versions of its endpoints.
RestoreChain receives the typed database and an optional positive starting marker, and verifies the returned links and chain end from that start.

Recovery selects the newest complete published root image at or above `restorable_floor` and at or below `head`, installs that image, and replays the remaining suffix through a chain-verifying cursor so `fold(prefix) = install(image) ⊕ replay(suffix)`.
For R61, the head folds signed `RowAddresses` from the transaction's entry into a version-ordered owner register.
Schema admission rejects the retired routing-only descriptor as BehindSchema.
The current descriptor rejects routed addresses that lack original receipts as invalid fold sections.
Single-owner commits record the table and original writer receipt at that commit, with the key, label and ownership cell absent.
For R74 the transaction adds a point route for each addressable typed put or delete, keyed by its original receipt.
Exact row erasures also sign the existing ledger and possible survivor-repair positions with the row-id coordinate from the erasing effect.
The writer captures bound column coordinates from the same unmasked predecessor row for both positions before publishing the erase.
Only the stored writer positions count toward ordinary Changes slot pagination.
The signed route can carry one coordinate per bound column, and the checkpoint opens a distinct posting namespace for each selector.
The ordered predecessor binds the active enrollment columns before the writer signs a put or delete receipt.
A put uses its canonical typed column value, and a delete takes the coordinate from an earlier put in its arm or the last unmasked retained put of the row's generation.
Missing column coordinates yield no column posting, and old row-id routes retain their original ordering.
The route stores the lineage-keyed logical place, row-id coordinate and storage IID.
The address section carries no cleartext place, row key, label or image.
Owner shares restrict these routes by the same receipts as their routed addresses.
The owner builds copy-on-write range postings from the signed routes at append and checkpoint install.
Trimming history and rewinding the head remove the same signed positions and their postings together.
The name-bearing checkpoint section `RowAddressHistory` keeps those records after their log entries are collected.
The register keeps the floor commit for within-commit resume, removes earlier commits at a floor raise, and drops the undone suffix on restore.
A fork starts a fresh register on its own change line.
The hosted reader merges the signed positions into each table's positioned Changes page where row histories no longer supply the event.
A marker carries only its writer receipt and table, and a governed table admits the marker only under unrestricted visibility.
With only table membership available, the marker matches an every-place interest with no row filter.
In-place restores chain via `RestoreLink` back to genesis or `restorable_floor`; cuts strictly inside `(cap, marker)` are refused with typed `Undone{marker, cap}`.

The client [retained history walk](../../rust/crates/history/src/lineage/retained.rs) starts with the authenticated head marker.
Its caller chooses trust roots, checks the evidence of each entry and supplies pages.
[ChainPage](../../rust/crates/history/src/lineage/chain_page.rs) checks the authenticated entries for the client and the serving adapter.
Only the next marker travels in a request.
The local continuation also binds the database, exclusive physical and commit bounds and every newer surviving cap that could fall in an older rollback.
Only an exhausted birth or an authenticated floor above the missing predecessor closes the path.
Rechecking retained entries uses this same verifier from the authenticated tip.
An inventory with linked targets keeps its listed incarnation floor even for a retired cap below the database floor.
The same history owner checks a child’s [fork opening](../../rust/crates/history/src/lineage.rs) against both the caller’s selection and the signed birth commitment.

The authenticated head section commits to the cut and both length-delimited lineage and erasure payloads.
Restore compares those bytes before accepting even an individually valid empty erase register.
The last exact, compacted or closed erase position must fit within the restored head.
This detects section substitution under a retained head and relies on the enclosing root for the head's own authenticity.

Restore links and undone intervals use versions.
Each signed marker frame binds its version to its home LSN, which identifies the opened incarnation in named Heads and the floor inventory.
The retained restore index resolves the previous marker version to an LSN, where the reader verifies the predecessor's signed opening against both coordinates.
When a predecessor names a loss successor's first version F′, the chain ends at the successor's authenticated Exact singleton birth.
For an aligned `SucceedsLoss` birth with a surviving start cut, F′ is the signed version strictly above the birth's log position.
The index outlives the floor so the first retired incarnation in retained history still has a physical identity when its opening precedes the floor.
`RestoreDone.undone` stays in version coordinates.
A restore by time selects the last surviving version at or before the requested time, including versions that share the inherited floor's timestamp.
For a scoped rewind to an Exact cut, the restore proof carries the signed batch and a position-bound frame opening.
Cold rewind replay checks that the marker immediately follows the restored root on the home log, using their LSNs.
Initial receipt exposure and retries bind the parked head to the marker's signed LSN.
The parked head publishes the cap time from the signed marker opening, preserving an absent time.
The marker and surviving cut still order the undone interval by database version, including on an offset stream.
Replay and the cell wire verifier authenticate the opening before projecting a restore source's version through `FrameFacts::line`.
The evidence interpreter receives one seal-verified opening and returns its version and its kind on the Home line, its committed batch clock, or its restore commitment.
The host installs the interpreter for the signed frame arm alongside the cut verifier.
An aligned interpreter refuses a critical frame with `FRAME_EXTENSION_UNSUPPORTED`.
The head-register compare-and-set classifies each seal-verified predecessor frame with `FrameFacts::fence_time`.
The register walks the fenced prefix and resolves a terminal's original Pending slot or the preceding cut's pending witness before it publishes the recovered cut time.
The hiding digest is shared by the frame arms and is available without interpreting their clocks.
Exact Applied opens its coordinator evidence through the installed cut verifier and carries the neutral owner into the adapter verdict.
An Exact restorable floor carries the frame opening under the original batch seal.
`WriterSegment::decode_history` authenticates the segment against the caller's cell, database and retained writer authority.
The writer certification checks the pool in the original genesis even after a move.
An archive cursor, a retained batch and a surviving restore cut can all predate the current placement.
The marker produced by that restore belongs to the successor's pool at issuance.
The floor reader seeks authenticated home versions through the physical positions of live frames and archived packs.
The wire verifier authenticates the same opening, including its physical position, before comparing the floor version with a restore link.
The seal archive takes a typed LSN for physical reads and resolves logical floor versions by authenticating their home frames.
A projected restorable floor uses the applied logical frontier as its upper bound.
Its time bound uses History's first surviving version at or after the floor time, with the authenticated Restore marker as the first surviving version across an undone interval.
Pool adoption independently authenticates the Home anchor and bounds its LSN by the moved cut, while collection checks that the recovery floor version still has an authenticated archived frame.
Seal history uses the signed logical version of every physical boundary when checking for undo, including a frame outside the Home line.
The signed Home frame at a requested version is found by `sealed_frame::find_home_frame`, in the live log or in an archived pack.
A newer Control frame supplies no coordinate for a fork at an earlier version.
Fork birth inherits the parent's raised version floor so an earlier exact version at that timestamp stays retired across birth and checkpoint reload.
Fork and restore caps retain the resolved time and version in the catalog.
The fork-root opener receives the physical root LSN independently of the exact cut version.
The opened image supplies the inherited version bound for a fork, also where the parent's versions are offset from its log positions.
An inherited fork restore proof uses the signed selected version and must agree with the fold's immediate ancestor version.
Cold restore admission uses that inherited version before the child writes its first frame.
If the signed birth is read from the log, its physical position immediately follows the pinned root.
Replay checks that genesis also signs the authenticated inherited version, and starts a shared fork's own line above the versions its inherited files use.
Exact and filtered fork root bytes carry a logical selection and checkpoint LSN independently.
Opening the projected catalog checks the selection against the version kept in folded ancestry.
Timed fork and awake restore validate coverage using the publication's version frontier and use its LSN to select the registered root.
The retained batch-time port resolves an as-of timestamp to a database version.
Primary scans, signed index sections and rewrites apply that same cut, including when a parent file straddles the cut at one system time.
Census reconstruction also takes each table's definition from the rebuilt version.
A definition and its optional placement qualifier use the fold's assigned version and system time.
Deadline reconstruction applies later row and table removals by commit version, preserving an arm in the same commit as a removal.
Each in-place restore opens a writer incarnation at its marker and retires the one before it; `RestorableFloors` (`rtdb.data.v1`, `rtdb_cell::head_access::IncarnationFloors`) answers one floor per incarnation, live and retired, in one head observation, so a reader keys its records by incarnation and never pairs restore records itself.
The live incarnation takes the database's restorable floor `F`; a retired one takes `F` where `F` lies at or below the cap of the restore that retired it, otherwise that cap; an incarnation the chain does not list lies wholly below `F`.
Every floor is lowered to the lowest birth cut among the linked fork children a restore may promote in the database's place, and the answer is sealed by the pool signer under `rtdb.data.v1/restorable-floors/v1` (`rtdb_adapter_api::evidence::floors`), as purge receipts are.
The [receipt test vectors](../../rust/crates/adapter-api/testdata/receipts-v1.json) pair unsigned protobuf content and its canonical digest with the complete COSE_Sign1 seal.
`RaiseFloor` (`rtdb.data.v1`, `rtdb_writer::pipeline::floor_raise`) raises a database's history floor in one act: a `HistoryFloorRaised` control record folds into the retention register and, in the same fold (`TransactState::fold_control`, `BoundedCatalog::with_floor_raised`), into the head catalog's read floor, so every read below it is refused `CutRetired` on the writer, its followers and its next writer.
The act then raises the head annex's restorable floor and publishes a root at the head that records it as `writer_history_floor`, after which collection reaps the roots and segments below it; the writer's floor watch fires once, so the Changes feed pushes one `RestorableFloorsAdvanced`.
Once collection advances the durable `collected_before` bound, a held Changes feed sends `RetainedFloorAdvanced` with the signed `RetainedFloor` observation.
The automatic floor stops at a linked child's birth cut while the parent has decided nothing after it (`RetentionSnapshot::held_lane`), so that every child of a split can fork the one closing cut although the parent keeps sweeping expired rows.
The hold ends with the child's disposal or the parent's next decision.
The register behind it, `IndexHead::decided_through`, is folded from each record and kept in checkpoints as `DecidedThrough`.
On takeover the flush resumes a replayed raise still owed its annex or root publication and arms collection.
`DatabaseHandle::admit_replica_read` admits historical and followed reads against the live head register's floor and durable family-erasure masks in one seam.
A bounded follower read refuses both an `AtLeast` and an `Exact` bound below the live floor, even before its replica folds an acknowledged raise.
The floor refusal precedes the wait for replica apply, and the family-mask lookup follows it, so the masks are never older than the head (`MasksFollowTheHead`).
`RetainedFloor` reads the floor in force and the durable `collected_before` position from one head annex, under the database's footprint authority.
The pool's signer seals both fields under `rtdb.data.v1/retained-floor/v1`.
The signed `RetainedFloor` is the completion receipt when `collected_before` reaches the admitted raise.
It certifies that every history copy strictly below that position is unreadable.
Each segment key has been deleted and settled in both regions, and every RTDB-held root, held copy and lease below it has been released.
Keeper byte removal is best effort.
Until collection reaches the admitted raise, the signed answer reports the last certified boundary.
A raise is monotone and never passes a cut something still reads: it is clamped to the lowest of a live hold's cursor, a scoped hold's floor, a pinned read, a pending fork's pin and a linked fork child's birth cut, and its answer, sealed by the pool signer under `rtdb.data.v1/raised-floor/v1`, names the holder.
The adapter checks that the returned floor names the admitted database and that the reply echoes the requested cut.
Created and empty-loss births have aligned offset zero, while a fork, filtered or not, begins at the version after that of the root it is born on, which can lie above its physical position.
A fork filter's canonical form is the compact JSON of its sorted (table, place selector, optional id range) entries, committed in the signed birth as `SHA-256("rtdb/fork-filter/v3\0" || salt_f || canonical_filter)`; the domain moved to v3 when byte-range filters were removed.

### Tables exempt from restores

`TableDef.rewind_exempt` declares that no in-place restore takes anything back from a table.
A caller uses it for rows that must only go forward, such as a ledger of what it has already done outside the database.
RTDB gives those rows no meaning, and nothing but their definition tells such a table from another.

The flag is carried from the typed definition into the fold's `BranchTable`, for the table and its index tables.
`DbHead::outlives_restore` is the one question that reads, merges and the rebuilt census ask. A file of an exempt table takes the caps of births and none of a restore.

- **A restore** keeps every row and definition of the table. The registry `sys._tables` is itself one table that rewinds as a whole, so it can't keep one definition above the cut.
  A restore to a cut below the newest define or drop of an exempt table is therefore refused with `rtdb/restore-exempt-definition`, before anything is appended. A change to the schema of such a table ends the restores to every earlier cut.
- **A fork** starts with the definition and without a row. Each inherited definition shows rows from the first version of the fork on (`Definitions::empty_exempt_tables`), which is how a definition after a drop hides the rows before it. The files stay shared until compaction drops them. A filtered fork does not write them at all.
- **A successor after a declared loss** is the same database under another id, so it keeps the rows. The successor of a lost fork keeps none of its parent's.
- **The copy that a restore can keep** is a fork, so it starts without the rows too.

The first define of a name fixes the flag, across a drop too (`rtdb/rewind-exempt-immutable`).
Lifetimes, row deadlines, instant series, bounded totals and the text, vector and spatial indexes keep state for the whole database, which a restore takes back for every table at once. An exempt table can have none of them.
The erase of a unit reaches the rows of an exempt table as it does any other row, and a restore never undoes it.

## Feed history pins

`PinFeed` creates a named history pin in one database's retention register and logs its own `HistoryPin` control record.
The adapter admits `PinFeed` and `ReleaseFeedPin` against that writer before applying the principal-scoped id.
Ordering reads membership and the count together from the pin register at the keeper witness.
A closed name takes precedence over a previously refused settling key after the arm fence check.
A conflict can still supply the first known end of an early close or a later end for either fence.
Both engines use the rejection decision in `rtdb_history::history_pin` and fold the same `PinExpiry` before answering.
Hosted writers admit the separate `HistoryPinRejected` section lazily and judge the placement again under the new witness.
The section carries only a name or a request digest and the requested end.
The embedded WAL captures the changed register without advancing the data cut.
Equal or shorter evidence leaves both logs alone.
A witness reaching the greatest rejected expiry frees the name or key for ordinary admission even after restart.
The register has three classes, each with its own budget (R45, `PinRegisterBudget` in `spec/history.allium`): `read` holds of live readers (every cursor enrollment, and every feed pin its holder names `read`), `durable` holds that outlive their requester's process (version pins, workflow-retained holds and named time pins, which record the time of the version that stands at the time asked), and `system` holds the database's host takes for its own machinery (deployments, fork reservations, lagging wakeups, copies).
The `system` class is the host's reserve, so a holder that admits its application pins against its own quotas within the `durable` budget is never refused by the class.
Each pin names its class on the request and records it in its `HistoryPin` record, so a renewal, acknowledgement, replay and restore count the key in the class that admitted it.
A key contributes one slot, in its own class, across ordinary pins and cursor enrollments; a renewal naming another class is refused `PinConflict`.
At one owner a keyed wakeup lane with an armed or fired wake is itself a history hold.
Its least advanced constituent bounds explicit floor raises, the keeper's collection floor, and the readable root that sets the compaction horizon.
A lane without a wake holds nothing, and neither does an enrollment.
A lane that a birth left below it holds from the birth, because nothing below can be read there.
Every row change and every erase wakes its lanes in its own commit, so an idle lane is owed nothing.
The commit that wakes it moves its frontier to the commit before (`RowDeadlineIndex::stage_idle_lanes`), unless a restore or a definition that changes what the lane is owed lies in between (`DbHead::idle_lane_goes_on_from`).
The hold lasts until the wake is consumed or the enrollment is withdrawn, and is independent of the lifetime of a Changes connection.
A wakeup without a key holds no history: its host reads from its own cursor and rebuilds if the floor has passed it.
R60 restores reopen only a checkpoint whose lane frontiers are still retained.
A new pin in a full class returns `CapacityExceeded` naming that class and the requesting holder's own key (on the wire, the class; the request's pin id names the holder), never another holder or a count.
A full class never refuses another class: the `read` class is the read headroom, which no durable or system holder can take, and the `system` class is the host's reserve, which no application pin can take.
The default budget (`DEFAULT_PIN_LIMITS`) is 64 `read`, 192 `durable` and 64 `system` slots per database; the `durable` and `system` budgets together match the scoped-hold cap.
`DbHead::pin_register` and the embedded `pin_register` answer one `PinRegister`, built by `PinRegister::read`: each class's budget and its live members at a keeper-witnessed lower bound, and each quota account the reader names with its live members (`ReadPinRegister` in `spec/history.allium`).
The data verb `ReadPinRegister` exports it per database through the serving writer (`AdapterLifecyclePort::pin_register`, at a fresh keeper witness); it changes nothing, and a hosted reader names only its own accounts (scoped to its principal as its pins' accounts are), so it names no other holder but one: the live pin that keeps the oldest history, with its time, its expiry and the number of live pins, to a caller who may read the whole database.
A raise of the floor that a pin clamps names the pin to the same callers, and counts those that hold below the requested cut.
The control-fold backstop and recovery bound the largest possible settled count in each class.
Each request contributes the larger of its placement and release counts, since a single receipt decides them all.
The smaller side is temporary live excess, visible to operators and to unrelated admissions in that class.
The account and class scans use the same member step, with no global assumption that all live counts fit.
The register is the catalog's Budget shape: one admission decision, Logkeeper's `logkeeper_law::slot_admits` (named `rtdb_value::budget::count_admits_one`; Lean `Budget.slots`), decides each class (`Budget.classes`, `classes_admit_one`) and each account's quota, over the count `history_pin::charged` gives.
A holder never counts the register itself: the one occupancy figure is the register's.
A renewal of the same pin uses its existing slot.
A repeated feed hold that needs no renewal, and a history window that is already in force, append nothing, so the writer reads the log first and a deposed writer refuses instead of confirming what its successor changed.
It pins history from the system time of that database's batch at `after`, so an exact read at `after` or any later position through the head is not refused `CutRetired` while it holds; taking it below the restorable floor or past the head refuses `BasisRetired`, and its recorded cut is its own record's, after `after`.
It expires once the folded keeper-witnessed lower bound reaches `until`, never by a node's clock; an `until` more than the maximum history window (36,525 days) after the pinned time refuses `OutOfWindow`, on a renewal as on the first hold.
An `until` that comes too early is refused with the earliest one that can be admitted.
It stands in the remedy `PIN_END_TOO_EARLY` of `InvalidRequest` if the witness has reached the `until`, and in `earliest_until_micros` of `OutOfWindow` if the `until` is not after the pinned time.
An embedded cursor enrollment shares that register's `read` class and collection floor.
It pins the whole commit of a partial cursor and moves the pin only on consumer acknowledgement.
The deadline is fixed at enrollment and is capped at ten minutes.
Enrollment and replay use the earlier of the exact lifetime and retained-cut deadlines.
An overflowing cap loses to any finite cap, and an overflowing minimum refuses enrollment.
The writer reuses a grant only strictly before its warning and applies the same strict comparison to a fresh grant's witnessed upper bound.
Once the caller supplies the witnessed time at the one-minute warning, the embedded feed includes a typed notice with the pinned cursor and expiry, including on an empty read.
The durable retention register folds cursor enrollments and their acknowledged commit moves through `HistoryPin`.
An acknowledgement at or below the current pinned commit is already satisfied while the same enrollment holds, even if the acknowledged cut has retired.
The writer checks the enrollment and keeper-witnessed expiry before returning its fixed window without opening the historical cut or reserving a position.
The opening record position identifies the enrollment across replay and checkpoint, and a move must name that generation and preserve its original expiry.
The move replaces the cut in the same live quota slot and rejects an older position or time.
The writer checks the admitted head before opening the acknowledged commit.
At the ordered predecessor it returns the existing enrollment for an eligible acknowledgement at or below that enrollment's durable commit, without appending a record.
The current retention control and checkpoint descriptors carry cursor enrollments.
The current sample encoder omits the corrections field for an empty list and the decoder restores that list empty.
The single-owner writer resolves the cursor on its retained version line and starts the deadline from a fresh keeper witness.
The enrollment is admitted through the same writer ordering as a transition to multiple owners.
A live single-owner enrollment prevents that transition until expiry, so the floor cannot be transferred ahead of an outstanding consumer.
A range split (a terminal seal over filtered fork children) never waits for a hold, and carries none to a child: a fork child starts with no pins (`DbHead::fork_child`).
A split child holds only its own rows from birth, and no reader filters.
Its catalog starts empty (`TableCatalog::for_filtered_fork`) and has no parent root behind it (`inherited_parent_root`).
`Projection::rebuild` writes into it the rows that the `ForkScopeFilter` selects and no other, with their index entries, and `MaterializedCensus` counts those rows.
So a scan, a count, an erase, a compaction and the export of an image (`image_export.rs`) take every row of a child's files as the child's.
`SPLIT_CHILD_WRONG_FILTER` refuses a seal whose child was born under another filter than the one that the seal names.
Two limits. A child knows the names and definitions of tables that it holds no row of, which stays inside the installation.
And a fork without a filter is a whole copy, which reads its parent's files under a cap.
A filtered child is born with the index entries of the rows it takes (`read_set/selection.rs`), so it sweeps their expiries, erases them by unit and finds them by family.
Its root records that (`IndexRows`). A filtered child of an earlier build lacks the entries and records nothing, and `DbHead::require_index_rows` refuses an erase by unit there and in every fork of it.
The sealed parent is read-only: it folds nothing after its seal, so its restorable floor stays fixed at the seal (`SealedHold::pinned_floor`) whatever its holds' expiries, it takes, renews and releases no pin, and it stays readable from that floor through its terminal cut for its terminal retention hold (`retain_for`, which the sealing request names, at most the deployment's maximum history window), after which it is disposed; its holds never extend that.
So a reader pinned before a split finishes on the sealed parent, and new reads and holds open on the children (round-30 J8).
Typed snapshot reads of a sealed parent are a `Read` at an exact cut (`rtdb_adapter_server::cell::heads::route::sealed_read`): the queries a live `Read` answers, at one exact cut from the pinned floor through the terminal cut, with the cut's frame digest and Exact seal, refused `CutRetired` below the floor, `CutUnsealable` above the terminal cut and `BasisRetired{HOLD_EXPIRED}` outside the hold; a `Changes` feed of a sealed range pages the same history's changes under the same fixed floor.
The staged-publication register checkpoints the immutable directory root together with its staging-stock balance.
Protected parts keep ordered page references in their directory leaf so reachability can enumerate their payload allocations after a key puncture.
The same checkpoint carries the abandonment receipt tree even when the remaining staging charge is zero.
An edit decodes both its predecessor and its next root under the current staging root rules.
The staged-directory checkpoint and its edits each refuse superseded descriptor identities.
The history storage layer owns the staging leaf reference so reachability can read it independently of transaction bodies.
The leaf descriptor keeps its original `rtdb.tx.PublicationPartRef` wire name and field numbers.
The history storage layer opens its body through a complete ordered visit of the authenticated tree.
The sequence must match the declared length and digest, with fixed-size chunks and only the final chunk allowed to be short.
The staging root also owns a reverse custody tree keyed by digests of the units in pending row data.
It checkpoints both the part descriptors' unit digest lists and the reverse index that locates those parts.
Current catalog roots reach the staging tree, its live part bodies and its retained abandonment receipts.
The release ledger indexes the same facts by ordered version so a retirement edit can remove a bounded prefix strictly below the keeper-backed History floor.
Retirement stops at a release inside its retry window and deletes the index entry and exact release together.
A timed edit records either its strict cutoff or an explicit unbounded decision.
Fork birth references exclude the parent's staging graph.
When a checkpoint supersedes that graph, its retirement record compares the objects reachable from the two checkpoints.
Its control edit compares the exact predecessor and advances the register without moving the visible row cut.
That edit uses the same control fold as fork pins, retention and current-open fence enrollments.
Fork birth and restore start with an empty pending directory.


The hosted database runtime supplies the frame decoder and the head's readable schema inventory.
The aligned decoder opens the ordinary header and refuses a required extension on the authenticated replay path.
Replay checks newly admitted schemas before folding the frame's keeper witness or changing its stream position.

## Cold Parquet leaf codec and paging

`rtdb-format` owns `DataFormat` (`ArrowIpc` or `Parquet`), keeping the `parquet` dependency strictly inside Foundation Band 1 with zero leakage into index or query crates.
Compacted primary table data keys recognize both `.arrow` and `.parquet` suffixes above level 0 while L0 flushes and trie metadata files remain `.arrow`.
`rtdb-format::parquet` encodes `EventBatch` pages losslessly to ZSTD-compressed Parquet Row Groups (`INDEXED_COLD_ROW_GROUP_ROWS = 16_384`, `ARCHIVE_COLD_ROW_GROUP_ROWS = 65_536`) by dictionary-encoding `_iid` and `_op`, delta-encoding timestamps and integer governance columns, flattening the dense `op` union into `_op` and nullable `_put`, flattening polymorphic user unions into tagged structs, and recording the canonical logical Arrow schema under `rtdb.logical_schema`.
`ParquetEventFile` pushes put-column projections down to `ProjectionMask::leaves`, reconstructs the dense `op` union without copying `_put` payloads on the all-put fast path, and charges decode allocations to `MemoryBudget`.
`impl Paging for ParquetFile` validates `PAR1` magic and the Thrift `FileMetaData` footer before sealing, emitting page 0 for `[0..4]`, one page per Row Group with each `ColumnChunk` cut as `ChunkOf::Column(col_idx)`, and the final page for the footer.
`rtdb-format::EventFile` and `rtdb-catalog::io::{open_event_input, read_event_page}` hide Arrow IPC versus Parquet behind one leaf reader boundary.

## Recovery across restore eviction

A fork or import opens the registered source at its recorded cut and follows the retained birth manifests back to that owner.
An intermediate database need no longer be live, but a missing manifest cannot stand for an empty sequence of declared losses.
The installed catalog and fold must agree on their owner before the child inherits the source's obligations.

A compact restore retains the predecessor originally named by the marker.
Snapshot opening checks compact records followed by whole records in chronological order, using the same predecessor and time rule as live folding.
An opened frame and the fold share [the same record check](../../rust/crates/history/src/basis/interval.rs).
The predecessor, when present, is positive and below the marker version.
Only a positive cap can carry a data instant.
A missing instant stays absent, so a present lower timestamp endpoint is invalid.
The commit instant lies strictly between the two signed extrema and after any cap instant.
The physical marker position stays in the signed opening and is checked separately from these logical coordinates.

In the projected language of [restore admission](../../verification/verus/restore_spans/admission.rs), only the success bit of an attempt is observable.
At `i64::MAX - 1` a marker has no later usable time, so further attempts cannot distinguish its history from another exhausted history.
Away from exhaustion, fix a first marker at version one and a second attempt at version two.
Both have untimed caps immediately preceding them and therefore no hidden versions.
Choosing the second time to equal the later of two distinct first times accepts exactly the earlier history.
This forces `2^64 - 2` distinct states across all permitted first times, including the exhausted one.
Offsets from `i64::MIN + 1` attain the bound.
This counts projected record fields. It makes no claim that a particular issuer can realize every time.

Earlier undone intervals can be disjoint or nested.
The opener drops subsumed intervals from its temporary stack and rejects a new cap strictly inside a surviving interval.
The persisted links remain available for receipt and feed decisions after file reclaim.
The published root digest still authenticates the newest end of the sequence.

## Local database families

A single caller serializes the passive [family directory](../../rust/crates/typed-memory/src/memory/family.rs) and its live memory databases.
The [standalone example](../../rust/crates/typed-memory/examples/family.rs) drives a restore with a retained copy, continuation fork, terminal seal and retirement without a Store host.
A named fork writes a control entry immediately after its inherited cut.
It records no global, client key, retry receipt or external clock sample.
The lower-level fork remains available for a replica already supplied with the authoritative birth position.

The [family transitions](../../rust/crates/typed-memory/src/memory/family/transition.rs) register a root, fork a child and retire a member together with its history lease.
A directory turn records all changed heads under one epoch.
For expiry and control operations, `Families::control` checks capacity before handing over the engine and records a changed head even when the caller loses the reply.
A read or floor raise can still proceed at the last epoch.

A restore selects the database, position and exact time of a retained cut.
Selecting the current head consumes no stamp or epoch unless the caller keeps a copy.
In that case only the copy receives a birth entry.
A rewind checks the cap, deadlines and marker before registering the optional copy under the same erase ledger lock.
The copy starts from the old head and appears in the same intake epoch as the marker.
The caller holds the exclusive turn through publication of the directory, receipt and any host evidence.

On recovery, [retained restore admission](../../rust/crates/typed/src/suspension/recovery.rs)
uses the same order and marker rules as writer reconstruction.
The cap cannot exceed the suspension fence and the displaced head cannot precede it.
A cap at the fence must carry the same reading. An inherited erase can put the displaced head beyond the fence.
Only a rewind has a marker, immediately after that head even when the fence is older.
It advances the writer epoch once. Neither position nor epoch may wrap.
The host authenticates the fence, writer, successor and any requested copy identity.

The host owns naming, token keys, suspension, custody, reservation evidence and the retention tier.
RTDB checks the closing head and physical parentage before sealing the writer.
`Families::seal_split` requires a published writer and accepts live forks both before and after attachment.
The directory excludes roots and retained restore copies, and the shared ledger excludes terminal forks.
Every child must be distinct and match the original cut and filter commitment supplied by the host.
An ancestor source must lie within the shared prefix through every intervening birth, using the same rule as inherited receipts.
A failed check leaves the writer open.

The seal records the exact closing cut. A later inherited purge may advance the physical head, but cannot extend the ceiling for a fork or a sealed change page.
Each restore keeps the same `rtdb_history::basis::RestoreLink` used to open a history, including both times when the cap has a reading.
Collecting the cap preserves that reading. A branch remembers its inherited restore separately from the branch's own change feed.

Use [`Families::submit`](../../rust/crates/typed-memory/src/memory/family/transaction.rs) for an unticketed submission.
An integrating host calls `Families::transact` under its exclusive writer.
The engine compares the retry horizon with the witnessed clock before offering any fresh admission.
A retained receipt gets an immutable comparison against the incoming request.
Only a fresh attempt receives a consuming `Fresh::execute` capability over that request.
The family orders it against the captured predecessor with the admitted clock.
The installation hook folds the clock and publishes the prepared order in one journal turn.
A stationary refusal or replay consumes no epoch, and a retained or expired answer remains available when epochs run out.
A new head requires capacity, including a purge resolution triggered by a replay.
The directory accounts for a published head even when the answer was lost or redacted, and drives settlement from the erase ledger.
A member that cannot publish stays masked and appears in `SettlementReport::deferred`.
Other members can finish in that turn.
Retry from any surviving member of the family, including after the issuer retires.
The caller drives retries. There is no background worker.

For a volatile or jointly checkpointed family, `Families::progress` also visits the live members whose retained histories still name erased keys.
Each member collects through its own latest such commit subject to its own cursor, wakeup and fork holds.
A pin released inside the erase can let the key disappear at the same floor without a new commit or intake epoch.
The report gives the requested and effective floor, clamp and remaining key work per member.
Simulations that deliberately retain masked history can request only the linked writes via `Families::resolve`.
Independent local journals use their own checkpoint and media-removal protocol.

Each local subject intake seals its root, selection, effective scope, family retirement revision, epoch, current member and exclusive position.
A later birth is outside the intake.
Retirement invalidates a continuation even if the retired member had already been visited.
This conservative choice allows bounded cursor size and never skips an unavailable member.
Local traversal meters member visits and bytes, and caps returned hits.
Hosted traversal also meters examined candidates on the routed reader.
Both readers apply the typed member-answer predicate to fixed ceilings and check forward progress.

Copy a linked simulation with Families::fork_members under the same lock.
This creates one independent ledger per family, rebinding every member history and outstanding purge obligation.
Copies and full directory images also rebind live parent holds at the original fork cuts without overwriting later child witnesses.
Family image version 6 and individual snapshot version 14 reject older images.
The directory image alone contains no engine history.
The memory snapshot file format for an individual engine and the local WAL directory remain single-database formats.
For atomic local persistence use the [family journal](storage.md#local-durable-families) under one directory lock.
Its publication does not span machines.

## Maintaining a projection across restarts

[Population maintenance](../../rust/crates/derivation/src/population.rs)
accepts a guarded [publication source](read.md#private-transition-observations), a [checkpoint journal](../../rust/crates/derivation/src/checkpoint.rs) and a projection.
The journal exposes one complete image, its generation, a size preflight and an acknowledged or uncertain checkpoint.
An attachment with an unconsumed suffix cannot act as a checkpoint.
The source can observe the hosted writer while the journal remains local.
The [closure protocol](../../rust/crates/derivation/src/closure.rs) supports both held synchronous loans and authenticated asynchronous observations.
A standalone host can maintain and retire a projection without linking the in-process database.
The same [lifecycle](../../rust/crates/derivation/src/lifecycle.rs) admits publication and recovery for hosted and embedded copies.
A host persists each new inventory before acting on its answer, following the [storage contract](storage.md).
Every page must observe the exact selected head, including the time.
A new catalog must pass projection admission even when it yields no rows.
A refused release or stale selection never authorizes a fallback population.
The hosted adapter preserves [typed publication refusals](../../rust/crates/history/src/archive.rs).
Renew the grant after revocation, reacquire the source after a head or closure change and retry the original observation after a provider outage.
Unknown authority blocks release until the host can establish current standing.
None of these refusals proves collection.
The caller supplies the authorized relations, exact current cut, key count limit and a scope
that changes with the key codec, grant or program. Only the source tip and the scoped
[contribution image](../../rust/crates/typed/src/replication/population.rs) survive a restart.
The reducer starts afresh after the source admits the predecessor. Each subsequent turn
supplies consolidated signed weights, including an empty correction for a silent step.

The caller retains the expected tip independently. A current tip replays the answer without
rewriting the journal. Otherwise RTDB narrows oversized suffixes to complete pages, folds them
in order and checkpoints once at the target. An indivisible oversized turn or failed fold
leaves the old checkpoint selected. An invalidation or collected prefix requires retirement
under the original authority. A different writer cannot authorize that retirement.
The final source guard covers the release callback. A callback failure after publication
does not undo the checkpoint. The host owns delivery retries, dormant journal reconciliation
and custody of the journal, keys and external copies.

## Reading pool history

[Coverage](../../rust/crates/history/src/feed_coverage.rs) is the passive client register of a sampled pool feed.
It retains the last delivered position, the routes that cannot count as swept and the reads that a page still owes.
A probe borrows that state exclusively across the caller's route exchange.
Cancelling the exchange leaves the observations due.
The caller supplies interests, timing and authorized route reads.
The server owns the head sweeps and the keeper history, as [Control Plane](control-plane.md) describes.

### Host journals and writer receipts

A host that already owns a single-writer encrypted journal can use `ManagedCheckpoint` for its registered database family.
The first decision captures a manifest.
Later decisions encode changed cuts, retire missing cuts and bind host metadata to the same transition.
The manifest uses the family directory's 128 MiB limit.
The encoder compares weak references to immutable retained entries, so a detached replacement can change a cut even at the same position.
The host authenticates the segment and publishes the staged successor after its file barrier.
Only the directory owner can attest a physical removal.

`historical_cut::Frame::receipt` verifies the position of a writer opening and the placement of singleton births and newly issued restore markers.
The caller still admits a writer for its cell and applies pool policy.
A portable archived marker can be resealed.
A memory read admission proves local coordinates, while a durable local admission additionally requires a ready disk writer.
Neither is a keeper certificate.
