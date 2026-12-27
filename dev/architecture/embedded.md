# Embedded typed storage

[RTDB embedded](../../rust/crates/embedded/src/lib.rs) binds databases to Logkeeper's local client, keeper and register, in one of two ways.
A standalone database keeps its decisions in log segments with signed frames, through the [decision log](../../rust/crates/frame-evidence/src/decision_log.rs).
A registered installation or a family keeps opaque images in the [journal](../../rust/crates/effects/src/journal.rs), which the [storage chapter](storage.md) describes.
The sections below hold for the standalone database unless they name an installation.
The installed family profile admits 128 MiB images. The opaque journal limits each stored object to 256 MiB.

## The interface

`EmbeddedDatabase::bind` puts a standalone database under an authority. It then answers `rtdb_client_api::Database`, the interface that `rtdb-client` answers for a hosted database. [The client chapter](client.md) states what both promise.
A bound handle is the database under one principal and one scope filter, and `with_authority` gives another caller its own.
A call works on the caller's thread and holds the database for that long.
Only `changes` waits, and it holds nothing while it does: each turn that can have committed wakes it, and it looks again.
Work that the host does on the database itself, such as a sweep or a checkpoint, goes through `EmbeddedDatabase::turn`, so that followers hear of it.

A handle with an unrestricted scope also lends its [archive](client.md#archives-and-replication): it holds the database while the custodian of a copy publishes.
`DirectoryJournal` keeps the private image of one derived copy in a directory of its own, sealed under its own key.
[`Simulation::stepped`](../../rust/crates/local-log/src/simulation.rs) runs the log on one thread and on the host's clock, so that `rtdb-sim` repeats a run from its seed.

## The decision log

`DecisionLog` is the port between the typed writer and the log.
An opening exposes the same nonzero random incarnation as the sealed birth root.
Every checkpoint carries that incarnation even after the earlier image is erased.
A fresh creation with the same database ID and key has an independent incarnation.
The v2 root requires a fresh installation.

The port carries whole decisions: the kind, the tip before and the tip behind, and the bytes.
A tip is the decision sequence, the logical version and the stationary ordinal, which counts the decisions since that version was taken.
Every barrier has one of four outcomes.

| Outcome | Meaning |
| --- | --- |
| Held | Every decision up to the tip is durable |
| Refused | Nothing of the barrier is in the log, and nothing of it ever will be |
| Unknown | The writer stops, and the claim names what a later opening has to settle |
| DeclaredLoss | The database ended by declared loss. The certificate identifies a durable point. Coverage says whether it reaches the claimed positions. Neither value establishes whether this packet landed. |

RTDB constructs a [claim](../../rust/crates/frame-evidence/src/decision_log.rs) from the batch before sending it.
The last record's commitment binds the decision header, including the version and stationary ordinal.
The proposed tip counts the decisions since the prior tip.
After a new opening seals the originating segment, Logkeeper settles the physical append.
For an admitted append RTDB checks the last commitment against that packet and derives the sequence from the segment opening and final position.
Missing or inconsistent evidence fails settlement.
A checkpoint retires the claim along with the segment, and from then on only the retry identity of the submission answers.

The [submission result](../../rust/crates/embedded/src/database.rs) distinguishes a physical refusal, an uncertain claim, certified loss and a withheld live reply.
`Withheld` preserves the new held tip if this call advanced the log, along with any subsequent maintenance failure.
A retry may have used an earlier receipt without writing anything. An absent new tip or a storage error cannot establish that the request was excluded.
Use the original retry identity to recover a logical answer.

`EmbeddedDatabase::open(dir, key)` is the whole opening for a host that has a directory and a key.
The public identity of the database is a domain-separated hash of the key, so one key never serves two databases.
`open_local` takes the identity, the limits and the clocks from the host, and `open_memory` opens a simulated disk, through the same code.

### Repair in place

A standalone host orchestrates no repair.
An opening recovers what a crash left and goes on with an interrupted retirement.

An uncertain append or an interrupted checkpoint stops the engine, which then answers nothing.
The next call that takes the database exclusively drops the engine, which frees the lock of the directory, and opens the log again from the same recipe.
`submit` does this within the call: it settles the claim and asks the same request once more, and the retry identity makes both attempts one decision.
`Unknown` reaches the caller only if that opening or the second attempt failed too.
Then the database has no engine, and each later call tries again.
Declared loss is final and starts no second attempt.
An answer that is still being delivered holds the directory, so an opening in place waits for it by failing as `AlreadyOpen`.
Calls through a shared reference, such as `cut` and `snapshot`, never open anything.

A checkpoint that is due runs before the next submission.
In a bound database over a directory the [upkeep](../../rust/crates/embedded/src/upkeep.rs) runs it earlier: one thread, woken by the turns of the database, that also opens a stopped database again.
It sleeps while nothing is owed, and tries failed work again after a pause of one second that doubles up to one minute.
Dropping the last handle waits for it.
A simulated database has no such thread, so its host keeps the schedule.
The linked and the registered modes keep their host's own settlement, because their projection is the host's.

The database and log coordinate these parts.

| Part | Job |
| --- | --- |
| `cache.lock` | Serializes creation of every on-disk storage kind through publication |
| `session.lock` | Tells a second opening at once that the database is open |
| `images.lock` | Shared from head validation through reply delivery, exclusive during creation, takeover and checkpoint changes through retirement |
| Head register | Decides who may write, and every live answer asks it first |
| Keeper lock | Keeps two processes from the keeper's files |

A missing session lock cannot let a successor take over during delivery. Keep the image lock file in place and use a filesystem that honors shared and exclusive locks.
An existing directory without its log or its images never opens as an empty database.
Only the creator calls `LocalLog::create`. Reopen requires the recorded keeper incarnation and a Hot head.
The [image codec](../../rust/crates/local-log/src/images.rs) authenticates the database, that incarnation and the birth or checkpoint purpose in both the root and image.
The birth installs the digest of the first root in the annex of the head, and every seal keeps it.
The predecessor of the first segment is empty and names no root, so an opening before the first checkpoint compares `birth.root` with that digest.
A checkpointed log compares its root with the digest that the checkpoint signs.
An opening refuses a head without the birth digest and a root with another one, before it opens the root.
The creator syncs `creating.<kind>` before clearing any unfinished payload, then renames it to `ready.<kind>` and syncs the directory after the first image is durable.
Only the same kind can restart an interrupted creation. The kinds are standalone, family, installation and attachment.
Installation and attachment keep the exclusive cache lock for the session. A family opening shares it through the directory barrier and leaves takeover to Logkeeper.
`Directory::present` guides a host choosing between open and create. The operations check ownership again under lock.
An unmarked store, mixed layout, conflicting markers or foreign contents cannot be opened or cleared. Recreate older stores in a fresh directory.
The simulator stores creation markers, images and roots on the keeper's simulated disk in a separate namespace.
Each simulated opening has an image lock in memory with the rules of `images.lock`: replies share it, one checkpoint or takeover excludes them, and nobody waits.
RTDB chooses their names and publication order. The disk owns staging, recovery of unfinished publications, faults and crashes.
Only a matching unfinished creation under the host lock lets Logkeeper discard simulated keeper state. A standalone log already on the disk blocks creation.
Local keeper stores and RTDB's image directory both require full sync on Apple platforms.

## Composition and admission

The type parameter of `EmbeddedDatabase` selects which authority the host owns.
The default `Standalone` mode uses signed log time.
[`Registered` and `Linked`](../../rust/crates/embedded/src/registered.rs) bind an installation clock for physical retirement and share the journal owners in typed memory.
The selected mode is fixed at opening.

| Mode | Opening | Publication and observation |
| --- | --- | --- |
| Standalone | `open`, `open_local` or `open_memory` | One signed decision log, guarded `observe_source` |
| Registered | `open_registered` with explicit `Create`, `Open` or `Settle` | A group of decisions with opaque host metadata, guarded `observe_source` |
| Linked | `create_linked`, `open_linked` or `open_linked_and_settle` | One registered roster, all member changes and evidence edits, guarded `observe_member` |

A registered checkpoint has the RTDB-owned `RTDBREG1` envelope.
The host supplies the database identity, wrapping key, initial token key, metadata codec and a projection implementing `Recovery`.
RTDB loads that projection and replays its opaque bytes with each installed transition.
Only a successful replay returns the writer and projection together.
The host must keep its projection schema version inside its own bytes.
Use a fresh directory after changing the checkpoint format.

For a group, call `begin_group` once and `begin_reply` per request.
Use `submit_projected` or `register` to change the database and attach the host contribution to the same decision.
Call `settle_turn` and `defer` before the next request.
Only the matching completion from `end_group` can release each deferred value.
On failure discard each deferred reply against the failure to obtain only that turn's physical outcomes.
A live source is unavailable during a group or while the writer owes a clock decision.
A linked host projects the entire roster and opaque evidence before `publish`, then reacquires a generation guard before delivering replies.

[`run_inline`](../../rust/crates/embedded/src/inline.rs) executes passive memory observations and family scans on the current thread, including inside Tokio.
These operations can cooperatively yield without waiting on I/O.
RTDB limits them to 4096 polls per operation and reports `Suspended` if no answer is ready.
The bound neither grants extra query work nor permits waiting for an external event while holding a writer.

The composition crate joins the typed writer to the [local keeper](https://github.com/bijectionhq/logkeeper/blob/main/docs/endgame/LOCAL.md).
Use the same database identity, logical judge and recovery fold on local disk and on a simulated disk.
The composition owns the host calls for opening, waiting for barriers, settling uncertain appends, checkpointing and retirement.
Directory keepers run background tasks and blocking work on the embedded worker while using the supplied clock and entropy.
Simulation keeps its own scheduler. A host runtime port binds to the worker before use, even if the caller's runtime has ended.
Append observation uses the same timeline for its ten-second timeout. A ready reply wins at the deadline.
The standalone log uses Logkeeper's default quiet window and waits the full `fence_retry_after` delay before another seal attempt.
The passive typed database emits a complete decided record on the caller's task.
Before appending, the writer counts the next full checkpoint through the native snapshot codecs, including indexes, retained answers, outstanding claims, reserved erase publication slots and the checkpoint envelope.
Only the lengths of identical immutable history entries can be reused across admissions.
The installation contributes a bound for all its metadata after replay and at each new projection, including any growth possible during collection.
A rotation freezes the bound with the snapshot and refuses a larger host encoding.
An installed session returns the held checkpoint expectation from `finish_rotation` or no expectation for an abandoned encoding.
`RotationError` distinguishes a capacity refusal, a failed publication, a failed removal receipt and failed delivery.
Receipt and delivery failures preserve the held checkpoint. Recovery can separately report a failed receipt repair.
Pass `uncertain()`'s expectation to `RegisteredOpening::Settle`. Its callback runs after replay and host admission, before repair can write a new receipt.
The callback reports physical settlement even if opening subsequently fails. It grants no right to serve a logical answer.
A record in the log is the 40-byte stamp of its decision, which is the resulting position and digest, and the sealed entry.
Logkeeper authenticates each record and its position, so RTDB adds no checksum, length or sequence of its own.
Replay requires consecutive ordinals up to the end of the log and compares each stamp with the decision that the entry leads to.
The stamped decision and the complete checkpoint must each fit the keeper object limit.
A standalone decision fits one append of the log, which is less than an image.
Capacity refusal leaves the writer live and settles any previously witnessed clock separately.
A standalone image is limited to 256 MiB by default, and a configuration above 1 GiB is refused.
A submission that only deletes, retracts, drops, sweeps or erases keeps to the 1 GiB alone, so a full database can become smaller.
These are design limits for the whole-image implementation, pending measurement.
Do not infer a maximum single append from them.
Every decision must independently fit the selected keeper's batch and record limits.

An opaque attachment supplies the size of its entire next host checkpoint alongside each decision.
The host includes retained bytes omitted from the delta and any sealing overhead.
RTDB adds the checkpoint generation and ordinal envelope, checks both objects and keeps the existing lease live on a capacity refusal.
The host can call `check_append` before evicting dependent cache entries.
The journal checks again at publication.

## Physical order and logical versions

The database registration binds one installation, database ID, storage incarnation and keeper head.
Logkeeper issues the storage incarnation once at store creation and retains it across writer takeovers and checkpoints.
The adapter binds both the installation and incarnation to each retry expectation and decision identity.
Settlement on another store fails before consulting the receipt window, even if its database ID and bytes coincide.
Simulated installations have a separate namespace and keep the case's initial incarnation draw through recovery.
Each segment has a genesis with a fresh writer, selected predecessor and retained checkpoint reference.
The first frame of a segment is its opening, which names the tip that the segment goes on from.
On reopen the typed engine validates the selected image and its tip before asking Logkeeper to fence the previous writer.
That fence fixes the end and can leave an empty successor if recovery fails.
RTDB skips empty segments, checks each opening against the replayed tip and applies every decision once while holding the exclusive image turn.
Only after the typed engine accepts the full suffix and its projection does it activate the writer, publish the new opening and resume interrupted retirement.
If replay fails, the next attempt checks the same suffix and still has the predecessor images.
One native decision occupies one frame.
A grouped barrier covers several complete frames.
A reply for any one of them requires the entire claimed batch to be held.
A failed or ambiguous barrier stops the session.
Preserve the originating append expectation for settlement on reopen.
Each withheld reply owns the ordinal interval it added, even if it made several decisions.
Discarding it against its failed group exposes the held decisions, uncertain or refused append and unattempted decisions within that interval.
The host can ask the reopened journal to settle the exact uncertain expectation.
This physical settlement confers no authority to release the lost logical answer.

For opaque journals, Logkeeper classifies each append and checkpoint independently on local and simulated media.
An attempt on a stopped writer is refused and leaves the original uncertainty unresolved.
An attachment preserves the expectation in `CommitError::Unknown`, including when the keeper succeeded but delivery lost its generation guard.
Reopen, finish replay and call `AttachmentJournal::settle` before any replacement can retire the evidence.
An expired receipt returns `Retired`. It cannot establish exclusion.
Staging faults use Logkeeper's test support so RTDB has no dependency on the keeper's private filenames.

The [public header](../../rust/crates/frame-evidence/src/frame_header/decision_kind.rs) of a standalone frame carries the decision kind and the stationary ordinal, and the frame commitment covers it.
So a verifier refuses a stationary frame as evidence for a version without reading the body.

The canonical body starts with the existing [decision kind](../../rust/crates/typed-memory/src/durable/stored.rs), the prior logical version and the resulting logical version.
It binds the database, schema generation, decision fingerprint, result commitment and exact typed payload.
The opaque record commitment covers that entire encoding.
The installation's Store metadata remains an opaque field where admitted by the typed codec.
A log position is always relative to its segment and must travel with the segment identity.

| Tag | Payload | Version rule | Ordinal |
| --- | --- | --- | --- |
| 1 Submit | Decided transaction, including ordered refusal, retry outcome and row versions | A later version | Zero |
| 2 Register | Pin, cursor, retention or writer registration | Current version, or the next where a hold takes a position | One more, or zero at the next version |
| 3 Answers | Recorded read and prepared answer bodies | Current version | One more |
| 4 Firing | Deadline transition and resulting obligations | Current version | One more |
| 5 Collection | Physical collection and retained evidence | Current version | One more |
| 6 Witness | Settlement observations and dates | Current version | One more |
| 7 Publication | Selected publication, including stationary acknowledgements | Current version | One more |

Opening requires the genesis, batch seal, frame opening and commitment path of the [history certificate](../../rust/crates/frame-evidence/src/certificate.rs).
Only a Submit or the opening of a segment may witness a database version.
A stationary frame may be necessary for recovery without becoming that witness.
Replay starts at the authenticated checkpoint boundary, checks each predecessor and expected result, and discards the entire candidate on disagreement.
Neither recovery nor replica application invokes the application or its guest code.

## Row-version record

A submit holds zero or more ordered row changes.
Each change carries relation identity, schema generation, immutable row identity, operation, predecessor revision or explicit absence, resulting revision, validity interval, place and the typed value or tombstone.
The frame supplies system order.
A replacement consumes exactly the revision it names.
The correction of an earlier valid interval appends a new system observation.
The same committed changes feed indexes, maintained views and the scoped delta stream.

A scoped projection includes only visible places and the rows, labels and unit handles released to that enrolled scope.
Translate revisions and cursors into that scope's namespace before export.
A cut, a page and a row version carry no erasure epoch.
An erase reaches a replica as the withdrawal of what it removed.
A hidden mutation must leave visible contents, revisions, metadata, chunk addresses and continuation unchanged.
A loss of visibility removes the old visible version even when no replacement row is releasable.
The applied cut and the scoped cursor are one row of the replica's data database, in a table that only the installation of a page writes.
One decision puts the rows of the page and that row, so one barrier makes both durable.
After an unknown outcome the next opening reads the row, which says whether the page is there.

| [Index kind](index.md) | State that must follow writes and erasure |
| --- | --- |
| Ordered | Ordered place, key, row identity, intervals and covered payload |
| Text | Terms, scoped statistics, analyzer and admitted filter fields |
| Vector | Vectors, router generation, model binding, filter fields and calibration |
| Spatial | Geometry, partitions, bounds and exact residual inputs |

The engine in memory states what it serves in [`capability`](../../rust/crates/embedded/src/capability.rs).

| Kind | Typed memory | How it answers |
| --- | --- | --- |
| Ordered | Present | Range over the key order |
| Total | Present | Maintained counts and sums of a group |
| Spatial | Present | Index candidates with an exact residual test |
| Text | Present | Ranked postings with scoped statistics |
| Vector | Present | Exact scan of the vectors that the filter admits |
| Maintained view | Missing | |
| Restore | Out of scope | A family directory orders the lifecycle of its members |

A missing kind refuses at Program admission. It never falls back to a scan.

Scope admission precedes chunk creation, index observation and comparison.
Purge covers the index head and retained sections, including learned router generations when present.

## Checkpoint and clocks

Capture a complete retained image at one held frame boundary.
Retain writes after that boundary until the successor genesis refers to the exact image and covered version.
A standalone checkpoint has six steps, and a later one never starts before the earlier one is durable.

1. Acquire the image lock, check the selected writer, and write the image and then the root that names its digest. The log's directory seals each of them under a fresh key that it keeps. Capture the old file names.
2. Reseal the log onto a segment whose genesis names the root. The head register selects it.
3. Drop the keys of every other image and root from the log's directory, in one durable step.
4. Retire the keys of every segment that the image covers.
5. Drop these segments at the keeper.
6. Wait for the signed `Dropped`, then remove only the captured roots and images, in that order, before releasing the image lock.

The key goes before the bytes, so a crash between the two leaves bytes that nothing opens.
RTDB derives no key: the host's wrapping key opens the log's directory, and that directory holds the key of each image and root.
An opening also drops the keys of an image that was sealed and never stored.
An erase that the checkpoint settles gets its date from a stopwatch started after the last step, so the date never precedes the removal.
If that time cannot be read, the removal stands and the erase stays pending until a later checkpoint dates it.
The next opening finds what an interrupted checkpoint left and completes the steps before it answers.
A requested erase immediately starts this protocol even when periodic compaction is disabled.
Erasure remains pending through retirement of all dependent segments, keys, cached chunks, retained answers and outbox copies.
A failed step retains the evidence needed to resume it.

Physical order and takeover never consult a clock.
An installed session holds the keeper generation guard while copying a live answer to its caller.
The host serializes that copy with publication and releases the shared guard before a writer takes exclusive access.
An idle receiver holds only an opaque answer epoch, so it cannot block a checkpoint.
Delivery checks the epoch under a fresh guard even for a group of reads that appended nothing.
A checkpoint retiring eligible erases changes the epoch before any further answer can leave.
The host supplies time and a keystore callback.
The effective local time is the maximum of the last held sample and the host observation.
A backward clock stalls time.
A forward jump of up to 24 hours counts as elapsed time.
A longer one is held back: the clock reading reports it as a diagnostic, and time goes on from the last held sample at the pace of the monotonic clock.
Decisions go on meanwhile.
Every erasure that a lifetime triggers is held back as well: expiry sweeps, deadline firings and the collection of an age window.
A database that was closed for more than 24 hours looks the same from inside the process.
An administrator confirms the clock, or the host does with a time that an authority signed, and the host's clock has to be within ten minutes of it.
A requested erase never waits for the clock.
The replica compares local time to the authority's signed issue time at synchronization.
The wrapping key stays outside the directory.
An opaque journal reports its clock, confirms it and replaces its wrapping key through the [journal port](../../rust/crates/effects/src/journal.rs). The simulated journal has neither a clock nor a key and refuses all three as unsupported.
The configuration and the open log clear their copies of the key and of the plain checkpoint image when they are dropped.

## Ledger ownership

The installation ledger is a typed database.
The shell owns the meaning of its rows and the grants that admit them.
RTDB owns their versions, indexes and recovery.

| Ledger family | Durable contents |
| --- | --- |
| Installation | Identity, program and environment references, data database binding, configuration and grant revisions |
| Enrollment | Device and actor binding, custody handle, scope, validity and revocation |
| Replica | Retained chunks, revision map and outstanding withdrawals |
| Intent | Original signed request, logical insert identities, prerequisites, rebase decisions and unresolved receipts |
| Work | Task leases, outbox requests, provider observations, unknown effects and inquiry evidence |
| Retirement | Outstanding reader and replica holds, erase acknowledgements, key retirement and removal evidence |

The data database holds canonical application rows, and the applied cut and scoped cursor of a replica beside them.
A cross-database change cannot claim an atomic commit from two independent barriers.
Record the obligation first, carry its stable identifier into the data decision and confirm it from retained data evidence.
A restart settles the original identity before advancing the ledger.
A retained unknown reply never authorizes a second provider call.

## Local writer evidence

`MemoryDatabase::local_commit` accepts only a logical version. RTDB
derives the commitment from the keyed native ancestry, local database,
version and incarnation. This binds the decision identity and selected
branch. Register steps commit to ordering, not private host metadata.
An inherited birth, a gap and a future position have no local commit.
After row collection, a comparable applied decision retains its original
commitment and clock. A restore commits to the native marker and cap link.
Its cap reading, including untimed genesis, is signed separately from the
marker commit reading. A purge signature covers the native completed
volatile report and erasure identity in a separate domain. Host custody
fields remain outside all three signatures.

A host reads retained frame times with `retained_stamp`, including the inherited birth.
Use `local_retained_frame` for current local history and `local_commit` to obtain a signed opening.
For reconciliation, `retained_applied_frames` enumerates unexpired, unmasked applied receipts with their original writer heads, commitments and retry horizons.
The list can include inherited decisions, which do not confer local signing authority.
A host can checkpoint its sparse custody annotations independently of these native directories.

Pin `local_writer()` when opening a trusted database. The Ed25519 key is
derived from the private database secret and the immutable database identity.
The public key in a receipt alone cannot establish trust. Recovery retains
the same pin, while another installation with the same public name and a
different secret cannot authenticate as this writer. Local evidence assumes
a trusted installation for secret custody and rollback protection.
It does not certify replication, stable storage, physical erasure or a
hosted Logkeeper chain. The operator must supply the journal wrapping key
on every open and keep it outside the journal's files and backups.
