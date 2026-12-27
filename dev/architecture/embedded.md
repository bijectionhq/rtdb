# Embedded typed storage

[RTDB embedded](../../rust/crates/embedded/src/lib.rs) binds standalone databases, registered installations and families to Logkeeper's local client, keeper and register.
The [storage chapter](storage.md) describes the installed profiles. A registered database uses the same opaque journal for its checkpoint and uncovered decisions.
The sections below set the wider target, including pre-admission sizing and portable cut evidence.
The installed family profile admits 128 MiB images. The standalone keeper limits each stored object to 256 MiB.

## Composition and admission

The composition crate joins the typed writer to the [local keeper](https://github.com/bijectionhq/logkeeper/blob/main/docs/endgame/LOCAL.md).
Use the same database identity, logical judge and recovery fold on local disk and on a simulated disk.
The composition owns the host calls for opening, waiting for barriers, settling uncertain appends, checkpointing and retirement.
The passive typed database emits a complete decided record on the caller's task.
Before appending, the writer counts the next full checkpoint through the native snapshot codecs, including indexes, retained answers, outstanding claims, reserved erase publication slots and the checkpoint envelope.
Only the lengths of identical immutable history entries can be reused across admissions.
The installation contributes a bound for all its metadata after replay and at each new projection, including any growth possible during collection.
A rotation freezes the bound with the snapshot and refuses a larger host encoding.
The framed decision and the complete checkpoint must each fit the keeper object limit.
Capacity refusal leaves the writer live and settles any previously witnessed clock separately.
Use 256 MiB by default and refuse configurations above 1 GiB.
These are design limits for the whole-image implementation, pending measurement.
Do not infer a maximum single append from them.
Every decision must independently fit the selected keeper's batch and record limits.

## Physical order and logical versions

The database registration binds one installation, database ID, storage incarnation and keeper head.
Logkeeper issues the storage incarnation once at store creation and retains it across writer takeovers and checkpoints.
The adapter binds both the installation and incarnation to each retry expectation and decision identity.
Settlement on another store fails before consulting the receipt window, even if its database ID and bytes coincide.
Simulated installations have a separate namespace and keep the case's initial incarnation draw through recovery.
Each segment has a genesis with a fresh writer, selected predecessor and retained checkpoint reference.
One native decision occupies one frame.
A grouped barrier covers several complete frames.
A reply for any one of them requires the entire claimed batch to be held.
A failed or ambiguous barrier stops the session.
Preserve the originating append expectation for settlement on reopen.
Each withheld reply owns the ordinal interval it added, even if it made several decisions.
Discarding it against its failed group exposes the held decisions, uncertain or refused append and unattempted decisions within that interval.
The host can ask the reopened journal to settle the exact uncertain expectation.
This physical settlement confers no authority to release the lost logical answer.

The canonical body starts with the existing [decision kind](../../rust/crates/typed-memory/src/durable/stored.rs), the prior logical version and the resulting logical version.
It binds the database, schema generation, decision fingerprint, result commitment and exact typed payload.
The opaque record commitment covers that entire encoding.
The installation's Store metadata remains an opaque field where admitted by the typed codec.
A log position is always relative to its segment and must travel with the segment identity.

| Tag | Payload | Version rule |
| --- | --- | --- |
| 1 Submit | Decided transaction, including ordered refusal, retry outcome and row versions | Next version |
| 2 Register | Pin, cursor, retention or writer registration | Current version |
| 3 Answers | Recorded read and prepared answer bodies | Current version |
| 4 Firing | Deadline transition and resulting obligations | Current version |
| 5 Collection | Physical collection and retained evidence | Current version |
| 6 Witness | Settlement observations and dates | Current version |
| 7 Publication | Selected publication, including stationary acknowledgements | Current version |

Opening requires the genesis, batch seal, frame opening and commitment path of the [history certificate](../../rust/crates/history/src/certificate.rs).
Only a Submit or a selected checkpoint genesis may witness a database version.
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
Translate revisions, cursors and erasure epochs into that scope's namespace before export.
A hidden mutation must leave visible contents, revisions, metadata, chunk addresses and continuation unchanged.
A loss of visibility removes the old visible version even when no replacement row is releasable.
Install the page and next cursor atomically.

| [Index kind](index.md) | State that must follow writes and erasure |
| --- | --- |
| Ordered | Ordered place, key, row identity, intervals and covered payload |
| Text | Terms, scoped statistics, analyzer and admitted filter fields |
| Vector | Vectors, router generation, model binding, filter fields and calibration |
| Spatial | Geometry, partitions, bounds and exact residual inputs |

Scope admission precedes chunk creation, index observation and comparison.
Purge covers the index head and retained sections, including learned router generations when present.

## Checkpoint and clocks

Capture a complete retained image at one held frame boundary.
Retain writes after that boundary until the successor genesis refers to the exact image and covered version.
Use fresh custody for the image, settle the new root, then remove predecessor files and retire keys in [Logkeeper's order](https://github.com/bijectionhq/logkeeper/blob/main/docs/endgame/LOCAL.md#checkpoint-and-trim).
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
A forward jump counts as elapsed time and a jump over 24 hours records a diagnostic.
An explicit erase never waits for a new tick.
The replica compares local time to the authority's signed issue time at synchronization.
The wrapping key stays outside the directory.

## Ledger ownership

The installation ledger is a typed database.
The shell owns the meaning of its rows and the grants that admit them.
RTDB owns their versions, indexes and recovery.

| Ledger family | Durable contents |
| --- | --- |
| Installation | Identity, program and environment references, data database binding, configuration and grant revisions |
| Enrollment | Device and actor binding, custody handle, scope, validity and revocation |
| Replica | Applied cut, scoped cursor, retained chunks, revision map and outstanding withdrawals |
| Intent | Original signed request, logical insert identities, prerequisites, rebase decisions and unresolved receipts |
| Work | Task leases, outbox requests, provider observations, unknown effects and inquiry evidence |
| Retirement | Outstanding reader and replica holds, erase acknowledgements, key retirement and removal evidence |

The data database holds canonical application rows.
A cross-database change cannot claim an atomic commit from two independent barriers.
Record the obligation first, carry its stable identifier into the data decision and confirm it from retained data evidence.
A restart settles the original identity before advancing the ledger.
A retained unknown reply never authorizes a second provider call.
