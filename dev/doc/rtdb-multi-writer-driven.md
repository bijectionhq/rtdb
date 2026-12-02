# RTDB Multi on the writer-driven journal

Hosted and server Multi share the `MultiDatabase` and `MultiServing` engine.
They use the signed writer-driven Logkeeper for application history.
This document records the writer-driven journal adoption and hosted configuration.
The kernel rollout changes the writer and activation contracts as specified below.

## Kernel rollout

The [unified design](../../verification/kernel/README.md) and [applied decisions](../../verification/kernel/DECISIONS.md) define the target.
The numbered sections below record the earlier writer-driven adoption.

**Writer takeover.** Logkeeper's committed epoch is the fence for application writes.
A preferred candidate seeds its next attempt from the observed epoch and claims with `seal(stream, epoch, Quiet{q_W})` when the holder has gone quiet.
The keeper enforces the guard using elapsed local time.
A release to the candidate or to any holder, or an observed Custody tenure, permits an unguarded claim.
A planned handoff records `Release{to?, retire}` and the candidate verifies the expected release at the sealed head.
On a fence, the holder withdraws and the next attempt uses the returned epoch and tenure.
There is no competing-seal delay.
A successful claimant catches up through the sealed head and installs its epoch in the reclamation ledger before appending, admitting durable roots or serving as writer.
It acknowledges only after reading back its effect in the admitted epoch.

**Placement and clock observations.** The directory and gateway select and route to the preferred holder.
They influence when a candidate attempts a claim.
A holding record supplies the preferred member and the routing identity for a placement.
The selected process obtains write authority through a journal claim.
A change to the directory assignment can prompt a release and handoff.
Directory placement does not supply a decision clock.
A live holder can reconfigure the keeper ensemble without changing its epoch.
A Custody tenure can repair the ensemble and the preferred writer can claim it immediately.
Stream genesis and startup enforce `quiet_ms ≥ 4 × q_W`.
Keeper clock stamps support system-time accuracy checks, while epoch admission and replay use the committed journal evidence.
Under the G14.2 progress assumptions, a lost holder is replaced within the rate-adjusted quiet bound plus event delivery, seal and catch-up.

**Activation.** A conditional control append uses the sealed control head.
A lossless successor publishes only after verifying the predecessor's terminal `End` and the exact installed cut.
For declared loss, publication verifies the source cut and waits for the bounded serving lease to drain after committed closure is observed.
The predecessor thereafter admits no by-name reads and sends no acknowledgements.
Each process renews one serving lease lazily by reading the current ledger and activation binding.
The lease bounds stale admission and acknowledgement for declared loss, and stale disclosure for erasure.
It does not confer a writer epoch.

**Journal records.** The release record carries a target and retirement intent.
Logkeeper's conditional `End` makes retirement terminal.
Each RTDB envelope carries its checked `replay_from` pointer to the most recent earlier `Announce`.
Holds are RTDB history records.
Bijection-authored timed originals enter as ordinary RTDB batches.
See the [kernel guarantees](rtdb-kernel-guarantees.adoc) for recovery, lineage, noninterference and disposal.

## 0. Decisions in force

| Decision | Consequence here |
| --- | --- |
| Hard cutover. Logkeeper never ran in production. | No migration, compatibility reader, version ladder or second backend. The consensus keeper, `logkeeper-consensus://` and every consensus-only call leave RTDB. |
| Modes | The default Kafka/XTDB mode and the `kafka` crate are untouched. Only Multi mode changes. |
| Design standard | The ideal design, judged on simplicity, speed, minimal surface, modularity and consistent names. Implementation effort does not decide. |
| Logkeeper surface | Seven verbs (`create`, `seal`, `append`, `read`, `head`, `trim`, `delete`) plus signed history (Logkeeper `verification/target-journal.md`). The journal knows no checkpoints, pins, keys, holds or principals. |
| Signed history | Chained authority. A head is valid when a majority of the stream's own ensemble at that position signs it. Ensemble changes and writer epochs are in-stream authority records. Verification walks from a genesis trust anchor. RTDB configures one opaque `JournalTrustAnchor` and leaves every signature check to Logkeeper. |
| Owned Flight retired | Bijection implements its owned model over `rtdb.store.v1`. RTDB has removed the old Flight wire, cell world host and hosted Flight settings. |

References:
- Logkeeper `verification/target-journal.md`, `writer-driven-authenticated.md` (its RTDB inventory table) and `writer-driven-repair.md`.
- Logkeeper `writer-driven-endgame.md`, which is being written in parallel. Section 2.2 lists what this spec requires from it.

## 1. Summary

**One idea.** Every concept the consensus keeper held for RTDB becomes either an RTDB record in the database's own stream or a check RTDB makes from that stream's records. The journal sequences bytes, fences writers and signs prefixes. Nothing else.

**Streams.** Each database incarnation keeps one stream, and each activated database has one control stream.
Logkeeper derives the stream ID from its genesis and creates it idempotently.
RTDB commits the exact genesis before creating a stream, so a competing or restarted installer adopts the same stream.
For a hosted deployment's initial installation, the independent control stream commits the genesis and later the certified commissioning position.
The root stream retains bindings for control streams, local incarnations, forks and staged successors.
The control stream retains its publication history.

**Writers.** A writer seals its epoch with `seal(epoch)`. The Logkeeper `Writer` instance's proposal ID is the session. Takeover stays RTDB's lease rule: the `Lease`, `WriterRelease` and `DeploymentRetirement` records that already exist. `WriterFence`, `WriterSessionId`, `seal_session` and `append_session_batch` are deleted.

**Checkpoints.** RTDB commits a `Checkpoint` announcement before trimming through its covered position.
The signed journal view carries the first retained position and the opaque announcement bookmark.
RTDB verifies that the announcement covers exactly `floor - 1` and verifies the manifest before applying the retained suffix.

**Holds.** Two new records, `Hold { id, from, until }` and `Unhold { id }`, protect journal positions. They mirror `Pin`/`Unpin`, which protect objects. The stream's sealed writer is the only party that trims, and only under the trim rule in section 4.4.
A recovery checkpoint carries its own hold, and the attester verifies it with an inclusion proof.
The separate custodian identity is deleted.

**Activation.** A change is: read the head record, `seal(e)`, require the sealed head to be unchanged, then append the next state at `head + 1`. There is no install, no trim and no history stream. Every stream is authenticated and immutable, so the `supports_lineage` probe and the immutable-mode switches disappear.

**Immutable history.** Every stream is immutable by construction. IDs are created once and never reused, positions are never rewound because no minority recovery exists, committed records never change, and signed leaves outlive trims. `create_immutable` and `require_immutable` are deleted.

**Recovery.** No journal operator recovery exists. If an ensemble loses one keeper, Logkeeper repairs it and RTDB re-takes the writer role once. If it loses quorum, the stream fails closed. Recovery is RTDB's activation recovery (`LossPolicy::AcceptUnknownTail`) into a fresh successor incarnation. It compares **salvage** candidates with portable backups and chooses the greatest eligible certified cut. Both paths install a cut verified against the source anchor and fail closed otherwise. `Recovered`, `recovery_fence`, `acknowledge_recovery*`, `Checkpoint.recovery_epoch` and `holdWritesAfterRecovery` are deleted.

**Timed Store.** A timed Store write uses the plain `append_timed_original` under the writer's current seal. The application pin becomes a 16-byte `JournalId` instead of a 32-byte catalog root.

**Placement.** RTDB has none. It is configured with one journal binding: URL, `JournalTrustAnchor`, root stream ID and credentials. A genesis is placed from the journal roster. Live writers reconfigure lost keepers after 5 s, and the repairer handles streams idle for 60 s. `PlacementSource` and `reconcile_placement` are deleted.

**Reads.** `read_page(minimum_head)` becomes `Stream::read_through(from, through)`. It is a loop over plain `read` that returns only a page reaching `through`. A position is exact on its own because committed positions are immutable.

**Signed history.** `rtdb-journal-logkeeper::history` provides `JournalTrustAnchor`, `JournalId`, `AuthenticatedCut`, `HistoryInclusion`, `HistoryArchive` and `VerifiedLeaf`. Every `verify` takes the anchor. RTDB never sees keys, ensembles or signatures.

**One journal, one engine.** The hosted cell (`rtdb-multi`) stops hosting the default engine over its own log providers. It hosts the same `MultiDatabase`/`MultiServing` engine as server Multi:
- Each tenant deployment is one stream on the cell's keepers.
- The cell keeps only its directory, routing, residency, holder moves and reaper on top.
- The only difference between the two hosts is a `WriterAssignment`: rendezvous over live nodes, or the directory's holder.
- `ordered` groups, `InstallGroup`, routes, `--installed-*` and the cell's duplicated engine duties are deleted.
- RTDB's in-tree classic log server, `rust/crates/logkeeper` (`rtdb-logkeeper`), is deleted. Deploy the external Logkeeper keeper and repairer images for journal service.
- **No owned surface.** The `rtdb.owned.*` wire, its worlds, world clocks, Proposal settlement and assertion families have no consumer and are deleted, not ported. RTDB adds no new `rtdb.v1` operation for them.

Local development of Multi uses three loopback writer-driven keepers. Everything else develops on the default mode's local log.

Local fleet scaling uses `rtdb-multi status --directory ADDR --placements-only`
for live aggregate placements. The general-pool count excludes resident-idle
holders from writer demand. A gateway started with `--load-listen LOOPBACK:PORT`
writes one newline-terminated JSON status per connection. It reports occupied
PostgreSQL session and Flight call admission permits as `pgwire_sessions` and
`flight_calls`. Before the configured pools start, it reports JSON null.

The protected placement controller removes dead or retired worker enrollments after their current and pending routes have settled.
The directory keeps the member record for identity and lease history and preserves the placement revision of unaffected routes.
Upgrade the directory server to enable enrollment cleanup on a TCP directory.

**Bijection.** Bijection uses `rtdb.store.v1` for the funded-call path.
The installation config provides the signed RTDB binding, the application anchor, and the commissioned activation shard profile.
Bijection installs the ordered shard bindings and their private credentials before writing the activation profile.
The hosted predecessor incarnation equals its application stream ID.
Bijection matches the authorization stream to the signed predecessor cut, and RTDB verifies that cut against its application anchor.
The deployment evidence records `logkeeper_commit`.

## 2. What RTDB uses from Logkeeper

### 2.1 The contract

The contract is aligned with Logkeeper `writer-driven/endgame-spec`, `verification/writer-driven-endgame.md` (`60e6f532`), plus the amendments in progress: content-addressed IDs and roster placement.

| Verb | RTDB use |
| --- | --- |
| `Writer::genesis() -> Genesis`, `journal_history::stream_id(&genesis)`, `create(genesis) -> StreamId` | The genesis ensemble comes from the journal roster by rendezvous, one keeper per zone. Hosted initial installations and recoveries record the selected genesis in activation. Local application streams use their root binding. |
| `Writer::open_keyed(StreamKey) -> StreamId` | Activations and hosted recovery queues derive their address before I/O. The selected namespace certifies their exact first placement. |
| `seal(stream, epoch) -> Lsn` | Writer takeover, activation changes, predecessor seal, root-stream bindings. `Fenced { current }` teaches RTDB the current epoch. |
| `append(stream, epoch, at, records: Vec<Bytes>) -> Lsn` | Every write. A single record is `vec![payload]`. A group commit is `at = head + 1` with up to 4,096 records and 4 MiB. On `Unavailable` it commits a **prefix** (D7). An identical retry completes it, and an overlap with different bytes returns `Conflict`. |
| `read(stream, from, max, wait) -> Page` | Replay, tailing and exact reads. `Page { floor, records, head }`. |
| `head(stream) -> Lsn` | Linearizable freshness bound. |
| `trim_with_bookmark(stream, epoch, through, announced)` | Advances the retained floor and records the opaque announcement position in the same journal operation. |
| `delete(stream)` | Abandoned candidates and retired incarnations. It commits a terminal `Delete` link. |
| `Writer::append_timed_original` / `prove_timed_original -> Inclusion` | Timed Store effects. The proof is a history inclusion whose leaf carries the timing (D11, section 4.9). |
| `History`: `cut`, `inclusion`, `consistency`, `archive`, `survivors`, `salvage_read`, `salvage_archive` | Signed history (section 4.11) and salvage (section 4.8). |

`Unsupported` and `Recovered` no longer exist. `Corrupted` means served data failed verification, and RTDB maps it to a fault.

### 2.2 Requirements and where the endgame spec meets them

| Requirement | Endgame spec | RTDB consequence |
| --- | --- | --- |
| A1. Authority records take no consumer position | section 3: links are entries without LSNs | RTDB's position arithmetic is unchanged: `at == head + 1`, `through == floor - 1`, the head record is the state, timed originals at `companion + 1`. |
| A2. Read fallback | section 5.5 | `read_through` only loops on short pages. |
| A3. Prefix-committed batch | section 6.1 (D7) | `append_group` is one `append` (section 4.2). |
| A4. Timed originals without sessions | section 6.3 (D11) | section 4.9 |
| A5. Create-once | amended: content-addressed `StreamId = H(genesis)`, idempotent `create(genesis)`, no registry. A deleted stream stays `Deleted`. | Record-then-create through root-stream bindings (section 3). |
| A6. One opaque anchor | sections 4.1, 4.11, 10.2 | `JournalTrustAnchor` wraps `Anchor`. No key or trust files. |
| A7. Seal identity and keeper movement | Logkeeper takeover contract | Live reconfiguration preserves the writer epoch, and a quiet-stream Custody tenure can be superseded immediately by the preferred writer. |
| A8. Survivor-certified heads | sections 4.4, 9 | `survivors`, `salvage_read`, `salvage_archive`. Certification cadence describes a caught-up keeper (section 4.8). |
| A9. Client-computable IDs | amended: `journal_history::stream_id(&genesis)`, idempotent `create(genesis)` | No orphan streams and no reclamation timer (section 3). |
| H1–H9 | section 13 | section 4.14 |

## 3. Streams and identities

**Stream identity.** A `StreamId` is derived from the genesis before `create(genesis)`.
An incarnation UUID identifies the RTDB database for its keys and objects.
A hosted incarnation UUID is the 16-byte application stream ID.
The directory installation retains its own stable deployment UUID.
Initial hosted activation records the selected genesis before creating its stream.

**The root stream.**
Each commissioned journal binding names a root stream for the mappings that journal owns.
Its `StreamId` is part of the RTDB journal binding beside the journal trust anchor.
`rtdb multi-journal init --journal FILE` persists the root ID and genesis before issuing idempotent `create`.
Readers with read-only credentials open the existing root.
A root binding maps a local incarnation UUID to a stream ID and its exact genesis.
Readers check `stream == stream_id(genesis)`.

**Binding protocol: record then create.**
For an unbound key, the binder proves absence at a fresh quorum head, mints a genesis, then seals the root and checks that the sealed head equals the inspected head.
It uses the current epoch while it retains the fence and advances the epoch on a fence refusal.
It conditionally appends the binding and its new index path together at the next LSN.
A retry after an ambiguous append starts at a fresh head and adopts any binding already committed for the key.
The winner can create the stream once the append commits.
Any subsequent opener can finish the same creation with the recorded genesis, including after the binder crashes.
A recovery successor or fork receives a new incarnation key.

| Stream | Key | Writer | Trimmed |
| --- | --- | --- | --- |
| Root | In the journal binding | Any binder, serialized by the root fence | Never |
| Activation control | `Control { authority, name }` | Activation operator | Never |
| Database incarnation | `Incarnation { incarnation }` | Serving node holding the lease, or installer before activation | Under the trim rule |

**Failures.**
- Two creators race: one binding wins. The loser's genesis was never recorded or created, so it discards it.
- A creator crashes after the binding but before `create`: the next `open` creates the stream.
- `create` returns `Deleted` for a bound stream: the incarnation was retired, which is a fault for any writer and fails closed.
- Root-stream quorum loss: serving continues with cached bindings. Source recovery can resolve an existing binding from a keeper's certified root prefix and install under a live destination root (section 4.8). The source journal URL must name keeper UUIDs so a surviving route can be opened independently.

### Cell metadata and discovery

The journal or ordered control surface that commits a fact owns that fact.
Every derived discovery view identifies its source, scope and exact applied revision.
It may expose candidates or committed facts at that revision.
Operations that grant serving, move ownership, claim work, or dispose of media still use their source's admission checks, comparison revisions and fences.
The independent activation journal selects a hosted installation's stream and grants permission to serve it.
The application journal enforces the stream's writer epoch and terminal deletion.
A routing roster, a reaper due-work index and an edge feed each describe their own scope and carry the authority checks of their own consumers.

- **Snapshot and catch-up.** Bind a snapshot's identity, scope, format, applied revision and content to the authoritative source, and verify these before installing it.
  Observe a finite target revision and cap the records, bytes and elapsed time spent catching up.
  Install the snapshot and its cursor together after verifying a complete chain to the claimed revision.
  When the suffix exceeds the budget, acquire a newer verified snapshot or return an unavailable result.
  A stale or unreachable snapshot can supply a verified immutable fact where the caller permits one.
- **Point reads.** Read by the narrowest key or scope and return the observation coordinate, including for an empty result.
  A positive immutable fact may be cached across later appends.
  Absence and mutable decisions require an authoritative observation at the caller's requested freshness.
  Revalidate candidates against the authority before acting on them.
- **Targeted subscriptions.** Pair a scope snapshot at revision `r` with a resumable feed strictly after `r`, using the same authority, scope and cursor domain.
  Deliver matching keys, replacements and removals in source order, with a watermark identifying how far the source has checked that scope.
  A quiet subscription advances only when the source confirms progress.
  Consumers can deduplicate by cursor and commit progress with the applied change.
- **Gaps and resync.** Report an explicit gap if retention, overflow, epoch replacement or discontinuity prevents complete delivery after the last accepted cursor.
  A consumer stops advancing that view, obtains a new verified snapshot or targeted authoritative read, and resumes from the resulting coordinate.
  A gap is distinct from an empty result and never demonstrates absence, retirement or a valid grant.

#### Regional installer

Set `rtdb-multi gateway --install-capacity N` to admit installations from a regional controller through the existing private TLS installer port.
Every eligible cell uses the same commissioned activation shard profile and retains its own application journal, object namespace, and key vault.
The installer token is scoped to the gateway's configured installation organization.

Use one JSON document followed by a newline for each request.
The common fields are `token`, `name`, `org`, `authority` (the installation's stable UUID), `incarnation` (the initial physical incarnation, `1`), `activation_authority`, and `control_connection_sha256`.
Use the `authority_id` and `control_connection_sha256` fields from `rtdb multi-activation profile-id --authority-journal FILE` for `activation_authority` and `control_connection_sha256`.

- `admit_install` also requires the target `cell` UUID and a positive `attempt` number.
  The gateway returns `admitted` after the exact Directory placement has a commissioned, signed application floor.
  `admission_closed` proves the Directory durably closed that attempt without admitting the installation.
  Both outcomes echo `name`, `org`, `authority`, `incarnation`, `cell`, and `attempt`.
  Retry the same tuple after `deferred` or a lost response.
- `active_binding` reads by the stable installation identity.
  An `active_binding` response echoes `name`, `org`, and `authority` and reports the verified `active_incarnation`, `cell`, and `revision`.
  A recovered incarnation also reports the signed `recovery_operation` UUID.
  `inactive` reports a reachable authority with no commissioned open binding.
- `prepare_recovery` requires the target `cell` and a `recovery` object containing `operation_id` and the `predecessor` binding (`incarnation` UUID and `revision`).
  The gateway verifies that signed activation selected this cell for the exact operation.
  It accepts a pending lossless operation while the source still serves and accepts an unknown-tail recovery after freeze.
  The gateway pins its mounted journal, object namespace and key vault in activation before charging the standby.
  If pre-staging already pinned the destination, the gateway requires the same durability identity.
  `recovery_prepared` echoes `name`, `org`, `authority`, `incarnation`, `cell`, `recovery_operation`, and `predecessor`.
  While recovery is pending, the charged destination stands in `Restoring` and cannot claim a writer.
  The gateway acknowledges the exact standby to activation after the Directory has committed its capacity charge.
  After the signed publication selects the same operation, the reaper or an exact `prepare_recovery` retry verifies the published successor's durability identity and opens the row for placement.
- `release_recovery` takes the same fields as `prepare_recovery`.
  After signed `cancel-recovery` or supersession, send it to the abandoned destination to release the exact standby capacity.
  `recovery_released` echoes the operation and installation identity.
  The local directory records the released selection even if cancellation arrived before its delayed prepare.
  If the operation created provider objects or key custody, complete the separate abandoned-candidate procedure.
- `park_regional` takes a `park` object containing `operation_id`, the current `binding`, the current serving `cell`, and `serving_epoch`.
  The top-level `cell` selects the installer handling the request.
  A cell that opens the commissioned durability media can certify a park after the original compute workers are gone.
  Sending the exact park to the old cell releases its directory slot and returns the same committed position.
- `park_state` returns the certified current park order and includes `through` once the journal is sealed.
  A planned move also returns its `selected_wake`.
  The `closing` field identifies a committed source fence in progress or an already certified park.
  A controller can recover the order after restart and resume the park or wake.
- `wake_regional` takes a `wake` object containing `operation_id`, the exact `park` object and the destination `cell`.
  The positive `attempt` starts at one and advances on replacement.
  The destination atomically reserves a slot in `Restoring`, verifies replay through the parked cut, and asks activation to assign the next serving epoch.
  An exact retry promotes the reserved directory row after a successful signed assignment even when the previous reply was lost.
  Regional `active_binding` returns `serving_epoch` once an installation has been reassigned.
- `move_regional` takes the same order as `wake_regional` for a planned move between two cells with the same commissioned durability media.
  The destination checks headroom and replays a certified source prefix while the source still serves.
  After the park seals the journal, the same replay state applies the final suffix through the exact cut before the installer asks activation to assign the destination.
  The gateway logs journal replay charges for the staged prefix and final suffix.
  A replacement wake logs replay charges for the cut it opens.
  The destination worker then takes the writer lease from the shared journal.
  The controller sends the same `park_regional` order to the original cell to reconcile its slot.
- `replace_regional_wake` runs at the replacement cell and compares the `previous` and `next` wake orders against the exact parked cut.
  Replacement changes the selected wake and preserves the certified cut.
  During staging, replacement compares the still-serving source and the selected attempt before changing the wake.
  If publication has already won, its serving binding remains authoritative.
- `release_regional_wake` takes the losing `wake` order.
  Signed exclusion lets the cell return an exact vacancy receipt and reject a delayed reservation for the superseded wake.
- `settle_predecessor` uses the source gateway's disposal token, the source `cell`, and a `handoff` containing `operation_id`, the `predecessor` and `successor` bindings, and `destination_cell`.
  The signed control record excludes the departed cell from future placement for this installation before the source directory queues disposal.
  An exact predecessor with fenced enrollment, an empty residence census, and no holder releases its serving slot at that point.
  The directory keeps custody work indexed through physical disposal and signed receipt publication.
  The original custodian waits for holder drain and verifies a terminal application cut, settles the exact object versions, uploads, key generations and stream, and retains the terminal source directory record.
  Offline source quorum leaves the request pending until the custodian can verify the terminal cut.
  `inspect_predecessor` can read that same signed outcome from another cell using its own disposal token and the same authority and organization.
  `predecessor_settled` echoes the exact source cell and handoff, with a lowercase hexadecimal SHA-256 `receipt_id`, `permanently_fenced` and `duties_settled_or_transferred`.
- `release_recovered_placement` uses the former compute gateway's installer token, its `cell`, and the same `handoff` after lossless recovery publishes.
  Use this operation when the predecessor was serving from a cell other than its durability custodian.
  The gateway verifies the signed publication and releases the exact previous wake assignment.
  `recovered_placement_released` echoes the installation, cell and handoff, and an exact retry preserves any newer assignment.
  A pool operator uses `rtdb-multi settle-pool-predecessor` for physical disposal of the exact departed incarnation.
  The request supplies the fixed pool release and its journal, replay and vault identities.
  RTDB verifies the historical signed publication, checks the mounted media, and records the terminal plan and receipt in activation.
  A pool worker can retry after the former serving and custody cells have both been removed.

A regional gateway takes initial installations through `admit_install`.
Use `rtdb-multi recover-alias` with a fresh name and installation to recover a portable archive when the source authority cannot certify a terminal cut.
The command verifies the archive against the original application anchor and uses the separately retained archive vault for decryption.
It reserves capacity in the destination directory before staging into independent destination media.
The exact install attempt can be retried if the destination cell is full.
The directory opens the reserved placement after Activation certifies the restored checkpoint as the new alias's serving floor.
Retry the same command after an interruption to complete publication.
The alias starts a new history with its own read bases and cursors.
The commissioning record binds the journal trust anchor, the object namespace and the generation vault namespace to the initial incarnation.
The installer resumes commissioning only with these exact resources.
When a worker opens the application, it checks the directory's storage namespaces against the signed record and opens the stream under its recorded custody scope.
Only a returned `admission_closed` permits the controller to advance an unpublished reservation to another cell.
Recovery publishes a new active incarnation under the same retained original installation identity.
The hosted recovery attestation binds the successor's journal anchor, object namespace and generation vault namespace.
Once published, that incarnation can park and wake within its own commissioned durability domain.
The regional controller uses `active_binding` to resolve the serving cell and connects the client directly to that cell's gateway.
The Pgwire gateway routes reads and writes to an eligible holder in its own directory, and the node checks the selected binding and serving grant.
The holder renews grants for the exact activation revision, serving epoch and cell it originally opened.
The Pgwire gateway requests the current bounded replay protocol on its first and replacement connections.
The backend rejects other gateway protocol versions, and the gateway waits for the protocol marker before forwarding commands.

Parked installations retain their regional activation binding.
Releasing that binding and opening the same committed state in any eligible cell requires durability independent of the serving cell, including the checkpoint, journal suffix and recovery key authority.
The activation authority can park the exact binding and serving epoch of a regional installation.
It closes grants, waits for them to drain, and records the journal seal epoch so a retried park cannot advance the fence after a later wake.
It certifies the exact sealed cut while the application has no serving cell.
An exact wake compares the commissioned durability media and verifies the cut before assigning the next serving epoch to one cell.
The incarnation, custody cell and signed lineage remain attached to the same application stream.
The serving directory records capacity and assignment progress for its own cell.
The vacant source row retains its installation identity and last serving epoch for exact retries.
The activation history indexes each completed park while the same stream continues through later serving assignments.
A retry can recover the exact earlier cut to release a delayed source slot.
Independent-custody recovery can start from an already parked deployment and uses the certified parked cut as its lineage floor.
Lossless recovery adopts that seal immediately and stages only a successor verified against the exact cut.
The custodian can settle the departed incarnation's storage and keys while its directory slot remains vacant.

For an unattended planned move between durability domains, submit `multi-activation plan-recovery` with the exact source binding, operation ID and destination cell.
Supply `--delta-records`, `--delta-bytes`, and an absolute Unix deadline in milliseconds with `--expires-at-unix-ms`.
The destination route's recovery configuration sets `planned_move_capacity` to the destination installer's `--install-capacity`.
The existing reaper captures a signed live export, pre-stages the candidate, reserves standby capacity and refreshes the exact prepared watermark if the tail has grown.
It resumes an interrupted source pause from the signed reservation check and freezes only the reserved cut.
The serving source cell's reaper picks up the exact pause attempt and asks every registered residence to stop admission and drain its work.
The drained writer releases its directory holding at the exact epoch before detaching, so a client can open a fresh residence if the plan expires.
After the certified pause, the source reaper uses a complete empty directory census to sign the drain for that attempt.
The destination can then fence the old writer immediately.
A missing process, incomplete census or unavailable source reaper leaves the conservative grant window in force.
The proof is valid only for the paused attempt that produced it.
Before a committed freeze, the reaper cancels an expired operation, reopens source grants and retires the abandoned standby and staging allocation.
After freeze, reaper replacement continues the same signed recovery regardless of the pre-freeze deadline.
A retry of the same accepted plan or published operation uses its original operation ID.

For a manual planned move, begin a lossless recovery and export a portable archive from the live source with `multi-backup export-hosted`.
Finish any selected same-domain wake for the installation before beginning cross-domain recovery.
Run `multi-backup prestage --archive FILE` with that operation's source and destination bindings while the source still serves.
Activation pins the successor's genesis and its independent journal, object namespace and generation vault.
The stager re-encrypts immutable attachments in the destination and checks each provider version before saving a receipt under the successor's key.
Pre-staging can also materialize one transaction checkpoint at the verified export cut and record its exact destination version alongside the source prefix and reachable attachment identities.
The source generation protects the checkpoint's data key until verification of the certified final tail.
The verified restore point retains the decoded replay records and wraps the checkpoint data key under the selected destination generation.
The destination retains that generation for the exact staging order before the installer appends the restore.
Repeating the pre-stage adopts verified receipts and the replay base already stored for the same operation.

Send `prepare_recovery` to the destination after pre-staging.
Freeze and seal the source only after the installer acknowledges its charged standby.
The recovery broker logs the grant-drain wait, journal fencing and proof verification, and the control write that records the seal.
A full destination leaves the source grants open.
Retry the same prepare after capacity becomes available, or cancel the open operation and release the abandoned standby before selecting another destination.

Pass `--delta-records N --delta-bytes N` to `multi-backup prestage` to select a bounded cross-cell move.
Activation records the verified source watermark and exact version of its destination replay descriptor under the pending operation.
Before recording the watermark, pre-staging verifies the destination attachment receipts, records the exact hold targets under the candidate's upload admission, and confirms the provider holds while the source serves.
The pinned replay descriptor authenticates that attachment catalog.
The budget permits up to 256 journal records and 8 MiB and requires zero new reachable objects.
The byte count covers both the encoded journal range and the expanded replay frames, and the reported charge is the larger count.
Repeat pre-staging with a fresh export to advance the watermark for the same operation before reserving the delta.

After the destination reserves capacity, run `multi-backup reserve-delta` with the same source, destination and operation arguments.
It checks the observed tail while the source serves and queues the exact watermark before pausing serving-grant renewal.
The recovery worker can adopt that request after the operator exits, including when the pause has already committed.
It waits out the outstanding grants and settles the accepted tail so the final check counts every admitted append.
For managed streams the worker uses a new recovery ballot while activation keeps source admission paused.
For funded streams the worker also orders the attempt's pause in the application journal before taking its final replay cut.
A signed activation record retains the first available quorum clock deadline for the paused attempt.
A replacement can confirm that deadline has passed through a fresh quorum clock sample.
When the quorum cannot attest the deadline, the worker can count the full grant window from its own observation of the pause.
A refusal against the live prefix leaves serving grants open.
A failed check after the pause reopens the source before the worker exports and verifies a newer watermark for the same move.
The next reservation request can use the refreshed watermark or recheck the current watermark if the live tail fits.
The worker freezes a successful reservation and the existing recovery queue continues installation if the worker restarts.
Cancellation before freeze releases the pause.
Funded cancellation advances the application admission order before it removes the pending recovery.
That order makes a delayed command from the cancelled pause ineligible.
A replacement source writer cannot renew grants while the reservation is in force.
The keeper closes only at the reserved head and retained floor.
The reservation writes the verified final restore package into destination storage and binds its read-back version to the exact cut, floor and budget.
The installer authenticates that package against the pinned replay base and the permanent source seal.
Installation can start from the reserved destination version after the source journal and source generation keys become unavailable.
A tail that needs a new object, an unsupported record, or more bytes requires refreshing the verified prefix before retrying.
The prepared path saves the verified history prefix at an exact destination object version before freeze.
Final staging authenticates the exact sealed history and its reachable files.
For a stable retained floor and ordinary write tail, it verifies the source seal certificate by extending the prepared Merkle frontier with the exact record digests, then applies the certified tail.
Custody binds and holds the original prefix version and a small suffix proof.
The held lineage command can prove positions on either side of that boundary after the predecessor journal is gone.
A move without a delta budget uses normal authenticated source selection and a full signed source archive after a trim, generation change, dependency change or transaction with a keeper-timed original.
The bounded restore package contains the certified tail and commits to the attachment catalog by digest.
The installer builds the relocation index from that catalog and uses its exact versions on retry.
A destination provider record selects the exact restore point, replay base, attachment and lineage versions before the installer acquires the remaining legal holds and appends the restore.
After acquisition resolves an attachment, it confirms the legal hold by that exact version and verifies the version against the committed index.
Before publication, the independent destination reader confirms the current attachment versions and legal holds from the same provider response.
Prepared recovery allows up to 16 concurrent attachment readbacks and preserves the committed inventory order.
Publication still needs one provider response per attachment because each attachment has its own held version.
Abandonment closes upload admission and selects either an empty terminal record or the existing version plan.
It retires the exact selected versions, so a delayed hold request can only delay settlement until retry or fail against a retired version.
Abandonment also retires registered attachment versions from preparations that never reached the watermark.
Successful custody settlement retires registered attachment versions left out of the selected restore.
A retry reads that pair and verifies the tail using the source trust anchor and destination media.
Final installation writes a compact restore root containing the replay records and a destination-wrapped key for the exact prepared checkpoint.
The restore root and its prepared checkpoint are retained in independent destination custody and can be reopened after the source generation and preparation record are gone.
Custody checks the signed restore record containing the hold, reads the compact manifest, and checks the exact pre-verified provider versions and their holds.
After the destination has committed the restore and its custody hold, a replacement installer can reconstruct the staging receipt from the signed records, saved staging order and destination custody alone.
It rechecks the certified suffix under the source journal anchor, the exact destination versions and the destination key hold.
The unpublished candidate uses quorum seals for staging and commits its restore at position 2 without a serving lease.
The installer closes and drains upload admission and confirms that the certified destination prefix still names the same commissioning and restore records before permitting object hold acquisition and attestation.
The installer confirms the remaining provider holds after the restore append and verifies the complete inventory before publication.
The first cold writer verifies both records against the signed bootstrap and opens the restore directly.
The serving writer advances the retained floor during normal maintenance.
When pre-staging selects a replay base, it also queues warming for that exact recovery independently of the freeze queue.
For a clear transaction base, preparation can use the native authenticated writer-page tree and carry its bounded catalog and directory in the sealed descriptor.
An eligible prepared object includes the native SQL run pack after its writer pages, under the same immutable provider version.
Untracked, unscoped Flight queries on merged main use that pack when their selected cut is covered by its native SQL view.
The prepared object is published and read back at its exact provider version before the source is frozen.
A compressed SQL run descriptor is authenticated under the prepared key before the runs can be opened.
The run descriptor fits within 1 MiB, and preparation can still publish paged writer state when the runs exceed its budget.
A catalog larger than 1 MiB or a state ineligible for paged preparation uses the whole-state preparation path.
A prepared pack must fit the full recovery budget in both its sealed and expanded forms.
A tail of ordinary clear main writes, allowed control records and at most 8 MiB of decoded replay can fold over the catalog after the source seal verifies.
The reaper reads the authenticated receipt pages needed to verify that the tail introduces new keys.
An older catalog reference, a dependency change, or an oversized paged tail uses normal authenticated source selection.
The regional installer uses the rebased catalog and sealed tail while writing the restore checkpoint and custody hold.
The signed standby, source seal, retained floor, current key availability, and provider-version and hold checks still apply.
The reaper can verify the page directory and exact object version before freeze.
For a whole-state image, the authenticated standby can hydrate it from a transient destination-wrapped offer delivered over private cell control.
The hydrated image expires with its process-local cache slot.
A fresh writer can reopen the durable paged root using destination custody, even after the source quorum and vault disappear.
Eligible SQL queries open the same native run layout as an ordinary cold restart and merge it with changes in the certified source tail and the acknowledged successor journal.
The runs carry the successor incarnation in their written bases and preserve the original positions and times.
A point transaction loads the authenticated receipt, entity history, and historical time pages its decision requires.
The selected facts use the successor incarnation and retain their original logical positions and times.
A full-state operation reassembles the writer pages and any shared row images from the same object, then applies the same certified tail.
Paged descriptors require matching support in the installer and serving processes that open them.
The installer adds references to the verified pre-staged versions for matching file identities and transfers the remaining payloads.
The installed checkpoint binds each reused provider version, and custody acquisition checks that binding before taking the holds.
The installer restores the exact sealed checkpoint, records key custody, and verifies complete object custody before signed publication can grant serving to the successor.
The normal source-selection path remains available for a lossless move without a pre-stage and for recovery from quorum loss.

Run the regional standby drill with two loopback gateways, an independent activation journal, and a disposable Object Lock store.

```sh
python3 rust/bench/local_gateway_recovery.py --rounds 1 \
  --case regional-standby-reaper --case regional-standby-installer-retry \
  --case regional-standby-no-crash --case regional-standby-directory-retry \
  --case regional-standby-warm-reaper \
  --output /tmp/rtdb-regional-standby
```

The fixture uses the private TLS installer for source admission and destination preparation.
It checks that a mismatched recovery is refused and an exact repeat leaves one charged `Restoring` placement.
After the authority publishes the signed successor, the drill pauses the directory update and verifies that the destination still refuses Flight writes.
One case restarts the reaper to activate the standby.
The other retries `prepare_recovery` with both the original reaper and the broker stopped, then starts a replacement reaper to acknowledge the same work.
The fixture resolves cutover with `active_binding` and keeps the Flight client endpoint stable across the change of serving cell.
Both cases check the signed successor and custody receipt and read back every acknowledged write.
The no-crash case measures publication and activation without a reaper restart or directory fault.
The directory-retry case refuses the first activation update and checks that the signed standby still refuses writes.
The same reaper then retries, activates the original signed revision, and acknowledges its work.
Both cases compare publication with the pinned acquisition readback taken before serving starts.
The comparison reports four observations from confirmed quorum loss through signed publication, directory activation, the first successful successor write, and queue acknowledgement.
The publication and directory observers poll independently, so near-simultaneous observations can arrive in either order.
The no-crash and directory-retry cases report the interval from the recorded installation response to the first reaper pickup, including reaper startup.
The directory-retry case also measures the interval from the refusal to the next directory attempt using the reaper's log timestamps.
The warm-reaper case observes a prior poll and measures pickup from the moment the waiting reaper can see the prepared placement.

#### Application root bootstrap

The writer-driven root commits an immutable copy-on-write binary radix index together with each binding in the same journal record.
Forks test successive bits of a stable 256-bit hash of the binding key.
A record stores the new path to its own binding and addresses the sibling subtrees by journal position, in-record fork and payload hash.
The index derives from the journal and has no separate publish step or external storage dependency.
The current JSON record format includes the predecessor hash and the index path.
Provision a fresh root and regenerate proof material when replacing a development fixture that used the earlier root format.

Worker startup samples a quorum head and verifies its record against signed history under the configured root and journal anchor.
It checks the boundary update against the predecessor's addressed path, including absence of the inserted key, and verifies each referenced record by hash and position.
This verifies the opened snapshot boundary and the paths the worker reads.
The journal authenticates committed bytes, and the RTDB binders implement the index transition.
The startup path reads the head, its predecessor and at most 256 addressed records, regardless of how many binding records the root retains.
Each point lookup at a selected snapshot also follows at most 256 forks.
A worker that misses in its snapshot samples a fresh quorum head and opens that snapshot directly, even if many changes arrived between reads.
An unavailable read or a broken path fails the operation.
The worker caches positive bindings, and a cached binding remains usable for identity discovery during replay or a root outage.
These bounds count application binding records.
Logkeeper still verifies its stream authority chain, whose size depends on seals and placement changes.

Binding proofs retain the original binding record and its signed inclusion proof.
Survivor recovery still verifies and replays a certified root prefix, including duplicate-key checks, to resolve an existing source binding when the live root loses quorum.
A survivor miss carries no authority over the unknown tail.
A tombstoned incarnation retains its binding, and `create` refuses to recreate its stream.
Prepared followers still open only their selected application and catalogue bindings and validate the target journals and applicable activation grant.
This slice uses point discovery and snapshot resync for the root.
The subscription contract applies when a discovery consumer needs continuous updates.


## 4. Features

Every database-stream record is encrypted with `rtdb_crypt::seal` under `Context::Journal { lsn }`.
Its plaintext envelope carries the writer epoch and activation scope.
For records of at least 2 MiB, the writer uses a Zstandard frame when it reduces the encoded size.
The reader checks the declared uncompressed length against the 64 MiB limit before decoding and requires the exact length.
An atomic record occupies one position, and its encrypted bytes count toward the journal's 4 MiB append limit.
The control stream stays plaintext JSON.

### 4.1 Records

The kernel writer records a single `Release{to?, retire}` for handoff and uses Logkeeper's conditional `End` for terminal retirement.

Earlier database stream (`rtdb_format::journal::Record`):

| Record | Status | Fields | Meaning |
| --- | --- | --- | --- |
| `Commissioned` | unchanged | — | LSN 1 of a fresh incarnation: binds the activation scope |
| `Lease` | unchanged | `until` | Idle writer liveness |
| `WriterRelease` | unchanged | `lease_until` | Planned handoff |
| `DeploymentRetirement` | unchanged | `lease_until` | Closes admission permanently |
| `Checkpoint` | **changed** | `manifest, through, key_generation, restore` (`recovery_epoch` removed) | Announces a state covering `[1, through]` |
| `Hold` | **new** | `id: [u8; 16], from: u64, until: Option<i64>` (UTC µs, exclusive) | No trim may reach `from` while the hold is active |
| `Unhold` | **new** | `id: [u8; 16]` | Releases the hold with the same `id` |
| `Pin`/`Unpin`, `StoreHold`, `StorePurge*`, `KeyRotate`, `KeyRetirement`, `Settle`/`Refuse`, `Tx`, `RankedCatalog` | unchanged | | |
| `Recovered` | **deleted** | | No journal operator recovery exists |

`Hold` and `Unhold` are wire tags appended to `format/src/journal/wire.rs`. A hold is **active** from its record until either an `Unhold { id }` record or, if `until` is set, until the writer's lower clock bound reaches `until`. The writer compares with its lower bound and never its upper bound, which is the same discipline `Pin.until` and `StoreHold` use. A second `Hold` with an active `id` is a replay fault (`rtdb/journal-hold`). So is an `Unhold` of an unknown or inactive `id`, or a `Hold` whose `from` lies above its own position.

Control stream: `ActivationRecord`, the current `StateRecord` JSON, with these changes:
- `Installation.journal_hold: Option<RetainedJournal>` becomes `Installation.hold: Option<HoldRef>`. `HoldRef { id: Uuid, at: Lsn, checkpoint: CheckpointRef }` and `CheckpointRef { at: Lsn, through: Lsn, record_sha256: [u8; 32] }` (section 4.3).
- `AuthenticatedCut { head, catalog_root }` becomes the opaque `AuthenticatedCut` (section 4.11).
- `InstallationAnchor { catalog, catalog_root, position }` becomes `InstallationAnchor { journal: JournalId, position }`.
- `LineageFloor { source_root, source_head }` becomes `LineageFloor { source: AuthenticatedCut }`.
- One protocol version (section 4.6).

### 4.2 Writer sessions and fencing

The kernel claim, catch-up, ledger install and read-back sequence is defined in [Kernel rollout](#kernel-rollout).
A live writer reconfigures its keeper ensemble under the same epoch.
If a repairer seals as Custody, the next holder chooses its attempt from the observed epoch and can claim at once.
Progress follows G14.2, and the unchanged acknowledged prefix during a move follows G17.

#### Earlier session protocol

**Mechanism.** One `StreamJournal` (a Logkeeper `Writer`) per process is that process's session: its proposal ID binds every seal it makes. `Stream::seal(epoch)` calls `journal.seal(stream, epoch)` and returns the sealed head. `Stream::append` and `append_group` are one call, `append(stream, epoch, head + 1, records)`. A group is split only at the 4,096-record and 4 MiB limits. On `Unavailable` any prefix may have committed, so the writer reads `head()` and either resends the identical remainder or withdraws (`begin_write_recovery`, unchanged). The `StreamJournal::append_batch` poll-staging shim is deleted. There is no session ID, fence object or expected-epoch argument in RTDB. `Stream` holds its `StreamId` from a root-stream binding (section 3) and derives nothing.

**Logkeeper has no writer-replacement timeout.** Only RTDB's lease policy below replaces a writer. Keeper loss does not fence an RTDB writer: a live writer reconfigures a lost keeper itself after 5 s, with no new epoch, while appends continue. The repairer acts only on streams idle for 60 s, and only then does it seal.

**Takeover** (unchanged RTDB policy, S07):
1. A candidate observes that the lease has lapsed (`Lease.until` plus drift) or that the stream was released (`WriterRelease`).
2. It reads through `head()`.
3. It picks `epoch = max(state.epoch, last_allocated, competing_seal) + 1`.
4. It calls `seal(epoch)`, which returns `end`.
5. It applies through `end` (catch-up before serving).
6. It appends `Lease { until }`.

`Fenced { current }` means that a competitor sealed. The node records `competing_seal = current` and stays a follower until that competitor's lease lapses.

**Lossless source cut.**
For a hosted predecessor, the activation record locates the source stream through its signed lineage floor or signed installation anchor.

For transfers to independent custody with a charged standby, activation closes new grants and permanently closes the predecessor stream.
The source quorum certifies the final readable cut and rejects every later append.
The close settles an unresolved accepted tail before certifying the final cut.
The journal adapter verifies that the certified authority chain ends at that cut with a permanent close.
Before reusing a funded application's name, activation waits for bounded source read permits to expire after that terminal certificate.
Upgrade recovery publishers before enabling application-funded public serving.
A conditional close also verifies the retained floor against the exact floor requested by the caller.
Final staging can use that cut while outstanding serving grants drain.

An epoch-fenced lossless cut waits for grant drain before settling the accepted tail under a new recovery ballot.
Legacy streams use `seal(e)` at a newer writer epoch.
Both paths verify and record the exact cut.
An exact retry adopts a recorded cut and a mismatch fails with `rtdb/activation-conflict`.

**Clock agreement.**
The lease rule needs each writer's clock within the drift allowance of true time.
A hosted application or a server bound to Logkeeper checks its clock against the keepers (spec invariant `WriterClockAgreesWithKeepers`, Logkeeper `target-journal.md` section 6.4).
It reads its clock, calls `StreamJournal::sample_clock`, which returns signed bounds `[lower, upper]` on true time from a majority of the governing ensemble, and reads its clock again.
A bound attests the clock when `[before - upper, after - lower]`, the offsets it allows, lies within `[-drift, drift]`, and refutes it when that interval lies wholly outside.
- A candidate needs a majority to attest before it picks an epoch and seals, so a fast clock cannot end a live lease early.
- A writer needs the same before each renewal. A refuting majority withdraws it at once (`rtdb/writer-clock-skewed`); an undecided majority (`rtdb/writer-clock-unconfirmed`) or an unreachable one (the journal's error) leaves the current lease to lapse unrenewed.
- System time across a takeover does not depend on this check: the successor stamps `max(now, head + 1µs)` after sealing and catching up, so stamps increase in journal order whatever the clocks.
  The check keeps those stamps within the drift allowance of true time, so one skewed clock cannot push them ahead or hold them back.

Commission the stream's keepers with attestation keys and a `clock` mount whose service serves the quorum-clock domain.
Set `XTDB_LOGGING_LEVEL_DB=debug` to measure keeper sampling, activation permit acquisition, and journal quorum append separately.

**Invariants.**
- W1. Only an epoch sealed by this process's `Writer` appends or trims, and Logkeeper enforces it.
- W2. Replay refuses a record whose envelope epoch is below the applied epoch, or that follows a `WriterRelease` of its epoch (unchanged `Committed::apply`).
- W3. Every mutation passes `authorize_mutation` (a live serving permit) before reaching the journal (unchanged).
- W4. An epoch fence that depends on grant drain follows its verified completion.
- W5. A permanent close can run concurrently with grant drain and preserves the exact prefix for replay until retirement.

| G | Mapping |
| --- | --- |
| G1 | `seal` covers every acknowledged append. The new writer applies through `end` before serving. |
| G2 | The Logkeeper fence (W1) plus the RTDB lease and serving permit (W3). A repair that fences the writer leads to a normal takeover. |
| G3 | Followers apply exactly the committed records in order (W2). |
| G4 | An identical retry of `append` at a retained position returns `at`. A retry after takeover is answered from the idempotency index, never re-sent. |
| G5 | See section 4.9: an authorization without its effect is answered by `Refuse` after takeover. |
| G6 | The sealed head is a committed prefix, and catch-up is exact. |
| G7 | `Fenced` or `Unavailable` withdraws the writer (`mutation_failed`). Nothing is acknowledged without the journal's acknowledgement. |

**Failures.**
- After a writer crash, its two-second Directory membership lease lapses and another node can claim the placement.
  The successor confirms the independent three-second application writer grant before it serves.
  A keeper majority attests the writer's clock within the 250 ms drift allowance.
- During a temporary failure to read a deployment record, an attached writer can renew its existing epoch while its Directory member lease is live and its placement watch carries no withdrawal for that holding.
  The application and activation quorum checks still apply to renewal.
- A keeper is lost under a live writer: the writer reconfigures the stream after 5 s. There is no fence and no RTDB action, and admission waits about one round trip at the barrier.
- The repairer seals a quiet stream (idle 60 s) that still has a live RTDB writer (D10): the writer's next append gets `Fenced`, it withdraws, and the lease rule decides the next writer. It is usually the same node at a higher epoch.
- Restarted process at the same epoch: `Fenced`, so it picks a higher epoch (A7).
- An append during a reconfiguration barrier waits about one round trip. A `Reconfigure` waits for outstanding timed reservations.

Set `XTDB_LOGGING_LEVEL_MULTI_FAILOVER=DEBUG` to trace the previous member's lease at placement claim, time spent waiting for the signed grant, work during replay and grant acquisition, and time to attach the new writer.

### 4.3 Checkpoints

**Replay budget.** The writer schedules a checkpoint at 131,072 retained records or half the journal binding's stream byte quota, whichever comes first.
The byte budget charges sealed record lengths and a conservative allowance for each timed original's keeper evidence.
Replay reconstructs the same charges from the retained suffix, and a successful trim drops only the charges through the checkpoint cut.
Before dispatch, the writer tests the entire sealed transaction group, including both writes of a timed Store operation, against 196,608 retained records and three quarters of the stream byte quota.
At that limit the writer asks the client to retry and marks a checkpoint due.
The hard record limit is 262,144, measured from the journal's retained floor even when replay starts from a later clean checkpoint.
The remaining record and byte space includes separate allowances for settling ordered obligations such as holds, for the checkpoint announcement and for a successor lease if trim is interrupted.
If the announcement already committed, the writer can retry its trim under the same hold and floor checks without consuming another journal slot.

The binding's optional positive integer `stream_quota_bytes` is a lower bound on the configured per-stream quota across all keepers eligible to serve it.
When omitted, RTDB assumes Logkeeper's default quota of 8 GiB.
Set the binding explicitly when any eligible keeper has a smaller quota.
This policy covers the application stream's active writer.

The writer captures the automatic checkpoint under the database lock and builds it outside the lock.
An attached writer can renew its lease throughout a maintenance checkpoint build.
The writer recovery image stores transaction state in CBOR.
The cold checkpoint view and full replay use the same verifier for the announced manifest and prepared restore origin.
Full replay records the installed restore as its checkpoint base even while the commissioning record remains retained.
The view supplies authenticated SQL ranges and writer facts at the selected cut.
For a prepared successor, the checkpoint reader projects retained receipts and entity histories into the successor incarnation before the ordinary transaction resolver consumes them.

Each placed node shares one object I/O budget among hosted deployments.
Foreground operations, replay and checkpoint builds each reserve request slots and byte credits and compete for the remaining credits by weighted service.
Known object ranges and upload bodies charge their size.
An unsized request takes a request slot, and a single body larger than its class budget takes that class's full byte allowance.
Provider tasks retain their credits through completion, including after the caller cancels an admitted request.

**Announce.** The writer uploads and reads back the manifest, then appends `Checkpoint { manifest, through: T, key_generation, restore }` at position `a > T` through the normal append path (`commit_one`). The immutable `commit_checkpoint` branch is deleted.

**Install.** The writer applies the trim rule in section 4.4 and advances the floor with the first committed checkpoint announcement covering `T`.
LogKeeper stores the retained floor and the announcement position together under the sealed epoch.
A crash after the checkpoint announcement leaves it available for a later writer to install.

**Select.** A cold reader observes the committed head, floor and checkpoint position in one quorum view and reads the retained announcement at that position.
It verifies that the record is a checkpoint with `through == F - 1` before loading the manifest.
A certified archive derives the same base from the first retained checkpoint covering that cut.

**Native SQL reads.**
An eligible writer publishes a compact authenticated catalog, a sealed pack of primary runs, and a separate writer recovery object.
The manifest binds all three to the retained checkpoint and key generation.
A cold holder can acquire and confirm its normal writer lease using the catalog and an eligible retained suffix.
The eligible suffix carries ordinary clear writes within established main-branch tables and control records that preserve the selected table catalog and key generation.
Pgwire uses the primary run index to choose data ranges and merges the resulting rows with the applied suffix.
An ordinary hosted SQL read captures the verified acknowledged head and evaluates SQL at the later of the sampled receiver clock and the cut's system time.
The fresh capture confirms the sealed writer epoch and the acknowledged prefix together.
A simple Pgwire query uses that capture during both planning and execution.
The first read in a read-only transaction pins both the cut and the evaluation clock for subsequent statements.
This lets SQL observe an acknowledged write while the receiver's next clock sample is still pending.
Explicit clock and historical snapshot settings retain their requested semantics.
For a hosted native query with an `AtLeast` basis from a predecessor, activation verifies every publication from the original stream to the current assignment.
The query preserves the minimum logical position in the current incarnation when each certified source cut includes it.
A position beyond a retained cut returns `rtdb/basis-unavailable`.
Timed journal operations continue to use the receiver's own clock observation.
The cold holder can open an exact or time-capped snapshot between the checkpoint cut and its verified head.
It selects the cut and includes suffix effects through that cut, so subsequent writes cannot enter a pinned snapshot.
A selector earlier than the checkpoint uses the full history path.
The catalog authenticates the extent and frame header of each run, so a point read can open selected frames without fetching their header separately.
A clear main-branch image is stored in the primary run alone when its cells round-trip exactly through Arrow and its event is uniquely identified by the table, row ID, cut and visible valid interval.
The writer checkpoint is a single immutable pack containing control state and sorted pages for transaction receipts, entity histories, and historical cut times.
Entity histories retain the event's original interval, expiry and position, and include images outside the primary-run sharing rule.
The encrypted manifest carries the pack's root descriptors, and each directory page authenticates the offset, length, digest, and upper key bound of its children.
A cold lookup follows these bounds and authenticates each fetched range before interpreting a value or treating a key as absent.
The writer compresses each tree page independently when it saves bytes.
The authenticated page descriptor bounds expansion before any decompression, and the manifest bounds the decoded length of the pack.
Receipt status and retries consult the applied suffix and the authenticated receipt tree, preserving the original request binding.
An immediate unscoped main-branch put or delete against an existing table can use the same transaction resolver with selected entity histories and cut times.
Conditional puts and version guards load their dependencies for both possible outcomes.
Visibility rules, global constraints, timed writes, and other operations that require additional state use full recovery.
The writer rechecks its epoch, generation, checkpoint, and logical cut after the reads, then publishes the effects and receipt only after the normal ordered append is acknowledged.
An operation needing the full transaction fold captures the exact checkpoint, generation, writer epoch and acknowledged cut.
The write pipeline runs page reads and replay outside the database lock and continues to admit lease ticks while ordered work waits in its bounded queue.
Each hosted holding runs at most one maintenance operation at a time, independently of the placement agent’s lease ticks.
Replay authenticates the complete writer pack and referenced run pack, restores the row images, and applies the retained suffix through the captured cut.
Backup, restore, and retirement follow the manifest's object closure, with one writer pack identity covering its entire tree.
Before installing the fold, the writer confirms its current epoch and head and applies each renewal acknowledged during the rebuild, with its original retained byte charge.
Release, expiry and fencing invalidate an in-flight recovery.
Hosted writes verify serving admission, and long point lookups obtain a fresh serving grant for receipt delivery.
Hosted writes that need full recovery acquire the serving grant for the decision after the rebuild.
An orderly handoff can release a settled cold writer using its verified prefix and retain the same signed release proof as a fully recovered writer.
Eligible SQL reads continue to use the cold catalog while recovery runs.
Their read fence confirms the acknowledged cold prefix without entering the queued transaction work.
The scan planner excludes empty live leaves before it selects pages.
Read checkpoints also authenticate the presence of each put column at its event ordinal.
The query planner can use presence for a plain count of a column whose values have no other consumer.
The checkpoint can place selected event buffers in an authenticated scan extent with the same page ordinals as the full run.
The writer includes the entity ID and written basis in a new compact extent when both fit its size budget alongside other small fields.
When including the written basis would exceed the budget, the writer can still publish the smaller projection.
It publishes that extent only when its encoded file is at most half the size of the full run.
The complementary authenticated extent holds the remaining bytes from the full run.
The manifest maps the shared buffers back into the full run so point reads and recovery can reconstruct the indexed pages.
A point query covered by the scan extent can read the selected page directly.
The checkpoint can retain a bounded directory for binary and text values in the complementary extent.
It binds exact byte ranges to the primary run's page and event ordinals and retains the distinction between an empty value and SQL null.
A covered point read uses the compact page and acknowledged suffix to select the visible event.
When that event is in the primary run, the reader opens the authenticated frames covering its requested values.
Both point queries and full event reconstruction use the same stored buffers.
The checkpoint writer can move the encrypted frames containing a point directory into the manifest.
Each checkpoint budgets up to 256 KiB for those frames across its tables.
The reader serves the retained prefix from the opened manifest and reads any remaining metadata from the run pack.
A full-document point can fetch the scan and complementary ranges concurrently when memory can fund both reads.
If the provider refuses one range because its queue is full, the reader keeps the admitted result and retries the refused range after the admitted read finishes.
Authenticated scan-range reads use the physical ranges of each extent, and a store that opens only whole extents can still reconstruct the original pages.
Checkpoints containing complementary extents require readers that understand the buffer map.
Before fetching a full Arrow page the reader can use its authenticated header to locate selected value buffers.
It retains independently authenticated encrypted ranges when the projected read is cheaper than the full page.
For eligible filters, scans read predicate inputs and event headers, resolve visibility, and then load output columns for pages with surviving rows.
For scans over selected adjacent pages, the encrypted store opens one bounded contiguous range and returns authenticated page slices in scan order.
If a combined read cannot supply the requested page, the reader can retry that page on its own.
A point lookup uses its directly selected index and page ranges.
A later erasure or catalog change selects the branch-history path until a compatible checkpoint installs.
Protected views use the custody-aware branch-history reader.
Delivery checks the selected key generation and current attachment.
Each bounded result release holds the residence gate through its transport flush.
Pgwire closes the connection if cancellation interrupts a result write because part of the frame may already be buffered or sent.

**Records:** `Checkpoint` (section 4.1). No journal anchors, receipts or operation IDs.

**Invariants.**
- C1. A trim through `T` retains and records the position of a committed `Checkpoint` with `through == T` at some `a > T` (trim rule T1).
- C2. `B(F)` is a function of the committed history alone. Every reader picks the same base, even when several checkpoints cover the same cut.
- C3. Every retained `Checkpoint` record's manifest is a reachability root (unchanged `closure`). Its objects survive while it is retained, and a later checkpoint's manifest carries the pins forward.
- C4. A `restore` checkpoint is valid only over a fresh deployment (unchanged `permits_fresh_restore`).

| G | Mapping |
| --- | --- |
| G1 | Trim removes only records covered by a durable, read-back manifest (C1). |
| G2 | Only the sealed writer trims (W1, T0). |
| G3 | Every reader installs the same base (C2), then applies the same suffix. |
| G4 | — |
| G5 | Checkpoint payloads carry the idempotency and refusal state, so dedup survives trims. |
| G6 | A rebuild from any floor reaches the same state (C1, C2). |
| G7 | No `Checkpoint` at `F - 1` at or above the floor fails replay (`rtdb/multi-replay`, "The retained floor names no checkpoint"). A missing manifest fails closed. |

**Failures.**
- Crash after announcement and before trim: the next writer can verify the committed announcement and trim through its cut.
- A floor that advances during checkpoint discovery causes the reader to reopen at the newer floor.
- A competing writer trims during a reader's replay: `Trimmed { floor }`, and the reader re-bases.

### 4.4 Holds, and who may trim when

**Who.** Only the stream's current sealed writer, through `MultiDatabase::trim_checkpoint`. Followers, readers, attesters, exporters and the activation operator never call `trim`. External parties that need positions kept request a `Hold` from the serving writer, or (the candidate case) have the installer write it.

**The trim rule.** At epoch `e`, a writer may call `trim(e, T)` only when all of the following hold:
- **T0.** It holds the sealed epoch `e` and a live serving permit.
- **T1.** A committed `Checkpoint` with `through == T` is retained at some `a > T`, its manifest is read back, and `a <= applied head` (`certify_checkpoint`, now position-only).
- **T2.** No hold is active with `from <= T`.
- **T3.** Store watch history is preserved through `T` (unchanged `preserves_store_watch_history`).

T2 also retains the record that establishes each active hold, since its position is at or above its `from`, which is above `T`.
This keeps hold state out of checkpoint manifests.

**Hold uses.**

| Use | `id` | `from` | `until` | Written by | Released by |
| --- | --- | --- | --- | --- | --- |
| Recovery custody | recovery `operation_id` | the restored checkpoint's position | none | the installer, in the restored `Checkpoint` | the serving writer, after the activation authority shows the candidate published (section 4.6) |
| Journal export or long read | export ID | first position to keep | deadline | the serving writer, at the holder's request | the holder's `Unhold` request, or expiry |

**Recovery custody, end to end** (this replaces `journal_custody.rs`):
1. **Install.** The installer is the candidate stream's only writer and holds the candidate's KMS generation.
   A hosted candidate appends `Commissioned` at position 1 and `Checkpoint { restore: true, recovery_operation: operation }` at position 2.
   Installers advance the journal seal under the selected operation without appending serving leases or releases.
   Replay activates the indefinite hold from position `a` in the same step as the restore.
   For an eligible prepared restore, a replacement verifies that commit using destination custody and closes staging uploads against the same certified bootstrap.
   A cold serving writer may use the restore at the certified bootstrap while commissioning remains at the retained floor.
   The serving writer advances the floor through normal checkpoint maintenance.
2. **Attest.** The attester holds only reader credentials.
   It reads the candidate through `head()` and checks that the retained floor is at or below `a`.

   The record at `a` names the operation and its `record_sha256` matches the readback anchor.
   The attester verifies one `HistoryInclusion` for `a` under a cut at the observed head against the destination anchor.
   It signs `Evidence { …, hold: HoldRef }`.
3. **Publish.** The activation authority records `Installation.hold`.
4. **Release.** The serving writer of the published successor appends `Unhold { id }` once its activation state shows the publication: its maintenance turn reads the authority, and when the current binding is this incarnation, published by the operation `id`, it releases the hold as one writer turn. Normal checkpoints and trims follow.
5. **Abandon.** An unpublished candidate is deleted (`delete`), exactly as `retire_unacquired` does today, without the immutable-mode probe.
6. **Released?** A custody release is complete when the candidate stream has released the hold (`Unhold { id }`) **and** its floor is above `hold.from`, which means a newer base replaced the restored one. Anyone verifies it by reading. It replaces `require_replacement` and keyed-custody release checks. A reader with the stream's keys checks both (`MultiDatabase::hold_released`). A reader without keys, such as the activation broker, checks the floor alone (`HoldRef::released(floor)`), and that is enough: the trim rule T2 refuses any trim that reaches a held position, so a floor above `hold.from` exists only after the `Unhold`. The `Unhold` record itself may already be trimmed by then, so the floor is the one thing that stays readable.

**Attester and key custody.** The attester requires a hold for the exact operation, and every key custody that reaches the journal level carries its `HoldRef`.
The installer holds the key before the installation exists.
The installation evidence then signs the `HoldRef`.
A development restore writes the same hold with `rtdb multi-backup restore --operation-id UUID`.

**Abandon.** `abandon-object-acquisition` takes `--journal-tls-dir`, a writer identity of the destination journal. The broker authorizes an abandoned candidate against the activation authority (`CustodySettlement::Abandoned`), and the candidate's stream is deleted. A candidate that was never created is created and deleted, so its ID stays taken (I1) and a straggling installer cannot revive it.

**Trust change.** A distinct custodian identity used to stop a misbehaving candidate writer from trimming the attested checkpoint. In the writer-driven journal, every writer identity may also `delete` a stream, so a custodian principal never protected against a hostile writer there. What the attestation needs survives without retention: signed history keeps the checkpoint's leaf (and so `record_sha256`) provable after any trim. The hold protects the bytes from honest-but-buggy compaction, and RTDB code enforces it. `--journal-custodian-tls-dir` and the custodian role are deleted.

| G | Mapping |
| --- | --- |
| G1 | A held record cannot be trimmed (T2). |
| G2 | Only the sealed writer writes `Hold`/`Unhold` and trims (T0). |
| G3 | Holds are replayed state, so every replica computes the same active set. |
| G4 | `Hold` with an already active `id` is refused before append. An identical journal retry returns the original position. |
| G5 | — |
| G6 | The restored state stays readable until the successor replaces it. Its proof survives forever (signed leaf). |
| G7 | A duplicate, unknown `Unhold` or misplaced `Hold` fails replay. If the attester cannot find the hold, there is no attestation and no publication. |

**Failures.**
- If the installer crashes before the restore commits, the operation must retry installation or abandon the candidate.
- If a prepared restore commits before the installer crashes, the replacement resumes from the destination checkpoint and the exact staged provider versions.
- Writer clock regression with `until`: the lower bound only moves forward, so a hold never ends early.
- Lost exporter: its hold expires.
- Lost successor writer: the hold stays until the next writer releases it, which costs only retention.

### 4.5 Reads

`Stream::read_through(from, through) -> Page` returns a contiguous page starting at `from` whose `head >= through`:

```text
loop (bounded, ATTEMPTS):
  page = read(stream, from, max, wait = READ_WAIT)
  page.head >= through and page starts at from  -> return page
  Trimmed { floor }                            -> return Trimmed (caller re-bases)
  otherwise                                    -> retry (A2: the client falls back to another keeper)
after ATTEMPTS                                 -> Unavailable
```

`read(from)` (follower tailing) is `read_through(from, 0)`. `wait_after` keeps its shared long poll and uses `read(next(applied), 1, wait)`.

**Exactness.** A committed record at position `x` is immutable and its ID is never reused, so any page's record at `x` is the committed record. `through` is only a freshness bound. A caller that needs "the state as of now" calls `head()` once and reads through it. This holds for activation `read_record`, `certify_checkpoint`, commissioning checks and the attester. Signed history adds proof for third parties (section 4.11), and RTDB's own reads never need it.

A linearizable read admitted by the writer confirms its sealed epoch on a fresh quorum before serving its acknowledged head.
A higher seal fences the old writer even when both epochs have the same committed LSN.
A follower obtains an observer head and applies through it before serving a linearizable read.
For `Exactly` and `AtLeast`, a replica can replay the quorum-confirmed published prefix when an unresolved tail blocks a fresh head observation.
The requested exact cut must still be retained, and the published prefix must reach any minimum requested basis.

An unscoped native `Exactly` query can use a predecessor basis after lossless recovery.
The serving authority verifies every intervening publication and preserves the requested position.
The successor must still have the exact view at that position, and the response carries the successor's basis at that position.
A recovery with an unknown tail returns `rtdb/basis-history-replaced` for a predecessor exact basis.

| G | Mapping |
| --- | --- |
| G3 | Immutability plus a linearizable `head()` bound. |
| G6 | A replay reads through the sealed head. |
| G7 | A short page past the attempts returns `Unavailable`, and RTDB never acts on a page below `through`. |

**Failures.** A lagging keeper is skipped (A2). A trim races the read: `Trimmed`, then re-base. A deleted stream: `Deleted`, mapped to `rtdb/unknown-database`.

### 4.6 Activation (control stream)

**State.** The head record is the current `ActivationRecord`. All earlier records are the history, and they are never trimmed.

**Read.**
1. `h = head(stream)`.
2. `h == 0` means no state.
3. Otherwise `read_through(stream, h, h)`, then decode the record at `h` and validate it (the unchanged `read_record` checks).

**Change** (`ActivationAuthority::change`):

```text
loop (ATTEMPTS):
  (h, state) = read(stream)
  next = f(state)?;  None -> return state
  e = epoch_hint(stream) + 1
  seal(stream, e)             Fenced{current} -> epoch_hint = current; continue
                              sealed_head != h -> continue
  append(stream, e, h+1, json(next))
                              Ok(h+1)            -> epoch_hint = e; return next
                              Conflict | Fenced  -> continue
```

There is no `install_checkpoint`, `trim`, `preserve_publication` or `Fence` enum. `epoch_hint` is a per-authority cache, so a warm operator seals at the right epoch on its first try.

**History.**
- `archived_publication(name, predecessor)` finds the first record at the successor revision by binary search and checks that its publication names the exact predecessor.
- `lineage_publication_proof` produces `HistoryInclusion` of that record's own position.
- `lineage-proof` exports that proof under `publication` alongside the directly addressed `control_stream`, encoded as 32 lowercase hexadecimal digits.
- Published `recovery-status` and `verify-settlement` with verified publication evidence report the same `publication_sha256` of the original committed control record.
- An operation-scoped status or publication retry returns its retained publication after subsequent incarnations publish.
- Selection and supersession update the operation receipt index in the same control record.
- The head carries the latest index root, and a point lookup retrieves the original record for an exact operation.
- The index records a cell's latest serving assignment and its exact predecessor disposal receipt.
- Recovery and same-stream wake check the destination's permanent exclusion at the head they seal.
- Predecessor retirement checks the source's last serving assignment at the head it seals.
- Publication records the predecessor under its exact retired incarnation key and compares its successor against that index at the sealed head.
- The hosted route queue appends one work item and its changed index path, or removes that item's path from the current root.
- Once its oldest live item trails the queue by 32 records, a mutation relocates the item before the requested append in the same journal batch, unless the mutation removes that item.
- A partial commit of the batch can relocate an item without changing the active work set.
- A sealed route head permits trim below the oldest position its index references.
- `publish_lineage_floor` changes the state, then returns the inclusion of the new head record.

`ArchivedControlRecord` and `history_stream` are deleted.

**Lineage is always on.** Every Multi journal has a trust anchor (A6) and every stream is authenticated. So `supports_lineage`, `StreamAuthentication` and `NewStream`, the `Protocol::Plain`/`Lineage` split and the lineage base version all collapse. Every publication carries its `LineageSegment`.

The control proof is the inclusion of the publishing record at its exact position.
The certified opening records the first placement for the exact key the deployment derives from its name.
Offline, `verify-settlement` derives the expected control stream and selects its anchor from `--authority-journal FILE`.
The `--control-stream HEX` from the lineage publication must match that derived address.
It verifies the control record and application inclusion against independent journal anchors.

**One protocol version.** No activation record was ever written outside tests. The version ladder (`ABSOLUTE_GRANT_PROTOCOL` … `RANKED_RECOVERY_PROTOCOL`, `unstamp_signed_import`, `upgrade_grants`) collapses to one `ActivationRecord` format, `version: 1`. `close_grants`, intents, installation, seal and publication keep their current rules. Two things the ladder carried are kept as data, not as versions:
- `custody` (`unused < intent < key < journal < hosted`) is the strongest custody any recovery recorded. It only rises, so once a recovery retained a key, every later one must. `close_grants` is refused once it is above `unused` or the record has `ranked` state, because a recovery freezes grants itself.
- `ranked` is present or absent. Its per-state protocol number is gone.

For the kernel rollout, a lossless successor verifies the predecessor's conditional `End`.
A declared-loss successor publishes after the predecessor's single serving lease drains from the observation of committed closure.
The activation record publishes the verified cut and lineage in either case.

Earlier grant-expiry rollout:

All serving grants use one elapsed-clock contract.
An operator observes committed closure and can record an expiry deadline for that exact park or recovery operation using the activation quorum's verified clock bounds.
The deadline uses the latest upper bound sampled after closure plus the full grant window.
New activation processes can read existing deadlines and default to withholding new deadline fields.
Upgrade every process that reads or writes the activation journal before setting `RTDB_ACTIVATION_WRITE_GRANT_EXPIRY=1` on activation writers.
Keep the setting unset or set it to `0` during the reader-first rollout.
Disabling the setting after rollout leaves any existing deadlines in the journal and still requires readers that understand them.
A fresh quorum sample whose lower bounds all reach that deadline proves expiry after coordinator restart.
When quorum clock evidence is unavailable, the operator waits the full conservative window from a local observation of closure.
Staging, sealing and publication reuse the committed evidence after a restart.
Supersession discards the previous operation's expiry evidence.
Recovery publication requires the current selection, the verified installation at its eligible source cut, and recorded exclusion of the old serving assignment.
The authority rechecks those facts at the activation head it commits against.

Every successor is published through a recovery and carries its lineage segment.
A lossless recovery accepts the cut committed by its seal.
A hosted recovery uses the stream ID of the exact destination genesis selected for its operation.
The standalone successor operation derives its candidate from authority, name, revision and operation.

**Bootstrap.**
1. `open_keyed(StreamKey)`: commit or adopt the first placement selected for the stable control key.
2. `change(None -> initial)`.

Both steps are idempotent.
A second bootstrap of the same incarnation finds its work done, and another incarnation is refused with `rtdb/activation-conflict`.
Readers and reapers derive the address locally and read the selected stream directly.

An authority names its control shards with a profile file (`--authority-journal FILE`, `RTDB_ACTIVATION_JOURNAL`).
Commission an opening namespace for each shard with `rtdb multi-journal init-activation --journal FILE` and list the absolute binding paths in a fixed order, for example `{"shards":["/run/activation/shard-0.json","/run/activation/shard-1.json"]}`.
Shard anchors must be independent of one another and of the application journal's anchor (`JournalTrustAnchor::independent_of`).
Commission the shard keepers in independent failure domains to isolate service availability as well as trust.
Use `rtdb multi-activation profile-id --authority-journal FILE` to obtain the authority UUID and full connection fingerprint from the ordered namespaces and journal anchors.
Every participant selects the shard from that authority UUID and the deployment's canonical name.
The operator and reader profiles preserve the same shard order, journal anchors and namespaces when their credentials or endpoints differ.
Keeper reconfiguration preserves the namespace and authority UUID.
The authority UUID commits to the commissioned namespace set, which fixes the routing capacity for existing keys.
Each namespace retains its first-open claims and uses the configured keeper stream quota, which defaults to 8 GiB.
A local authority file (`--authority-file`) is the same protocol on the single-file reference journal.
It keeps no signed history, so it proves nothing.

**Records:**
- `ActivationRecord` (section 4.1), JSON.
- An ordinary record holds the current decision and the roots of its history and retired incarnation indexes.
- A transition that changes an indexed decision also holds that decision's changed path.
- Quota: 8 GiB per stream is about 10^5 maximum-size changes, which is far beyond any activation lifetime.

**Invariants.**
- A1'. The head record is the state. Each change appends exactly one record at `h + 1`, under a seal whose head was `h`.
- A2'. A change's `f` is evaluated on the record at the sealed head, so concurrent operators serialize: only one append at `h + 1` can commit.
- A3'. Readers see a prefix of the change sequence, never a torn state.

| G | Mapping |
| --- | --- |
| G1 | An acknowledged change is a committed record, and no trim exists. |
| G2 | One change per position, decided by the seal plus a conditional append (A2'). |
| G3 | `head()` and `read_through` give the latest state. A grant decision reads the state as of its own `head()`. |
| G4 | The `already_published` / `same_installation` / intent-equality checks make every operator call idempotent (unchanged). |
| G5 | `Publication.recovery` carries the funded settlement's ranked closure and the source cut (unchanged). |
| G6 | The full history means every publication, recovery and lineage floor stays readable and provable. |
| G7 | An invalid record yields `rtdb/activation-state`. Seal or append failures yield `rtdb/activation-unavailable`, and no grant is issued. |

**Failures.**
- Two operators race: one append wins, and the other's `Conflict` or `Fenced` sends it back to re-read.
- Crash between seal and append: the next change seals higher.
- Control quorum loss: grants cannot renew, so serving stops after `HOLDER_WINDOW` (fail closed). Recovering a control stream is out of scope for databases. It is restored by the authority operator from its own backup, as for any stream.

### 4.7 Immutable history

**Mechanism.** No mode exists, and every stream has these properties:
- I1. IDs are created once and never reused (A5).
- I2. Committed records are immutable (contract).
- I3. Positions are never rewound: no minority or operator recovery exists in the writer-driven journal (`writer-driven-authenticated.md`, "Safety and limits").
- I4. Every committed record has a signed leaf that outlives trims, so any prefix through a signed head can be proved later (signed history).

`create_immutable`, `require_immutable`, `with_immutable_history`, `with_immutable_journal`, `immutable_history()`, `verify_history`, `multiJournal.immutableStreams` and `--immutable-streams` are deleted. P8 deleted the keeper-side checkpoint custody, the atomic checkpoint install and selection, and the keeper-selected base. What remains of the immutable session path (`db/src/journal/immutable.rs`, `DevelopmentStreamJournal::new`, `Streams::Named`, the consensus `authenticated` handle) is marked `P0 shim: removed by P9`: lineage cuts and installation anchors, the timed Store and settlement still prove from the consensus keeper's authenticated catalogue until P9 moves them onto signed history, and those proofs need the application streams to be that catalogue's immutable streams.

**Commissioning** (`Stream::commission`):
1. `root.bind(Incarnation { incarnation })`: record-then-create, or adopt the race winner.
2. `head == 0` means `seal(Epoch(1))`, and a sealed head of 0 means append `Commissioned` at LSN 1.
3. `Fenced` (a racing commissioner) or `Conflict` means `check_commissioning(head)`, which requires that the record at `head` decode under this activation scope.

**G mapping.** G1 and G6 follow from I2–I4. G3: a position always names one record. G7: a scope mismatch yields `rtdb/activation-scope`.

**Failures.** A reused ID returns `Deleted` and fails closed. A commissioning race has one winner. The loser verifies the winner's scope.

### 4.8 Recovery

**What no longer exists.** There is no operator minority recovery, `Recovered { head }`, recovery fence, recovery marker, typed recovery entry, or "journal shortened" or "rewritten" path. A stream's positions are never rewound. Every recovery produces a **fresh successor stream** through activation recovery, from a **verifiable cut**.

**Failure ladder.**

| Event | Journal | RTDB |
| --- | --- | --- |
| One keeper lost or slow | A live writer reconfigures to a spare after 5 s, with no fence. The repairer handles streams idle for 60 s. | Nothing for a live writer. A quiet stream sealed by the repairer causes one `Fenced`, then a lease takeover. Reads continue. |
| Writer process lost | — | The lease lapses, then takeover (section 4.2). |
| Two members of one ensemble lost (quorum loss) | `seal`, `append`, `head` and `trim` return `Unavailable`. A survivor still serves its retained records and its stored certified head (A8). | Writes fail closed. Followers keep serving their applied cut until grants lapse. **Never** writes on a minority. |
| Operator declares the source lost | — | Activation recovery, `LossPolicy::AcceptUnknownTail`: select the greatest restorable certified cut |

After an unknown-tail recovery, a transaction status miss means the successor has no recorded outcome for the key in its selected history.
Clients must treat the outcome in the lost tail as unknown.

**What makes salvage provable** (endgame sections 4.4 and 9):
- Each keeper signs one root per WAL round, and the shares ride on acknowledgements.
- The writer piggybacks the newest certified head on its next request, at most every `certify_interval` (10 ms, D6). Every keeper durably keeps the newest certified head it has seen.
- The survivor's cut `S` reflects the newest complete certificate it durably received.
  A survivor that lost contact with the writer may hold a substantially older certificate while the other keepers continue to commit.
  A successful salvage serves the retained records and leaves through `S`.
  Every record at or below a certified head is committed.
- It serves, with no quorum:
  - `survivors(stream) -> [Survivor { keeper, cut }]`: verified cuts;
  - `salvage_read(stream, keeper, from, max)`: never past that cut;
  - `salvage_archive(stream, keeper)`: leaves and authority through that cut, verifiable offline.

**One install path, two sources.** Both sources produce the same `VerifiedBackup` input, a base checkpoint plus a suffix through a cut. They then follow the existing install, attest and publish path (section 4.4).

| | Salvage | Portable backup |
| --- | --- | --- |
| Cut | the highest restorable verified `survivors(stream)` cut, `S` | the newest portable backup's cut |
| Records | the survivor's base checkpoint `B(F)` (found by the section 4.3 rule) and records `[F, S]`, through `salvage_read` from that survivor | the backup's checkpoint and suffix |
| Proof | `salvage_archive(stream, keeper)`. `HistoryArchive::verify(&source_anchor)`, and every record's SHA-256 equals its leaf. | `PortableBackup::verify_history_for(bytes, database, application, kms)` against the configured source stream and anchor |
| Built by | `SalvagedBackup::collect(&SalvageSource { journal, stream, database, activation_scope, kms, store }, lineage_floor)` (new, `db/src/multi/backup/salvage.rs`). It returns the cut and survivor with `into_backup() -> VerifiedBackup`, whose `manifest_sha256` names the cut. | `PortableBackup` with the source stream’s signed history |

**Salvage is eligible only when all of these hold:**
- **R1.** The cut verifies against the source anchor and names the predecessor stream.
- **R2.** The survivor's floor `F` has a base `B(F)` announced at or below `S`, with a readable manifest.
- **R3.** The survivor returns every record in `[F, S]` contiguously, each matching its leaf.
- **R4.** `S` is at or above the published lineage floor (`keeps_lineage_floor`).
- **R5.** No other reachable keeper reports a different record at a position at or below `S`. A certified prefix makes this impossible, so a mismatch is a fault and fails closed (`rtdb/recovery-source-conflict`).

A certified head can outlive its restorable base.
Salvage checks survivors in descending cut order and tries the next survivor if a base, suffix or proof cannot be restored.
It compares all verified overlapping prefixes, including any timing evidence in their leaves.
An archive must match the exact cut discovered on that keeper.

The writer-driven portable format binds the exact history archive into the source checkpoint's authenticated encryption context.
Verification pins the caller's source journal anchor, predecessor stream and incarnation.
The engine's `RecoveryBackup::select` ranks verified portable and live survivor cuts together and compares Merkle roots for the overlapping authenticated prefixes, including timing where present.
Hosted `multi-backup export-hosted` resolves the exact installation and cell through `--authority-journal FILE` and writes a verified archive from the original journal, object store and key vault.
For an older incarnation, export and hosted lag use its original cell and stream from certified activation history.
Hosted staging carries a writer-driven cut into the candidate checkpoint and the signed installation attestation.
Hosted `multi-backup stage` uses the same selector for certified survivor cuts and an optional portable backup supplied with `--archive`.
Manual staging uses the activation operator's configured binding and sets `RTDB_ACTIVATION_CELL_ID` to the destination cell.
The embedded reaper uses its enrolled destination operator.
The installer reads the selected predecessor and cell from the pending operation's activation record.
The pending operation reports `candidate: null` until the destination selects its exact genesis in activation.
Staging, attestation, and retirement access the selected stream directly.
Before a provider staging record exists, use `abandon-object-acquisition` with the exact recovery operation and the selected incarnation to close upload admission and tombstone the stream.
The signed lineage floor or published installation anchor selects the application stream even when every application keeper is offline.
The application archive proves the records and cut under that application's independent journal anchor.
A contradictory certified prefix or records that fail verification stop staging.
After staging retains a verified archive, retries reopen that archive and preserve its source.
The staging order, installation and signed attestation all require explicit source provenance.
The attestation signs the backup or salvage variant and the keeper identity for salvage.
The activation broker registers bound source and destination journals with `source.journal_binding` and `destination_journal_readers.<cell>.journal_binding`.
It seals a lossless recovery on the registered predecessor stream and verifies a candidate's held checkpoint under its registered destination anchor.
After a temporary failure reading the control head, sealing its epoch or appending the transition, the operator rereads the committed state before trying again.
Published recovery reports identify the exact predecessor stream and control record. The held lineage command reads that predecessor's retained S3 archive using the caller's `--application-anchor FILE --application-stream HEX`.
The local `multi-backup export --journal FILE` command opens the bound source without claiming its writer epoch.
It exports the exact observed head once its certificate is readable and reports unavailability when it cannot prove that head.
The local restore command takes `--source-data DIR --source-journal FILE` and optionally `--archive FILE`, uses the same selector, and restores into a fresh destination.

Recovery requires at least one source that satisfies its checks.

**Recovery from quorum loss** (activation recovery, unchanged protocol shape):
1. `begin_recovery(intent { predecessor, operation, destination_cell, loss_policy: AcceptUnknownTail })`.
2. Hosted staging selects the predecessor's greatest restorable cut and pins its restore material before installing.
3. The installer records the destination genesis in activation and creates its stream.
   It appends `Commissioned` and installs the base and suffix through the cut as `Checkpoint { restore: true, recovery_operation: operation }`.
4. Attest (section 4.4), then `record_recovery_installation`.
   A salvage attestation signs the survivor's keeper ID and the exact authenticated cut alongside the destination's custody evidence.
   The installation and its published recovery retain the keeper ID and cut.
   A backup installation has no keeper ID.
5. `publish_recovery`, which binds the successor. `Completed { source_cut, loss_policy }` declares the loss point. Writes the predecessor acknowledged after the selected cut may be lost.
   The available certified heads and restorable backups determine the exposed tail.
6. With a reachable source quorum (`Lossless`), the installer instead seals the predecessor (section 4.2) and takes a cut at the sealed head.

For applications commissioned with funded write authority, publication under the same name requires a permanent predecessor close certified for the selected successor.
The source journal connection used for the close authenticates the funding authority.
The terminal cut certifies exclusion while the installed cut records the restored history.
After unknown-tail recovery, both exact and minimum bases from that predecessor cease to resolve on the successor.

For a funded lossless move between custody cells, freezing the source commits the selected recovery operation and destination before the source journal can close permanently.
A new funded close includes a digest of the exact destination journal, genesis, cell and mounted durability in the source quorum's terminal certificate.
Activation verifies the terminal certificate before recording the sealed cut.
The final installer verifies activation's signed seal state and checks the full backup or prepared tail against the exact authenticated cut.
The package reserved before a planned close remains valid at that cut.
A restarted operator or reaper resumes that operation at the selected destination, including when the close has committed and publication is still pending.
Upgrade the application keepers and activation readers, verifiers and writers before commissioning application funding or issuing a funded freeze with this format.
An older reader refuses the signed destination pin, including when it verifies a historical control record after publication.

**Detection.** The journal can never regress. RTDB keeps one fail-closed invariant check: a `head()` below the applied head, or a different record at an applied position, raises `rtdb/journal-regressed` (fault) and withdraws the writer. It replaces the three recovery fault codes and their counters.

| G | Mapping |
| --- | --- |
| G1 | Lossless through any single-zone loss. With quorum lost, salvage loses at most the uncertified tail (about the last commit window). A backup loses everything after its cut. The loss is always declared. |
| G2 | The successor is a new stream. The predecessor is sealed (`Lossless`) or has no quorum, and its grants are closed. A minority cannot accept writes, because appends need a quorum. |
| G3 | The successor's state is exactly the base plus records through a certified cut (R1–R3). |
| G4 | Operator steps are idempotent per `operation_id`. A retried salvage re-reads the same certified cut or a higher one, and the first recorded installation wins (`same_installation`). |
| G5 | Funded settlement verifies against the recovery cut (`verify_settlement`). An authorization after the cut is unsettled and is refused by the successor's state. |
| G6 | Every installed cut verifies against the source anchor. |
| G7 | R1–R5 or the backup check fails, so there is no installation. Quorum loss stops writes. |

**Failures.**
- Survivor unreachable: backup.
- Survivor's certified cut below the lineage floor: backup, or `rtdb/lineage-floor` if the backup is also below it.
- Survivor's floor base above `S`: backup.
- Forged or foreign certified head: refused.
- The source returns during recovery: the operator supersedes with `Lossless` (unchanged `supersedes`).

### 4.9 Timed Store

**Mechanism.** The flow in `order_timed_store` is unchanged except at the journal seam:
- `TimedStoreAppend.application_root: CatalogRoot` becomes `application_journal: JournalId`. The writer requires `anchor.journal() == application_journal` before it dispatches, which replaces `catalog_history().verify(root)`.
- `TimedStoreCommitment { catalog }` becomes `{ journal: JournalId }`.
- `Stream::append_timed_original` calls `Writer::append_timed_original(original, payload) -> Inclusion` under the writer's sealed epoch (A4). A timed original is its own journal entry and is never batched. `append_session_timed_original` is deleted.
- **The proof is a `HistoryInclusion` (D11).** Its `VerifiedLeaf` carries `stream`, `at`, `writer_epoch`, `payload_sha256` and `timing { exclusive_cutoff_micros, receiver_certificate_sha256, quorum_sync_upper_micros, evidence_sha256 }`. RTDB's `TimedOriginalProof` and `verify_exact` are deleted. `TimedOriginal::verify(&VerifiedLeaf)` checks the following, all against the anchor, which replaces the separate timed-original trust file (`timed_stream::installed_trust`, deleted):
  - stream, position, epoch and payload digest are equal;
  - the cutoff and receiver match;
  - `quorum_sync_upper_micros < cutoff`.
- **Settlement uses the same proof.** The application `Inclusion` *is* the funded authorization's evidence: `verify_settlement` verifies it under the application anchor and the control publication's inclusion under the control anchor. No separate timing object exists.
- `authenticated_store_history()` reduces to `activation_scope.is_some() && serving_authority.is_some()`. Every stream is authenticated, so `immutable_history()` and the `authenticated_journal` presence check go.

**Order** (unchanged):
1. The Kernel's authorization companion commits at `c`.
2. The timed effect is staged at exactly `c + 1` with keeper-signed durability bounds before the cutoff.
3. It is published as committed.
4. Replay (`Stream::decode`) re-proves every timed record with `prove_timed_original`, which returns an inclusion verified against the anchor, and refuses a mismatch.

The authorization is an independently durable booking for the hash of the exact sealed effect bytes.
After ordering that booking, a crash can leave an authorized effect that still needs to be resolved against the original cut.
A single-record Store contract would need a distinct effect digest and a replacement for that recoverable booking state.
The writer checks the dispatch deadline after acquiring the serving grant, and the grant used for dispatch must still hold when RTDB acknowledges the committed result.
If authority expires after durability, the committed occurrence stays available to an authorized retry or status lookup.
The Store exchange pins the application journal identity and its authenticated connection pins the database incarnation.
The returned commitment identifies the bound journal stream separately from the incarnation.
Offline salvage verifies timing against the exact authenticated archive leaf so replay can proceed with a lost source quorum.

**G mapping.**
- G1: the effect is acknowledged only after quorum commit.
- G2: only the sealed epoch can stage at `c + 1`.
- G3: the proof re-verifies on every replay.
- G4: a retry of the same `TimedOriginal` returns the retained proof, and no new sample is taken.
- **G5:** the effect position is fixed at `c + 1`. If the writer is replaced between `c` and the effect's commit, the staged original never becomes visible without timely evidence, and the next writer's `refuse_pending` writes `Refuse { tx_lsn: c }`. So the call happens at most once and its outcome is recorded.
- G6: the proof survives writer replacement and trims (signed leaf with `Timing`).
- G7: an expired cutoff, a mismatched journal identity or a proof failure refuses before dispatch.

**Failures.** A cutoff passes during staging: not visible, then `Refuse`. A keeper loss during staging: `Unavailable`, then `begin_write_recovery`. The proof is unavailable on replay: replay fails closed (`rtdb/timed-original-proof`).

### 4.10 Placement

RTDB does no placement. Configuration is the **journal binding**:
- `url`: `logkeeper+tls://HOST:PORT,…`, the bootstrap addresses of keepers;
- `anchor`: the journal's anchor file (A6);
- `root`: the root stream ID (section 3);
- `tls_dir`: client credentials.

Multi development reads the file through `--multi-journal FILE`. Installed Multi receives the same rooted journal and its client identities from the commissioned `RTDB_JOURNAL_BINDING` secret. The cell reads its binding from its descriptor.

**Where streams go.**
- `Writer::genesis` takes its ensemble from the **journal roster** in the journal chain, by rendezvous on the stream, one keeper per zone. The URL is only for discovery.
- Spares are roster members, and the URL need not list them.
- A genesis member that is down at create leaves the stream degraded on two members, and the first writer reconfigures it.

**Moves.**
- A live writer replaces a lost keeper after 5 s (endgame section 5.2), with no fence.
- The repairer handles streams idle for 60 s.
- Key rotation and keeper retirement use the same mechanism.

The kernel genesis and startup check the keeper quiet interval against RTDB's claim interval.
The repairer holds a Custody tenure when it seals a quiet stream.
The preferred writer can claim from that observed tenure and apply through the returned head immediately.

`PlacementSource`, `reconcile_placement`, `PLACEMENT_INTERVAL`, the consensus `JournalConfig` file and its EFS projection are deleted. `DevelopmentStreamJournal` takes the binding written by `logkeeper dev` (H7).

**G mapping.**
- G2: a reconfiguration keeps the epoch and the single writer. A repairer seal fences the old epoch, and RTDB re-takes.
- G1 and G6: a `Reconfigure` link admits a spare only once it holds the full history (Logkeeper).
- G7: a stream with no reachable majority returns `Unavailable` and never splits.

**Failures.** No spare in the roster: the stream stays on two members (still durable), and a second loss is quorum loss (section 4.8). The repairer is down: live streams still self-repair, and idle streams wait.

### 4.11 Signed history

**RTDB surface** (`rtdb-journal-logkeeper::history`). It is thin wrappers over Logkeeper's pure `journal-history` crate: `JournalTrustAnchor` wraps `Anchor`, `AuthenticatedCut` wraps `Cut`, `HistoryInclusion` wraps `Inclusion`, and `HistoryArchive` wraps `Archive`. They are re-exported so that RTDB crates never import Logkeeper directly:

```rust
pub struct JournalTrustAnchor(/* opaque Logkeeper anchor */);
impl JournalTrustAnchor {
    pub fn read(path: &Path) -> io::Result<Self>;
    pub fn journal(&self) -> JournalId;
    pub fn independent_of(&self, other: &Self) -> bool;
}
pub struct JournalId(pub Uuid);

pub struct AuthenticatedCut(/* signed head + authority chain, opaque */);
impl AuthenticatedCut {
    pub fn verify(&self, anchor: &JournalTrustAnchor) -> Result<(), InvalidProof>;
    pub fn journal(&self) -> JournalId;
    pub fn stream(&self) -> StreamId;
    pub fn end(&self) -> Lsn;
    pub fn root(&self) -> [u8; 32];
    pub fn same_prefix(&self, other: &Self) -> bool;
}
pub struct HistoryInclusion(/* opaque */);
impl HistoryInclusion { pub fn verify(&self, anchor: &JournalTrustAnchor) -> Result<VerifiedLeaf, InvalidProof>; pub fn cut(&self) -> AuthenticatedCut; }  // by value: the wrapper holds Logkeeper's own proof
pub struct VerifiedLeaf { pub stream: StreamId, pub at: Lsn, pub writer_epoch: Epoch, pub payload_sha256: [u8; 32], pub timing: Option<Timing> }
pub struct Timing { pub exclusive_cutoff_micros: i64, pub receiver_certificate_sha256: [u8; 32], pub quorum_sync_upper_micros: i64, pub evidence_sha256: [u8; 32] }  // Logkeeper's `Timing`, re-exported
pub struct HistoryArchive(/* opaque */);
impl HistoryArchive {
    pub fn read_from(bytes: &mut &[u8]) -> io::Result<Self>;
    pub fn write_to(&self, out: &mut impl Write) -> io::Result<()>;
    pub fn verify(&self, anchor: &JournalTrustAnchor) -> Result<(), InvalidProof>;
    pub fn cut(&self) -> AuthenticatedCut;
    pub fn inclusion(&self, at: Lsn) -> Result<HistoryInclusion, InvalidProof>;
}

impl StreamJournal {
    /// Opens `Writer::new(transport, keepers from binding.url, anchor)`.
    pub async fn connect(binding: &JournalBinding, deadline: Duration) -> io::Result<Self>;
    pub fn anchor(&self) -> &JournalTrustAnchor;
    pub fn root(&self) -> StreamId;                                                             // from the binding
    pub async fn cut(&self, stream: StreamId, size: Lsn) -> Result<AuthenticatedCut>;          // verified before return
    pub async fn inclusion(&self, stream: StreamId, at: Lsn, size: Lsn) -> Result<HistoryInclusion>;
    pub async fn archive(&self, stream: StreamId, size: Lsn) -> Result<HistoryArchive>;
    pub async fn survivors(&self, stream: StreamId) -> Result<Vec<Survivor>>;                  // Survivor { keeper: KeeperRef, cut: AuthenticatedCut }
    pub async fn salvage_read(&self, stream: StreamId, keeper: KeeperRef, from: Lsn, max: usize) -> Result<Page>;
    pub async fn salvage_archive(&self, stream: StreamId, keeper: KeeperRef) -> Result<HistoryArchive>;
    pub async fn append_timed_original(&self, original: TimedOriginal, payload: Bytes) -> Result<HistoryInclusion>;
    pub async fn prove_timed_original(&self, original: TimedOriginal) -> Result<HistoryInclusion>;
}
pub struct JournalBinding { pub url: String, pub anchor: JournalTrustAnchor, pub root: StreamId, pub root_genesis: Genesis, pub tls_dir: PathBuf } // RTDB JSON file; `connect` refuses a root that is not `root_genesis.stream_id()`
```

RTDB never names keepers, ensembles, keys or signatures. Under chained authority, Logkeeper defines the anchor's contents (the genesis authority) and the cut's authority proof. If Logkeeper changes them, only the opaque internals change.

**Mapping** (supersedes the table in `writer-driven-authenticated.md` for the chained-authority model):

| RTDB site | Today | Writer-driven |
| --- | --- | --- |
| `db::Stream.authenticated_journal: Option<Arc<ConsensusJournal>>` | concrete consensus handle | removed. `Stream.journal: Arc<StreamJournal>` serves history. |
| `db/journal.rs` `NewStream`, `StreamAuthentication` | probe or create authenticated | deleted (always authenticated) |
| `backup.rs` `AuthenticatedCut { head, catalog_root }` | consensus head + root | `history::AuthenticatedCut` |
| `backup.rs` `InstallationAnchor { catalog, catalog_root, position }` | catalog + root | `{ journal: JournalId, position }` |
| `backup.rs` `archive_cut`, `lineage_archive(bytes, CatalogRoot)` | consensus archive | `HistoryArchive::read_from` and `verify(&anchor)` |
| `backup.rs` `PortableBackup::verify` | self-consistency | `verify(&source_anchor)` |
| `backup.rs` `has_authentication` | probe | deleted |
| `timed_store.rs` `application_root` | `CatalogRoot` | `application_journal: JournalId` |
| `flight-sql/.../timed_append.rs` `application_root` (32 B) | wire field | `application_journal` (16 B), same tag |
| `activation/recovery.rs` source cut | `authenticated_head` + `head.verify(root, &history)` | `journal.cut(stream, end)` |
| `activation/history.rs` `publish_lineage_floor` | `(SignedHead, CatalogHistory)` | `cut` |
| `lineage` `LineageSegment { source_catalog, source_root, source_head }` | consensus head | `{ source: AuthenticatedCut }`, digest domain `lineage-segment/v2` |
| `lineage` `PublicationProof.control_inclusion` | consensus `Inclusion` | `HistoryInclusion` |
| `lineage` `verify_settlement(.., control_root, application_root, ..)` | roots | `(&control_anchor, &application_anchor)`, requiring `control.independent_of(application)` |
| `operator/settlement.rs` CLI `--application-root HEX --control-root HEX` | hex roots | `--application-anchor FILE --authority-journal FILE` |
| `db/lib.rs`, `node/serving.rs` re-export `CatalogRoot` | | re-export `JournalTrustAnchor`, `JournalId` |

**The lineage root without `CatalogRoot`.** `CatalogRoot` was the consensus catalog's genesis digest. Under chained authority it has no equivalent, and RTDB needs **no RTDB-level root**:
- **Trust** is two anchors: the control journal's and the application journal's. They are configured, never carried, and must be `independent_of` each other. Bijection pins them as opaque files.
- **Each incarnation's prefix** is an `AuthenticatedCut` of its own stream: a per-stream signed head verified from the application anchor's genesis through the stream's own authority chain.
- **The lineage chain** is the sequence of `LineageSegment { authority, database, predecessor, successor, source: AuthenticatedCut, previous: digest }` already in the code. `previous` links segments by digest, and each segment lives in a control-stream record.
- **The chain's tip** is proved by a `HistoryInclusion` of that control record under the control anchor (`PublicationProof`). So "lineage root" means *the control anchor plus the authority ID*. A settlement verifier needs exactly `(authority, control anchor, application anchor)`, which is what `verify-settlement` takes.
- **The application pin** in timed Store (`TimedStoreCommitment.journal`) is the application anchor's `JournalId`. It names which anchor a later settlement verifies under. It replaces the 32-byte catalog root, and the 16-byte catalog UUID merges into it.

The signed offline settlement command takes `--application-anchor FILE --application-stream HEX` and `--authority-journal FILE --control-stream HEX`.
Expected predecessor and successor coordinates select one control publication, and the reply includes the digest of its exact control record.
The signed `lineage-floor --application-journal FILE` command reads a hosted incarnation from its activation selection or a local incarnation from its root binding.
It authenticates the prefix under the selected application's journal anchor.
A recovery using catalog evidence cannot replace a signed floor.

**Consensus-only calls in server Multi, and their replacements.**

| Call | Replacement |
| --- | --- |
| `catalog_history()` (catalog genesis, root) | `StreamJournal::anchor()` and `anchor.journal()` |
| `finalize_version(..)`, `CLUSTER_VERSION_*` | dropped. Capability is the pinned Logkeeper SHA, and there are no cluster versions. |
| `create_authenticated(stream)` / `require_authenticated` | record-then-create (`RootStream::bind`, `create(genesis)`). Every stream is authenticated (A6). |
| `update_placement(&config)`, `reconcile_placement(stream)` | dropped (section 4.10) |
| `ConsensusJournalBatch` | dropped. `JournalBatchAppender` is deleted too: `db::Stream` holds `Arc<StreamJournal>`, which serves `append(.., records)`, timed originals and history directly. Tests use the harness's in-memory `StreamJournal` (section 4.14), so no second implementation remains. |
| `authenticated_head`, `inclusion`, `authenticated_archive` | `cut`, `inclusion`, `archive` |

**Invariants.**
- S1. Every proof RTDB accepts is verified against a configured anchor, never against a value carried in the proof.
- S2. Control and application journals for settlement are independent (`independent_of`).
- S3. A cut RTDB records is verified before recording (`StreamJournal::cut` verifies).

| G | Mapping |
| --- | --- |
| G1 | A cut is verifiable after trims and repairs (signed leaves). |
| G3 | A cut names exactly one prefix (root). |
| G5 | The settlement proof is the funded call's single source of truth for "authorized before cutoff". |
| G6 | Backups and recovery cuts verify end to end. |
| G7 | Any `InvalidProof` refuses. A missing anchor means Multi does not start. |

**Failures.** A key rotation: the old signatures stay valid while the anchor's chain admits them (Logkeeper). A half-installed move: certification returns `Unavailable` until it completes. Quorum loss: no new cuts, but existing archives and cuts still verify.

### 4.12 Hosted Multi

The hosted cell uses the same `MultiDatabase` and `MultiServing` engine as server Multi.
The directory chooses the preferred compute member, the gateway routes clients, and independent activation selects the stream for the installation.
The selected process claims the journal epoch before serving as writer.
Logkeeper repairs journal placement separately from directory-managed compute placement.
The directory's holder epoch fences routes and attachments within the cell.

Holder moves reserve the intended member in the directory.
The incumbent releases the signed writer and parks that residence.
The target reopens the selected stream, claims the next journal epoch, and returns the exact holder epoch for directory readback.
The default RTDB engine continues to serve standalone default deployments.

**Unused owned writer fence.**
A standalone owner supplies its installed signed activation authority and cell, owner binding, logical service, slot, and launch attempt in `RTDB_WRITER_ASSIGNMENT`.
The ECS entrypoint adds the exact standalone task ARN and its availability zone from task metadata and gives the native node a private `--writer-assignment` file.
Startup verifies the assignment against the bound activation authority and registers the launch attempt once as the directory member incarnation.
`rtdb-multi resolve-writer-assignment --directory DIR --request FILE` compares an installed owner binding, slot, launch attempt, and task ARN with the exact live member in one directory point read.
It returns the authenticated registration and current placement state for the authority's subsequent proof checks.
The first attempted application placement irreversibly marks that incarnation used before the placement write.
`rtdb-multi seal-unused-writer --directory DIR --request FILE` takes the exact assignment, operation, reservation, and membership revision and orders the unused member's drain on the same conditional member row.
Its replayable seal proves empty application decision, data, and duty manifests for that recipient.
A used member needs the occupied-writer handoff, including custody for any earlier work.
The empty-placement fence supplies one prerequisite for certified removal.
The commissioned authority must also verify successor coverage and retain its delivery authorization.

**Occupied owned writer handoff.**
`rtdb-multi move-owned-holding --directory DIR --request FILE --cell-secret FILE` moves one observed placement between exact commissioned writer members.
The request binds the operation, original holder observation, and target.
The source's shutdown turn drains its pipeline and commits one signed holding release that closes its writer lease and retains the exact move.
The source closes its application residence before releasing the directory assignment.
The exact target reopens the signed application stream and acquires its next writer epoch.
It authenticates the retained release record under the signed application cut, then confirms the cut while it still holds the exact new placement.
A retry independently verifies the same retained cut on the same live target.
The target retains the handoff pin for that writer and placement epoch before it acknowledges the proof.
The pinned live target retains its placement until signed settlement.
A real member or lease failure permits independent failover while preserving the original pin as evidence.
The repaired designated writer verifies the unchanged signed application cut on its current placement before advancing that exact pin.
`rtdb-multi settle-owned-holding --directory DIR --id UUID --request FILE --cell-secret FILE` uses the independently verified moved holding and terminal receipt to settle that exact pin.
The current writer verifies the retained application cut and orders its hold release before clearing the exact Directory pin.
If no live member holds the installation, an eligible node verifies the terminal proof before taking the exact application through normal placement activation and settlement.
A per-holding proof covers that placement and does not authorize removal of a writer process.

**Occupied writer admission fence.**
After the authority orders a Closing marker on the exact member, `rtdb-multi quiesce-owned-writer --directory DIR --request FILE --cell-secret FILE` contacts the actual recipient.
The recipient closes one gate shared by client and ordinary placement work, waits for admitted operations, and reads all exact Directory holders after quiescence.
The same operation receives the original census on retries, even after an individual holding moves.
The authority retains the census before it orders scoped handoffs.
Internal lease turns and certified releases for that operation can finish while fresh client work and autonomous departures remain closed.
The closing recipient may reopen its exact already charged holding as an unattached control residence if it is idle or a previous release attempt detached it.
It checks the same holder epoch and reserved successor before acquiring the signed lease, and admits only the certified release.
The private residence drains its provider I/O before parking the already charged placement.
A retry reads the same signed release before it parks, and the original charge stays in place if the proof remains uncertain.
A lost original recipient or a holding without a certifiable continuation keeps retirement unresolved.

**Logical Store writer handoff.**
`rtdb.store.v1.HandoffWriter` requires an authenticated placement owner.
A workload credential names one installation, operation, predecessor handoff, and optional successor assignment.
Hosted fixed-user deployments grant their dedicated owner `READ_AND_HANDOFF_WRITER` on its Original databases and deny that user access to the catalog database.
The application journal checks the predecessor and allocates its own Store writer epoch.
The response repeats the order and includes the original close receipt, whose final cut precedes the close and identifies the last admitted writer claim when one existed.
A retry with the same operation returns that receipt.
A conflicting use of the operation is refused.
A vacant handoff admits no claims.
A reserved handoff allows only its successor assignment to claim the returned epoch.
Subsequent logical handoffs must name the current handoff operation.
An unscoped reader can confirm the exact current order and close receipt with `rtdb.store.v1.ReadWriterHandoff`.

**Hosted serving configuration.**
Start each node and gateway with a `--config` document that declares its signed application binding as `journal: FILE`.
The private TLS installation listener on the gateway commissions deployment streams in that binding.
Start keeper processes using the Logkeeper keeper image.
Set `RTDB_ACTIVATION_JOURNAL` to the activation shard profile, `RTDB_ACTIVATION_AUTHORITY_ID` to its derived UUID, and `RTDB_ACTIVATION_CELL_ID` to the local cell's ID on the node and installation gateway.

An installed binding loads named keeper routes and authenticates each peer when opening its connection.
The availability of each stream follows its own quorum.

A hosted worker opens the stream named by the selected incarnation's signed lineage floor or recovery installation anchor.
Its configured application journal must match that selection, and its head must cover the selected position before the activation scope is checked.
Parked maintenance uses the same activation selection.
The gateway needs credentials for activation preparation and commissioning. Node credentials can read activation control and obtain a writer
epoch on the application journal. The installer and all candidate nodes share the generation key vault at
`RTDB_V1_CHECKPOINT_KEY_VAULT` and the same `--storage-root` as hosted recovery. The S3 application prefix, relative to the configured
bucket prefix, is `multi`.
The application binding selects the node’s checkpoint key vault, and the node rejects a separate `--keys` argument.
Installation reserves the directory identity before commissioning and can safely resume with the same identity.

Ordinary gateway sessions prove the stable deployment ID and directory epoch at the selected attachment.
The private timed Store listener uses the node's direct HTTPS Flight address with `flightSql.kernelTimedStorePrincipal`,
`flightSql.kernelTimedStoreTlsDirectory` and the provisioned `fundedReceiverClock`.
The timed listener accepts a direct writer handshake and is distinct from the gateway's ordinary HTTP forwarding endpoint.

Run `rtdb-multi maintain-application --deployment NAME --node-control ADDR --cell-secret FILE` with the cell control credential.
An assigned holder checkpoints through its normal ordered pipeline. A parked deployment is claimed for maintenance, checkpointed
through the same pipeline and released before it is parked again. The result carries the checkpoint manifest identity when one
was published.

Run the application reaper with `rtdb-multi reaper --config FILE --directory DIR --storage-root STORAGE --cell-secret FILE`.
Give the reaper the cell's operator binding for the independent activation authority.
Mount the reaper YAML in the hosted image and pass its path through `--config`.
Supply the control credential through `RTDB_CELL_SECRET`.
It reads the same application binding and key-vault namespace.
It takes up to 64 due probes per pass from the directory and checks the record and byte bounds of the retained application journal.
A provably small retained suffix completes the exact claimed probe when there is no pending recovery work.
When recovery work is pending or an observation cannot prove both bounds, the node compares the exact directory placement and signed application incarnation before taking the journal writer role for maintenance.
A node that has applied its ordered writer release atomically completes the new parked generation when the retained state is below both bounds.
A probe that is still unfinished becomes due again after a minute, including when the reaper stops after taking the batch.
A completed parked generation stays out of the work index until a new park or recovery publication.
The hosted recovery reaper records the new signed activation revision in the destination's directory row before acknowledging publication.
A writer from an earlier incarnation cannot clear the new obligation when it parks.
The current serving writer releases its published recovery's journal hold before completing the new parked generation.

Install a fresh directory for this record format.
The directory retains the installation identity, exact regional admission attempt, compute placement, application maintenance state and signed-disposal observation.
The activation journal selects the application incarnation.
The application journal and verified manifests carry the recovery boundaries, checkpoints and replay holds.
The DynamoDB directory uses the deployments, deployment-names and members tables.
The local directory uses snapshot format 2.

A protected placement controller initializes DynamoDB route and worker reservation records in the deployment-names table.
Each write compares the route revision and changes its affected worker reservations in the same transaction.
The directory can confirm independent moves without a shared placement revision.
Upgrade directory servers, placement controllers and directory clients before starting the protected placement controller on this version.
For an existing protected directory, that first startup freezes capacity changes, copies the installed routes and their worker reservations, and selects the new records durably.
A restarted controller completes an interrupted copy from the same frozen revision.

Create the DynamoDB deployments table with an `application-checkpoints` global secondary index using binary partition key `application_checkpoint_scope`, binary sort key `application_checkpoint_due`, and a `KEYS_ONLY` projection.
Create an `application-retirements` global secondary index with binary partition key `application_retirement_scope`, binary sort key `application_retirement_due`, and a `KEYS_ONLY` projection.
Installation control durably marks the exact directory installation before scheduling its signed retirement.
The reaper takes up to 64 due retirement requests per pass in its storage namespace and checks the matching signed retirement before advancing disposal.
An unfinished request becomes due again after a minute.
The reaper needs `Query` on both indexes and `UpdateItem` on the deployments table to defer exact observations.

For S3 recovery, supply `--application-recovery-config FILE` to the destination reaper.
The JSON file names `activation_broker`, `source_cell`, `destination_cell`, `source_journal`, `source_key_vault`, `source_objects`, `attester_journal` and `attestation_signing_key`.
Use absolute paths and mount the profile and private broker policy on the reaper credential volume.
The `activation_broker` policy pins the independent control journal, the attestor, and the destination journal reader and object namespace.
The policy authorizes the reaper's effective Unix UID.
To finish lossless source sealing automatically, provide the commissioned source cell's journal profile in `source_journal`.
The reaper resolves each exact predecessor stream and verifies its journal against signed activation.
For a custom path-style S3 endpoint with no path, include the trailing `/` in the reader's `object_namespace.endpoint`.
`source_objects` uses the S3 storage configuration.
The optional `archives` map associates each recovery operation UUID with its absolute portable archive path.
The optional `planned_move_capacity` enables the reaper to reserve the installation's standby in the destination directory.
Manual recovery uses a standby registered by the installer.
Both flows use the destination's commissioned application storage and journal.
The authority records the exact recovery preparation in the deployment's activation shard, in the work stream scoped to the source and destination cells, before accepting a plan, closing grants or selecting a new operation whose grants are already closed.
The source and destination workers scan their durable shard-local queues on startup and watch each observed journal head for committed work.
Each worker visits the shards in round-robin order and checks each matching placement by name.
The destination retries pending work after at most one second of idle waiting, and the source drain worker after 500 milliseconds.
A reaper runs at most one attempt per deployment.
The destination bounds the outstanding work it observes and admits up to eight activation transitions and eight staging or attestation steps independently.
Object custody uses provider admission scoped to the deployment.
The installer yields its staging slot while it waits on prepared input holds before append.
Each legal hold request has a deadline, and a retry observes the same immutable version and its durable custody plan.
An unresolved source grant drain leaves the operation queued and releases the transition slot.
The reaper resumes interrupted preparations and removes superseded work once signed control state rules out its operation.
The reaper advances a matching frozen recovery, acquires exact object custody and records the installation verified against its broker policy.
The installer and source worker can record target installation and source exclusion independently.
Activation publishes when both facts name the current operation and the prepared source cut still satisfies its published lineage.
The publishing reaper attempts to record checkpoint assessment and open the destination placement for the signed successor in the same pass.
It acknowledges the work after the directory update succeeds.
Within a reaper, acknowledgments to the same control shard serialize after the transition slot is released.
A directory failure keeps the work queued for a later pass, which uses the already published binding.
A manual publication through the broker retains the work item until the configured reaper observes and processes the signed successor.
Publication can finish while the route reaper is unavailable, and the checkpoint notification remains pending until that reaper resumes.
A restart resumes the durable operation, including publication when the control journal already records the installation.
The operator declares loss before freezing the recovery.

Use the gateway's authenticated `schedule_disposal` and `inspect_disposal` operations with its disposal token for the exact native installation and provider namespaces.
Disposal requires the original activation binding without recovery custody.
The activation authority durably closes serving grants and rejects recovery of the fenced installation.
The directory retains the recorded holder until it closes its I/O region and parks.
The reaper seals the application journal at its authenticated retirement cut.
It verifies that writer leases and dependent holds have drained, then retains the exact terminal and key generation in activation control.
It checks the original vault's generation custody and clears both serving object prefixes before withdrawing any keys.
Hosted S3 disposal requires enabled versioning and confirmed absence of object versions, delete markers and multipart uploads.
After confirming emptiness, it withdraws the provisioned keys and reads back the key tombstones and application stream deletion before persisting the directory receipt.
An installation with no commissioned application journal remains scheduled.
Inspection returns the original scheduled epoch with the same receipt on retry.

#### Standalone writer retirement

The standalone writer owner uses a distinct signed role stream in the same
activation profile as its nodes. Commission the exact owner binding once.

```sh
rtdb-multi commission-writer-retirement --binding owner.json \
  --activation-profile activation.json --application-journal application.json
rtdb-multi writer-retirement-authority --binding owner.json \
  --activation-profile activation.json --application-journal application.json \
  --directory "$DIRECTORY" --socket "$PRIVATE_DIR/authority.sock" \
  --cell-secret cell-secret
```

The owner binding is Bijection's `--print-binding` output. The authority
process verifies the activation profile against the authority and connection
digest in that binding. The same-user Unix socket sits in an owner-only directory.

The role stream orders one exact retirement from reservation through the
provider receipt. For an unused assignment, its atomic admission seal
certifies empty decisions, data and duties. The authority verifies the
successor and survivors against their committed assignment, current
eligibility, authenticated node control, Pgwire readiness and zone policy
before recording the decision and again before authorizing delivery.
If a survivor fails, the journal admits one replacement attempt into its exact
slot. Installing that assignment advances the membership revision. The next
delivery requires current evidence for the replacement membership and the
original victim fence.
The standalone owner performs the exact provider action and supplies the
receipt.

An occupied writer closes admission and quiesces its local serving lifetime.
The role stream orders its whole authenticated census before moving any
holding. Each move retains a signed source release and a pin on the exact
successor placement. The authority rechecks those pins and the successor's
live application grants before authorizing removal. After provider completion,
the live holder verifies signed inclusion of its move and the exact terminal
receipt before releasing the journal hold and the placement pin.
After loss of the original successor, its signed same-slot replacement takes
the current application placement. A live interim holder hands off through
the ordinary exact move path. The replacement replays and proves the
original retained release before replacing the pin. The role stream
commits that renewed continuation before the next delivery.

### 4.13 Local development

| What you run | Journal |
| --- | --- |
| The default mode (Kafka/XTDB-style), every non-Multi test, the cell's `standalone` | the default mode's **local log**, unchanged |
| Server Multi mode (`db::multi`, activation, timed Store) | **three loopback writer-driven keepers** started by Logkeeper's development command (section 4.14, H7). It prints the `journalUrl`, the anchor file and the client credentials that `DevelopmentStreamJournal` consumes. |
| The hosted cell | the same three loopback keepers. There is no in-tree log server. |

No fake or in-process journal is used in development binaries. The in-memory `StreamJournal` is for unit tests only.

### 4.14 Test harness

The `testing` feature of the external Logkeeper crate supplies loopback keeper ensembles.
The RTDB journal adapter exposes the harness to Native Multi integration fixtures.
Current hosted tests commission a stream in independent activation before attaching it to a node.

The native RTDB deterministic simulation fixture uses the same keepers over a socketless transport and the real Multi write pipeline.
It pauses one append reply and independently verifies the signed inclusion proof against the retained bytes before delivering or dropping the reply.
The scenario then replaces the writer, tests the old epoch, retries the chosen write, reads the old and current cuts, and compares the checkpoint trim with the retained record interval.
The seed resolves reply disposition, control of the keeper quorum, hold release order, takeover time, Store mutations, and separate layouts for historical, current, and reopened reads.
The default 16 seeds cross each reply disposition with a healthy keeper ensemble, one erased keeper replaced by a spare, a full WAL restart, and one keeper that stays stopped through recovery.
Some runs first isolate the successor from its keeper quorum and check that it refuses authority with the chosen prefix intact.
The kernel takeover gate requires a Custody move on a parked database followed by activation.
The expected trace has the preferred node observe the Custody epoch and claim in one seal round trip before replay.
The checker applies admitted mutations to an independent ordered map and compares receipts, versioned paginated reads, and journal retention against the expected cuts.
The adjacent oracle test mutates each of those observations and checks the first invariant that fails.

Run `cargo test --manifest-path rust/Cargo.toml --locked -p rtdb-db multi::tests::dst::seeded_takeover_and_trim -- --exact --nocapture`.
Set `RTDB_DST_SEED` to replay a seed, `RTDB_DST_SEEDS` to run a range starting at that seed, or `RTDB_DST_SCHEDULE` to replay a saved version 2 schedule.
Set `RTDB_DST_ARTIFACTS` to a directory to save each JSON schedule and its JSON Lines observations.
Set `RTDB_DST_EXPECT_TRACE` for a single-seed or single-schedule replay to fail at the first event that differs from saved observations.
The trace records causal ordering at the scripted journal and service boundaries while the real keeper still performs native WAL I/O.

A native `rtdb` process started with `RTDB_DST_TRACE=1` emits `RTDB_DST ` followed by a JSON observation on stderr.
Each process numbers its own observations from one and writes each line synchronously so a crash fixture can retain the precedents it observed before killing the process.
`store_request` identifies an accepted ordinary Flight Store append by the SHA-256 of its request key.
`journal_chosen` records the successful journal acknowledgement for an encoded transaction with its key digest, stream ID, writer epoch, journal position, and SHA-256 of the encrypted payload.
`store_receipt` identifies the same key with the serving epoch, the original Store position, its journal position when available, and whether the receipt was replayed.
`store_reply_encoded` records the Store position and stamp serialized for the Flight response.
The client owns delivery observations and the independent Logkeeper observer owns inclusion proof verification.

A loopback `rtdb dev --multi` process with private mTLS and `RTDB_DST_TRACE=1` accepts `RTDB_DST_CHECKPOINT_AT_STORE_APPEND` with the lowercase SHA-256 of one synthetic Store append key.
Start its fresh `logkeeper dev` cluster with `--timed` so the enrolled keepers can attest the serving writer's clock.
`XTDB_LOGGING_LEVEL=DEBUG` reports rejected keeper-clock samples during the writer-readiness retry window.
For cases that advance ordered time, pass the same `--clock-offset-file PATH` to `logkeeper dev --timed` and to private TLS `rtdb dev --multi` with `RTDB_DST_TRACE=1`.
Initialize the regular file with `0` and atomically replace it with a signed decimal offset in microseconds when the fixture advances time.
The shared clock feeds keeper agreement, ordered Store operations and the timestamp in Flight Store read replies.
The RTDB development process exits if the configured file becomes unreadable or invalid.
For jumps that expire the serving lease, stop the incumbent before advancing and wait for ordered successor readiness.
The original successful append waits for the ordinary writer pipeline to install its checkpoint before the Store response is encoded.
`checkpoint_certified` identifies the retained checkpoint announcement, its ciphertext digest, the position it covers and the installed floor.
`recovery_checkpoint` identifies the same announcement and the actual bytes applied over `(covered_position, tail_through]` before the successor's own lease append.
The recovery observation lists each retained journal position and ciphertext digest including the checkpoint announcement, for exact intervals of at most 256 records.
Its `epoch` identifies the receiving writer and `checkpoint_epoch` identifies the writer of the checkpoint announcement.

`multi::tests::dst::snapshot_tail::seeded_snapshot_tail` checks actual Store checkpoints and certified retained intervals against an independent ordered map.
It commits one append between checkpoint capture and announcement, retains a historical cut, and adds a receipt-only append before the final old-writer cut.
It reconstructs that cut from a survivor's verified archive and retained bytes and compares it with uninterrupted reads and exact receipt lookup.
An ordinary successor then makes a new append with the former holder isolated, preserves the held floor and trims to the exact selected cut after release.
The default 16-seed corpus requires each tail disposition to reach its expected result with all keepers running and with one keeper still stopped.
The refusal corpus changes one retained premise at a time, including positional gaps, duplicates, reordering, a foreign signed stream, an early end, an omitted receipt-only record and a changed checkpoint payload.
Run the test with `cargo test --manifest-path rust/Cargo.toml --locked -p rtdb-db multi::tests::dst::snapshot_tail::seeded_snapshot_tail -- --exact --nocapture`.
Use the same `RTDB_DST_*` replay controls as the takeover test, with a schedule produced by the snapshot-tail suite.
Seed zero also exports the signed archive, its anchor and a digest inventory for the exact retained cut when `RTDB_DST_ARTIFACTS` is set.

`multi::tests::dst::prepared_history::seeded_prepared_history` compares overlapping Store histories served directly and recovered from an operation-bound prepared portable base plus a certified sealed suffix.
A separate object-store reader checks the sealed cut and filesystem-backed checkpoint after the source writer exits.
It reopens the exact staged base and sealed-tail package after every source keeper shuts down and refuses substituted base, lineage and tail bytes.
The ordered-map oracle checks independent point and paginated reads, empty ranges, overlapping historical holds, exact retries, conflicting retries, and receipt-only writes.
The corpus exercises normal prepared replay, typed refusal of a foreign certified stream or conflicting root, and full replay after a changed floor or unsupported Store-hold records.
Separate cases verify attachment relocation with the source file absent and typed refusal when the certified checkpoint requires an absent or substituted object.
The default 16 seeds require every disposition with all keepers and with a selected keeper still stopped.
Run the test with `cargo test --manifest-path rust/Cargo.toml --locked -p rtdb-db multi::tests::dst::prepared_history::seeded_prepared_history -- --exact --nocapture`.
The `RTDB_DST_*` controls accept explicit prepared-history schedules and compare canonical traces at the first differing event.
Each supported recovery outcome writes `rtdb-prepared-history-<seed>.recovery.json` with the common signed cut, independently verified surviving keeper IDs, exact artifact requirements, and measured object work.
The `work` counters record replayable logical reads and requests, and `observed_object_bytes` records the physical bytes of that run's ciphertext and certificates.
Seed 8 checks reduced-core prepared replay and a local reopen with all source keepers offline, three local reads, and one prepared checkpoint fetch.
Seed 13 removes one required filesystem object after the reduced core verifies the full cut, then requires typed refusal at the same cut with the same eligible keepers.
Reduced-core schedules also attempt the old writer's append after the new epoch seals and verify that the authenticated head stays unchanged.

`multi::tests::dst::checkpoint_handoff::late_checkpoint_and_commit_replay_across_processes` holds a manifest upload reply after the filesystem object store has persisted it and a Store write reply after a quorum of the three signed keepers has chosen the write.
It advances past the old lease, applies a replacement claim in the native directory and holds the claim reply while a separate observer reads back the new assignment.
The successor seals with one keeper offline, then the fixture resolves the directory, journal and object replies in the seed's order.
The successor and the cold reader open the filesystem store independently.
The successor refuses the stale checkpoint, publishes its own checkpoint, preserves the contiguous suffix and serves a cold read checked against the ordered-map model.
The test starts two fresh test processes and compares their JSON Lines observations byte for byte.
Use `RTDB_DST_SEED` to generate a schedule, or `RTDB_DST_SCHEDULE` and `RTDB_DST_EXPECT_TRACE` to replay archived observations against an exact schedule.
With `RTDB_DST_REDUCE=1` and `RTDB_DST_ARTIFACTS` set, the runner tries deleting mutations from a failing schedule and retains a smaller case when the same named safety check still fails.
A reduction uses at most 32 fresh process runs.
The overtrim control sends a real extra trim to the disposable signed quorum and requires the same cut violation before and after reduction.
The feedback-guided checkpoint campaign mutates schedules retained for new actor and event transitions, excluding seed values, timestamps and object IDs from the coverage decision.
Set `RTDB_DST_EXPLORE_CASES` to bound the number of trials and `RTDB_DST_CORPUS` to resume from an archived `rtdb-checkpoint-corpus.json`.
Every retained entry contains its replayable schedule and the observed transition edges.
Run it with `cargo test --manifest-path rust/Cargo.toml --locked -p rtdb-db --lib multi::tests::dst::checkpoint_handoff::late_checkpoint_and_commit_replay_across_processes -- --exact`.

`signed_cell_crash_replay_is_stable` runs the hosted cell with two native node processes, independent activation, a TCP directory, a shared object directory, and application Logkeeper over loopback TLS.
It publishes a checkpoint, writes beyond its cut, stops a seeded keeper and kills the holder.
The two nodes, both gateways and the reaper share a placement clock.
The test advances that clock to the source lease expiry and waits for the surviving node to renew before reaping the source.
A cold successor must return both rows and their exact original Flight receipts while the keeper is still down.
After the keeper restarts, the cell must accept and replay a new write, which is also read through Pgwire.
Two fresh test processes compare the same seed's ordered observations, including the recovered rows.
Run it with `cargo test --manifest-path rust/Cargo.toml --locked -p rtdb-multi --test cell signed_cell_crash_replay_is_stable -- --exact`.
Use `RTDB_DST_SEED` to choose a keeper slot and `RTDB_DST_ARTIFACTS` to save the resulting observation file.
Set `RTDB_DST_EXPECT_TRACE` to compare with a saved observation file.

`dst::scheduled_hosted_handoff_replays_across_processes` holds the old writer's filesystem manifest and signed Store append replies, then expires its placement while one keeper is down.
The scheduler advances both placement time and the application clock offset shared by the two nodes and the signed keepers.
The directory proxy pauses the replacement claim reply after the directory applies the compare and replace.
The checked-in `lost-directory-reply.json` schedule discards that reply and requires the successor to complete the same placement epoch by reading back the committed claim.
The scheduler then starts a new gateway request and requires the original durable receipt.
The checked-in `lost-provider-replies.json` schedule also loses the committed Store append reply and the completed manifest upload reply after the successor seals.
The old Store caller receives an interrupted write, and a new signed inclusion proof must still open the original journal leaf.
The `journal-loss-abandons-manifest.json` schedule loses the Store reply first and requires the pending manifest operation to disconnect without acknowledgement.
A separate read verifies the actual placement, and an independent signed Logkeeper proof verifies the withheld Store write.
The hosted scheduler receives explicit notifications from the manifest store, signed append and directory, with the exact node, deployment or renewed expiry needed to identify each operation.
It wakes the surviving member's normal renewal loop after advancing placement time and verifies the renewed lease in the directory before reaping the source.
It releases the old replies in the saved schedule's order after the successor seals and waits for each provider to acknowledge its decision.
If a provider disconnects while waiting, the scheduler abandons its pending decision without recording delivery.
The test verifies that the old checkpoint leaves the floor and bookmark unchanged, the exact chosen Store write can be retried, and a new durable write is visible through Pgwire after healing.
Run it with `cargo test --manifest-path rust/Cargo.toml --locked -p rtdb-multi --features dst --test cell dst::scheduled_hosted_handoff_replays_across_processes -- --exact`.
Set `RTDB_DST_SCHEDULE` to replay its saved schedule and `RTDB_DST_EXPECT_TRACE` to compare with a saved observation file.
Set `RTDB_DST_ARTIFACTS` to retain the schedule and trace, including completed observations when a child fails.

The hosted checkpoint oracle observes the successor's exact captured cut, then holds the manifest reply while Store and SQL writes commit beyond it.
It requires the retained floor to stop immediately after the captured cut and verifies the Store write's signed inclusion proof, both original receipts and the Pgwire row.
The negative control seals a fresh writer in the disposable signed quorum, trims one record too far and requires the same named failure after removing all three earlier reply losses and normalizing the keeper slot.
Run the control with `cargo test --manifest-path rust/Cargo.toml --locked -p rtdb-multi --features dst --test cell dst::checkpoint_oracle::hosted_checkpoint_oracle_detects_and_reduces_committed_overtrim -- --exact`.
The saved `rtdb-hosted-overtrim.reduced.schedule.json` replays the deliberate failure with the ordinary hosted schedule runner.
Set `RTDB_DST_REDUCE=1` and `RTDB_DST_ARTIFACTS` to try removing reply losses, optional checkpoint verification, optional minority outage, non-default reply order and non-zero keeper slots from a named hosted failure and save the reduced replay when it preserves the same invariant violation.

The hosted coverage campaign prioritizes mutations of schedules that exposed a new transition between observed protocol events.
It varies whether the successor checkpoint oracle and minority-quorum outage run, the keeper taken down, the manifest and journal reply order, and which of the directory, manifest and journal replies are lost.
Each new transition must replay with byte-identical observations in a fresh test process before its schedule enters the corpus.
Run it with `cargo test --manifest-path rust/Cargo.toml --locked -p rtdb-multi --features dst --test cell dst::hosted_corpus::hosted_corpus_replays_every_retained_protocol_edge -- --exact --nocapture`.
Set `RTDB_DST_HOSTED_CASES` to bound the number of schedules tried, up to 168, and `RTDB_DST_ARTIFACTS` to save the corpus, retained schedules and traces.
Set `RTDB_DST_HOSTED_CORPUS` to a saved `rtdb-hosted-corpus.json` to continue exploring untried schedules from its coverage.
Run `dst::minority_outage_replays_across_processes` to verify that a 1-of-3 keeper minority withholds Store commits and that restoring a 2-of-3 quorum commits the retried write and replays identically across processes.
Run `dst::warm_replica_dst::warm_replica_exact_reads_and_adoption_replay_across_processes` to exercise exact Flight SQL reads on an enrolled warm replica across a gated checkpoint trim, keeper outage, primary loss, warm adoption and successor checkpoint with cross-process trace replay.

The Native RTDB deterministic simulation workflow runs the database, hosted cell and checkpoint-envelope campaigns on Rust changes and on a nightly schedule.
The database job exercises all six directory, journal and object reply orders.
The hosted job also requires the dedicated minority-quorum and warm-replica takeover replays.
Nightly runs advance the seed ranges, run 128 cases for each database corpus, try 12 hosted schedules and mutate 4,096 generated checkpoint envelopes.
Configure `RTDB_NATIVE_DEPS_TOKEN` as a repository Actions secret with Contents read access to `bijectionhq/bijection` so the runners can check out its pinned Rust dependency.
Runs from the repository fail if this credential is missing.
Fork and Dependabot pull requests without the credential record that dependency access prevented the native runs.
Each executed job uploads the public test observations and replay schedules.
The runner keeps the private provider's compiler diagnostics out of the public job log.

## 5. Guarantee matrix

| | Writer | Checkpoint | Hold/trim | Reads | Activation | Immutable | Recovery | Timed Store | Placement | Signed history |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| G1 acknowledged writes survive | seal covers acks | trim only behind durable manifest | held never trimmed | — | no trim | I2, I3 | single-zone loss is lossless; beyond that, declared | ack after quorum | move copies history | leaves survive |
| G2 one writer | journal epoch fence | writer-only trim | writer-only | — | conditional append at sealed control head | — | fresh successor incarnation | ordinary RTDB batches | preferred-holder policy | — |
| G3 exact reads | ordered apply | first-match base | replayed holds | immutable + head | head record | one record per position | exact cut | re-proved | — | root |
| G4 retry returns original | identical append retry | — | duplicate-id refused | — | idempotent operator calls | — | per operation | retained proof | — | — |
| G5 funded call at most once | refuse after takeover | dedup in checkpoint | — | — | ranked closure | — | settlement at cut | fixed `c + 1`, `Refuse` | — | settlement proof |
| G6 exact recovery | sealed prefix | any floor rebuilds | restored state kept | read to sealed head | full history | I4 | archive verifies | proof survives | — | archive |
| G7 fail closed | withdraw on fence | no base, fault | replay fault | short page fails | invalid state, no grant | scope mismatch | quorum loss stops writes | refuse before dispatch | `Unavailable` mid-move | `InvalidProof` |

## 6. Deployment boundary

Bijection's hosted fleet configuration supplies a signed application allocation for every hosted RTDB fleet.
Deploy the gateway, node, controller and application reaper from the hosted Multi image.
The application and activation journal bindings select their own Logkeeper deployments.
Use the external Logkeeper operator tools to enroll or retire keepers and inspect the stream's signed history.
Use RTDB's activation recovery and portable backup commands to restore a certified prefix into a fresh application incarnation.

The hosted runtime has no Classic startup, keeper role, archive import, replay broker or cell-transfer relay.
Logical Bijection archive and restoration use the installed signed RTDB gateway.
