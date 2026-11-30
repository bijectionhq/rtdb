# RTDB Multi on the writer-driven journal

2026-11-29. Design spec, branch `writer-driven-spec`, from RTDB `origin/main` `b4375da8d8`.
Status: native startup, signed recovery, and the seven-verb journal path are implemented.
The Classic deployment fork and owned Flight entry points are retired.
Hosted nodes, gateways and the installer have dropped the preview ordered-serving configuration and control messages.
Hosted nodes attach database streams through the directory and the signed application journal.
The build links the signed Logkeeper release.
Classic archive and custody readers retain their existing evidence formats.

This document says how RTDB Multi runs on Logkeeper's writer-driven stream journal. RTDB owns every feature the journal no longer provides.

## 0. Decisions in force

| Decision | Consequence here |
| --- | --- |
| Hard cutover. Logkeeper never ran in production. | No migration, compatibility reader, version ladder or second backend. The consensus keeper, `logkeeper-consensus://` and every consensus-only call leave RTDB. |
| Modes | The default Kafka/XTDB mode and the `kafka` crate are untouched. Only Multi mode changes. |
| Design standard | The ideal design, judged on simplicity, speed, minimal surface, modularity and consistent names. Implementation effort does not decide. |
| Logkeeper surface | Seven verbs (`create`, `seal`, `append`, `read`, `head`, `trim`, `delete`) plus signed history (Logkeeper `verification/target-journal.md`). The journal knows no checkpoints, pins, keys, holds or principals. |
| Signed history | Chained authority. A head is valid when a majority of the stream's own ensemble at that position signs it. Ensemble changes and writer epochs are in-stream authority records. Verification walks from a genesis trust anchor. RTDB configures one opaque `JournalTrustAnchor` and leaves every signature check to Logkeeper. |
| Owned Flight retired | Bijection implements its owned model over `rtdb.store.v1`. RTDB has removed the old Flight wire, cell world host and hosted Flight settings (Appendix A.6). |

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

**Checkpoints.** A checkpoint is announced by the existing `Checkpoint` record and installed by a plain `trim(epoch, through)`. Every reader uses one deterministic rule to find the base: the first `Checkpoint` at or after the floor whose `through` is `floor - 1`. Keeper-side install, selection and anchors are deleted.

**Holds.** Two new records, `Hold { id, from, until }` and `Unhold { id }`, protect journal positions. They mirror `Pin`/`Unpin`, which protect objects. The stream's sealed writer is the only party that trims, and only under the trim rule in section 4.4. Recovery custody becomes a `Hold` that the installer writes beside the restored checkpoint. The attester verifies it by reading and an inclusion proof, and writes nothing. The separate custodian identity is deleted.

**Activation.** A change is: read the head record, `seal(e)`, require the sealed head to be unchanged, then append the next state at `head + 1`. There is no install, no trim and no history stream. Every stream is authenticated and immutable, so the `supports_lineage` probe and the immutable-mode switches disappear.

**Immutable history.** Every stream is immutable by construction. IDs are created once and never reused, positions are never rewound because no minority recovery exists, committed records never change, and signed leaves outlive trims. `create_immutable` and `require_immutable` are deleted.

**Recovery.** No journal operator recovery exists. If an ensemble loses one keeper, Logkeeper repairs it and RTDB re-takes the writer role once. If it loses quorum, the stream fails closed. Recovery is RTDB's activation recovery (`LossPolicy::AcceptUnknownTail`) into a fresh successor incarnation. It compares **salvage** candidates with portable backups and chooses the greatest eligible certified cut. Both paths install a cut verified against the source anchor and fail closed otherwise. `Recovered`, `recovery_fence`, `acknowledge_recovery*`, `Checkpoint.recovery_epoch` and `holdWritesAfterRecovery` are deleted.

**Timed Store.** A timed Store write uses the plain `append_timed_original` under the writer's current seal. The application pin becomes a 16-byte `JournalId` instead of a 32-byte catalog root.

**Placement.** RTDB has none. It is configured with one journal binding: URL, `JournalTrustAnchor`, root stream ID and credentials. A genesis is placed from the journal roster. Live writers reconfigure lost keepers after 5 s, and the repairer handles streams idle for 60 s. `PlacementSource` and `reconcile_placement` are deleted.

**Reads.** `read_page(minimum_head)` becomes `Stream::read_through(from, through)`. It is a loop over plain `read` that returns only a page reaching `through`. A position is exact on its own because committed positions are immutable.

**Signed history.** `rtdb-journal-logkeeper::history` provides `JournalTrustAnchor`, `JournalId`, `AuthenticatedCut`, `HistoryInclusion`, `HistoryArchive` and `VerifiedLeaf`. Every `verify` takes the anchor. RTDB never sees keys, ensembles or signatures.

**One journal, one engine.** The hosted cell (`rtdb-multi`) stops hosting the default engine over its own log providers. It hosts the same `MultiDatabase`/`MultiServing` engine as server Multi:
- Each tenant deployment is one stream on the cell's keepers.
- The cell keeps only its directory, routing, residency, cell moves, reaper and replay broker on top.
- The only difference between the two hosts is a `WriterAssignment`: rendezvous over live nodes, or the directory's holder.
- `ordered` groups, `InstallGroup`, routes, `--installed-*` and the cell's duplicated engine duties are deleted.
- RTDB's in-tree classic log server, `rust/crates/logkeeper` (`rtdb-logkeeper`), is deleted. The cell's keeper role runs Logkeeper's own writer-driven keeper image.
- **No owned surface.** The `rtdb.owned.*` wire, its worlds, world clocks, Proposal settlement and assertion families have no consumer and are deleted, not ported. RTDB adds no new `rtdb.v1` operation for them.

Local development of Multi uses three loopback writer-driven keepers. Everything else develops on the default mode's local log.

**Bijection.** The funded-call path keeps its semantics. Bijection talks only to RTDB's cell descriptor and to opaque journal binding and anchor files, never to Logkeeper (seam D). Four seams change:
- the timed-append pin: the catalog root becomes a `JournalId`;
- the recovery reader: `--authority-url logkeeper-consensus://…` becomes `--authority-journal FILE`;
- settlement arguments: hex roots become `--application-anchor FILE --control-anchor FILE`;
- the deployment evidence field: `ordered_logkeeper_commit` becomes `logkeeper_commit`.

Deleting `rtdb.owned` changes no Bijection code path. Bijection's `origin/main` no longer calls `rtdb.owned`. Two Terraform descriptor labels still name it, and B1 re-points them at the `rtdb.store.v1` actions that serve those paths (section 8).

## 2. What RTDB uses from Logkeeper

### 2.1 The contract

The contract is aligned with Logkeeper `writer-driven/endgame-spec`, `verification/writer-driven-endgame.md` (`60e6f532`), plus the amendments in progress: content-addressed IDs and roster placement.

| Verb | RTDB use |
| --- | --- |
| `Writer::genesis(nonce) -> Genesis`, `journal_history::stream_id(&genesis)`, `create(genesis) -> StreamId` | New incarnation, control, successor, fork and cell-deployment streams. The genesis ensemble comes from the **journal roster** by rendezvous, one keeper per zone, not from the URL. `create` is idempotent for the same genesis. RTDB records the genesis and ID in the root stream **before** creating (section 3). |
| `seal(stream, epoch) -> Lsn` | Writer takeover, activation changes, predecessor seal, root-stream bindings. `Fenced { current }` teaches RTDB the current epoch. |
| `append(stream, epoch, at, records: Vec<Bytes>) -> Lsn` | Every write. A single record is `vec![payload]`. A group commit is `at = head + 1` with up to 4,096 records and 4 MiB. On `Unavailable` it commits a **prefix** (D7). An identical retry completes it, and an overlap with different bytes returns `Conflict`. |
| `read(stream, from, max, wait) -> Page` | Replay, tailing and exact reads. `Page { floor, records, head }`. |
| `head(stream) -> Lsn` | Linearizable freshness bound. |
| `trim(stream, epoch, through)` | Checkpoint installation under the trim rule. |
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
| A7. Seal identity, at most one fence per move | sections 5.4, 5.6 | Live writers reconfigure lost keepers themselves after 5 s **with no fence and no new epoch**. The repairer seals only streams idle for 60 s, and it may fence a quiet live writer (D10). Logkeeper has no writer-replacement timeout. RTDB's lease policy alone owns takeover (section 4.2). |
| A8. Survivor-certified heads | sections 4.4, 9 | `survivors`, `salvage_read`, `salvage_archive`. Certification cadence describes a caught-up keeper (section 4.8). |
| A9. Client-computable IDs | amended: `journal_history::stream_id(&genesis)`, idempotent `create(genesis)` | No orphan streams and no reclamation timer (section 3). |
| H1–H9 | section 13 | section 4.14 |

## 3. Streams and identities

**Stream identity.** A `StreamId` is derived from the genesis before `create(genesis)`.
An incarnation UUID identifies the RTDB database for its keys and objects.
Initial hosted activation records its incarnation's exact genesis as part of the installation.

**The root stream.**
Each RTDB deployment has one root stream.
Its `StreamId` is part of the RTDB journal binding beside the journal trust anchor.
`rtdb multi-journal init --journal FILE` persists the root ID and genesis before issuing idempotent `create`.
Readers with read-only credentials open the existing root.
A root binding maps a local or staged incarnation UUID, or the pair (activation authority, database name), to a stream ID and its exact genesis.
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
Every eligible cell uses the same activation authority UUID and control journal root, and retains its own application journal, object namespace, and key vault.
The installer token is scoped to the gateway's configured installation organization.

Use one JSON document followed by a newline for each request.
The common fields are `token`, `name`, `org`, `authority` (the installation's stable UUID), `incarnation` (the initial physical incarnation, `1`), `activation_authority`, and `control_connection_sha256`.
Compute `control_connection_sha256` as lower-case hexadecimal SHA-256 over the bytes `rtdb.activation.connection/v1\0`, the control journal UUID bytes, and the 16 big-endian control root stream bytes.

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
  The gateway verifies that the signed record has frozen the exact operation and selected this cell before it admits a destination Directory row.
  `recovery_prepared` echoes `name`, `org`, `authority`, `incarnation`, `cell`, `recovery_operation`, and `predecessor`.
  While recovery is pending, the charged destination stands in `Restoring` and cannot claim a writer.
  After the signed publication selects the same operation, the reaper or an exact `prepare_recovery` retry opens the row for placement.

A regional gateway takes initial installations through `admit_install`.
Only a returned `admission_closed` permits the controller to advance an unpublished reservation to another cell.
Recovery publishes a new active incarnation under the same retained original installation identity.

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

Every database-stream record is encrypted as today (`rtdb_crypt::seal`, `Context::Journal { lsn }`). It carries the writer epoch and the activation scope in its plaintext envelope (`commissioning::encode_entry`). The control stream stays plaintext JSON.

### 4.1 Records

Database stream (`rtdb_format::journal::Record`):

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

**Predecessor seal** (activation recovery, `LossPolicy::Lossless`):
For a hosted predecessor, the activation record locates the source stream through its signed lineage floor or signed installation anchor.

1. The activation operator closes grants and waits out the drain window. After that no node holds a serving permit, so no RTDB writer can append.
2. It calls `seal(e)` on the predecessor stream with `e = current + 1`, learning `current` from `Fenced`.
3. It records `SourceSeal::End(h)`, or `SourceSeal::Cut(cut at h)` for lineage, in the control stream.

A crash retry seals again at a higher epoch and gets the same `h`, because:
- the first seal published its adopted head to a quorum;
- no writer can append after the drain;
- the head never decreases.

The recorded `h` is compared on retry, and a mismatch fails closed (`rtdb/activation-conflict`). The deterministic `WriterSessionId` derived from the operation, used to "reopen the original receipt", is deleted. It existed only because a consensus seal at a new session could adopt a different head, and the writer-driven seal cannot.

**Invariants.**
- W1. Only an epoch sealed by this process's `Writer` appends or trims, and Logkeeper enforces it.
- W2. Replay refuses a record whose envelope epoch is below the applied epoch, or that follows a `WriterRelease` of its epoch (unchanged `Committed::apply`).
- W3. Every mutation passes `authorize_mutation` (a live serving permit) before reaching the journal (unchanged).
- W4. Within one process, at most one component seals a given stream. The database writer and the activation operator use different streams, and the predecessor seal runs only after the drain.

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
- Writer crash: its lease lapses and a successor seals.
- A keeper is lost under a live writer: the writer reconfigures the stream after 5 s. There is no fence and no RTDB action, and admission waits about one round trip at the barrier.
- The repairer seals a quiet stream (idle 60 s) that still has a live RTDB writer (D10): the writer's next append gets `Fenced`, it withdraws, and the lease rule decides the next writer. It is usually the same node at a higher epoch.
- Restarted process at the same epoch: `Fenced`, so it picks a higher epoch (A7).
- An append during a reconfiguration barrier waits about one round trip. A `Reconfigure` waits for outstanding timed reservations.

### 4.3 Checkpoints

**Replay budget.** The writer schedules a checkpoint at 131,072 retained records or half the journal binding's stream byte quota, whichever comes first.
The byte budget charges sealed record lengths and a conservative allowance for each timed original's keeper evidence.
Replay reconstructs the same charges from the retained suffix, and a successful trim drops only the charges through the checkpoint cut.
Before dispatch, the writer tests the entire sealed transaction group against the three-quarter quota limit, including both writes of a timed Store operation.
At that limit the writer asks the client to retry and marks a checkpoint due.
The remaining space includes separate allowances for settling ordered obligations such as holds, for the checkpoint announcement and for a successor lease if trim is interrupted.
If the announcement already committed, the writer can retry its trim under the same hold and floor checks without consuming another journal slot.

The binding's optional positive integer `stream_quota_bytes` is a lower bound on the configured per-stream quota across all keepers eligible to serve it.
When omitted, RTDB assumes Logkeeper's default quota of 8 GiB.
Set the binding explicitly when any eligible keeper has a smaller quota.
This policy covers the application stream's active writer.

The writer captures the automatic checkpoint under the database lock and builds it outside the lock.
Multi manifests store transaction state in the current CBOR format.

**Announce.** The writer uploads and reads back the manifest, then appends `Checkpoint { manifest, through: T, key_generation, restore }` at position `a > T` through the normal append path (`commit_one`). The immutable `commit_checkpoint` branch is deleted.

**Install.** The writer applies the trim rule in section 4.4 and advances the floor with the first committed checkpoint announcement covering `T`.
LogKeeper stores the retained floor and the announcement position together under the sealed epoch.
A crash after the checkpoint announcement leaves it available for a later writer to install.

**Select.** A live reader observes the floor and its checkpoint position together and reads the retained announcement at that position.
It verifies that the record is a checkpoint with `through == F - 1` before loading the manifest.
A certified archive derives the same base from the first retained checkpoint covering that cut.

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

T2 also keeps every active `Hold` record itself: its position is at or above its `from`, which is above `T`. So hold state never needs to move into checkpoint manifests.

**Hold uses.**

| Use | `id` | `from` | `until` | Written by | Released by |
| --- | --- | --- | --- | --- | --- |
| Recovery custody | recovery `operation_id` | the restored checkpoint's position | none | the installer, right after the restored `Checkpoint` | the serving writer, after the activation authority shows the candidate published (section 4.6) |
| Journal export or long read | export ID | first position to keep | deadline | the serving writer, at the holder's request | the holder's `Unhold` request, or expiry |

**Recovery custody, end to end** (this replaces `journal_custody.rs`):
1. **Install.** The installer is the candidate stream's only writer and holds the candidate's KMS generation. It appends `Commissioned` (1), the restored `Checkpoint { restore: true }` at `a`, then `Hold { id: operation, from: a, until: None }` at `a + 1`.
2. **Attest.** The attester holds only reader credentials. It reads the candidate through `head()`. It checks:
   - the record at `a` is the restored checkpoint, with `record_sha256` matching the readback anchor;
   - the record at `a + 1` is the `Hold` for this operation, with `from <= a`;
   - the floor is at or below `a`.

   It obtains a `HistoryInclusion` for `a` and `a + 1` under a cut at the observed head and verifies both against the destination anchor. It signs `Evidence { …, hold: HoldRef }`. It **writes nothing**.
3. **Publish.** The activation authority records `Installation.hold`.
4. **Release.** The serving writer of the published successor appends `Unhold { id }` once its activation state shows the publication: its maintenance turn reads the authority, and when the current binding is this incarnation, published by the operation `id`, it releases the hold as one writer turn. Normal checkpoints and trims follow.
5. **Abandon.** An unpublished candidate is deleted (`delete`), exactly as `retire_unacquired` does today, without the immutable-mode probe.
6. **Released?** A custody release is complete when the candidate stream has released the hold (`Unhold { id }`) **and** its floor is above `hold.from`, which means a newer base replaced the restored one. Anyone verifies it by reading. It replaces `require_replacement` and keyed-custody release checks. A reader with the stream's keys checks both (`MultiDatabase::hold_released`). A reader without keys, such as the activation broker, checks the floor alone (`HoldRef::released(floor)`), and that is enough: the trim rule T2 refuses any trim that reaches a held position, so a floor above `hold.from` exists only after the `Unhold`. The `Unhold` record itself may already be trimmed by then, so the floor is the one thing that stays readable.

**Attester and key custody.** The attester refuses a destination with no hold for its operation, and a key custody never attests without one: the custody ladder `key < journal < hosted` is kept, and every key custody that reaches the journal level carries the `HoldRef`. The `HoldRef` is signed inside the installation evidence, but it is not part of the key hold's digest, because the key is held before the installation exists. A development restore writes the same hold with `rtdb multi-backup restore --operation-id UUID`. An installer that crashed before the `Hold` finishes it on retry, as long as the checkpoint is still the journal's last record.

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
- Installer crash before the `Hold`: the candidate has no hold, so the attester refuses and the operator retries or abandons.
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
- `archived_publication(name, predecessor)` reads backwards from the head for the last record whose `publication.predecessor == predecessor`. Records are small and changes are rare.
- `lineage_publication_proof` produces `HistoryInclusion` of that record's own position.
- `lineage-proof` exports that proof under `publication` alongside the root-bound `control_stream`, encoded as 32 lowercase hexadecimal digits.
- Published `recovery-status` and `verify-settlement` with verified publication evidence report the same `publication_sha256` of the original committed control record.
- An operation-scoped status or publication retry returns its retained publication after subsequent incarnations publish.
- `publish_lineage_floor` changes the state, then returns the inclusion of the new head record.

`ArchivedControlRecord` and `history_stream` are deleted.

**Lineage is always on.** Every Multi journal has a trust anchor (A6) and every stream is authenticated. So `supports_lineage`, `StreamAuthentication` and `NewStream`, the `Protocol::Plain`/`Lineage` split and the lineage base version all collapse. Every publication carries its `LineageSegment`.

The control proof is the `HistoryInclusion` of the publishing record's own position, and it verifies against the control stream and the journal's anchor together (`rtdb_lineage::ControlStream { stream, anchor }`). The stream is the one the root stream bound, so no verifier derives it from a name, and `activation_stream_id` is gone. Offline, `verify-settlement` takes `--control-anchor FILE --control-stream HEX` and `--application-anchor FILE --application-stream HEX`. It verifies the control record and the application inclusion against independent journal anchors.

**One protocol version.** No activation record was ever written outside tests. The version ladder (`ABSOLUTE_GRANT_PROTOCOL` … `RANKED_RECOVERY_PROTOCOL`, `unstamp_signed_import`, `upgrade_grants`) collapses to one `ActivationRecord` format, `version: 1`. `close_grants`, intents, installation, seal and publication keep their current rules. Two things the ladder carried are kept as data, not as versions:
- `custody` (`unused < intent < key < journal < hosted`) is the strongest custody any recovery recorded. It only rises, so once a recovery retained a key, every later one must. `close_grants` is refused once it is above `unused` or the record has `ranked` state, because a recovery freezes grants itself.
- `ranked` is present or absent. Its per-state protocol number is gone.

All serving grants use one elapsed-clock contract.
Recovery drains the same conservative window after observing committed closure.

The plain, non-recovery publication (`publish_successor`, `Action::Publish`, `upgrade-grants`) is deleted with the ladder: with lineage always on, every successor is a recovery's and carries its segment. A lossless recovery accepts only the cut its seal committed, so the separate final-source-cut check is gone. The candidate incarnation is derived from `(authority, name, revision, operation[, cell])` directly, with the `.v2` domain, because the control stream is bound and cannot be an input.

**Bootstrap.**
1. `root.bind(Control { authority, name })`: record-then-create, or adopt the winner of a race (section 3).
2. `change(None -> initial)`.

Both steps are idempotent: a second bootstrap of the same incarnation, or a racing one, finds its work done, and another incarnation is refused with `rtdb/activation-conflict`. The binding of a database never changes (B2), so an authority remembers it and reads need no root-stream round trip.

An authority names its control journal by a journal binding file (`--authority-journal FILE`, `RTDB_ACTIVATION_JOURNAL`), and the authority journal must be independent of the data journal's anchor (`JournalTrustAnchor::independent_of`). A local authority file (`--authority-file`) is the same protocol on the single-file reference journal. It keeps no signed history, so it proves nothing.

**Records:**
- `ActivationRecord` (section 4.1), JSON.
- Size budget: one record at most 64 KiB (the retired set grows by one UUID per publication).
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
The installer reads the selected predecessor and cell from the pending operation's activation record.
The signed lineage floor or published installation anchor selects the application stream even when every application keeper is offline.
The application archive proves the records and cut under that application's independent journal anchor.
A contradictory certified prefix or records that fail verification stop staging.
After staging retains a verified archive, retries reopen that archive and preserve its source.
The staging order, installation and signed attestation all require explicit source provenance.
The attestation signs the backup or salvage variant and the keeper identity for salvage.
The activation broker registers bound source and destination journals with `source.journal_binding` and `destination_journal_readers.<cell>.journal_binding`.
It seals a lossless recovery on the registered predecessor stream and verifies a candidate's held checkpoint under its registered destination anchor.
Published recovery reports identify the exact predecessor stream and control record. The held lineage command reads that predecessor's retained S3 archive using the caller's `--application-anchor FILE --application-stream HEX`.
The local `multi-backup export --journal FILE` command opens the bound source without claiming its writer epoch.
It exports the exact observed head once its certificate is readable and reports unavailability when it cannot prove that head.
The local restore command takes `--source-data DIR --source-journal FILE` and optionally `--archive FILE`, uses the same selector, and restores into a fresh destination.

Recovery requires at least one source that satisfies its checks.

**Recovery from quorum loss** (activation recovery, unchanged protocol shape):
1. `begin_recovery(intent { predecessor, operation, destination_cell, loss_policy: AcceptUnknownTail })`.
2. Hosted staging selects the predecessor's greatest restorable cut and pins its restore material before installing.
3. The installer binds the successor's incarnation in the root stream (`root.bind(Incarnation { successor })`), which records and then creates a fresh stream (I1). The lost stream's chain stays forever. It installs the base and suffix through the cut as a restore checkpoint, then appends `Commissioned`, the restored `Checkpoint { restore: true }` and the custody `Hold`.
4. Attest (section 4.4), then `record_recovery_installation`.
   A salvage attestation signs the survivor's keeper ID and the exact authenticated cut alongside the destination's custody evidence.
   The installation and its published recovery retain the keeper ID and cut.
   A backup installation has no keeper ID.
5. `publish_recovery`, which binds the successor. `Completed { source_cut, loss_policy }` declares the loss point. Writes the predecessor acknowledged after the selected cut may be lost.
   The available certified heads and restorable backups determine the exposed tail.
6. With a reachable source quorum (`Lossless`), the installer instead seals the predecessor (section 4.2) and takes a cut at the sealed head.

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

RTDB observes no moves, except a possible `Fenced` when the repairer seals a quiet stream that has a live writer (section 4.2).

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
| `operator/settlement.rs` CLI `--application-root HEX --control-root HEX` | hex roots | `--application-anchor FILE --control-anchor FILE` |
| `db/lib.rs`, `node/serving.rs` re-export `CatalogRoot` | | re-export `JournalTrustAnchor`, `JournalId` |

**The lineage root without `CatalogRoot`.** `CatalogRoot` was the consensus catalog's genesis digest. Under chained authority it has no equivalent, and RTDB needs **no RTDB-level root**:
- **Trust** is two anchors: the control journal's and the application journal's. They are configured, never carried, and must be `independent_of` each other. Bijection pins them as opaque files.
- **Each incarnation's prefix** is an `AuthenticatedCut` of its own stream: a per-stream signed head verified from the application anchor's genesis through the stream's own authority chain.
- **The lineage chain** is the sequence of `LineageSegment { authority, database, predecessor, successor, source: AuthenticatedCut, previous: digest }` already in the code. `previous` links segments by digest, and each segment lives in a control-stream record.
- **The chain's tip** is proved by a `HistoryInclusion` of that control record under the control anchor (`PublicationProof`). So "lineage root" means *the control anchor plus the authority ID*. A settlement verifier needs exactly `(authority, control anchor, application anchor)`, which is what `verify-settlement` takes.
- **The application pin** in timed Store (`TimedStoreCommitment.journal`) is the application anchor's `JournalId`. It names which anchor a later settlement verifies under. It replaces the 32-byte catalog root, and the 16-byte catalog UUID merges into it.

The signed offline settlement command takes `--application-anchor FILE --application-stream HEX` and `--control-anchor FILE --control-stream HEX`.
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

### 4.12 One Multi engine: server Multi and the hosted cell

**Today there are two engines and three journals.**
- **Server Multi** hosts `rtdb_db::MultiDatabase` through `rtdb_node::MultiServing`: one journal stream per database, RTDB records, writer lease, checkpoints, activation and timed Store.
- **The hosted cell** (`rust/crates/multi`, `rtdb-multi`) hosts the default engine (`rtdb_node::Database` over `rtdb_storage::log::Log`) for each tenant deployment. Its log providers are RTDB's in-tree classic log server `rtdb-logkeeper` and Logkeeper's `ordered` installed journals. It re-implements engine duties around them: its own writer lease, checkpoint retention and copy budget, journal custody, prefix retirement, retention decisions and protected read selection.

**Target: one engine.** `MultiDatabase`, served by `MultiServing`, is the only journal-backed engine. Server Multi and the cell both host it. The cell keeps **only what is cell-specific**:
- the directory (deployment registry, assignment, residency and parking);
- gateways and client routing;
- the cell map, cell moves and transfers;
- the controller's compute and memory rebalancing;
- the reaper (recovery and erasure orchestration);
- the replay broker for read tiers.

The default mode (`rtdb_node::Database` over Kafka or the local log) is untouched. `Log` gains no journal provider, and **`StreamLog` is not built**.

**The single seam: who should write.** The two hosts differ in one thing only: how a node learns that it is the preferred writer for a database.

```rust
/// Names the node that should hold a database's writer role. The journal
/// (seal + Lease records, section 4.2) still decides who actually writes.
pub trait WriterAssignment: Send + Sync {
    fn preferred(&self, database: Uuid) -> Option<IpAddr>;
    /// False while no live node is known: a writer then keeps its role.
    fn is_known(&self) -> bool { true }
}
pub type Rendezvous = BTreeSet<IpAddr>;                  // server Multi: today's `preferred(database, live_nodes)`; the live set is the assignment
pub struct DirectoryAssignment { directory: Directory } // cell: the directory's holder for the deployment (M4)
```

`MultiServing::tick(&dyn WriterAssignment)` replaces `tick(&live_nodes)`. The directory's holder epoch stops being a writer epoch: the writer epoch is always the sealed journal epoch, and the S07 lease rule governs takeover. A directory reassignment makes the old holder append `WriterRelease` and the new holder seal. That is exactly server Multi's handoff to a newly preferred node.

**Parked deployments.**
- Parking is a directory state in which no node is assigned and the last holder has appended `WriterRelease`.
- Maintenance that must write (checkpoint, trim, hold release, erasure) runs in the custodian or reaper process. It opens the deployment's `MultiServing` with itself as the assigned writer, takes over (the stream is released, so no lease wait), does the work and appends `WriterRelease`.
- No separate maintenance path exists.

**Deployment-to-stream mapping and routing.**

| Concept | Ordered / classic cell | One engine |
| --- | --- | --- |
| Where a deployment's log lives | `Placement` (a group of voters) + published routes | Activation records the initial hosted stream's genesis and selects the commissioned stream for serving and maintenance. |
| Creating a deployment | `InstallGroup` + route discovery | The installation gateway commits one genesis in activation before `MultiDatabase::create` and publishes the certified commissioning cut before acknowledging installation. Concurrent or restarted installers adopt that genesis. |
| Routing a client | `service::Route`, `ApplicationRoute`, `PublishedRoute`, `VoterRoute`, `ordered-route` | Gateways route to the directory's assigned node, unchanged. Journal routing needs nothing: every node reaches every stream through the cell URL, and Logkeeper's writer follows ensemble moves. |
| Who may write | `Enrollment`, `Principal`, `Grant`, `ordered-enroll/-withdraw/-dispose-*` | `WriterAssignment` + serving grant + seal + lease. The keepers' `writers` list admits the cell's node, custodian and reaper identities. |
| Checkpoints, retention, trim | cell modules over the log provider | `MultiDatabase` checkpoints + the trim rule (sections 4.3–4.4) |
| Protected reads, read tiers | ordered read barrier, cell read selection | `MultiServing` follower reads (`assign_follower`, `retained_view`, `check_delivery`) + `read_through`. `Hold` covers long reads. |
| Object custody | ordered `Custody`, `ObjectFence`, `ObjectWithdrawal` | `Pin`/`Unpin`, epoch-scoped keys, reachability (engine) |
| Certified ranges | `certify_committed_range` and friends | `HistoryArchive`, `HistoryInclusion`, `AuthenticatedCut` |
| Journal repair | `ordered-*-repair` tickets, controller `--journal-balance` | Logkeeper repair (section 4.10). Quorum loss goes to the reaper's activation recovery with salvage (section 4.8). |

**Hosted serving configuration.**
Start each node and gateway with a `--config` document that declares its signed application binding as `journal: FILE`.
The private TLS installation listener on the gateway commissions deployment streams in that binding.
Start keeper processes using the Logkeeper keeper image.
Set `RTDB_ACTIVATION_JOURNAL`, `RTDB_ACTIVATION_AUTHORITY_ID` and `RTDB_ACTIVATION_CELL_ID` on the node and installation gateway for their independent activation journal.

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

Run `rtdb-multi maintain-application --deployment NAME --node-control ADDR` with the cell control credential.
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
To finish lossless source sealing automatically, the policy must carry the commissioned source writer binding.
For a custom path-style S3 endpoint with no path, include the trailing `/` in the reader's `object_namespace.endpoint`.
`source_objects` uses the S3 storage configuration.
The optional `archives` map associates each recovery operation UUID with its absolute portable archive path.
The destination must have the installation registered in its directory and use its commissioned application storage and journal.
The authority records the exact recovery preparation in its source and destination work stream before closing grants or selecting a new operation whose grants are already closed.
The reaper reads pending work for its configured route and checks each matching placement by name.
The reaper resumes interrupted preparations and removes superseded work once signed control state rules out its operation.
The reaper advances a matching frozen recovery, acquires exact object custody and verifies the attestation against its broker policy before publishing in-process.
Publication, including a manual publish through the broker, retains the work item until the reaper for the configured route sees the signed successor.
The reaper records checkpoint assessment for that successor and acknowledges its exact signed binding.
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

**Feature parity.** The cell serves features that are built on `rtdb_node::Database` and do not yet exist in `MultiServing`. Appendix A (piece M1) is the complete inventory. It corrects the first list (forks, owned search/text, world clock, merged changes, read fences, recovered partitions) in four ways:
- The six are parts of one larger feature, the **owned surface**: 173 `rtdb.owned.*` Flight actions, served on the cell through `rtdb_flight_sql::OwnedWorldHost`. It covers owned relations, worlds, world clocks, Proposal settlement, held reads and **assertion families**.
- **Deployment forks** and **world forks** are different features.
- **Recovered partitions** are not a capability. `RecoveredPartition` is default-engine replay state, and it is deleted.
- **Merged and archived changes** come from the index's change history, not from the journal.

**The owned surface is deleted, not ported (2026-11-29).** Bijection, its only external client, stopped calling `rtdb.owned` on 2026-11-26 (section 8). No other RTDB component calls it either. So the wire, its engine half and every feature that exists only behind it are deleted outright. No `OwnedWorldHost`, adapter, `rtdb.v1` replacement or new transaction field is built. Appendix A.6 records the consumer check for every candidate feature. Three things survive, each because something outside the owned wire uses it:

| Kept | Consumer | Where it goes |
| --- | --- | --- |
| **Read fences** (F8): a deposed holder refuses a linearizable read, and a call or transaction stays admitted under the holder | the generic Flight service (`flight-sql/src/service.rs:646,1006` `hold_active_call`), the cell's pgwire and Flight SQL sessions (`session.rs`: `NOT_HELD`, `REPLICA_BEHIND`), and the cell tests that guard G2 (`a_deposed_holder_refuses_a_linearizable_read_instead_of_serving_it_stale`, `a_partitioned_holder_cannot_commit_once_another_member_takes_over`, `a_linearizable_subscriber_refuses_to_pin_a_basis_after_its_ensemble_is_sealed`) | piece M3 (`node/src/multi_serving/read_fence.rs`) |
| **The cell's decision clock** (`receiver_clock.rs`) | `MultiDatabase`'s funding and appointment commands (`db/src/multi/pipeline.rs:53,271,279`), which serve `OfferDecisionClock` and funded appointments on the funded-call path | M4 port: wired as `MultiServing`'s `DecisionClock` |
| **Read replicas, placed receipts, load signals** (F12, F17, F18) | cell gateways and the controller. These were never owned features. | M4 port, as before |

Deployment forks have **no consumer outside RTDB's own operator tools**. Bijection vendors `rtdb.admin.v1.proto` but never sends `ForkDeployment`. The cell's default-engine fork (`admin::fork*`, `reference/**`, `rtdb-multi fork`, F1) is used only by its own CLI and tests, so it is deleted without a port, and the fork-after-base design (former A.3.4) is dropped. Server Multi's existing `rtdb.admin.v1.ForkDeployment` (`flight-sql/src/admin.rs`, managed transfer on `MultiDatabase`) and the `rtdb admin fork` CLI are not owned features. This spec leaves them as they are.

**Deleted with the merge** (section 6 has the full list):
- the cell's hosting of `rtdb_node::Database` for deployments;
- its log providers (classic and ordered);
- the cell modules that duplicate engine duties: its writer lease, checkpoint retention and copy budget, journal and family custody, prefix retirement, retention decisions, owned and selected reads, and log fragments (exact files in Appendix A.5);
- all `ordered-*` subcommands, the `logkeeper` role, `--installed-journals`, `--installed-cell`, `--journal-balance`, `--journal-rebalance`, `--install-independent-journals`, `--journal-medium`;
- `rtdb_directory`'s `installed_journals`, `tests/ordered_journal.rs`, `dev/doc/rtdb-multi-installed-journal.md`;
- the `verification/multi` Lean package pinned to `logkeeper @ e24e4967`;
- the whole `rtdb.owned` wire with no port: `OwnedWorldHost`, the 173 owned actions, their engine half in `rtdb_node`, and the cell's owned world host, world features, assertion families and default-engine forks (`process/owned_worlds/**`, `archive/writable_world/**`, `keys/assertion*/**`, `family_custody.rs`, `admin::fork*`, `reference/**`). Section 6 lists the files.

**G mapping.** All of G1–G7 come from the single engine's mappings in sections 4.2–4.11. The cell adds only `WriterAssignment`, which picks a candidate. It cannot create a second writer, because seal and lease decide (G2).

### 4.13 Local development

| What you run | Journal |
| --- | --- |
| The default mode (Kafka/XTDB-style), every non-Multi test, the cell's `standalone` | the default mode's **local log**, unchanged |
| Server Multi mode (`db::multi`, activation, timed Store) | **three loopback writer-driven keepers** started by Logkeeper's development command (section 4.14, H7). It prints the `journalUrl`, the anchor file and the client credentials that `DevelopmentStreamJournal` consumes. |
| The hosted cell | the same three loopback keepers. There is no in-tree log server. |

No fake or in-process journal is used in development binaries. The in-memory `StreamJournal` is for unit tests only.

### 4.14 What RTDB tests need from Logkeeper's test harness

There are 74 test sites using `consensus::testing::LocalCluster`, plus `rtdb_logkeeper::simulation::FaultJournal`. They move to a public harness that Logkeeper ships as feature `testing` of the `logkeeper` crate on `main`:

| # | Requirement |
| --- | --- |
| H1 | `testing::Cluster::start(keepers: 3, spares: n)`: in-process keepers on loopback TLS. Generated CA and identities, with named client identities placed on `writers`/`clients`. Generated signing keys and the genesis `JournalTrustAnchor` file. A named `journal_url`. `cluster.journal(identity) -> StreamJournal`. |
| H2 | `testing::Cluster::in_memory(..)`: the same API over an in-memory transport, deterministic, with no sockets, for fast unit tests. It replaces `journal_contract::reference::FileJournal`/`MemoryJournal` wherever RTDB needs batch, timed or history calls. |
| H3 | Fault controls: `stop`, `restart` and `wipe` a keeper; `partition(a, b)`; `slow(keeper)` (for the A2 lagging read); `repair_now(lost)` (one repairer pass); `move_stream` (forces a writer `Fenced` on an active stream). |
| H4 | Timed originals: a test clock authority, receiver certificate and attestation keys installed, so that `append_timed_original` and `prove_timed_original` work. Plus `late_sample()` to make a stage miss its cutoff. |
| H5 | Signed history: `foreign_anchor()` (an independent journal's anchor), `tamper(archive)`, and a second independent cluster for control-versus-application independence. |
| H6 | `testing::FaultJournal<J: Journal>`: wraps a journal and injects `Unavailable`, `Fenced`, `Conflict` or a regressing `head()` at chosen calls. It replaces `rtdb_logkeeper::simulation::FaultJournal`. |
| H7 | `logkeeper dev --keepers 3 --dir DIR`: starts loopback keepers for local development (section 4.13) and writes `url`, `anchor.json` and client credentials into `DIR`. |
| H8 | The conformance suite (`journal-contract` `conformance`) runs against H1 and H2, so RTDB's adapter test is one call. |
| H9 | Salvage scenarios: `lose(keepers)` leaving one survivor with its stored certified head (A8). `uncertified_tail(n)` leaves `n` acknowledged commits after the survivor's certified head. `forge_certified_head()` injects a bad head. |

## 5. Guarantee matrix

| | Writer | Checkpoint | Hold/trim | Reads | Activation | Immutable | Recovery | Timed Store | Placement | Signed history |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| G1 acknowledged writes survive | seal covers acks | trim only behind durable manifest | held never trimmed | — | no trim | I2, I3 | single-zone loss is lossless; beyond that, declared | ack after quorum | move copies history | leaves survive |
| G2 one writer | fence + lease + permit | writer-only trim | writer-only | — | seal + conditional append | — | new stream | effect only under seal | fence per move | — |
| G3 exact reads | ordered apply | first-match base | replayed holds | immutable + head | head record | one record per position | exact cut | re-proved | — | root |
| G4 retry returns original | identical append retry | — | duplicate-id refused | — | idempotent operator calls | — | per operation | retained proof | — | — |
| G5 funded call at most once | refuse after takeover | dedup in checkpoint | — | — | ranked closure | — | settlement at cut | fixed `c + 1`, `Refuse` | — | settlement proof |
| G6 exact recovery | sealed prefix | any floor rebuilds | restored state kept | read to sealed head | full history | I4 | archive verifies | proof survives | — | archive |
| G7 fail closed | withdraw on fence | no base, fault | replay fault | short page fails | invalid state, no grant | scope mismatch | quorum loss stops writes | refuse before dispatch | `Unavailable` mid-move | `InvalidProof` |

## 6. Deletions in RTDB

### Code

| Where | Deleted |
| --- | --- |
| `journal-logkeeper/src/lib.rs` | `CONSENSUS_SCHEME`, `connect_consensus`, re-exports of `consensus::{ConsensusJournal, JournalConfig, authenticated}`. `connect_with_timed_original` merges into `connect`. |
| `db/src/journal.rs` | `NewStream`, `StreamAuthentication`, `WriterSession`, `with_immutable_history`, `with_authenticated_journal`, `immutable_history`, `verify_history`, `session_fence`, `append_session_group`, `KEEPER_BATCH_RECORDS/BYTES`, `CertifiedCheckpoint`'s `Immutable` arm and `immutable_anchor`, `install_checkpoint`, `selected_checkpoint`, `read_checkpoint_record`, `acknowledge_recovery`, `recovery_fence`, `acknowledge_recovery_with_marker`, `decode_recovery`, `journal_shortened`, `journal_rewritten`, the `Recovered` arm of `journal_error`, `RECOVERY_FAULTS`, `journal_recovery_faults`, `JournalBatchAppender::append_session_timed_original` |
| `db/src/replay.rs` | the keeper-selection half of `find_replay_base`, `JournalRecovery`, `RecoverySource` use, `typed_recovery`, `Committed.recovery`, `recovery_epoch`, `prior_recovery_epoch`, `checkpoint_recovery_epoch` |
| `db/src/multi.rs` | the `Recovered` arm of `seal_attempt`, `acknowledge_recovery_with_record`, `Acknowledgement`, `hold_writes_after_recovery`, recovery-driven `replay_afresh`, `RECOVERIES_ACKNOWLEDGED`, `journal_recoveries_acknowledged` |
| `db/src/multi/pipeline.rs` | the immutable branch of `commit_checkpoint` |
| `db/src/multi/backup.rs` | `has_authentication`, consensus archive handling, `immutable_anchor` use |
| `format/src/journal.rs` + `wire.rs` | `Record::Recovered`, `Checkpoint.recovery_epoch` |
| `server/src/multi.rs` | `PlacementSource`, `reconcile_placement`, `PLACEMENT_INTERVAL`, `ConsensusJournalBatch`, the consensus branch of `connect_stream_journal`, the recovery counters in `register_journal_metrics`, the three-loopback-address limit of `DevelopmentStreamJournal` |
| `server/src/config/multi_journal.rs` | the whole file (`multiJournal`: `holdWritesAfterRecovery`, `immutableStreams`) |
| `server/src/multi/activation.rs` | `Access::ConsensusOperator`/`ConsensusReader` (become `Operator`/`Reader`), `authenticated_journal`, `Fence`, `seal_fence`'s session path, install and trim in `change`, `require_immutable`, `read_page`, `supports_lineage`, the protocol ladder and `upgrade_grants`, `unstamp_signed_import`, the `immutable_streams` requirement |
| `server/src/multi/activation/history.rs` | `history_stream`, `preserve_publication`, `ArchivedControlRecord`, `read_publication` |
| `server/src/multi/activation/journal_custody.rs` | the whole file: `KeeperJournal`, `JournalEvidence`, `RetainedJournal`, `JournalAttestation`, `hold_serde`, `replacement_pending` |
| `server/src/multi/activation/recovery.rs` | `seal_predecessor`'s session derivation and receipt reopening, `checked_seal`, `journal_hold`, `RECOVERY_JOURNAL_CUSTODY_PROTOCOL` |
| `server/src/multi/activation/operator/attestation.rs` | `bind_journal`, `held_journal`, `JournalAttestation` (replaced by `HoldRef` evidence) |
| `server/src/multi/portable_backup/held_objects.rs` | `--journal-custodian-tls-dir`, custodian `KeeperJournal`, `custodian.retain` |
| `server/src/multi/portable_backup.rs` | `--immutable-streams`, `--journal-custodian-tls-dir` usage lines |
| `lineage/src/lib.rs` | `CatalogRoot`, consensus `Head`, `Inclusion` |
| `flight-sql/src/v1/store/timed_append.rs` | `CatalogRoot` (becomes `JournalId`) |
| `node/src/serving.rs`, `db/src/lib.rs` | `CatalogRoot` re-exports |
| `db/src/journal.rs` + server | `JournalBatchAppender`, `ConsensusJournalBatch`, `StreamJournalBatch` (`Stream` holds `Arc<StreamJournal>`) |
| `rust/crates/logkeeper/**` | **the whole `rtdb-logkeeper` crate** (about 11.2k lines: classic log server, client, simulation, tests) |
| `rust/crates/multi/**` | the cell's hosting of `rtdb_node::Database` for deployments, both log providers (ordered and classic) and their CLI, and the modules duplicating engine duties: writer lease, checkpoint retention and copy budget, journal and family custody, prefix retirement, retention decisions, owned and selected reads, fragments. The exact list is Appendix A.5. |
| `node/src/multi_serving.rs` | `tick(&live_nodes)` (becomes `tick(&dyn WriterAssignment)`) |
| derived stream IDs | `Stream::id()` derivation, `activation_stream_id`, `history_stream` (root-stream bindings replace them) |
| timed originals | `TimedOriginalProof`, `verify_exact`, `timed_stream::installed_trust` and the timed trust file, `TimedOriginalVerifier` use |
| `journal-logkeeper/src/lib.rs` | `StreamJournal::append_batch` poll-staging shim (`append` takes `Vec<Bytes>`) |
| `rust/crates/directory` | `installed_journals` |
| `rust/crates/simulation` | the `rtdb_logkeeper::simulation` server and check model. The session and router checks on `rtdb-multi` stay. |
| `rust/crates/db` (dev) | `rtdb-logkeeper` dev-dependency (`FaultJournal` comes from H6) |
| `rust/Cargo.toml` | workspace deps `ordered-logkeeper`, `rtdb-logkeeper`, and the `consensus-testing` feature of `stream-logkeeper` |
| `verification/multi` | the Lean package pinned to `logkeeper @ e24e4967` and its trace checkers |
| `verification/verus`, `verification/run.py` | areas whose proofs target `rtdb-logkeeper`: today `original_sync_audit`, `read_index_evidence`, `framing_decoders`, `guarded_tail_recovery`. Confirm each at deletion. |
| `flight-sql/src/{owned_world.rs,owned_actions.rs,owned_actions/**,owned_family.rs,owned_landing_wire.rs,actions/owned_batch.rs}` | **the whole `rtdb.owned` wire** (12.1k lines): `OwnedWorldHost`, `OwnedWorldRead`, `WorldCall`, `PointCell`, the 173 action constants, the owned metadata keys (`rtdb.owned.revision_micros` and the rest), the `x-rtdb-owned-*` headers and the owned IPC reply format |
| `flight-sql/src/{actions.rs,service.rs,config.rs,lib.rs,v1.rs}` | the `rtdb.owned.` dispatch arms, `CallKind::OwnedAction` and `OpenFresh`, the `owned_reads`, `owned_world_reads` and `owned_read_slots` registries, `owned_world_host`, `owned_native_actions`, `hosted_controls`, `OWNED_HOSTED_FEATURE`, `RETIRED_ORIGINAL_FAMILY_FEATURE`, `RETIRED_ORIGINAL_FAMILY_RECOVERY_FEATURE` |
| `node/src/node/{owned_changes.rs,owned_changes/**,owned_identities.rs,owned_unique.rs,owned_usage.rs,historical_owned_read.rs,hosted_control.rs,hosted_control/**,hosted_observation.rs}`, owned types in `node/src/node.rs` | the owned engine half on `rtdb_node::Node` (about 4.1k lines in the listed files): `OwnedForkCut`, `WorldClockRequest`, `OwnedWorldFork`, `OwnedWorldSection`, `OwnedWorldEffect`, `OwnedRootSection`, `OwnedWorldWitness`, `OwnedWorldObservations`, `OwnedMergedChanges`, `OwnedChangeEdge`, and the owned methods of `NativeSession`. The owned-only parts of `node/src/ordered_index/**` (`range_owned_cut`, `count_owned_cut`, `measure_owned_cut`, `stable_owned_path_columns`, `path_columns_at_cut`, `archived_*_at_cut`) go too. Confirm each at deletion. |
| `tx`, `types` | `TxOp::Owned*` (`OwnedCheckCapacity`, `OwnedFootprintGrant`, `OwnedDeclareFixedRange` and the rest), `OwnedFootprintGrantOp`, `OwnedClockSlot`, `HostedControlWrite`, `WorldConstraintArchive`, `WorldClockMode`, `OwnedRelation`, `OwnedSchema`. Multi's `rtdb_tx::transact::Op` is the only transaction model. |
| `search` | `held_corpus.rs` (529 lines), `OwnedSearchBatch`, `HeldTextCorpus`, `TextShadows`, `owned_text_column`, `owned_search_analyzer`, `rank_owned_overlay_batch`, `nearest::{HeldVectorOverlay, owned_nearest_batch}` |
| `server/src/runtime.rs`, `server/src/config/mod.rs` | `flight_owned_worlds`, `flightSql.ownedNativeActions`, `flightSql.hostedControls`, `NodeOptions::owned_relations` |
| `multi/src/{process/owned_worlds.rs,process/owned_worlds/**,archive/writable_world.rs,archive/writable_world/**,keys/assertion*/**,family_custody.rs,reference.rs,reference/**}` | `PlacedWorldHost`, the world features, assertion families (including `keys/assertion/family/managed.rs`: `ManagedFamilyTransfer` is only re-exported from `keys.rs` and has no caller) and the default-engine fork machinery: about 20.0k lines, all in the A.5 delete list. Nothing replaces them. |
| `verification/verus` | `owned_landing_wire` and `held_worlds_order`, which mount the owned decoder and the hosted control resolver. Confirm each at deletion. |

### Config and infrastructure

- `logkeeper-consensus://` URLs, `InstalledCell` voter-roster files and ordered daemon manifests.
- The `multiJournal` YAML section.
- Terraform `aws/terraform/rtdb-cluster`: the `consensus_journal` variable, the EFS projection at `/run/rtdb/journal`, the consensus cases in `tests/modes.tftest.hcl` and the README section.
- **Added:** the journal binding (URL, `journal_trust_anchor`, root stream ID, credentials). The root stream is created once by `rtdb multi-journal init`.

### Tests

- Every test that starts `LocalCluster::start_replicated_catalog` or finalizes a consensus cluster version: 74 uses across `db/src/multi/tests.rs`, `server/src/multi.rs`, `activation.rs`, `recovery.rs`, `journal_custody.rs`, `held_objects.rs`, `timed_store_flight_tests.rs`, `endgame_tests.rs`, `funded_qualification.rs` and `journal-logkeeper/src/tests.rs`. They are rewritten on Logkeeper's local writer-driven cluster with keys and an anchor, or deleted when they test deleted behaviour:
  - recovery fences and markers (`seal_attempt` recovery tests, `recovered_and_shortened_journals_name_the_loss`);
  - keeper checkpoint selection (`db/src/multi/tests.rs` around 3630–3690);
  - journal custody (`recovery_journal_custody_binds_the_staged_key_and_live_keeper_hold`);
  - placement;
  - `selects_immutable_streams_explicitly` and `writers_resume_after_a_recovery_unless_configured_to_hold`.

### Docs

| Document | Action |
| --- | --- |
| `dev/doc/rtdb-multi-consensus-keeper.md` | delete |
| `dev/doc/rtdb-multi-installed-journal.md` | delete |
| `dev/doc/rtdb-multi-plan.md`, `dev/doc/rtdb-multi-bijection.md` | replace ordered, consensus and in-tree logkeeper material with links to this spec |
| `rust/bench/v1_*` | delete the consensus and ordered arms. Keep only writer-driven-versus-Kafka comparisons. |
| `verification/results/2026-11-26-consensus-keeper.adoc` | delete |
| Retired consensus and file-journal benchmark harnesses | deleted, with the workload retained in `rust/bench/v1_transact_commits.py` |
| `dev/doc/rtdb-multi-local-qualification.md` | use a writer-driven cluster and an anchor |
| `allium/rtdb-multi.allium` | replace consensus mentions with this design |
| `rust/DESIGN-DIVERGENCES.md` | remove the consensus entries |
| `AGENTS.md` | update the document index |
| `dev/doc/rtdb-assertion-families.md` | delete |
| `rust/crates/flight-sql/README.adoc` | delete the owned-action sections |

## 7. Names

One name per concept:

| Concept | Name | Replaces |
| --- | --- | --- |
| A process's sealing identity | the Logkeeper `Writer` (`StreamJournal`) | `WriterSessionId`, `WriterSession`, `WriterFence` |
| Fencing a stream at an epoch | `seal(epoch)` | `seal_session`, `seal_fence`, `SealReceipt` |
| Committing records | `append(stream, epoch, at, records)` | `append_batch`, `append_session_batch`, `append_session_group` |
| Announcing a state | `Checkpoint` record | `CheckpointInstallation` |
| Making a checkpoint the base | `trim(epoch, through)` | `install_checkpoint`, `trim_checkpoint`, `CheckpointAnchor` |
| Choosing the replay base | `find_base` → `ReplayBase` | `selected_checkpoint`, `CheckpointReceipt`, `scan_legacy_base` |
| Proving a trim is allowed | `certify_checkpoint` → `CertifiedCheckpoint` (position-only) | `CheckpointTrim` |
| Keeping journal positions | `Hold` / `Unhold` records | `CheckpointHold`, `retain_checkpoint`, `release_checkpoint`, `CheckpointCustody`, `RetainedJournal` |
| Keeping objects | `Pin` / `Unpin` (unchanged) | — |
| A hold in activation evidence | `HoldRef` | `journal_hold`, `JournalEvidence`, `JournalAttestation` |
| A checkpoint in activation evidence | `CheckpointRef` | `CheckpointAnchor` |
| A read with a freshness bound | `Stream::read_through(from, through)` | `read_page(.., minimum_head, ..)` |
| A journal's trust root | `JournalTrustAnchor` | `CatalogRoot`, `KeeperKeys`, `catalog_history` |
| A journal's stable identity | `JournalId` | catalog UUID, `application_root`, `catalog` |
| A certified prefix | `AuthenticatedCut` | consensus `Head` + root, `SignedHead` |
| A record's proof | `HistoryInclusion` → `VerifiedLeaf` | consensus `Inclusion`, `Leaf` |
| Every leaf through a cut | `HistoryArchive` | consensus `Archive` |
| Activation state record | `ActivationRecord` | `StateRecord` with protocol ladder |
| Activation roles | `Access::{Local, Operator, Reader}` | `LocalOperator`, `ConsensusOperator`, `ConsensusReader` |
| Journal regression | `rtdb/journal-regressed` | `journal-recovered`, `journal-shortened`, `journal-rewritten` |
| Journal location | the journal binding (`url`, `anchor`, `root`, `tls_dir`) | `logkeeper-consensus://` + `JournalConfig`, `PlacementSource`, `journalUrl` alone |
| Naming a stream | `StreamBinding { key, stream }` in the root stream (`RootStream::bind`) | `StreamId(incarnation)`, `activation_stream_id`, `history_stream` (derived IDs) |
| A timed original's proof | `HistoryInclusion` → `VerifiedLeaf.timing` | `TimedOriginalProof`, `TimedOriginalVerifier`, timed trust file |
| Survivor salvage | `survivors`, `salvage_read`, `salvage_archive` | `certified_cut` (earlier draft) |
| A journal handed to another program | journal binding file `{ url, anchor, root, tls_dir }` (`--…-journal FILE`) | `--authority-url` + `--authority-tls-dir`, `journal.json` |
| A cell deployment's engine and log | `MultiServing` over `StreamId(incarnation)` | `rtdb_node::Database` over an ordered `Placement`/route or a classic `open_writer` stream |
| Which node should write | `WriterAssignment` (`Rendezvous` or `DirectoryAssignment`) | `preferred(database, live_nodes)`, directory holder epoch as writer epoch, `Enrollment` |
| Recovery from a survivor | salvage: `survivors` + `SalvagedBackup` | none (backup only) |
| Who writes a cell deployment | the directory holder epoch | `Enrollment`, `Principal`, `Grant` |
| The cell's keeper processes | Logkeeper's keeper image (`logkeeper keeper`) + `logkeeper repair` | `rtdb-multi logkeeper`, ordered voters |
| RTDB's client wires | `rtdb.v1`, `rtdb.store.v1` (Bijection's store contract) and `rtdb.admin.v1` (deployment lifecycle), unchanged | `rtdb.owned.*`, `OwnedWorldHost`, `PlacedWorldHost` (deleted with no replacement) |

## 8. Bijection impact

Bijection (`bijectionhq/bijection` `origin/main` `7313343b9ea`) depends on RTDB through the `rtdb.store.v1` wire and the `rtdb` CLI, not through the journal crates. Its funded-call path touches four seams:

| Bijection site | Today | Change |
| --- | --- | --- |
| `crates/rtdb/src/store_v1/timed_append.rs` `TimedAppendPin { catalog: [u8; 16], root: [u8; 32], incarnation }` and `Begin.application_root` (tag 3, 32 B) | pins a consensus catalog root | `TimedAppendPin { journal: [u8; 16], incarnation }`, and `Begin.application_journal` (tag 3, 16 B). The commitment's `catalog` becomes `journal`. |
| `crates/cell/src/recovery/recovery_source.rs:242` `require_binding` | requires `authority_url` to start `logkeeper-consensus://` + absolute path | requires an absolute `authority_journal` binding file. Bijection checks only that the path is absolute and private. |
| `crates/cell/src/recovery/recovery_source/reader_installation.rs:60` | writes `journal.json` (`JournalConfig`) and a `logkeeper-consensus://` URL | writes the journal binding file it receives, opaque, from the hosted reader binding |
| `crates/cell/src/recovery/funded_settlement.rs:224-227` `SettlementRoots { application, control }`, `--application-root/--control-root`, `AuthorizationWire.catalog` | hex `CatalogRoot`s | `SettlementAnchors { application, control }` (opaque files), `--application-anchor/--control-anchor`, `AuthorizationWire.journal`. Independence is checked by RTDB (`verify-settlement` refuses dependent anchors), not by Bijection. |
| `tools/stack/internal/proofs/external_deployment.go` `ordered_logkeeper_commit` | ordered daemon commit | `logkeeper_commit`: the commit of the Logkeeper keeper image/module actually deployed |
| `external/control/control/infra/runtime/cell/hosting_rtdb_runtime.tf` 150 | `journal_url` from `module.rtdb_logkeeper` | also passes the module's `journal_trust_anchor` output, opaque, into RTDB's configuration |
| same file, 213–215 and 632 (`rtdb-keeper-1..3`, role `logkeeper`, `rtdb-multi logkeeper` arguments) | RTDB's in-tree log server | three keepers + one repairer from the Logkeeper module (the same `module.rtdb_logkeeper` Multi clusters already use). The cell's `rtdb-multi` processes receive its outputs through the cell descriptor. `--install-independent-journals`, `--journal-medium` and `--journal-rebalance` are dropped. |

**Stream identity and timed proofs.**
- Bijection's settlement check `*cut.predecessor.as_bytes() == authorization.stream` assumed stream ID = incarnation UUID, and that no longer holds. The recovery reader reports `predecessor_stream` (resolved from the root stream) with the recovered cut, and Bijection compares `authorization.stream` with it. RTDB's `verify-settlement` re-resolves and checks the same binding.
- The funded authorization's evidence is the application `HistoryInclusion` (D11). `inclusion` stays an opaque JSON value that Bijection passes through, and `TimingWire` is read from RTDB's verified reply, not computed by Bijection.

**The new RTDB CLI surface Bijection uses (seam D).** Bijection never parses Logkeeper formats. It passes along files that RTDB's cell descriptor (`rtdb-multi render-config`) names:

```text
rtdb multi-activation <verb> NAME --authority-id UUID --authority-journal FILE ...
rtdb multi-activation verify-settlement NAME --authority-id UUID
     --application-anchor FILE --application-stream HEX --control-anchor FILE --control-stream HEX
     --expected-incarnation UUID --expected-revision N
     --successor-incarnation UUID --successor-revision N --selected-end LSN --evidence -
rtdb multi-backup <verb> ... --journal FILE ...
```

A **journal binding file** is RTDB's JSON `{ "url": "logkeeper+tls://…", "anchor": "<path>", "root": "<32 hex digits>", "root_genesis": "<hex>", "tls_dir": "<path>" }`. An **anchor file** is the Logkeeper anchor, passed through opaque. `--authority-url`, `--authority-tls-dir`, `--journal-url`, `--tls-dir` and `--journal-custodian-tls-dir` are replaced by the binding file. `rtdb.store.v1` reports the application `JournalId` with the writer fence, so Bijection pins 16 opaque bytes.

These are unaffected:
- the Store writer fence (`rtdb.store.v1.FenceWriter`, `StoreWriterFence`), which is an RTDB Store concept, not a journal session;
- funded-call semantics (G5);
- the settlement verdicts (`Pending` / settled / refused).

**The owned surface (deleted).** Checked on Bijection `origin/main` `20144e4e9ab` (2026-11-29). Bijection's native world host no longer calls `rtdb.owned`:
- `crates/world/src/owned.rs` and `crates/world/src/owned/**` are Bijection's own implementation of the owned model over `rtdb.store.v1` ("what RTDB's `rtdb.owned.*` actions did"). Bijection stopped calling the owned wire in `17bf8c823a3` ("stop calling rtdb.owned.Commit.v2", 2026-11-26).
- `crates/host/src/native/world/**` reaches storage only through that model and `crates/rtdb` (`store_v1.rs`, `store_v1/timed_append.rs`, `store_v1/version_hold.rs`). Their only Flight calls are `rtdb.store.v1.{Read, Append, Watch, Rank, StorageSizes, PurgeFloor, FenceWriter, ClaimWriter, HoldVersion}` and the timed append exchange (`DoExchange` with `x-rtdb-store-exchange: timed-append-v1`).
- No Bijection Rust, Go, TS or Python file sends an `rtdb.owned.*`, `rtdb.v1.*` or `rtdb.admin.v1.*` action. `crates/rtdb/src/admin_wire.rs` compiles the vendored admin proto, and nothing uses it.

So deleting the surface has **zero code call sites** in Bijection. The remaining `rtdb.owned` strings fall into four groups:

| Bijection site | What it is | Change |
| --- | --- | --- |
| `external/control/control/infra/runtime/cell/hosting_managed_inbox.tf:63` `conductor.funded_mutation.flight_offer = "rtdb.owned.OfferFundedMutationClock.v1"` | a descriptor label. Its only reader is the `sha256(jsonencode(...))` that builds `audience_service_scopes` (`bijection.audience-service-scope.v8`), which `hosting_fleets.tf:1106` outputs as the cell's `audienceServiceScope`. Rust control checks the operator's audience certificates against that digest (`BindAudienceEvidence`). No code invokes the string as an action. The path it names is **live**: the funded mutation lane (`crates/cell/src/execution_admission.rs:155`, `crates/assembly/src/hosted/root_application.rs:198`) books its clock through the timed Store append (`crates/rtdb/src/store_v1/timed_append.rs`, settled by `crates/cell/src/recovery/funded_settlement.rs`). | `"rtdb.store.v1.timed-append-v1"`, which names the timed append exchange that actually serves the path. This adds no new feature, and funded-call semantics are unchanged. |
| same file, line 66, `conductor.strict_receiver_append.action = "rtdb.owned.DecideHosted.v3"` | the same kind of label, hashed into the same digest. RTDB serves no `DecideHosted.v3`. The path is **live**: the strict receiver route (`crates/edge/src/site/ingress.rs:295`, `crates/host/src/native/site.rs:400`) appends through Bijection's store, whose only append action is `rtdb.store.v1.Append` (`crates/rtdb/src/store_v1.rs:65`). | `"rtdb.store.v1.Append"` |
| `rtdb.owned/<code>` error strings in `crates/{world,kernel,store,host,cell,assembly}` (for example `crates/kernel/src/pipeline/store.rs:10888` `UNIQUE_TAKEN`, `crates/world/src/scope.rs:58-65`) | refusal codes that **Bijection's own** owned engine raises and matches. No RTDB reply carries them. | none required. They are Bijection-internal, and renaming them is Bijection's choice, outside B1. |
| `verification/verus/factstore_landing/{earlier_landing_model.rs:608-615,landing_native.rs:496,marker_read_model.rs:8-12,wire_laws.rs:139,area.json:1334}` | string constants inside Verus models of the earlier owned landing. They are proof inputs, not calls. | none required for RTDB |

Changing the two labels changes each cell's `audienceServiceScope` digest once, which the hard cutover allows. Issued audience evidence must be re-bound (`BindAudienceEvidence`) against the new scope, and the owner confirms before the Terraform push. Documentation that names old owned actions (`verification/serving-kernels/managed-acceptance.md`, `verification/declaration-catalog-deployment.md`, `verification/storage-local-execution-study.md`, `llm-wiki/**`) is already stale and needs no change for RTDB.

The Bijection change is one commit after RTDB lands piece P9. Bijection Terraform pushes can trigger infrastructure workflows, so the owner confirms before that push.

## 9. Implementation plan

**Ordering constraint.** RTDB pins only pushed Logkeeper `main` SHAs.
- Logkeeper must first land the writer-driven stack with chained authority **while the consensus code still exists**. The contract is already the seven verbs there: the consensus surface lives only as inherent `ConsensusJournal` methods (`consensus::legacy`). RTDB pins that SHA (P0) behind one shim crate, `rtdb-legacy-journal` (imported as `legacy_journal`), which restores the consensus-era trait: `ConsensusJournal` implements it with its inherent methods, and `ContractAsLegacy` serves it over the reference journals and the `Writer`, creating each RTDB-named stream from a fixed genesis. Every shim is marked `P0 shim: removed by P<n>`.
- RTDB pieces P1–P10 then remove every consensus use.
- Native Multi now pins the signed Logkeeper release and calls the seven-verb contract directly. The Classic cell keeps a separate ordered-journal pin until its data paths move to the placed application runtime.

**Parallel groups.** Pieces in the same group touch disjoint files and can run at once. A later group starts when the pieces it depends on have landed.

| # | Piece | Files | Proving tests | Depends on | Group |
| --- | --- | --- | --- | --- | --- |
| P0 | Pin Logkeeper writer-driven + chained-authority `main` SHA, with the `legacy-journal` shim crate and the `journal_contract` → `legacy_journal` import rename | `rust/Cargo.toml`, `rust/Cargo.lock`, `crates/legacy-journal/**` (new), `journal-logkeeper/src/{lib.rs,tests.rs}`, `server/src/multi{.rs,/timed_stream.rs}`, `logkeeper/tests/journal_faults.rs`, imports in `db`, `server`, `node`, `logkeeper` | workspace builds, `journal-logkeeper` conformance suite | Logkeeper landing | 0 |
| P1 | `Hold`/`Unhold` records | `format/src/journal.rs`, `format/src/journal/wire.rs` (+ proto) | format round trip. Unknown-tag refusal. | P0 | A |
| P2 | Signed-history module (`history.rs`) over `journal-history`, `JournalBinding` + `StreamJournal::connect(&binding)`, the single `append(.., records)` (delete the `append_batch` shim), inclusion-returning timed originals | `journal-logkeeper/src/{lib.rs,history.rs,tests.rs}`, `journal-logkeeper/Cargo.toml` | cut, inclusion and archive verify under the local anchor. A foreign anchor is refused. A tampered archive is refused. Inclusion after trim. Proof across a keeper repair. | P0 | A |
| R1 | Root stream: `RootStream` (replay, cache, tail, record-then-create `bind`, `open`), `StreamBinding { key, stream, genesis }`, `rtdb multi-journal init`. `db::Stream` takes a bound `StreamId`. Delete `activation_stream_id`, `history_stream` and the `Stream::id()` derivation. | `server/src/multi/root_stream.rs` (new), `server/src/cli.rs`, `db/src/journal.rs` (`id()` only), `lineage/src/lib.rs` (`activation_stream_id`) | Two binders race on one key: one binding wins and the loser creates nothing. A crash between the binding and `create` is finished by the next `open`. Bindings replay identically. A duplicate binding or `stream != stream_id(genesis)` is a fault. | P2 | B (beside P5; touches only `Stream::id`) |
| P3 | Activation control stream: plain seal and append change, no trim, no history streams, `read_through`-style reads, lineage always on, one protocol version | `server/src/multi/activation.rs`, `activation/history.rs`, `activation/ranked.rs` (version constants) | two operators racing `change` produce one append per position. A crash between seal and append re-seals. `archived_publication` reads the control history. Grants close and renew. Bootstrap is idempotent. | R1 (`bind` in bootstrap) | A |
| P4 | Placement and connection: delete `PlacementSource`, the consensus connect and recovery metrics, and the timed trust file. Add the `journal: FILE` binding config. | `server/src/multi.rs`, `server/src/cli.rs`, `server/src/config/*` (delete `multi_journal.rs`) | config refuses a missing anchor. Development cluster with a spare. The writer follows a repaired stream (ignored integration test on the local cluster). | P0 | A |
| P5 | Recovery removal in the database stream | `db/src/journal.rs`, `db/src/replay.rs`, `db/src/multi.rs`, `format/src/journal.rs` (`Recovered`, `recovery_epoch`) | `rtdb/journal-regressed` raised on a fake regressing journal (`rtdb-logkeeper::simulation::FaultJournal`). Takeover after `Fenced`. | P1 (format file) | B |
| P6 | Sessions and checkpoints: one append path, `seal(epoch)`, `find_base`, position-only `certify_checkpoint`, plain trim, `commission` on `seal(1)`. The session path of immutable consensus streams, which lineage recovery still uses, moves into one shim module, `db/src/journal/immutable.rs` (`P0 shim: removed by P9`), and no plain stream reaches it. | `db/src/journal.rs`, `db/src/journal/immutable.rs` (new, shim), `db/src/replay.rs`, `db/src/multi/pipeline.rs`, `db/src/multi/backup.rs` (anchor call only) | the first-match base with two checkpoints at one cut. A crash between announce and trim. A floor moved mid-search. A commissioning race. An identical append retry. A follower re-bases after trim. | P5 | C |
| P7 | Holds in replay and the trim rule T0–T3 | `db/src/replay.rs`, `db/src/multi.rs`, `db/src/multi/hold.rs` (new) | trim refused at or past an active hold. Expiry by lower clock bound. Duplicate or unknown `Unhold` fault. The hold survives a checkpoint (the record stays retained). Model test: random holds and trims never remove a held position. | P6 | D |
| P8 | Custody by records: the installer writes `Hold`, the attester verifies by read + inclusion, the serving writer releases, the `released` predicate. Delete `journal_custody.rs`. | `server/src/multi/activation/{recovery.rs,operator/attestation.rs}`, `server/src/multi/portable_backup/held_objects.rs`, `db/src/multi/backup.rs` (installation group), delete `activation/journal_custody.rs` | end-to-end recovery: install, attest without writing, publish, release, newer base, released. An attester refuses a missing hold. Abandon deletes the candidate. | P2, P3, P7 | E |
| P9 | Signed-history wiring: `AuthenticatedCut`, `InstallationAnchor`, `LineageSegment v2`, settlement anchors, timed Store `JournalId` (+ flight wire), re-exports | `lineage/src/{lib.rs,tests.rs}`, `db/src/multi/{backup.rs,timed_store.rs}`, `db/src/lib.rs`, `node/src/serving.rs`, `flight-sql/src/v1/store/timed_append.rs`, `server/src/multi/activation/{recovery.rs,history.rs,operator/settlement.rs}`, `server/src/multi/portable_backup/lineage.rs` | backup verifies against the source anchor. Lineage settlement with independent anchors, refused when dependent. Timed Store refuses a mismatched `JournalId`. Wire round trip. | P2, P8 (recovery.rs) | F |
| S1 | Salvage wrappers: `survivors`, `salvage_read`, `salvage_archive` in the history module (A8) | `journal-logkeeper/src/{history.rs,tests.rs}` | Lose two keepers (H9): the survivor's cut verifies. A forged head is refused. A foreign anchor is refused. | P2, Logkeeper A8 | B (parallel with P5) |
| S2 | `SalvagedBackup::collect`: base `B(F)` + records `[F, S]` + archive, producing the same `VerifiedBackup` input as a portable backup, with R1–R5 | `db/src/multi/backup/salvage.rs` (new), `db/src/multi/backup.rs` (one `mod` line + shared verify) | R1–R5 each fail closed. The record/leaf mismatch is caught. A base above `S` is refused. An uncertified tail is excluded (H9). | S1, P6 | D |
| S3 | Hosted recovery records the greatest restorable cut, considering both salvage and portable backups | `server/src/multi/activation/recovery.rs`, `activation/operator.rs` | Publish the selected verified cut, including when it comes from a newer portable backup. Refuse when neither source qualifies. A retry reaches the same installation. | S2, P8, P9 | after P9 |
| M1 | Cell parity inventory: every cell use of `rtdb_node::Database` and every cell module duplicating engine duties, mapped to a `MultiServing` capability or deletion. Lands as an appendix to this spec. | `dev/doc/rtdb-multi-writer-driven.md` | review only | — | A |
| M2 | `WriterAssignment` seam: `MultiServing::tick(&dyn WriterAssignment)`, `Rendezvous` for server Multi | `db/src/multi.rs`, `node/src/multi_serving.rs`, `server/src/multi.rs` (`drive_*` call sites) | Server Multi behaviour is unchanged (the existing writer-preference tests). An assignment change leads to `WriterRelease` and a takeover. | P7 | D (after the `db` track) |
| M3 | Read fences on `MultiServing` (F8), the only engine capability the cell still lacks that has a consumer (section 4.12): a linearizable read on the writer requires `head()` to equal the writer's own last committed LSN, otherwise `NOT_HELD`; a follower waits until `applied >= head()`; `hold_active_call` and `hold_transaction_custody` become `WritePipeline` admission under the seal. `confirm_hosted` and `AppliedReadFloor` serve only the owned wire and are not ported. No world, clock, merge-check, family, owned-read, owned-change or fork piece exists (A.6). | `node/src/multi_serving/read_fence.rs` (new) + its `mod` line in `node/src/multi_serving.rs`; the engine half, `MultiDatabase::confirm_linearizable`, in `db/src/multi/read_fence.rs` (new) + its `mod` line in `db/src/multi.rs` and `WritePipeline::confirm_read` in `db/src/multi/pipeline.rs` | the F8 cell tests ported to `MultiServing` on H2: a deposed holder refuses a linearizable read, a partitioned holder cannot commit once another takes over, and a linearizable subscriber refuses to pin a basis after its stream is sealed | M1, M2 | E' |
| M4 | Cell hosts `MultiServing`: `DirectoryAssignment`, install binds and commissions the stream in the cell root stream, the descriptor carries the journal binding, parked maintenance as an assigned writer, the reaper's recovery uses S3, `receiver_clock.rs` is wired as the `DecisionClock`. The cell wires no `owned_world_host` and keeps no fork subcommand. | the A.5 "port" list (`multi/src/{agent.rs,agent/writer_handoff.rs,process.rs,process/standalone.rs,admin.rs,deployment.rs,install.rs,capability.rs,control.rs,gateway.rs,flight_gateway.rs,store.rs,lease.rs,keys.rs,keys/unit.rs,keys/s3.rs,load.rs,receiver_clock.rs,replay_broker.rs,replay_broker/{domain,staging,transfer}.rs,main.rs,lib.rs}`), `directory/src/lib.rs`, the placed application runtime hooks in `node/src/node.rs` and `server/src/runtime.rs` | Create, write, park, maintain and reactivate a deployment on H1. Gateway routing unchanged. A repaired keeper fences the holder once. Quorum loss goes to salvage recovery through the reaper. A funded appointment on the cell uses the directory-published decision clock. | M3, S3 | F' |
| M5 | Delete the cell's default-engine hosting, both log providers, the duplicated engine modules (M1 list), `rtdb-logkeeper`, the simulation log model, `verification/multi` Lean and the `rtdb-logkeeper` Verus areas. Delete the whole `rtdb.owned` wire and its engine half (section 6). | the A.5 deletion list (122 cell source files, including `process/owned_worlds/**`, `archive/writable_world/**`, `keys/assertion*/**`, `family_custody.rs` and `reference/**`), `multi/tests/ordered_journal.rs`, the A.4 deleted `tests/cell.rs` and `tests/s3.rs` cases, `rust/crates/logkeeper/**`, `simulation/src/{server.rs,check.rs}`, `db/Cargo.toml`, `rust/Cargo.toml`, `verification/multi/**`, the A.5 Verus areas, `verification/verus/*` (`rtdb-logkeeper` areas, `owned_landing_wire`, `held_worlds_order`), `verification/run.py`; the owned wire: `flight-sql/src/{owned_world.rs,owned_actions.rs,owned_actions/**,owned_family.rs,owned_landing_wire.rs,actions/owned_batch.rs}` and its dispatch in `flight-sql/src/{actions.rs,service.rs,config.rs,lib.rs,v1.rs}`; the owned engine half in `node/src/node/{owned_*,historical_owned_read,hosted_control*,hosted_observation}.rs`, `node/src/node.rs` and `node/src/ordered_index/**`; the owned types in `tx`, `types` and `search`; `server/src/{runtime.rs,config/mod.rs}` owned config | Workspace builds with no `ordered_logkeeper` or `rtdb_logkeeper` symbol, and the cell has no `rtdb_node::Database` use. `rtdb-multi --help` lists no ordered or `logkeeper` subcommand. No source file contains `rtdb.owned.` or `OwnedWorldHost`, and Flight `ListActions` lists only `rtdb.v1.*`, `rtdb.store.v1.*` and `rtdb.admin.v1.*` actions plus the Flight SQL basics. Default-mode tests pass unchanged. | M4 | G' |
| P10 | Tests, docs and infrastructure sweep: rewrite the remaining consensus tests on the writer-driven local cluster, delete docs and benches, Terraform | the test files listed in section 6, `dev/doc/*`, `verification/results/*`, `rust/bench/*`, `aws/terraform/rtdb-cluster/*`, `allium/rtdb-multi.allium`, `AGENTS.md`, `rust/DESIGN-DIVERGENCES.md` | `cargo test -p rtdb-db -p rtdb-server -p rtdb-lineage -p rtdb-journal-logkeeper`. `terraform test`. | P3–P9 | G |
| P11 | Remove the ordered-journal pin after the Classic cell data paths move to the placed application runtime. Native Multi already uses the signed release and the seven-verb contract directly. | `rust/Cargo.toml`, `rust/Cargo.lock`, Classic cell dependency edges | The workspace builds with the current signed Logkeeper release as its only Logkeeper dependency. | M5 | H |
| B1 | Bijection seams and CLI surface (section 8), including `logkeeper_commit`, the cell Terraform switch to `module.rtdb_logkeeper` keepers + repairer, and the two `rtdb.owned` descriptor labels in `hosting_managed_inbox.tf` (lines 63 and 66), which become `rtdb.store.v1.timed-append-v1` and `rtdb.store.v1.Append` (the scope-digest change needs owner confirmation before the Terraform push). Bijection has no `rtdb.owned` code call site, so deleting the surface changes no Bijection Rust and no funded-call semantics. | Bijection files in section 8 | Bijection timed append wire test. Recovery reader binding test. Settlement anchor test. `terraform validate` of the cell runtime. | P9, M4 | after F, F' |

Within each group:
- **A**: P1, P2 and P4 are fully parallel. R1 follows P2, and P3 follows R1. R1 touches only `Stream::id` in `db`, so it runs beside P5.
- **B, C, D**: sequential, because they share `db/src/journal.rs` and `replay.rs`. They can run beside P2–P4.
- **E** needs P2, P3 and P7.
- **F** follows E because it shares `recovery.rs`. Its non-server half (`lineage`, `timed_store.rs`, `flight-sql`) can start after P2 in parallel with B–E if it is split out.
- **The salvage track (S1 → S2 → S3)** runs beside the `db` track through S1.
  S2 needs P6.
  S3 consumes P9's writer-driven application lineage in hosted recovery.
- **The engine-merge track (M1 → M2 → M3 → M4 → M5)**: M1 starts at once. M2 follows the `db` track. M3 is one new file and runs in parallel with E, F and G. M4 ports the cell, adds its directory assignment and connects it to the placed application runtime in `node` and `server`. M5 also deletes the owned wire in `flight-sql`, `node`, `tx`, `types`, `search` and `server`. Its only overlap with other pieces is the deletion of whole files and of owned arms in `flight-sql/src/{actions.rs,service.rs}`, so it runs last on the track.
- **P0 needs** the harness (section 4.14) on Logkeeper `main` together with the writer-driven stack.

Per the owner's rule, format only the changed files. Never run workspace `cargo fmt`.

## 10. Open questions for the owner

None remain. The coordinator decided on 2026-11-29:
- one journal and one engine, with the hosted cell ported onto `MultiServing` (section 4.12);
- `rtdb-logkeeper` is deleted;
- the harness is Logkeeper's (section 4.14);
- recovery chooses the greatest restorable cut, using A8 salvage and portable backups as candidates (section 4.8);
- the owned surface is deleted with no port, because it has no consumer (section 0, A.6).

A1, A8 and H1–H9 go to the Logkeeper spec. If the Logkeeper spec cannot deliver A8, recovery falls back to backups only. Nothing else in this design changes.

## Appendix A. Cell parity inventory (piece M1)

2026-11-29, from RTDB `origin/main` `d05a27ff85`. Scope: every file in `rust/crates/multi/src` (162 files, 85.4k lines) and `rust/crates/multi/tests` (8 files). The appendix covers:
- every cell use of the default engine (`rtdb_node::Database`/`Node`, `rtdb_replication`, `rtdb_storage::log`) and of the two log providers (`rtdb_logkeeper`, `ordered_logkeeper`);
- every cell module that duplicates an engine duty.

Each is mapped to one of three outcomes: a `MultiServing` capability, a cell module that stays, or a deletion.

### A.1 Findings that change section 4.12

1. **The six features are one surface.** Forks, owned search/text, world clock, merged changes and read fences are all parts of the **owned surface**: the `rtdb.owned.*` Flight actions, served through `rtdb_flight_sql::OwnedWorldHost` (`flight-sql/src/owned_world.rs`). The cell implements that trait in `process/owned_worlds.rs` (`PlacedWorldHost`) over held checkpoint worlds (`archive/writable_world/**`). The engine half lives in `node/src/node.rs` (`OwnedForkCut` ~3480, `WorldClockRequest` ~3548, `OwnedWorldFork` ~3560, `NativeSession` ~3689), `node/src/node/{owned_changes*,owned_identities,owned_unique,owned_usage,historical_owned_read,hosted_control*,hosted_observation}.rs`, `node/src/ordered_index/**` and `rtdb_search` (`held_corpus.rs`, `accelerate.rs`). Only the cell serves it in production shape (`flight_owned_worlds` in `server/src/runtime.rs` is the cell's hook). *Correction (2026-11-29):* an earlier draft said that Bijection's native world host (`crates/host/src/native/world/**`, `crates/world/src/owned/**`) calls it. On Bijection `origin/main` it does not: Bijection re-implemented the owned model over `rtdb.store.v1` (section 8), so the surface has no external caller.
2. **Assertion families are missing from the list.** They are the private custody of one protected row's original and all its copies, with a fence that closes the family permanently (`dev/doc/rtdb-assertion-families.md`). They are implemented in the cell's `keys/assertion*/**` and `process/owned_worlds/assertion_families/**` over `rtdb_node::{OriginalAssertionFamilyReader, AssertionFenceStatus, CurrentAssertionFamilyRead, RetiredOriginalFamilySource}`. They are part of the owned surface.
3. **Two different forks exist.** A **deployment fork** (`admin::fork*`, `reference.rs`, `rtdb_replication::ForkEvents`) creates a new deployment from a parent's cut. A **world fork** (`OwnedWorldFork`, `archive/writable_world/fork_pin.rs`) creates a writable world inside one deployment.
4. **Recovered partitions are not a capability.** `rtdb_replication::RecoveredPartition` (`replication/src/blocks.rs:23`) is the default engine's partition state rebuilt from a block checkpoint plus a replica suffix under a `TermFence`. The cell uses it only to replay captured suffixes (`archive/replica_suffix.rs`, `archive/read_world.rs`, `archive/reader/owned_inventory.rs`). Under one engine the same need is met by `find_base` + replay (follower) or by `open_pin` for a past cut. It has no `MultiServing` form and is deleted.
5. **Merged and archived changes do not come from the journal.** `MultiServing` already serves changes from the index's change history (`ChangeHistory`, `db/src/replay.rs:34`; `MultiServing::changes`, `changes_scoped`, `changes_workload_root`). The journal is trimmed behind checkpoints, so a `read_through` cannot serve a cut behind the floor. A cut behind the retained view is read from a pinned checkpoint.
6. **MultiDatabase already has most of the target concepts.** It has:
   - branches: `Op::Fork { child, from, writable, expires_at }`, `Renew`, `Merge`, `DropBranch` (`tx/src/transact.rs`);
   - custody groups: `CreateCustodyGroup`, `RevokeCustodyGroup`, `PlaceCustodyRow`, `LandCustodyBranch`, `CustodyRelease`, `AdmitCustodyResponse`, and the `rtdb.v1` original-family landing;
   - scoped holds, changes, `sql.search`, nearest and ranked IVF;
   - pins and managed or native checkpoints: `pin_checkpoint_at`, `pin_managed_checkpoint`, `transfer_fork`, `restore_managed_checkpoint`, `claim_native_checkpoint_copy`, `native_dependent_custody*`.

   The owned features could have mapped onto these concepts. Because nothing consumes them, they are deleted instead (A.6). `OwnedForkCut`, `HeldTextCorpus` and the overlay machinery are not copied into `MultiServing`.
7. **The spec's M5 list had two mistakes.** `lease.rs` is the member liveness lease (`RenewLease`/`ExpireLease`), which is cell-specific: it stays, and only `reclaim_logkeeper` goes. `store/exact_retirement.rs` is ordered-provider retirement: it is deleted in M5, not edited in M4.

### A.2 Feature inventory

For each feature: where it lives today, its journal-native form under this spec, the files that move or go, and its tests. `T` is the number of in-file unit tests. Integration tests are in `rust/crates/multi/tests`.

| # | Feature | Lives today | Journal-native form in `MultiServing` | Files moved / deleted | Tests |
| --- | --- | --- | --- | --- | --- |
| F1 | **Deployment fork** (latest checkpoint, past block, time after the checkpoint; same-org by reference, cross-org by copy) | cell `admin.rs` (`fork*`, `fork_with_tail`, ~587–950), `reference.rs` + `reference/**`, `archive.rs` (`reference_fork_checkpoint`, `copy_fork_checkpoint`), `replay_broker` (`enroll_fork`, `record_fork_basis`); engine `rtdb_replication::ForkEvents`, `logs::transactions_until`, `rtdb_logkeeper::open_reader/open_writer` | **Deleted, not ported.** No consumer outside the cell's own `rtdb-multi fork` CLI and its tests (A.6). Server Multi's existing `rtdb.admin.v1.ForkDeployment` is a separate, unchanged feature. | Deleted: cell `admin.rs` `fork*` (M4 removes them), `reference.rs`, `reference/{custody.rs,custody/admission.rs,manifest_step.rs}`, the fork half of `archive.rs`, `archive/stage.rs`, the broker's fork duties | deleted with the feature |
| F2 | **World fork** (writable child world over a retained parent cut; retained, overlay, drop, renewal) | cell `archive/writable_world.rs`, `writable_world/fork_pin.rs`, `process/owned_worlds.rs` (`fork_world_checked`, `commit_world_batch`); engine `OwnedWorldFork`, `OwnedForkCut`, `OwnedWorldSection`, `OwnedWorldEffect`, `OwnedRootSection` | **Deleted, not ported.** The only consumer was the owned wire (A.6). | Deleted: `archive/writable_world.rs`, `writable_world/fork_pin.rs`, `process/owned_worlds.rs` | deleted with the feature |
| F3 | **World clock** (`Retained`, `Held { start }`, `Proposal`; clock slots; decision clock) | engine `WorldClockRequest`, `rtdb_types::WorldClockMode`, `rtdb_tx::OwnedClockSlot`, `DecisionClock`/`CertifiedDecisionClock`; cell `archive/writable_world{,/held}.rs` (`ClockCut`), `receiver_clock.rs` (directory-published decision clock) | **Deleted, not ported** (no `BranchClock`, no `SetClock`). The only consumer was the owned wire. The directory-published decision clock (`receiver_clock.rs`) stays, because `MultiDatabase`'s funded appointments use it (A.6). | `receiver_clock.rs` is ported (M4) as the `DecisionClock`. Deleted: `archive/writable_world/held.rs` | deleted with the feature |
| F4 | **Proposal settlement** (a world lands into Root under capacity and uniqueness checks and witnesses) | engine `OwnedWorldWitness`, `OwnedWorldObservations`, `OwnedRootSection.checks`, `rtdb_tx::HostedControlWrite`, `WorldConstraintArchive` (implemented by cell `held.rs` `WorldArchive`) | **Deleted, not ported** (no `Merge.checks`). The only consumer was the owned wire (A.6). | Deleted: `held.rs` `WorldArchive` | deleted with the feature |
| F5 | **Owned reads on a held world** (range, count, measure, identity pages, path columns, versions, shared-column census) | engine `range_owned_cut`, `count_owned_cut`, `measure_owned_cut`, `stable_owned_path_columns`, `path_columns_at_cut`, `OwnedIdentityPageOutput`, `archived_versions_at_cut`, `archived_path_touch_at_cut` (`node/src/ordered_index/**`, `node/src/node/owned_identities.rs`); cell `archive/writable_world/{held,held_overlay_merge,held_shared_columns}.rs` | **Deleted, not ported.** The only consumer was the owned wire. `rtdb.v1.Query` on `MultiServing` is unchanged (A.6). | Deleted: `held.rs`, `held_overlay_merge.rs`, `held_shared_columns.rs`, `journal/owned_read.rs`, `journal/read_selection.rs` | deleted with the feature |
| F6 | **Owned search and text** (ranked search, nearest, held text corpus, text shadows, declared search paths) | engine `rtdb_search::{OwnedSearchBatch, HeldTextCorpus, TextShadows, owned_text_column, owned_search_analyzer, rank_owned_overlay_batch, nearest::{HeldVectorOverlay, owned_nearest_batch}}`; cell `held.rs`, `held_projection.rs` | **Deleted, not ported.** The only consumer was the owned wire. `MultiServing`'s existing search, nearest and ranked IVF are unchanged (A.6). | Deleted: `held_projection.rs`; `rtdb_search` held corpus (section 6) | deleted with the feature; the pgwire search-path test stays |
| F7 | **Merged and archived changes at a cut** (Root plus world relations, after/through edges, reverse) | engine `OwnedMergedChanges`, `OwnedChangeEdge`, `ChangeEdgeOrder`, `archived_changes_at_cut`, `OWNED_MERGED_CHANGE_RELATIONS` (`node/src/node/owned_changes{,/group}.rs`); cell `held.rs`, `process/owned_worlds.rs` | **Deleted, not ported.** The only consumer was the owned wire. `MultiServing::changes` is unchanged (A.6). | none beyond `held.rs` | deleted with the feature |
| F8 | **Read fences** (linearizable read, deposed holder refused, active-call and transaction-custody holds, hosted source receipt, applied read floor) | engine `rtdb_node::ReadFence` (`node.rs:73`: `confirm`, `archive_history`, `hold_active_call`, `hold_transaction_custody`, `confirm_hosted`), `AppliedReadFloor`, `ReplicaReadIndex`/`ProtectedReadIndex` (`resources.rs:19,37`), `rtdb_replication::TermFence`; cell `process.rs` `FenceSlot`, `logs.rs` `LogletReadIndex`/`OrderedReadIndex`, `journal/log.rs` | `confirm` on the writer: before reading, and between commit groups so no append of its own is in flight, `head()` must equal the writer's own last committed LSN (and its lease must hold), otherwise `NOT_HELD`. The fence runs first because a follower must apply the head before it reads; the writer's state then gains only its own acknowledged commits. On a follower: wait until `applied >= head()`. `hold_active_call` and `hold_transaction_custody` are `WritePipeline` admission under the seal. `confirm_hosted` and `AppliedReadFloor` serve only the owned wire and are deleted, not ported (A.6). The `ReplicaReadIndex` protection is `retained_view` + `Hold`. `TermFence` is replaced by seal + `Lease` order and deleted. | new `node/src/multi_serving/read_fence.rs`. Ported: `process.rs`. Deleted: `logs.rs`, `journal/log.rs` | cell.rs `a_deposed_holder_refuses_a_linearizable_read_instead_of_serving_it_stale`, `a_linearizable_subscriber_refuses_to_pin_a_basis_after_its_ensemble_is_sealed`, `a_partitioned_holder_cannot_commit_once_another_member_takes_over`, `the_hosted_source_barrier_refuses_a_missing_directory_checkpoint`, `a_frozen_checkpoint_confirms_only_await_tokens_it_covers` |
| F9 | **Recovered partitions** | engine `rtdb_replication::RecoveredPartition`; cell `archive/replica_suffix.rs`, `archive/read_world.rs`, `archive/reader/owned_inventory.rs` | **None needed.** Replay is `find_base` + replay (`MultiFollower`, `replay_follower`). A past cut is `open_pin`. A restored cut is `restore_managed_checkpoint` / `install_portable_backup`. | Deleted: `replica_suffix.rs`, `replica_artifact.rs`, `read_world.rs`, `reader.rs`, `reader/owned_inventory.rs`, `table_history.rs` | `replica_suffix.rs` T6, `read_world.rs` T1, `owned_inventory.rs` T1; cell.rs `a_recovering_subscriber_keeps_its_suffix_through_a_concurrent_trim` (rewritten as a follower re-base after trim, P6) |
| F10 | **Assertion families** (family vault, fences, native and root landings, response release holds, transfer, world-rank transfer, retired-Original reads, assertion deadlines) | engine `node/src/node/hosted_control{,/retired_original}.rs`, `hosted_observation.rs`, `serving/custody_release*`; cell `keys/assertion*/**`, `process/owned_worlds/assertion_families/**`, `family_custody.rs` | **Deleted, not ported** (no `deny_after`, no retired-Original reads). The only consumer was the owned wire. `rtdb.v1`'s existing custody groups are unchanged (A.6). | Deleted: every `keys/assertion*` file including `keys/assertion/family/managed.rs` (`ManagedFamilyTransfer` has no caller), `keys/occurrence.rs`, `keys/s3/{assertion_deadline,assertion_family}.rs`, `process/owned_worlds/assertion_families/**`, `family_custody.rs` | deleted with the feature |
| F11 | **Checkpoint capture, stage, restore and the archive service** (`capture`, `stage-checkpoint`, `read-checkpoint-stage`, `restore`; `recovery.rs` authenticated archive access) | cell `archive.rs`, `archive/{stage,retirement,inventory_identity,replay_handoff}.rs`, `recovery.rs`, `keys/archive{,/revocations}.rs`, `keys/s3/captures.rs`, `checkpoint_copy_budget.rs` | `portable_backup` / `install_portable_backup` (`rtdb multi-backup`), managed and native checkpoints, `HistoryArchive` for proofs, and salvage (S1–S3) for quorum loss. The reaper uses these. | Deleted (default-engine pack and block-catalog format) | `archive.rs` T18, `retirement.rs` T6, `recovery.rs` T7, `keys/archive.rs` T3, `revocations.rs` T3; cell.rs `a_checkpoint_capture_keeps_its_cut_and_archives_only_sealed_objects`, `parked_checkpoint_keeps_serving_and_recapturing_after_original_packs_go_away`, `restoring_the_current_archive_preserves_the_ordered_tail_and_authority`, `cold_snapshot_refuses_a_mismatched_recovery_manifest`, `a_held_reader_keeps_its_captured_cut_without_registering_it`, `the_local_reaper_retires_an_original_l0_pack_under_verified_archive_custody`, `s3_a_checkpoint_restore_resumes_after_fencing_and_sealing` (rewritten on portable backup) |
| F12 | **Placed receipts** (exact attempt outcomes through checkpoints, idempotency) | engine `PlacedReceiptCodec`, `AwaitAuthority`, `ClosedEpochRecovery`; cell `logs.rs` `DeploymentReceipts` | MultiDatabase transaction receipts with idempotent retry (G4) and dedup in the checkpoint (G5) | Deleted with `logs.rs` | cell.rs `placed_attempt_outcomes_keep_their_exact_identity_through_a_checkpoint`, `a_transaction_retried_with_its_idempotency_key_commits_once`, `a_lost_commit_reply_replays_on_the_replacement_with_one_effect` (kept, run on `MultiServing`) |
| F13 | **SQL erasure** (`stage-sql-erasure`, exact-head rotation, drain evidence) | cell `journal/hosted/erasure/**`, `replay_broker` (`project_erasure_origins`, `erasure_subject`, `SqlErasureSource`) | `Op::Erase` + the rotation clean fold (`db/src/multi/rotation.rs`) + `retirement.rs`. M3 must confirm that rotation covers the exact-head and drain guarantees. If it does not, that is a gap to report in M3, not to hide. | Deleted: `journal/hosted/erasure/**`. The `stage-sql-erasure` CLI is dropped. | `erasure/tests.rs` T10; s3.rs `ordered_index_erasure_retires_the_old_hosted_provider_generation` (provider, deleted) |
| F14 | **Worker compaction relay** | engine `CompactionRelay`; cell `relay.rs` (`AdoptCompactionOutputs`) | None. MultiDatabase maintenance (ranked schedule, checkpoints) runs in the assigned writer, or in the parked-maintenance writer (section 4.12). | Deleted: `relay.rs` | cell.rs `a_compaction_worker_compacts_a_deployment_its_holder_does_not` (deleted) |
| F15 | **Scan fragments** (`RefineKeyForLargeDeployments`) | cell `fragments.rs` via `NodeOptions.scan_fragmenter` | **Gap A.3.3** (deliberately not ported). Large-deployment reads spread over followers chosen by read width. | Deleted: `fragments.rs` | cell.rs `a_large_deployments_scans_read_as_fragments_on_the_nodes_their_slices_rank_first_on`, `a_fragment_whose_reader_does_not_answer_is_read_by_the_coordinator`, `fragment_requires_the_opened_residence_and_replica_epoch` (deleted) |
| F16 | **Classic migration** (classic captures projected into branches; classic flight ingress) | cell `archive/reader/classic_migration/**`, `recovery/classic_*`, `classic_flight.rs`; `db/src/multi/classic_migration.rs` on the destination side | None. Once the cell hosts only `MultiServing`, no default-engine cell deployment remains to migrate (hard cutover, section 0). `db/src/multi/classic_migration.rs` serves server Multi's classic import and is out of scope here. | Deleted: the 8 `classic_migration` files, the 5 `recovery/classic_*` files, `classic_flight.rs` | `classic_migration/{application,points,projection,receipt_policy}.rs` T6, `classic_world.rs` T1, `classic_destination.rs` T1 |
| F17 | **Read replicas and subscriptions** (log-fed replicas, read width) | cell `agent.rs` (subscribe), `read_width.rs`, `deployment.rs` (replica ranking) | `MultiServing::assign_follower`, `MultiFollower`, `retained_view`, `check_delivery` | `agent.rs` ported; `read_width.rs` kept | cell.rs `a_read_only_session_is_served_by_a_log_fed_replica`, `read_only_sessions_spread_across_the_deployments_read_width`, `the_controller_widens_for_read_sessions_and_retires_replicas_when_they_leave`, `idle_holdings_follow_the_shared_feed_without_reconcile_point_reads` |
| F18 | **Load and trace signals** (largest-tail rebalancing; residence trace) | cell `load.rs` (tail bytes from the log), `residence_trace.rs` (decoded from `ReplicaEnvelope`) | Tail = journal bytes after the replay base (`head - base.through`, a new `MultiServing` accessor). The trace decodes RTDB journal records. | `load.rs` ported. `residence_trace.rs` deleted and re-derived inside `agent.rs` if still wanted. | cell.rs `resource_rebalancing_moves_the_largest_tail_toward_an_eligible_node`, `a_node_over_its_tail_budget_flushes_its_largest_tail_first` |

**Duplicated engine duties.** These are deleted, and the replacement already exists:

| Duty | Cell files | MultiDatabase mechanism |
| --- | --- | --- |
| Writer epoch and fencing | `agent.rs` holder-epoch writer, `store.rs` `FencedStore` (directory check per put), `journal.rs` `WriterAdmission`, `keys/journal*.rs` | `seal(epoch)` + `Lease`/`WriterRelease` (section 4.2). `rtdb_store::WriterObjects` names objects per epoch, and only committed records reference objects. |
| Checkpoint publication, flush and trim | `agent.rs` `flush_and_adopt`, `publish_checkpoint`, `publish_and_trim`, `bound_tails`; `hosted_recovery.rs`; `replica_retention.rs` | `Checkpoint` + `trim` under the trim rule (sections 4.3–4.4) |
| Checkpoint retention and copy budget | `checkpoint_retention.rs`, `checkpoint_copy_budget.rs`, `archive/retirement.rs`, `catalog_readers.rs`, `catalog_reader_admission.rs` | checkpoints + `Reachability`, `store_floor.rs`, `db/src/multi/retirement.rs`, `claim_native_checkpoint_copy` |
| Journal and family custody | `journal/custody{,/local,/member_declaration}.rs`, `journal/hosted/custody_work.rs`, `family_custody.rs`, `recovery_holds.rs` | `Hold`/`Unhold`, `Pin`/`Unpin`, native checkpoint and dependent custody |
| Prefix retirement | `journal/prefix_retirement.rs`, `journal/hosted/prefix_retirement.rs` | epoch-scoped `WriterObjects` + trim |
| Retention decisions and reclamation | `journal/retention_decision.rs`, `journal/hosted/{retention,reclamation}.rs`, `reclamation_decision.rs`, `store/{exact_retirement{,/tombstones},replay_retirement{,/hosted},publication_retirement}.rs`, `ordered_index_storage.rs` | `store_floor.rs`, `retirement.rs`, `Reachability` |
| Owned and selected reads | `journal/owned_read.rs`, `journal/read_selection.rs`, `journal/replay_cursor.rs` | `retained_view` + `Pin`/`Hold`, `MultiFollower` |
| Default-engine storage format | `packing.rs`, `packing/extent.rs`, `logs/units.rs`, `key_enrollment.rs`, `journal/hosted/{storage,storage/snapshot,discovery}.rs` | `rtdb_index::branches` storage, owned by the engine |

### A.3 Gaps and proposed designs

Each gap below is a cell feature with no journal-native form today. The design follows the standard in section 0: map onto an existing MultiDatabase concept, add the fewest new fields, and keep one model.

**A.3.1 World clocks and Proposal checks (F3, F4): dropped.** The proposed `BranchClock`, `Op::SetClock` and `Merge.checks` had only the owned wire as a consumer, so they are not built (A.6).

**A.3.2 Assertion families on custody groups (F10): dropped.** The proposed `CustodyRelease.deny_after` and retired-Original family reads had only the owned wire as a consumer, so they are not built. The cell's family vault records (`keys/s3/assertion_*`) are deleted, and the cell keeps only deployment keys.

**A.3.3 Scan fragments (F15).** No `MultiServing` hook exists, and none is proposed. Fragments split a scan by trie prefix across cell readers. That is a default-engine layout optimisation, and branch storage has no trie prefixes. Large deployments scale reads through followers (`assign_follower`, read width). If a benchmark later shows a single-follower scan bound, the design would be a `MultiServing` query option that splits by branch-index key range over followers. That is not part of this plan.

**A.3.4 Deployment fork after the base (F1): dropped.** The cell's deployment fork has no consumer outside its own CLI and tests, so it is deleted and `fork_export`/`restore_fork` are not built (A.6).

**A.3.5 Owned wire surface: deleted (2026-11-29).** Bijection no longer calls `rtdb.owned` (section 8), and no RTDB component does. The wire is deleted with no port, no adapter and no `rtdb.v1` replacement. A.6 records the consumer check.

**A.3.6 Replay broker re-basing (M4).** The broker stays (section 4.12), but today its payload model is default-engine:
- `rtdb_storage::log` replica payloads;
- `ordered_logkeeper::ordered::Placement` in `replay_broker/domain.rs`;
- `rtdb_logkeeper` certified ranges in `staging.rs` and `transfer.rs`;
- fork events and erasure origins.

Under one engine, its read-tier replay reads the deployment stream (`read_through` + `HistoryInclusion`). Its fork duties are deleted with F1, and its erasure duties go to F13. M4 rewrites `replay_broker.rs` and `replay_broker/{domain,staging,transfer}.rs` on these terms. `replay_broker/fork_resolution.rs` reconciles deployment forks only, so it and its Verus area `fork_custody` are deleted with F1.

### A.4 Tests

- `tests/ordered_journal.rs` (12 tests): deleted (provider).
- `tests/cell.rs` (112 tests): rewritten on H1 (Logkeeper's local writer-driven cluster). The cases that test deleted behaviour are deleted:
  - logkeeper placement, drain and decommission: `a_drained_logkeeper_is_balanced_off_released_and_decommissioned_while_its_deployment_keeps_serving`, `a_draining_logkeeper_keeps_its_lease_and_its_deployments_leave_it_at_their_next_claim`, `an_evacuated_logkeeper_is_decommissioned_only_once_no_deployment_retains_its_journal`, `a_journal_placement_moves_a_held_deployment_onto_the_named_journals_and_keeps_its_history`, `a_new_holder_moves_a_degraded_stream_to_live_logkeepers`, `deletion_drops_a_recorded_copy_outside_the_current_ensemble`, `acceptance_audit_matches_one_exact_entry_after_quorum_recovery`;
  - log trim and replacement: `a_stream_is_trimmed_below_its_last_published_block_and_still_recovers`, `journal_replacement_keeps_acknowledged_history_after_interrupted_trim` (covered by P6/P7 tests);
  - packs, compaction and fragments: `a_small_flush_writes_one_pack_and_its_catalog`, `a_compaction_worker_compacts_a_deployment_its_holder_does_not`, the three fragment tests (F15);
  - the archive tests in F11, which are rewritten on portable backup where the behaviour survives (restore, cold snapshot mismatch) and deleted where it is pack-specific.
- `tests/s3.rs` (9 tests): `a_flush_recovers_a_pack_whose_s3_completion_reply_was_lost`, `a_holder_paused_at_a_pack_upload_cannot_replace_its_successors_block`, `the_hosted_reaper_retires_only_the_archived_version_of_an_original_replay_pack`, `the_hosted_reaper_tombstones_an_original_replay_pack_in_an_enrolled_bucket` and `ordered_index_erasure_retires_the_old_hosted_provider_generation` are deleted (pack format or provider). The other four are rewritten.
- `tests/chaos.rs`, `flight_gateway.rs`, `footprint.rs`, `load.rs`, `common/mod.rs`: rewritten on H1. `common/mod.rs` drops `rtdb_logkeeper::ServerOptions` and `SearchFileFormat`.
- Unit tests go with their files (A.5). The owned-surface tests (F1–F7, F10, the `flight-sql/src/owned_actions/*_tests.rs` files, the owned case in `tests/flight_gateway.rs` and the five F1 fork cases in `tests/cell.rs` plus the fork case in `tests/s3.rs`) are deleted with their features and not rewritten. They guard only deleted behaviour. The F8 read-fence cases are kept and ported in M3. Bijection's owned conformance suite (`crates/world/src/owned/conformance/**`) runs over Bijection's own store and is unaffected.

### A.5 Exact cell file lists

All paths are under `rust/crates/multi/src`. The 162 files split into three lists:
- **delete**: 122 files;
- **port**: 24 files, edited in M4;
- **keep**: 16 files, unchanged.

**Delete (M5, after M3 and M4):**

```text
admin/decommission.rs admin/journals.rs admin/release.rs
archive.rs archive/inventory_identity.rs archive/read_world.rs archive/reader.rs
archive/reader/classic_migration.rs archive/reader/classic_migration/application.rs
archive/reader/classic_migration/application/provider.rs archive/reader/classic_migration/layout.rs
archive/reader/classic_migration/outcomes.rs archive/reader/classic_migration/points.rs
archive/reader/classic_migration/projection.rs archive/reader/classic_migration/receipt_policy.rs
archive/reader/owned_inventory.rs archive/replay_handoff.rs archive/replica_artifact.rs
archive/replica_suffix.rs archive/retirement.rs archive/stage.rs archive/table_history.rs
archive/writable_world.rs archive/writable_world/fork_pin.rs archive/writable_world/held.rs
archive/writable_world/held_overlay_merge.rs archive/writable_world/held_projection.rs
archive/writable_world/held_shared_columns.rs
catalog_reader_admission.rs catalog_readers.rs checkpoint_copy_budget.rs checkpoint_retention.rs
classic_flight.rs directory_bypass.rs family_custody.rs fragments.rs hosted_recovery.rs
journal.rs journal/adapter_command.rs journal/append_selection.rs journal/cell.rs journal/custody.rs
journal/custody/local.rs journal/custody/member_declaration.rs journal/hosted.rs
journal/hosted/custodian.rs journal/hosted/custody_work.rs journal/hosted/discovery.rs
journal/hosted/erasure.rs journal/hosted/erasure/decision.rs journal/hosted/erasure/drain.rs
journal/hosted/erasure/evidence.rs journal/hosted/erasure/installed.rs journal/hosted/erasure/tests.rs
journal/hosted/prefix_retirement.rs journal/hosted/reclamation.rs journal/hosted/retention.rs
journal/hosted/storage.rs journal/hosted/storage/snapshot.rs journal/log.rs journal/owned_read.rs
journal/prefix_retirement.rs journal/read_selection.rs journal/replay_cursor.rs journal/retention_decision.rs
key_enrollment.rs keys/archive.rs keys/archive/revocations.rs
keys/assertion.rs keys/assertion/family.rs keys/assertion/family/native_landing.rs
keys/assertion/family/release.rs keys/assertion/family/root_landing.rs keys/assertion/family/transfer.rs
keys/assertion/family/managed.rs keys/assertion/family/world_rank_transfer.rs keys/assertion/family/world_rank_transfer/landed.rs
keys/assertion/family/world_rank_transfer/wire.rs keys/assertion/issuer.rs
keys/assertion_deadline.rs keys/assertion_deadline/local.rs keys/assertion_deadline/vault.rs
keys/assertion_deadline/vault/tests.rs keys/journal.rs keys/journal_identity.rs keys/occurrence.rs
keys/s3/assertion_deadline.rs keys/s3/assertion_family.rs keys/s3/captures.rs
logs.rs logs/units.rs ordered_admin.rs ordered_index_storage.rs packing.rs packing/extent.rs
process/owned_worlds.rs process/owned_worlds/assertion_families.rs
process/owned_worlds/assertion_families/inherited_rank.rs process/owned_worlds/assertion_families/release.rs
process/owned_worlds/assertion_families/retired.rs process/owned_worlds/assertion_families/retired_world_rank.rs
reclamation_decision.rs recovery.rs recovery/classic_destination.rs recovery/classic_destination/relay.rs
recovery/classic_flight.rs recovery/classic_provider.rs recovery/classic_world.rs recovery_holds.rs
reference.rs reference/custody.rs reference/custody/admission.rs reference/manifest_step.rs
relay.rs replica_retention.rs replay_broker/fork_resolution.rs residence_trace.rs
store/exact_retirement.rs store/exact_retirement/tombstones.rs store/publication_retirement.rs
store/replay_retirement.rs store/replay_retirement/hosted.rs
```

Also deleted: `rust/crates/multi/tests/ordered_journal.rs`, the A.4 test cases, and these `Cargo.toml` dependencies of `rtdb-multi`: `rtdb-logkeeper`, `ordered-logkeeper`, `rtdb-replication`, `rtdb-maintenance` (used only by `archive/table_history.rs` and `store.rs` pack retirement). `rtdb-storage` stays for object stores and sealing.

**Port (M4, edited in place):**

The cell process opens the placed application through `ServerDriver::open_placed_application` in `server/src/runtime.rs`. The cell agent uses `Node::attach_multi` in `node/src/node.rs` to attach the selected `MultiServing` residence to the placed catalog. The directory supplies the placement and the cell retains its lease lifecycle.

| File | What changes |
| --- | --- |
| `agent.rs` | Inlines `pressure_candidate` from the deleted `directory_bypass.rs`, whose other predicates exist only for installed names. Open, await leadership, subscribe and snapshot go onto `MultiServing` + `DirectoryAssignment`. Deleted: `activate_ordered`, `subscribe_ordered_fresh`, `await_ordered_cut`, `reconcile_ordered`, `flush_and_adopt`, `publish_checkpoint`, `publish_and_trim`, `bound_tails`, `reconcile_compaction`, `pin_suffix_at`, and logkeeper range certification. Kept: claim, park, residency, pressure, activation limits, quarantine and `Handler`. |
| `agent/writer_handoff.rs` | The audience writer handoff becomes `WriterRelease` by the old holder and `seal` by the new one (section 4.12) |
| `process.rs` | `start_node` builds `MultiServing` (no `Node`, `FenceSlot`, `HolderRelay` or `LogkeeperLogFactory`) and serves `rtdb.v1` through it. No `owned_world_host` is wired. Deleted: `start_logkeeper`, `RunningLogkeeper`, `LogkeeperSettings`. |
| `process/standalone.rs` | Uses the default local log for non-Multi work, or three loopback keepers (section 4.13). No embedded logkeeper. |
| `admin.rs` | Deleted: `fork*` and its helpers (F1), `audit`, `audit_acceptance_quorum`, `flush_checkpoint`, and the logkeeper copy/retire calls in disposal and `prepare_cell_move`. |
| `deployment.rs` | Keeps `CellStorage`, namespaces and replica ranking. `DatabaseConfig` becomes MultiDatabase options. Deleted: `LogkeeperLogConfig`, `select_logkeepers`, `ensemble_servers`, `journal_endpoint`, `write_quorum`. |
| `install.rs` | Install binds and commissions the stream in the cell root stream. Deleted: the `with_installed_cell` branch. |
| `capability.rs` | The attachment is the `MultiServing` attachment. Deleted: the ordered placement grant. |
| `control.rs` | Deleted: the `OrderedActivation`, `OrderedPredecessor`, `EnrollInstalledFork` and `SqlErasureStaged` variants |
| `gateway.rs` | Deleted: `route_ordered*`, `ordered_placement`, installed routes. Absorbs `GatewayRoutes` lookup from `journal/hosted.rs` if still needed. |
| `flight_gateway.rs` | Deleted: the ordered enrollment cookie field |
| `store.rs` | Keeps `GarbageStore`, the reaper and `ScopedWriter`, adapted to `rtdb_store::ObjectStore`. The reaper's pack/block reachability becomes `Reachability`. Deleted: `FencedStore`, `CellStoreFactory`'s `RemoteStorageFactory` impl, `DirectoryPublications` slot sealing. |
| `lease.rs` | Deleted: `reclaim_logkeeper` (`MemberRole::Logkeeper`). The member lease stays. |
| `keys.rs`, `keys/unit.rs`, `keys/s3.rs` | Deployment keys stay. Deleted: assertion, journal-payload and capture hooks, and the ordered `Placement` scope. |
| `load.rs` | The tail metric comes from the new `MultiServing` tail accessor (F18) |
| `receiver_clock.rs` | Publishes the certified decision clock that `MultiDatabase`'s funding and appointment commands read, wired as `MultiServing`'s `DecisionClock` |
| `replay_broker.rs`, `replay_broker/{domain,staging,transfer}.rs` | Re-based per A.3.6 |
| `main.rs`, `lib.rs` | Deleted subcommands: `ordered-journal`, `initialize-ordered-journal`, `ordered-route`, `ordered-reserve-repair`, `ordered-seal-repair`, `ordered-install-repair`, `ordered-enroll`, `ordered-withdraw`, `ordered-dispose-worker`, `ordered-dispose-expired-worker`, `ordered-archive-identity`, `prepare-ordered-deployment`, `logkeeper`, `decommission-logkeeper`, `release-journal-copy`, `place-journals`, `bind-journal-inventory`, `audit-log`, `audit`, `audit-acceptance`, `fork`, `custodian`, `custody-enroll-installed-fork`, `stage-sql-erasure`, `capture`, `stage-checkpoint`, `read-checkpoint-stage`, `restore`. Deleted flags: `--installed-journals`, `--installed-cell`, `--journal-balance`, `--journals`. `lib.rs` drops the deleted modules. |

**Keep (unchanged):**

```text
admin/cell_attempts.rs admin/holder.rs admin/holder_handoff.rs agent/writer_handoff_decision.rs
cell_attempt.rs cells.rs cells/dynamo.rs hold_release.rs keys/delivery.rs keys/dynamo.rs
keys/s3/units.rs member_probe.rs read_width.rs replay_admission.rs
replay_deadline.rs session.rs
```

`session.rs` relies on `rtdb_node::{NOT_HELD, REPLICA_BEHIND, IDEMPOTENCY_KEY_PARAMETER}`, and `MultiServing` must keep their meaning.

**Verus areas that follow the deleted files** (`verification/verus/<area>`, removed in M5 together with their `verification/run.py` entries):
- `catalog_cut`, `catalog_reader_admission`, `checkpoint_copy_budget`, `checkpoint_metadata`, `erasure_commit`, `exact_reclamation`, `held_world_fork_pin`;
- `installed_append_binding`, `installed_custodian_retention`, `installed_directory_bypass`, `installed_owned_read`, `installed_read_selection`;
- `journal_custody`, `key_enrollment`, `ordered_recovery_cursor`, `owned_archive_files`, `pack_extent`;
- `reference_manifest`, `reference_read_admission`, `replica_trim`, `serving_prefix_retirement`, `serving_replay_handoff`, `survivor_checkpoint`, `temporal_admission`.

`installed_adapter` keeps only `admin/holder_handoff.rs` and drops `journal/adapter_command.rs`. `fork_custody` (deployment-fork reconciliation, F1) goes too. These areas stay: `audience_writer_handoff`, `cell_transfer_attempt`, `member_probe`, `receiver_clock`, `replay_admission`, `replay_deadline`. `verification/lean/JournalCustody.lean` models the deleted `admin/{decommission,release}.rs` and goes too. `verification/multi/**` goes as in section 6.

### A.6 Owned surface: consumer check and deletion

2026-11-29, from RTDB `main` `0841adfa4a` and Bijection `origin/main` `20144e4e9ab`. An earlier revision of this appendix mapped all 173 `rtdb.owned` actions onto `rtdb.v1` and proposed ten wire gaps (W1–W10). That work showed the surface has no consumer, so the mapping and every gap are withdrawn.

**Method.** For each candidate, look for a consumer outside the owned wire in four places:
- Bijection (any code, including its `rtdb.store.v1` client);
- RTDB's own server and cell;
- tests that guard a real guarantee (G1–G7) rather than the feature itself;
- the funded-call path.

A feature is kept only if one exists.

| Candidate | Consumer outside the owned wire | Outcome |
| --- | --- | --- |
| The `rtdb.owned` wire: 173 actions and 40 metadata keys (`flight-sql/src/owned_*`) | none. Bijection stopped calling it on 2026-11-26 (`17bf8c823a3`). The cell's `PlacedWorldHost` is its only server, and no RTDB component sends it. | **deleted** |
| The owned engine half on `rtdb_node::Node` (`owned_*`, `hosted_control*`, `hosted_observation`, `historical_owned_read`, `ordered_index` owned reads, `rtdb_search` held corpus, `TxOp::Owned*`) | only the owned wire | **deleted** |
| Hosted decisions and hosted controls (`flightSql.hostedControls`) | only the owned wire | **deleted** |
| Owned funded clock offers (`OfferFundedMutationClock.v1`, `OfferClockSlot.v2`) | none. Bijection's funded path uses the `rtdb.store.v1` timed append (`crates/rtdb/src/store_v1/timed_append.rs`). RTDB's own funded offers are `rtdb.v1.OfferDecisionClock` and the funded appointment verbs, which exist already. | **deleted**, with no new feature |
| World forks, world clocks, Proposal settlement (F2–F4) | none | **deleted**. `BranchClock`, `SetClock` and `Merge.checks` are not built. |
| Owned reads, search, text and changes on held worlds (F5–F7) | none. `rtdb.v1` `Query` and `Changes` on `MultiServing` are unchanged. | **deleted** |
| Assertion families (F10), including `keys/assertion/family/managed.rs` | none. `ManagedFamilyTransfer` is only re-exported from `keys.rs`. | **deleted**. `deny_after` and retired-Original reads are not built. |
| `rtdb.v1` custody groups, `rtdb.custody.v1.Release`, `OriginalFamilyLanding`, `ManagedOriginalFamilyReadback` | existing `rtdb.v1` features, not part of the owned wire | unchanged. No rename and no additions. |
| The cell's deployment fork (F1: `admin::fork*`, `reference/**`, `replay_broker/fork_resolution.rs`, `rtdb-multi fork`) | only its own CLI and tests. Bijection vendors `rtdb.admin.v1.proto` but never sends `ForkDeployment`. | **deleted**. Fork-after-base (former A.3.4) and `rtdb.v1.ForkDeployment` (former W9) are not built. |
| Server Multi's `rtdb.admin.v1.ForkDeployment` (`flight-sql/src/admin.rs`, managed transfer on `MultiDatabase`) | `rtdb admin fork` (`server/src/cli/admin.rs`). Not an owned feature. | unchanged, outside this decision |
| Read fences (F8) | the generic Flight service (`service.rs:646,1006` `hold_active_call`), the cell sessions (`session.rs`), and the G2 cell tests | **kept**: piece M3. `confirm_hosted` and `AppliedReadFloor` are owned-only and deleted. |
| The cell's decision clock (`receiver_clock.rs`) | `MultiDatabase` funding and appointment commands (`db/src/multi/pipeline.rs:53,271,279`) on the funded-call path | **kept**: M4 port |
| Read replicas, placed receipts, load signals (F12, F17, F18) | cell gateways and the controller | **kept**: M4 port (unchanged plan) |

**Lines removed.** The code deleted with no port, measured on `0841adfa4a`:
- **The owned wire and its engine half outside the cell: 16,712 lines.**
  - `flight-sql` owned files: 12,063 lines.
  - `node/src/node` owned files: 4,120 lines.
  - `search/src/held_corpus.rs`: 529 lines.
  - Not yet measured, and confirmed at deletion: the owned types in `node.rs`, `ordered_index`, `tx` and `types`.
- **Cell features that the previous revision would have ported: 19,954 lines.** All are now in the A.5 delete list.
  - `process/owned_worlds/**`: 2,169 lines.
  - `archive/writable_world/**`: 6,167 lines.
  - `keys/assertion*/**` and `family_custody.rs`: 10,147 lines.
  - `reference/**` and `replay_broker/fork_resolution.rs`: 1,471 lines.

The two groups total about 36.7k lines that are deleted and never replaced.
