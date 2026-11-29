# RTDB Multi on the writer-driven journal

2026-11-29. Design spec, branch `writer-driven-spec`, from RTDB `origin/main` `b4375da8d8`.
Status: proposed. No code changes yet.

This document says how RTDB Multi runs on Logkeeper's writer-driven stream journal. RTDB owns every feature the journal no longer provides.

## 0. Decisions in force

| Decision | Consequence here |
| --- | --- |
| Hard cutover. Logkeeper never ran in production. | No migration, compatibility reader, version ladder or second backend. The consensus keeper, `logkeeper-consensus://` and every consensus-only call leave RTDB. |
| Modes | The default Kafka/XTDB mode and the `kafka` crate are untouched. Only Multi mode changes. |
| Design standard | The ideal design, judged on simplicity, speed, minimal surface, modularity and consistent names. Implementation effort does not decide. |
| Logkeeper surface | Seven verbs (`create`, `seal`, `append`, `read`, `head`, `trim`, `delete`) plus signed history (Logkeeper `verification/target-journal.md`). The journal knows no checkpoints, pins, keys, holds or principals. |
| Signed history | Chained authority. A head is valid when a majority of the stream's own ensemble at that position signs it. Ensemble changes and writer epochs are in-stream authority records. Verification walks from a genesis trust anchor. RTDB configures one opaque `JournalTrustAnchor` and leaves every signature check to Logkeeper. |

References:
- Logkeeper `verification/target-journal.md`, `writer-driven-authenticated.md` (its RTDB inventory table) and `writer-driven-repair.md`.
- Logkeeper `writer-driven-endgame.md`, which is being written in parallel. Section 2.2 lists what this spec requires from it.

## 1. Summary

**One idea.** Every concept the consensus keeper held for RTDB becomes either an RTDB record in the database's own stream or a check RTDB makes from that stream's records. The journal sequences bytes, fences writers and signs prefixes. Nothing else.

**Streams.** Each database incarnation keeps one stream, and each activated database has one control stream. Logkeeper stream IDs are content-addressed: `StreamId = H(genesis)`, computable client-side (`journal_history::stream_id`), and `create(genesis)` is idempotent. Logkeeper registers no names, so RTDB derives no stream IDs. It uses **record-then-create**: build a genesis with a fresh nonce, record the mapping, then `create(genesis)`. This leaves no orphans and needs no reclamation. The **root stream**, whose ID sits in the RTDB binding beside the `JournalTrustAnchor`, records every `StreamBinding { key → StreamId }`, and the first binding for a key wins. Keys are incarnations, control streams, recovery successors and forks. The binding records also resolve creation races. Activation's publication-history streams are deleted, because the control stream is never trimmed and keeps its whole history.

**Writers.** A writer seals its epoch with `seal(epoch)`. The Logkeeper `Writer` instance's proposal ID is the session. Takeover stays RTDB's lease rule: the `Lease`, `WriterRelease` and `DeploymentRetirement` records that already exist. `WriterFence`, `WriterSessionId`, `seal_session` and `append_session_batch` are deleted.

**Checkpoints.** A checkpoint is announced by the existing `Checkpoint` record and installed by a plain `trim(epoch, through)`. Every reader uses one deterministic rule to find the base: the first `Checkpoint` at or after the floor whose `through` is `floor - 1`. Keeper-side install, selection and anchors are deleted.

**Holds.** Two new records, `Hold { id, from, until }` and `Unhold { id }`, protect journal positions. They mirror `Pin`/`Unpin`, which protect objects. The stream's sealed writer is the only party that trims, and only under the trim rule in section 4.4. Recovery custody becomes a `Hold` that the installer writes beside the restored checkpoint. The attester verifies it by reading and an inclusion proof, and writes nothing. The separate custodian identity is deleted.

**Activation.** A change is: read the head record, `seal(e)`, require the sealed head to be unchanged, then append the next state at `head + 1`. There is no install, no trim and no history stream. Every stream is authenticated and immutable, so the `supports_lineage` probe and the immutable-mode switches disappear.

**Immutable history.** Every stream is immutable by construction. IDs are created once and never reused, positions are never rewound because no minority recovery exists, committed records never change, and signed leaves outlive trims. `create_immutable` and `require_immutable` are deleted.

**Recovery.** No journal operator recovery exists. If an ensemble loses one keeper, Logkeeper repairs it and RTDB re-takes the writer role once. If it loses quorum, the stream fails closed. Recovery is RTDB's activation recovery (`LossPolicy::AcceptUnknownTail`) into a fresh successor incarnation. It prefers **salvage**: a surviving keeper's records up to the majority-certified head it stores (A8). It uses the newest portable backup only when no survivor has a usable certified head. Both paths install a cut verified against the source anchor and fail closed otherwise. `Recovered`, `recovery_fence`, `acknowledge_recovery*`, `Checkpoint.recovery_epoch` and `holdWritesAfterRecovery` are deleted.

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

Local development of Multi uses three loopback writer-driven keepers. Everything else develops on the default mode's local log.

**Bijection.** The funded-call path keeps its semantics. Bijection talks only to RTDB's cell descriptor and to opaque journal binding and anchor files, never to Logkeeper (seam D). Four seams change:
- the timed-append pin: the catalog root becomes a `JournalId`;
- the recovery reader: `--authority-url logkeeper-consensus://…` becomes `--authority-journal FILE`;
- settlement arguments: hex roots become `--application-anchor FILE --control-anchor FILE`;
- the deployment evidence field: `ordered_logkeeper_commit` becomes `logkeeper_commit`.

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
| A8. Survivor-certified heads | sections 4.4, 9 | `survivors`, `salvage_read`, `salvage_archive`. Expected loss is about one `certify_interval` (10 ms, D6) (section 4.8). |
| A9. Client-computable IDs | amended: `journal_history::stream_id(&genesis)`, idempotent `create(genesis)` | No orphan streams and no reclamation timer (section 3). |
| H1–H9 | section 13 | section 4.14 |

## 3. Streams and identities

**No derived stream IDs.** A `StreamId` is `H(genesis)`, computed client-side before `create(genesis)`. RTDB keeps its own identities (incarnation UUIDs derived as today from `(authority, name, revision, operation[, cell])`, activation names, fork IDs) and maps them to streams in one place.

**The root stream.** Each RTDB deployment has one root stream: server Multi, or a hosted cell. Its `StreamId` is part of the RTDB **journal binding** (`{ url, anchor, root, tls_dir }`) next to the `JournalTrustAnchor`. `rtdb multi-journal init --journal FILE` creates it once by the same record-then-create rule. It builds the genesis, writes `root` and `root_genesis` into the binding file (the record), then calls `create(root_genesis)`. Any later open re-issues that idempotent `create`. Its records are plaintext JSON:

```text
StreamBinding { key: BindingKey, stream: StreamId }
BindingKey = Control { authority: Uuid, name: String }      -- a database's activation control stream
           | Incarnation { incarnation: Uuid }              -- a database incarnation: first, recovery successor or fork child
```

**Binding protocol: record-then-create** (`RootStream::bind(key)`), with the same seal and conditional append as an activation change (section 4.6):

```text
loop (ATTEMPTS):
  (h, bindings) = replay root through head()             -- cached; followers tail it
  bindings[key] exists -> return open(bindings[key])
  g = Writer::genesis(fresh nonce); s = stream_id(&g)     -- computed client-side, nothing created yet
  seal(root, e = hint + 1); sealed head != h -> continue
  append(root, e, h+1, [StreamBinding{key, stream: s, genesis: g}])
                                                          -- Ok -> return open(binding)
                                                          -- Conflict | Fenced -> continue (nothing to clean up)
open(binding): create(binding.genesis)                    -- idempotent; confirms or finishes creation
               then use binding.stream
```

`StreamBinding { key, stream, genesis }`. The `genesis` bytes are opaque Logkeeper data, about 300 bytes. Readers check `stream == stream_id(&genesis)`.

**Restart.** Nothing is pending outside the root stream. Whoever opens a binding first calls `create(binding.genesis)`, and the call is idempotent. A creator that crashed between the binding and `create` is therefore finished by the next open (binder, writer, installer or follower). There are no orphans, no reclamation timer and no local pending list.

**Invariants.**
- B1. A key is bound at most once. Readers take the first binding for a key, and a later binding for the same key is a fault (`rtdb/root-binding`).
- B2. A binding never changes. A successor or fork gets a new incarnation key.
- B3. Every stream RTDB writes to was reached through a binding. `Stream::id()` no longer derives anything.
- B4. A stream exists only if its binding committed first. A losing racer recorded nothing and created nothing.
- B5. Commissioning is unchanged: after `open`, the first writer seals `Epoch(1)` and appends `Commissioned` at LSN 1 (section 4.7).

| Stream | Key | Writer | Trimmed |
| --- | --- | --- | --- |
| Root | in the journal binding | any binder, one binding at a time | **Never** (about 100 bytes per binding) |
| Activation control | `Control { authority, name }` | any activation operator, one change at a time | **Never** |
| Database incarnation | `Incarnation { incarnation }` | the serving node holding the lease. Before activation, the installer. | yes, under the trim rule |
| ~~Publication history~~ | — | — | deleted: the control stream keeps its history |

**Failures.**
- Two creators race: one binding wins. The loser's genesis was never recorded or created, so it discards it.
- A creator crashes after the binding but before `create`: the next `open` creates the stream.
- `create` returns `Deleted` for a bound stream: the incarnation was retired, which is a fault for any writer and fails closed.
- Root-stream quorum loss: no new bindings, so nothing can be created, recovered or forked. Existing bindings are cached and also salvageable (section 4.8), and serving continues.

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

**Announce.** The writer uploads and reads back the manifest, then appends `Checkpoint { manifest, through: T, key_generation, restore }` at position `a > T` through the normal append path (`commit_one`). The immutable `commit_checkpoint` branch is deleted.

**Install.** The writer applies the trim rule (section 4.4) and calls `trim(epoch, T)`. There is no atomic install-and-select. The two steps are separate, and a crash between them is harmless: the checkpoint is announced but not installed. Any later writer may trim through it once the trim rule holds.

**Select.** A reader that finds floor `F > 1` uses the base `B(F)`: the **first** `Checkpoint` record at a position at or above `F` with `through == F - 1`. This is today's `scan_legacy_base`, renamed `find_base`. A base announced at `F` is the classic case, and a base announced later is the deferred case. Both are unchanged in `Committed`.

**Records:** `Checkpoint` (section 4.1). No journal anchors, receipts or operation IDs.

**Invariants.**
- C1. `trim(T)` happens only if a committed `Checkpoint` with `through == T` exists at some `a > T` (trim rule T1). So `B(F)` exists for every floor `F` the journal can show.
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
- Crash after announce, before trim: nothing to repair.
- Floor moves during a base search: `BaseSearch::Moved`, and the search restarts (unchanged).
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
4. **Release.** The serving writer of the published successor appends `Unhold { id }` once its activation state shows the publication. Normal checkpoints and trims follow.
5. **Abandon.** An unpublished candidate is deleted (`delete`), exactly as `retire_unacquired` does today, without the immutable-mode probe.
6. **Released?** A custody release is complete when the candidate stream holds `Unhold { id }` **and** its floor is above `hold.from`, which means a newer base replaced the restored one. Anyone verifies it by reading. It replaces `require_replacement` and keyed-custody release checks.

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
- `publish_lineage_floor` changes the state, then returns the inclusion of the new head record.

`ArchivedControlRecord` and `history_stream` are deleted.

**Lineage is always on.** Every Multi journal has a trust anchor (A6) and every stream is authenticated. So `supports_lineage`, `StreamAuthentication` and `NewStream`, the `Protocol::Plain`/`Lineage` split and the lineage base version all collapse. Every publication carries its `LineageSegment`.

**One protocol version.** No activation record was ever written outside tests. The version ladder (`ABSOLUTE_GRANT_PROTOCOL` … `RANKED_RECOVERY_PROTOCOL`, `unstamp_signed_import`, `upgrade_grants`) collapses to one `ActivationRecord` format, `version: 1`. `close_grants`, intents, installation, seal and publication keep their current rules.

**Bootstrap.**
1. `root.bind(Control { authority, name })`: record-then-create, or adopt the winner of a race (section 3).
2. `change(None -> initial)`.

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

`create_immutable`, `require_immutable`, `with_immutable_history`, `with_immutable_journal`, `immutable_history()`, `verify_history`, `multiJournal.immutableStreams` and `--immutable-streams` are deleted.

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
| Operator declares the source lost | — | Activation recovery, `LossPolicy::AcceptUnknownTail`: **salvage** first, the newest backup otherwise |

**What makes salvage provable** (endgame sections 4.4 and 9):
- Each keeper signs one root per WAL round, and the shares ride on acknowledgements.
- The writer piggybacks the newest certified head on its next request, at most every `certify_interval` (10 ms, D6). Every keeper durably keeps the newest certified head it has seen.
- A survivor therefore holds a certified cut `S` covering every commit up to about one `certify_interval` plus one commit before the loss. It also holds its records and leaves through `S`. Every record at or below a certified head is committed.
- It serves, with no quorum:
  - `survivors(stream) -> [Survivor { keeper, cut }]`: verified cuts;
  - `salvage_read(stream, keeper, from, max)`: never past that cut;
  - `salvage_archive(stream, keeper)`: leaves and authority through that cut, verifiable offline.

**One install path, two sources.** Both sources produce the same `VerifiedBackup` input, a base checkpoint plus a suffix through a cut. They then follow the existing install, attest and publish path (section 4.4).

| | Salvage (preferred) | Backup (fallback) |
| --- | --- | --- |
| Cut | the highest verified `survivors(stream)` cut, `S` | the newest portable backup's cut |
| Records | the survivor's base checkpoint `B(F)` (found by the section 4.3 rule) and records `[F, S]`, through `salvage_read` from that survivor | the backup's checkpoint and suffix |
| Proof | `salvage_archive(stream, keeper)`. `HistoryArchive::verify(&source_anchor)`, and every record's SHA-256 equals its leaf. | `PortableBackup::verify(&source_anchor)` (unchanged) |
| Built by | `SalvagedBackup::collect(journal, stream)` (new, `db/src/multi/backup/salvage.rs`) | `PortableBackup` (unchanged) |

**Salvage is usable only when all of these hold, and otherwise falls back to the backup:**
- **R1.** The cut verifies against the source anchor and names the predecessor stream.
- **R2.** The survivor's floor `F` has a base `B(F)` announced at or below `S`, with a readable manifest.
- **R3.** The survivor returns every record in `[F, S]` contiguously, each matching its leaf.
- **R4.** `S` is at or above the published lineage floor (`keeps_lineage_floor`).
- **R5.** No other reachable keeper reports a different record at a position at or below `S`. A certified prefix makes this impossible, so a mismatch is a fault and fails closed (`rtdb/recovery-source-conflict`).

If neither source satisfies its checks, recovery refuses (`rtdb/recovery-no-verifiable-cut`). It never installs an unverified cut.

**Recovery from quorum loss** (activation recovery, unchanged protocol shape):
1. `begin_recovery(intent { predecessor, operation, destination_cell, loss_policy: AcceptUnknownTail })`.
2. The installer picks the source: `--source auto` by default, which tries salvage and then the backup, or `--source salvage` or `--source backup`.
3. The installer binds the successor's incarnation in the root stream (`root.bind(Incarnation { successor })`), which records and then creates a fresh stream (I1). The lost stream's chain stays forever. It installs the base and suffix through the cut as a restore checkpoint, then appends `Commissioned`, the restored `Checkpoint { restore: true }` and the custody `Hold`.
4. Attest (section 4.4), then `record_recovery_installation`. The `Installation` records `source: Salvage | Backup` and the `AuthenticatedCut`.
5. `publish_recovery`, which binds the successor. `Completed { source_cut, loss_policy }` declares the loss point. Writes the predecessor acknowledged after the cut may be lost: with salvage, at most the commits after the last piggybacked certified head (about one `certify_interval`, 10 ms); with a backup, everything after the backup.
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

Server Multi reads it as `journal: FILE`. The cell reads it from its descriptor.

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
impl HistoryInclusion { pub fn verify(&self, anchor: &JournalTrustAnchor) -> Result<VerifiedLeaf, InvalidProof>; pub fn cut(&self) -> &AuthenticatedCut; }
pub struct VerifiedLeaf { pub stream: StreamId, pub at: Lsn, pub writer_epoch: Epoch, pub payload_sha256: [u8; 32], pub timing: Option<Timing> }
pub struct Timing { pub exclusive_cutoff_micros: i64, pub receiver_certificate_sha256: [u8; 32] }
pub struct HistoryArchive(/* opaque */);
impl HistoryArchive {
    pub fn read_from(bytes: &mut &[u8]) -> io::Result<Self>;
    pub fn write_to(&self, out: &mut impl Write) -> io::Result<()>;
    pub fn verify(&self, anchor: &JournalTrustAnchor) -> Result<(), InvalidProof>;
    pub fn cut(&self) -> &AuthenticatedCut;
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
pub struct JournalBinding { pub url: String, pub anchor: JournalTrustAnchor, pub root: StreamId, pub tls_dir: PathBuf } // RTDB JSON file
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
    fn preferred(&self, database: Uuid) -> Option<NodeId>;
}
pub struct Rendezvous { live_nodes: BTreeSet<NodeId> }  // server Multi: today's `preferred(database, live_nodes)`
pub struct DirectoryAssignment { directory: Directory } // cell: the directory's holder for the deployment
```

`MultiServing::tick(&dyn WriterAssignment)` replaces `tick(&live_nodes)`. The directory's holder epoch stops being a writer epoch: the writer epoch is always the sealed journal epoch, and the S07 lease rule governs takeover. A directory reassignment makes the old holder append `WriterRelease` and the new holder seal. That is exactly server Multi's handoff to a newly preferred node.

**Parked deployments.**
- Parking is a directory state in which no node is assigned and the last holder has appended `WriterRelease`.
- Maintenance that must write (checkpoint, trim, hold release, erasure) runs in the custodian or reaper process. It opens the deployment's `MultiServing` with itself as the assigned writer, takes over (the stream is released, so no lease wait), does the work and appends `WriterRelease`.
- No separate maintenance path exists.

**Deployment-to-stream mapping and routing.**

| Concept | Ordered / classic cell | One engine |
| --- | --- | --- |
| Where a deployment's log lives | `Placement` (a group of voters) + published routes | The stream bound to `Incarnation { deployment incarnation }` in the **cell's root stream**. The cell descriptor carries one journal binding (URL, anchor, root, credentials). The directory record keeps no journal placement. Nodes resolve streams from the root stream, cached and tailed. |
| Creating a deployment | `InstallGroup` + route discovery | `MultiDatabase::create` at install (gateway `--install-listen` path): `root.bind(Incarnation)` + commissioning. Two gateways installing the same deployment race on the binding. The loser created nothing. |
| Routing a client | `service::Route`, `ApplicationRoute`, `PublishedRoute`, `VoterRoute`, `ordered-route` | Gateways route to the directory's assigned node, unchanged. Journal routing needs nothing: every node reaches every stream through the cell URL, and Logkeeper's writer follows ensemble moves. |
| Who may write | `Enrollment`, `Principal`, `Grant`, `ordered-enroll/-withdraw/-dispose-*` | `WriterAssignment` + seal + lease. The keepers' `writers` list admits the cell's node, custodian and reaper identities. |
| Checkpoints, retention, trim | cell modules over the log provider | `MultiDatabase` checkpoints + the trim rule (sections 4.3–4.4) |
| Protected reads, read tiers | ordered read barrier, cell read selection | `MultiServing` follower reads (`assign_follower`, `retained_view`, `check_delivery`) + `read_through`. `Hold` covers long reads. |
| Object custody | ordered `Custody`, `ObjectFence`, `ObjectWithdrawal` | `Pin`/`Unpin`, epoch-scoped keys, reachability (engine) |
| Certified ranges | `certify_committed_range` and friends | `HistoryArchive`, `HistoryInclusion`, `AuthenticatedCut` |
| Journal repair | `ordered-*-repair` tickets, controller `--journal-balance` | Logkeeper repair (section 4.10). Quorum loss goes to the reaper's activation recovery with salvage (section 4.8). |

**Feature parity.** Some cell features are built on `rtdb_node::Database` and do not yet exist in `MultiServing`. The ones known from the cell's imports:
- forks (`OwnedForkCut`, `ForkEvents`);
- owned search and text (`OwnedSearchBatch`, `HeldTextCorpus`, `TextShadows`, `owned_text_column`);
- the world clock (`WorldClockRequest`);
- merged changes (`OwnedMergedChanges`, `archived_changes_at_cut`);
- read fences (`ReadFence`, `TermFence`);
- recovered partitions.

Each moves **into the engine once**, as a `MultiServing` capability in its own module (`node/src/multi_serving/<feature>.rs`). The cell then calls it, and server Multi gains it too.

The journal-native forms:
- **A fork** is a child incarnation stream, bound as `Incarnation { child }` in the root stream. Its first records are `Commissioned` and a restore `Checkpoint` built from the parent's base plus records through the fork cut `(parent stream, Lsn)`. Its proof is the parent's `AuthenticatedCut`. The parent's manifests are pinned until the child's first own checkpoint. This is the same install path as recovery.
- **Merged and archived changes at a cut** are a `read_through` of the stream up to the cut's LSN.
- **Read fences** are `head()` bounds.
- The world clock and text features use the engine's existing record kinds, with no journal change.

Inventory piece M1 completes this list before code moves. A cell feature with no journal-native form is a design gap that M1 reports, and the port does not hide it.

**Deleted with the merge** (section 6 has the full list):
- the cell's hosting of `rtdb_node::Database` for deployments;
- its log providers (classic and ordered);
- the cell modules that duplicate engine duties: its writer lease, checkpoint retention and copy budget, journal and family custody, prefix retirement, retention decisions, owned and selected reads, and log fragments (exact files in M1);
- all `ordered-*` subcommands, the `logkeeper` role, `--installed-journals`, `--installed-cell`, `--journal-balance`, `--journal-rebalance`, `--install-independent-journals`, `--journal-medium`;
- `rtdb_directory`'s `installed_journals`, `tests/ordered_journal.rs`, `dev/doc/rtdb-multi-installed-journal.md`;
- the `verification/multi` Lean package pinned to `logkeeper @ e24e4967`.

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
| `rust/crates/multi/**` | the cell's hosting of `rtdb_node::Database` for deployments, both log providers (ordered and classic) and their CLI, and the modules duplicating engine duties: writer lease, checkpoint retention and copy budget, journal and family custody, prefix retirement, retention decisions, owned and selected reads, fragments. The exact list comes from M1 (section 4.12). |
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
| `rust/bench/v1_consensus_keepers.py` | delete |
| `rust/bench/v1_journal_comparison.py` | drop its consensus arm |
| `dev/doc/rtdb-multi-local-qualification.md` | use a writer-driven cluster and an anchor |
| `allium/rtdb-multi.allium` | replace consensus mentions with this design |
| `rust/DESIGN-DIVERGENCES.md` | remove the consensus entries |
| `AGENTS.md` | update the document index |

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
     --application-anchor FILE --control-anchor FILE
     --expected-incarnation UUID --expected-revision N
     --successor-incarnation UUID --successor-revision N --selected-end LSN --evidence -
rtdb multi-backup <verb> ... --journal FILE ...
```

A **journal binding file** is RTDB's JSON `{ "url": "logkeeper+tls://…", "anchor": "<path>", "root": "<stream id>", "root_genesis": "<base64>", "tls_dir": "<path>" }`. An **anchor file** is the Logkeeper anchor, passed through opaque. `--authority-url`, `--authority-tls-dir`, `--journal-url`, `--tls-dir` and `--journal-custodian-tls-dir` are replaced by the binding file. `rtdb.store.v1` reports the application `JournalId` with the writer fence, so Bijection pins 16 opaque bytes.

These are unaffected:
- the Store writer fence (`rtdb.store.v1.FenceWriter`, `StoreWriterFence`), which is an RTDB Store concept, not a journal session;
- funded-call semantics (G5);
- the settlement verdicts (`Pending` / settled / refused).

The Bijection change is one commit after RTDB lands piece P9. Bijection Terraform pushes can trigger infrastructure workflows, so the owner confirms before that push.

## 9. Implementation plan

**Ordering constraint.** RTDB pins only pushed Logkeeper `main` SHAs.
- Logkeeper must first land the writer-driven stack with chained authority **while the consensus code still exists**. The `Journal` trait's consensus methods are default methods, so RTDB keeps compiling. RTDB pins that SHA (P0).
- RTDB pieces P1–P10 then remove every consensus use.
- P11 pins the Logkeeper commit that deletes consensus, `ordered` and classic.

**Parallel groups.** Pieces in the same group touch disjoint files and can run at once. A later group starts when the pieces it depends on have landed.

| # | Piece | Files | Proving tests | Depends on | Group |
| --- | --- | --- | --- | --- | --- |
| P0 | Pin Logkeeper writer-driven + chained-authority `main` SHA | `rust/Cargo.toml`, `rust/Cargo.lock` | workspace builds, `journal-logkeeper` conformance suite | Logkeeper landing | 0 |
| P1 | `Hold`/`Unhold` records | `format/src/journal.rs`, `format/src/journal/wire.rs` (+ proto) | format round trip. Unknown-tag refusal. | P0 | A |
| P2 | Signed-history module (`history.rs`) over `journal-history`, `JournalBinding` + `StreamJournal::connect(&binding)`, the single `append(.., records)` (delete the `append_batch` shim), inclusion-returning timed originals | `journal-logkeeper/src/{lib.rs,history.rs,tests.rs}`, `journal-logkeeper/Cargo.toml` | cut, inclusion and archive verify under the local anchor. A foreign anchor is refused. A tampered archive is refused. Inclusion after trim. Proof across a keeper repair. | P0 | A |
| R1 | Root stream: `RootStream` (replay, cache, tail, record-then-create `bind`, `open`), `StreamBinding { key, stream, genesis }`, `rtdb multi-journal init`. `db::Stream` takes a bound `StreamId`. Delete `activation_stream_id`, `history_stream` and the `Stream::id()` derivation. | `server/src/multi/root_stream.rs` (new), `server/src/cli.rs`, `db/src/journal.rs` (`id()` only), `lineage/src/lib.rs` (`activation_stream_id`) | Two binders race on one key: one binding wins and the loser creates nothing. A crash between the binding and `create` is finished by the next `open`. Bindings replay identically. A duplicate binding or `stream != stream_id(genesis)` is a fault. | P2 | B (beside P5; touches only `Stream::id`) |
| P3 | Activation control stream: plain seal and append change, no trim, no history streams, `read_through`-style reads, lineage always on, one protocol version | `server/src/multi/activation.rs`, `activation/history.rs`, `activation/ranked.rs` (version constants) | two operators racing `change` produce one append per position. A crash between seal and append re-seals. `archived_publication` reads the control history. Grants close and renew. Bootstrap is idempotent. | R1 (`bind` in bootstrap) | A |
| P4 | Placement and connection: delete `PlacementSource`, the consensus connect and recovery metrics, and the timed trust file. Add the `journal: FILE` binding config. | `server/src/multi.rs`, `server/src/cli.rs`, `server/src/config/*` (delete `multi_journal.rs`) | config refuses a missing anchor. Development cluster with a spare. The writer follows a repaired stream (ignored integration test on the local cluster). | P0 | A |
| P5 | Recovery removal in the database stream | `db/src/journal.rs`, `db/src/replay.rs`, `db/src/multi.rs`, `format/src/journal.rs` (`Recovered`, `recovery_epoch`) | `rtdb/journal-regressed` raised on a fake regressing journal (`rtdb-logkeeper::simulation::FaultJournal`). Takeover after `Fenced`. | P1 (format file) | B |
| P6 | Sessions and checkpoints: one append path, `seal(epoch)`, `find_base`, position-only `certify_checkpoint`, plain trim, `commission` on `seal(1)` | `db/src/journal.rs`, `db/src/replay.rs`, `db/src/multi/pipeline.rs`, `db/src/multi/backup.rs` (anchor call only) | the first-match base with two checkpoints at one cut. A crash between announce and trim. A floor moved mid-search. A commissioning race. An identical append retry. A follower re-bases after trim. | P5 | C |
| P7 | Holds in replay and the trim rule T0–T3 | `db/src/replay.rs`, `db/src/multi.rs`, `db/src/multi/hold.rs` (new) | trim refused at or past an active hold. Expiry by lower clock bound. Duplicate or unknown `Unhold` fault. The hold survives a checkpoint (the record stays retained). Model test: random holds and trims never remove a held position. | P6 | D |
| P8 | Custody by records: the installer writes `Hold`, the attester verifies by read + inclusion, the serving writer releases, the `released` predicate. Delete `journal_custody.rs`. | `server/src/multi/activation/{recovery.rs,operator/attestation.rs}`, `server/src/multi/portable_backup/held_objects.rs`, `db/src/multi/backup.rs` (installation group), delete `activation/journal_custody.rs` | end-to-end recovery: install, attest without writing, publish, release, newer base, released. An attester refuses a missing hold. Abandon deletes the candidate. | P2, P3, P7 | E |
| P9 | Signed-history wiring: `AuthenticatedCut`, `InstallationAnchor`, `LineageSegment v2`, settlement anchors, timed Store `JournalId` (+ flight wire), re-exports | `lineage/src/{lib.rs,tests.rs}`, `db/src/multi/{backup.rs,timed_store.rs}`, `db/src/lib.rs`, `node/src/serving.rs`, `flight-sql/src/v1/store/timed_append.rs`, `server/src/multi/activation/{recovery.rs,history.rs,operator/settlement.rs}`, `server/src/multi/portable_backup/lineage.rs` | backup verifies against the source anchor. Lineage settlement with independent anchors, refused when dependent. Timed Store refuses a mismatched `JournalId`. Wire round trip. | P2, P8 (recovery.rs) | F |
| S1 | Salvage wrappers: `survivors`, `salvage_read`, `salvage_archive` in the history module (A8) | `journal-logkeeper/src/{history.rs,tests.rs}` | Lose two keepers (H9): the survivor's cut verifies. A forged head is refused. A foreign anchor is refused. | P2, Logkeeper A8 | B (parallel with P5) |
| S2 | `SalvagedBackup::collect`: base `B(F)` + records `[F, S]` + archive, producing the same `VerifiedBackup` input as a portable backup, with R1–R5 | `db/src/multi/backup/salvage.rs` (new), `db/src/multi/backup.rs` (one `mod` line + shared verify) | R1–R5 each fail closed. The record/leaf mismatch is caught. A base above `S` is refused. An uncertified tail is excluded (H9). | S1, P6 | D |
| S3 | Recovery prefers salvage: `--source auto\|salvage\|backup`, the `Installation.source` field, `rtdb/recovery-no-verifiable-cut` | `server/src/multi/activation/recovery.rs`, `activation/operator.rs` | Quorum loss: salvage installs and publishes, and the loss point equals the survivor's cut. No survivor: backup. Neither verifies: refused. A retry reaches the same installation. | S2, P8 | E (after P8, before P9 on `recovery.rs`) |
| M1 | Cell parity inventory: every cell use of `rtdb_node::Database` and every cell module duplicating engine duties, mapped to a `MultiServing` capability or deletion. Lands as an appendix to this spec. | `dev/doc/rtdb-multi-writer-driven.md` | review only | — | A |
| M2 | `WriterAssignment` seam: `MultiServing::tick(&dyn WriterAssignment)`, `Rendezvous` for server Multi | `db/src/multi.rs`, `node/src/multi_serving.rs`, `server/src/multi.rs` (`drive_*` call sites) | Server Multi behaviour is unchanged (the existing writer-preference tests). An assignment change leads to `WriterRelease` and a takeover. | P7 | D (after the `db` track) |
| M3a–M3f | Engine capabilities moved into `MultiServing`, one per piece: forks (a), owned search/text (b), world clock (c), merged/archived changes at a cut (d), read fences (e), recovered partitions (f) | `node/src/multi_serving/<feature>.rs` (new, one per piece) + one `mod` line each in `node/src/multi_serving.rs`, and `db/src/multi/fork.rs` for (a) | Each feature's existing cell tests, ported to `MultiServing` on H2. Fork: a child verifies against the parent's cut, and parent pins are released after the child's first checkpoint. | M1, M2 | E'. All six are parallel (new files; only the `mod` lines touch a shared file). |
| M4 | Cell hosts `MultiServing`: `DirectoryAssignment`, install binds and commissions the stream in the cell root stream, the descriptor carries the journal binding, parked maintenance as an assigned writer, the reaper's recovery uses S3 | `multi/src/{agent.rs,deployment.rs,install.rs,gateway.rs,control.rs,capability.rs,hosted_recovery.rs,process.rs,replay_broker/**,store/exact_retirement.rs,main.rs}`, `directory/src/lib.rs` | Create, write, park, maintain and reactivate a deployment on H1. Gateway routing unchanged. A repaired keeper fences the holder once. Quorum loss goes to salvage recovery through the reaper. | M3a–f, S3 | F' |
| M5 | Delete the cell's default-engine hosting, both log providers, the duplicated engine modules (M1 list), `rtdb-logkeeper`, the simulation log model, `verification/multi` Lean and the `rtdb-logkeeper` Verus areas | `multi/src/{journal.rs,journal/**,ordered_admin.rs,logs.rs,lease.rs,checkpoint_retention.rs,checkpoint_copy_budget.rs,family_custody.rs,fragments.rs,archive/**,recovery_holds.rs,…M1}`, `multi/tests/ordered_journal.rs`, `rust/crates/logkeeper/**`, `simulation/src/{server.rs,check.rs}`, `db/Cargo.toml`, `rust/Cargo.toml`, `verification/multi/**`, `verification/verus/*`, `verification/run.py` | Workspace builds with no `ordered_logkeeper` or `rtdb_logkeeper` symbol, and the cell has no `rtdb_node::Database` use. `rtdb-multi --help` lists no ordered or `logkeeper` subcommand. | M4 | G' |
| P10 | Tests, docs and infrastructure sweep: rewrite the remaining consensus tests on the writer-driven local cluster, delete docs and benches, Terraform | the test files listed in section 6, `dev/doc/*`, `verification/results/*`, `rust/bench/*`, `aws/terraform/rtdb-cluster/*`, `allium/rtdb-multi.allium`, `AGENTS.md`, `rust/DESIGN-DIVERGENCES.md` | `cargo test -p rtdb-db -p rtdb-server -p rtdb-lineage -p rtdb-journal-logkeeper`. `terraform test`. | P3–P9 | G |
| P11 | Pin the Logkeeper deletion commit (consensus, `ordered` and classic all deleted) and drop `consensus-testing` | `rust/Cargo.toml`, `rust/Cargo.lock`, dev-dependency features | workspace builds with no `consensus`, `ordered_logkeeper` or `rtdb_logkeeper` symbol | P10, M5, Logkeeper deletion | H |
| B1 | Bijection seams and CLI surface (section 8), including `logkeeper_commit` and the cell Terraform switch to `module.rtdb_logkeeper` keepers + repairer | Bijection files in section 8 | Bijection timed append wire test. Recovery reader binding test. Settlement anchor test. `terraform validate` of the cell runtime. | P9, M4 | after F, F' |

Within each group:
- **A**: P1, P2 and P4 are fully parallel. R1 follows P2, and P3 follows R1. R1 touches only `Stream::id` in `db`, so it runs beside P5.
- **B, C, D**: sequential, because they share `db/src/journal.rs` and `replay.rs`. They can run beside P2–P4.
- **E** needs P2, P3 and P7.
- **F** follows E because it shares `recovery.rs`. Its non-server half (`lineage`, `timed_store.rs`, `flight-sql`) can start after P2 in parallel with B–E if it is split out.
- **The salvage track (S1 → S2 → S3)**: S1 runs beside the `db` track. S2 needs P6. S3 sits between P8 and P9 on `recovery.rs`.
- **The engine-merge track (M1 → M2 → M3a–f → M4 → M5)**: M1 starts at once. M2 follows the `db` track. **The six M3 pieces run in parallel** with each other and with E, F and G, because they create new files. M4 and M5 touch only `rust/crates/multi`, `directory`, `simulation`, `logkeeper` and `verification`.
- **P0 needs** the harness (section 4.14) on Logkeeper `main` together with the writer-driven stack.

Per the owner's rule, format only the changed files. Never run workspace `cargo fmt`.

## 10. Open questions for the owner

None remain. The coordinator decided on 2026-11-29:
- one journal and one engine, with the hosted cell ported onto `MultiServing` (section 4.12);
- `rtdb-logkeeper` is deleted;
- the harness is Logkeeper's (section 4.14);
- salvage is the preferred recovery source, backed by A8 (section 4.8).

A1, A8 and H1–H9 go to the Logkeeper spec. If the Logkeeper spec cannot deliver A8, recovery falls back to backups only. Nothing else in this design changes.
