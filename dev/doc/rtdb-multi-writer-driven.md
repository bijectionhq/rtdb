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
| One wire protocol (owner, 2026-11-29) | The `rtdb.owned.*` Flight surface folds into `rtdb.v1`, with no compatibility layer and no `OwnedWorldHost` adapter. Worlds are branches, assertion families are custody groups, and world changes are the engine's change history. Branch clocks, merge checks, custody deadlines and deployment forks are ordinary `rtdb.v1` operations open to any client. The owned surface was an opt-in Flight feature (`flightSql.ownedNativeActions`), so deleting it leaves the default mode's engine untouched. Section 4.12 and Appendix A.6 have the mapping. |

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
- **One wire.** The `rtdb.owned.*` surface folds into `rtdb.v1`. Worlds are branches, families are custody groups, and world reads and changes are `Query` and `Changes` on a branch. No owned adapter exists.

Local development of Multi uses three loopback writer-driven keepers. Everything else develops on the default mode's local log.

**Bijection.** The funded-call path keeps its semantics. Bijection talks only to RTDB's cell descriptor and to opaque journal binding and anchor files, never to Logkeeper (seam D). Four seams change:
- the timed-append pin: the catalog root becomes a `JournalId`;
- the recovery reader: `--authority-url logkeeper-consensus://…` becomes `--authority-journal FILE`;
- settlement arguments: hex roots become `--application-anchor FILE --control-anchor FILE`;
- the deployment evidence field: `ordered_logkeeper_commit` becomes `logkeeper_commit`.

Folding `rtdb.owned` into `rtdb.v1` changes no Bijection code path. Bijection's `origin/main` no longer calls `rtdb.owned`, and only two Terraform descriptor labels name it (section 8).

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

**Feature parity.** The cell serves features that are built on `rtdb_node::Database` and do not yet exist in `MultiServing`. Appendix A (piece M1) is the complete inventory. It corrects the first list (forks, owned search/text, world clock, merged changes, read fences, recovered partitions) in four ways:
- The six are parts of one larger feature, the **owned surface**: 173 `rtdb.owned.*` Flight actions, served on the cell through `rtdb_flight_sql::OwnedWorldHost`. It covers owned relations, worlds, world clocks, Proposal settlement, held reads and **assertion families**.
- **Deployment forks** and **world forks** are different features.
- **Recovered partitions** are not a capability. `RecoveredPartition` is default-engine replay state, and it is deleted.
- **Merged and archived changes** come from the index's change history, not from the journal.

**One wire protocol (owner decision, 2026-11-29).** The owned surface is **not** ported as a wire. RTDB keeps one client protocol, `rtdb.v1`, and every owned action becomes an `rtdb.v1` operation or is deleted. No `OwnedWorldHost`, no `node/src/multi_serving/owned.rs` adapter and no `rtdb.owned` dispatch survive. The engine concepts already exist, so the wire maps onto them one to one:

| Owned concept | `rtdb.v1` form |
| --- | --- |
| owned relation, path declarations, capacity, unique path | a table and `Op::Declare` (`Schema`, `Index`, `Constraint`, `Ttl`) |
| held read handle (`OpenRead*`, `CloseRead`) | `OpenExactRead` / `CloseExactRead` on a `Basis`, or `ScopedHold` for a scoped hold |
| held point, range, count, measure, identity page, versions, valid-time reads | `Query` with `Source { branch, at: Exactly(basis) }` and SQL over the table's valid-time and system-time columns |
| search, nearest, hybrid, spatial | `Query` with `RTDB_SEARCH`, `RTDB_NEAREST`, `RTDB_HYBRID`, spatial predicates and `ranked_ivf`. Spatial cursors become `Page.after`. |
| range and point witnesses (`range_witness`, `world_point_witness`) | `QueryTrailer.claim`, checked by `Guard.unchanged`. A point check is `Guard.version`. |
| owned commit, hosted decision | `Transact` (`Put`, `Delete`, `Erase`, guards, `window`, `decision_clock_offer`) |
| clock slot, funded mutation clock | `OfferDecisionClock`, `PrepareFundedAppointment`, `ActivateFundedAppointment` |
| world | a branch: `Op::Fork { .., clock: BranchClock }`, `Renew`, `DropBranch` |
| world clock | `BranchClock` on `Fork` and `Op::SetClock` (A.3.1) |
| Proposal settlement | `Op::Merge { from, into, checks: Vec<BranchCheck> }` (A.3.1) |
| world effective read and overlay read | `Source.layer` = `LAYER_MERGED` or `LAYER_LOCAL` on the branch |
| world parent read | `Source { branch: parent, at: Exactly(branch base) }` |
| world and Root changes, touch images | `Changes { branch, tables, after, until, order, images }` |
| assertion family | a custody group: `CreateCustodyGroup`, `PlaceCustodyRow`, `ReserveCustodyPlacement`, `LandCustodyBranch`, `RevokeCustodyGroup` |
| family response release and assertion deadline | `rtdb.v1.CustodyRelease` (today `rtdb.custody.v1.Release`) with `deny_after` (A.3.2) |
| deployment fork | `rtdb.v1.ForkDeployment` (today `rtdb.admin.v1.ForkDeployment`), with a cut after the base (A.3.4) |
| errors | `rtdb-error-bin` (`rtdb.v1.Error { category, code }`) in place of the owned `xtdb-anomaly-bin` codes |

Appendix A.6 maps every owned action, with request and response shapes and error classes. Where `rtdb.v1` has no clean form today, A.6.4 lists the gap (ten gaps, W1–W10, covering 22 actions and deployment forks) with a proposed design. None stays a special case.

Each remaining engine capability moves **into the engine once**, as engine code behind `rtdb.v1`: transaction ops in `tx`/`db`, and `MultiServing` modules only where serving needs state (`node/src/multi_serving/<feature>.rs`). The cell serves `rtdb.v1` through the same `MultiServing` as server Multi, so server Multi gains every feature too. The owned model maps onto MultiDatabase's existing concepts and adds no second data model:
- worlds are branches;
- assertion families are custody groups;
- held reads are exact reads of a branch view;
- world changes are the engine's change history.

The journal-native forms (details in A.2):
- **A deployment fork** is a child incarnation stream, bound as `Incarnation { child }` in the root stream. Its first records are `Commissioned` and a restore `Checkpoint` built from the parent's base plus the parent records `(base, cut]` through the fork cut `(parent stream, Lsn)`. Its proof is the parent's `AuthenticatedCut`. The parent's base stays pinned under the managed-checkpoint protocol until the child's drain is recorded. This is the same install path as recovery.
- **A world** is a branch (`Op::Fork`, `Renew`, `Merge`, `DropBranch`) in the deployment's own stream. Its clock and its Proposal checks are the only new transaction fields (gap A.3.1).
- **Merged and archived changes at a cut** are `rtdb.v1.Changes` over the index view at that cut. A cut behind the retained view reads a pinned checkpoint (`pin_checkpoint_at` + `open_pin`).
- **Read fences** are `At::Linearizable`, `observe_applied_position` and the existing delivery checks (`check_delivery`, `check_generation`) over `head()` bounds.
- **Owned search and text** are ordinary queries (`RTDB_SEARCH`, `RTDB_NEAREST`, `RTDB_HYBRID`, ranked IVF) on the branch view. The overlay merge (`HeldTextCorpus`, `TextShadows`) disappears because a branch is one index view.

A cell feature with no journal-native form is a design gap. Appendix A.3 lists the engine gaps and A.6.4 the wire gaps, each with its proposed design. The port does not hide them.

**Deleted with the merge** (section 6 has the full list):
- the cell's hosting of `rtdb_node::Database` for deployments;
- its log providers (classic and ordered);
- the cell modules that duplicate engine duties: its writer lease, checkpoint retention and copy budget, journal and family custody, prefix retirement, retention decisions, owned and selected reads, and log fragments (exact files in Appendix A.5);
- all `ordered-*` subcommands, the `logkeeper` role, `--installed-journals`, `--installed-cell`, `--journal-balance`, `--journal-rebalance`, `--install-independent-journals`, `--journal-medium`;
- `rtdb_directory`'s `installed_journals`, `tests/ordered_journal.rs`, `dev/doc/rtdb-multi-installed-journal.md`;
- the `verification/multi` Lean package pinned to `logkeeper @ e24e4967`;
- the whole `rtdb.owned` wire: `OwnedWorldHost`, the 173 owned actions and their engine half in `rtdb_node`, and the cell's `process/owned_worlds.rs` (section 6 lists the files).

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
| `flight-sql/src/{owned_world.rs,owned_actions.rs,owned_actions/**,owned_family.rs,owned_landing_wire.rs,actions/owned_batch.rs}` | **the whole `rtdb.owned` wire** (about 11.4k lines): `OwnedWorldHost`, `OwnedWorldRead`, `WorldCall`, `PointCell`, the 173 action constants (A.6), the owned metadata keys (`rtdb.owned.revision_micros` and the rest), the `x-rtdb-owned-*` headers and the owned IPC reply format |
| `flight-sql/src/{actions.rs,service.rs,config.rs,lib.rs,v1.rs}` | the `rtdb.owned.` dispatch arms, `CallKind::OwnedAction` and `OpenFresh`, the `owned_reads`, `owned_world_reads` and `owned_read_slots` registries, `owned_world_host`, `owned_native_actions`, `hosted_controls`, `OWNED_HOSTED_FEATURE`, `RETIRED_ORIGINAL_FAMILY_FEATURE`, `RETIRED_ORIGINAL_FAMILY_RECOVERY_FEATURE` |
| `flight-sql/src/v1/custody.rs`, `flight-sql/src/admin.rs` | the names `rtdb.custody.v1.Release` and `rtdb.admin.v1.ForkDeployment`. They become `rtdb.v1.CustodyRelease` and `rtdb.v1.ForkDeployment` (A.6.3). |
| `node/src/node/{owned_changes.rs,owned_changes/**,owned_identities.rs,owned_unique.rs,owned_usage.rs,historical_owned_read.rs,hosted_control.rs,hosted_control/**,hosted_observation.rs}`, owned types in `node/src/node.rs` | the owned engine half on `rtdb_node::Node` (about 4.1k lines in the listed files): `OwnedForkCut`, `WorldClockRequest`, `OwnedWorldFork`, `OwnedWorldSection`, `OwnedWorldEffect`, `OwnedRootSection`, `OwnedWorldWitness`, `OwnedWorldObservations`, `OwnedMergedChanges`, `OwnedChangeEdge`, and the owned methods of `NativeSession`. The owned-only parts of `node/src/ordered_index/**` (`range_owned_cut`, `count_owned_cut`, `measure_owned_cut`, `stable_owned_path_columns`, `path_columns_at_cut`, `archived_*_at_cut`) go too. Confirm each at deletion. |
| `tx`, `types` | `TxOp::Owned*` (`OwnedCheckCapacity`, `OwnedFootprintGrant`, `OwnedDeclareFixedRange` and the rest), `OwnedFootprintGrantOp`, `OwnedClockSlot`, `HostedControlWrite`, `WorldConstraintArchive`, `WorldClockMode`, `OwnedRelation`, `OwnedSchema`. Multi's `rtdb_tx::transact::Op` is the only transaction model. |
| `search` | `OwnedSearchBatch`, `HeldTextCorpus`, `TextShadows`, `owned_text_column`, `owned_search_analyzer`, `rank_owned_overlay_batch`, `nearest::{HeldVectorOverlay, owned_nearest_batch}` |
| `server/src/runtime.rs`, `server/src/config/mod.rs` | `flight_owned_worlds`, `flightSql.ownedNativeActions`, `flightSql.hostedControls`, `NodeOptions::owned_relations` |
| `multi/src/process/owned_worlds.rs`, `process/owned_worlds/**` | `PlacedWorldHost`, the cell's only `OwnedWorldHost` (already in the A.5 delete list). No replacement adapter is written. |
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
| `rust/bench/v1_consensus_keepers.py` | delete |
| `rust/bench/v1_journal_comparison.py` | drop its consensus arm |
| `dev/doc/rtdb-multi-local-qualification.md` | use a writer-driven cluster and an anchor |
| `allium/rtdb-multi.allium` | replace consensus mentions with this design |
| `rust/DESIGN-DIVERGENCES.md` | remove the consensus entries |
| `AGENTS.md` | update the document index |
| `dev/doc/rtdb-assertion-families.md` | rewrite as the custody-group contract on `rtdb.v1` (A.6.2, families) |
| `rust/crates/flight-sql/README.adoc` | delete the owned-action sections. Document the `rtdb.v1` additions of A.6.4. |
| `dev/doc/rtdb-custody-release-handoff.md`, `dev/doc/rtdb-v1.allium` | rename `rtdb.custody.v1.Release` to `rtdb.v1.CustodyRelease` and add `deny_after`, branch clocks, merge checks and `ForkDeployment` to the consumer contract |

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
| RTDB's client wire | `rtdb.v1` (one protocol; `rtdb.store.v1` stays Bijection's store contract and `rtdb.admin.v1` keeps deployment lifecycle) | `rtdb.owned.*`, `OwnedWorldHost`, `PlacedWorldHost`, `MultiOwnedWorlds` |
| A world | a branch (`Op::Fork`) | `OwnedWorldFork`, world UUID, held world |
| A world's clock | `BranchClock` (`Retained`, `Held`, `Proposal`), `Op::SetClock` | `WorldClockRequest`, `WorldClockMode`, world cut |
| A world's settlement check | `BranchCheck` in `Op::Merge.checks` | `OwnedWorldWitness`, `OwnedRootSection.checks`, `world_point_witness`, `world_range_witness` |
| A world's effective or overlay view | `Source.layer` = `LAYER_MERGED` / `LAYER_LOCAL` | `ReadHeldWorld*` versus `ReadHeldWorldOverlay*` |
| Read evidence for a later write | `Claim` (`QueryTrailer.claim`) checked by `Guard.unchanged` | `range_witness`, `SealHostedRanges` tokens, held witness nonces |
| A held read | `OpenExactRead` scope at a `Basis` | owned held handle (16 bytes), `OpenRead*` |
| An assertion family | a custody group (`CustodyGroupId`) | `AssertionFamilies`, family UUID, family vault record |
| A family fence | `RevokeCustodyGroup { group, inventory_sha256 }` | `PlanAssertionFamilyFence`, `bj_fact_assertion_family_fences` claim |
| An assertion deadline | `CustodyRelease.deny_after` | `SettleAssertionFamily`, assertion-deadline vault |
| A custody release | `rtdb.v1.CustodyRelease` | `rtdb.custody.v1.Release`, `FamilyResponseRelease.v2` |
| A deployment fork | `rtdb.v1.ForkDeployment` | `rtdb.admin.v1.ForkDeployment`, cell `admin::fork*` |
| An `rtdb.v1` error class | `rtdb-error-bin` → `rtdb.v1.Error { category, code }` | `xtdb-anomaly-bin` with `rtdb.owned/*` codes |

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

**The owned surface (`rtdb.owned` → `rtdb.v1`).** Checked on Bijection `origin/main` `556d74c462e` (2026-11-29). Bijection's native world host no longer calls `rtdb.owned`:
- `crates/world/src/owned.rs` and `crates/world/src/owned/**` are Bijection's own implementation of the owned model over `rtdb.store.v1` ("what RTDB's `rtdb.owned.*` actions did"). Bijection stopped calling the owned wire in `17bf8c823a3` ("stop calling rtdb.owned.Commit.v2", 2026-11-26).
- `crates/host/src/native/world/**` reaches storage only through that model and `crates/rtdb` (`store_v1.rs`, `store_v1/version_hold.rs`), whose only Flight actions are `rtdb.store.v1.{Read, Append, Watch, Rank, StorageSizes, PurgeFloor, FenceWriter, ClaimWriter, HoldVersion}`.
- No Bijection Rust or Go file sends an `rtdb.owned.*` or `rtdb.v1.*` action type.

So the fold has **zero code call sites** in Bijection. The remaining `rtdb.owned` strings fall into four groups:

| Bijection site | What it is | Change |
| --- | --- | --- |
| `external/control/control/infra/runtime/cell/hosting_managed_inbox.tf:63` `funded_mutation.flight_offer = "rtdb.owned.OfferFundedMutationClock.v1"` | a label in the conductor descriptor, hashed into `audience_service_scopes` (`bijection.audience-service-scope.v8`). No code reads it as an action. | `"rtdb.v1.OfferDecisionClock"`, the `rtdb.v1` form of the funded clock offer (A.6.2). The scope digest changes once, which the hard cutover allows. Funded-call semantics are unchanged: the funded path still books one decision-clock reading before one ordered append. |
| same file, line 66, `strict_receiver_append.action = "rtdb.owned.DecideHosted.v3"` | the same kind of label (an older action version that RTDB no longer serves) | `"rtdb.v1.Transact"` |
| `rtdb.owned/<code>` error strings in `crates/{world,kernel,store,host,cell,assembly}` (for example `crates/kernel/src/pipeline/store.rs:10888` `UNIQUE_TAKEN`, `crates/world/src/scope.rs:58-65`) | refusal codes that **Bijection's own** owned engine raises and matches. No RTDB reply carries them. | none required. They are Bijection-internal, so renaming them is Bijection's choice and outside B1. |
| `verification/verus/factstore_landing/{earlier_landing_model.rs:608-615,landing_native.rs:496,marker_read_model.rs:8-12,wire_laws.rs:139,area.json:1334}` | string constants inside Verus models of the earlier owned landing (`DecideHeldWorlds.v3`, `SwitchPreparedProposal.v2`, `revision_micros`, `present_micros`). They are proof inputs, not calls. | none required for RTDB. B1 renames them only if the models are re-pointed at `rtdb.v1`. |

Documentation that names old owned actions (`verification/serving-kernels/managed-acceptance.md`, `verification/declaration-catalog-deployment.md`, `verification/storage-local-execution-study.md`, `llm-wiki/**`) is already stale and needs no change for RTDB.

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
| M3a–M3f | Engine capabilities behind `rtdb.v1` (Appendix A.2–A.3, A.6), one per piece. No owned adapter is written. (a) deployment forks, including a cut after the base, served as `rtdb.v1.ForkDeployment` (W9). (b) transaction additions: `BranchClock`, `Op::SetClock`, `BranchCheck` in `Merge.checks`, and the wire gaps W1–W4 and W7 (`Put.rows_ipc` and DoPut `Transact`, check-only `Transact`, re-basing a Retained branch, `xt.branches` and `SetClock.proposal`, `Index.valid_at_micros`). (c) owned reads, search and text as `Query` on branch views (`Source.branch`, `Source.layer`, `At::Exactly`), plus `xt.table_usage` (W6). (d) owned changes as `Changes` at a cut, including a cut behind the retained view and `ChangesRequest.valid` (W5). (e) read fences (`At::Linearizable` on writer and follower, `observe_applied_position`). (f) assertion families on custody groups: `CustodyRelease.deny_after`, the rename to `rtdb.v1.CustodyRelease` (W10), and retired-Original readback (W8). Recovered partitions need no piece: they are deleted (A.2). | (a) `db/src/multi/fork.rs`, `node/src/multi_serving/fork.rs`, `flight-sql/src/v1/fork.rs` (new; the verb moves out of `flight-sql/src/admin.rs`). (b) `tx/src/transact.rs`, `db/src/multi/pipeline.rs`, `flight-sql/src/v1/transact.rs`, `query/src/branch_snapshot.rs` (`xt.branches`). (c) `flight-sql/src/v1/query.rs`, `query/src/branch_snapshot.rs` (`xt.table_usage`). (d) `flight-sql/src/v1/changes.rs`, `node/src/multi_serving.rs` (`changes` at a pinned cut). (e) `node/src/multi_serving/read_fence.rs` (new), `flight-sql/src/v1/exact_read.rs`. (f) `index/src/branches/custody_release.rs`, `flight-sql/src/v1/{custody.rs,original_family_readback.rs}`. Every piece adds its messages to `rust/proto/rtdb.v1.proto` and its terms to `dev/doc/rtdb-v1.allium`. | Each feature's existing cell and owned-action tests (A.4), rewritten as `rtdb.v1` conformance tests on `MultiServing` on H2. Fork: a child verifies against the parent's cut, a fork after the base replays `(base, cut]`, and the parent pin is released after the child's drain. World: a `Merge` with a stale `BranchCheck` is refused with `rtdb/requirement-failed`, and `SetClock` never moves a clock backwards (`rtdb/branch-clock`). Family: `RevokeCustodyGroup` closes every member permanently, and a release after `deny_after` is refused with `rtdb/erased-under-view`. | M1, M2 | E'. (b) runs first, after the `db` track (D): it owns the `Transact` wire and the branch apply, and (c), (d) and (f) read branch clocks. (a), (c), (d), (e) and (f) then run in parallel. Their source files are disjoint except for the one-line `mod` additions in `node/src/multi_serving.rs` ((a), (e); (d) edits `changes` there) and separate messages in `rtdb.v1.proto`, so each rebases onto the last landing. |
| M4 | Cell hosts `MultiServing` and serves only `rtdb.v1`, `rtdb.store.v1` and `rtdb.admin.v1`: `DirectoryAssignment`, install binds and commissions the stream in the cell root stream, the descriptor carries the journal binding, parked maintenance as an assigned writer, the reaper's recovery uses S3. The cell wires no `owned_world_host`. | the A.5 "port" list (`multi/src/{agent.rs,agent/writer_handoff.rs,process.rs,process/standalone.rs,admin.rs,deployment.rs,install.rs,capability.rs,control.rs,gateway.rs,flight_gateway.rs,store.rs,lease.rs,keys.rs,keys/unit.rs,keys/s3.rs,keys/assertion/family/managed.rs,load.rs,receiver_clock.rs,replay_broker.rs,replay_broker/{domain,staging,transfer}.rs,main.rs,lib.rs}`), `directory/src/lib.rs` | Create, write, park, maintain and reactivate a deployment on H1. Gateway routing unchanged. A repaired keeper fences the holder once. Quorum loss goes to salvage recovery through the reaper. A world (branch with a Held clock) forks, publishes, merges with checks and drops through the gateway on `rtdb.v1`. | M3a–f, S3 | F' |
| M5 | Delete the cell's default-engine hosting, both log providers, the duplicated engine modules (M1 list), `rtdb-logkeeper`, the simulation log model, `verification/multi` Lean and the `rtdb-logkeeper` Verus areas. Delete the whole `rtdb.owned` wire and its engine half (section 6). | the A.5 deletion list (120 cell source files, including `process/owned_worlds.rs` and `process/owned_worlds/**`), `multi/tests/ordered_journal.rs`, the A.4 deleted `tests/cell.rs` and `tests/s3.rs` cases, `rust/crates/logkeeper/**`, `simulation/src/{server.rs,check.rs}`, `db/Cargo.toml`, `rust/Cargo.toml`, `verification/multi/**`, the A.5 Verus areas, `verification/verus/*` (`rtdb-logkeeper` areas, `owned_landing_wire`, `held_worlds_order`), `verification/run.py`; the owned wire: `flight-sql/src/{owned_world.rs,owned_actions.rs,owned_actions/**,owned_family.rs,owned_landing_wire.rs,actions/owned_batch.rs}` and its dispatch in `flight-sql/src/{actions.rs,service.rs,config.rs,lib.rs,v1.rs}`; the owned engine half in `node/src/node/{owned_*,historical_owned_read,hosted_control*,hosted_observation}.rs`, `node/src/node.rs` and `node/src/ordered_index/**`; the owned types in `tx`, `types` and `search`; `server/src/{runtime.rs,config/mod.rs}` owned config | Workspace builds with no `ordered_logkeeper` or `rtdb_logkeeper` symbol, and the cell has no `rtdb_node::Database` use. `rtdb-multi --help` lists no ordered or `logkeeper` subcommand. No source file contains `rtdb.owned.` or `OwnedWorldHost`, and Flight `ListActions` lists only `rtdb.v1.*`, `rtdb.store.v1.*` and `rtdb.admin.v1.*` actions plus the Flight SQL basics. Default-mode tests pass unchanged. | M4 | G' |
| P10 | Tests, docs and infrastructure sweep: rewrite the remaining consensus tests on the writer-driven local cluster, delete docs and benches, Terraform | the test files listed in section 6, `dev/doc/*`, `verification/results/*`, `rust/bench/*`, `aws/terraform/rtdb-cluster/*`, `allium/rtdb-multi.allium`, `AGENTS.md`, `rust/DESIGN-DIVERGENCES.md` | `cargo test -p rtdb-db -p rtdb-server -p rtdb-lineage -p rtdb-journal-logkeeper`. `terraform test`. | P3–P9 | G |
| P11 | Pin the Logkeeper deletion commit (consensus, `ordered` and classic all deleted) and drop `consensus-testing` | `rust/Cargo.toml`, `rust/Cargo.lock`, dev-dependency features | workspace builds with no `consensus`, `ordered_logkeeper` or `rtdb_logkeeper` symbol | P10, M5, Logkeeper deletion | H |
| B1 | Bijection seams and CLI surface (section 8), including `logkeeper_commit`, the cell Terraform switch to `module.rtdb_logkeeper` keepers + repairer, and the two `rtdb.owned` descriptor labels in `hosting_managed_inbox.tf` (lines 63 and 66), which become `rtdb.v1.OfferDecisionClock` and `rtdb.v1.Transact`. Bijection has no `rtdb.owned` code call site, so the wire fold changes no Bijection Rust and no funded-call semantics. | Bijection files in section 8 | Bijection timed append wire test. Recovery reader binding test. Settlement anchor test. `terraform validate` of the cell runtime. | P9, M4 | after F, F' |

Within each group:
- **A**: P1, P2 and P4 are fully parallel. R1 follows P2, and P3 follows R1. R1 touches only `Stream::id` in `db`, so it runs beside P5.
- **B, C, D**: sequential, because they share `db/src/journal.rs` and `replay.rs`. They can run beside P2–P4.
- **E** needs P2, P3 and P7.
- **F** follows E because it shares `recovery.rs`. Its non-server half (`lineage`, `timed_store.rs`, `flight-sql`) can start after P2 in parallel with B–E if it is split out.
- **The salvage track (S1 → S2 → S3)**: S1 runs beside the `db` track. S2 needs P6. S3 sits between P8 and P9 on `recovery.rs`.
- **The engine-merge track (M1 → M2 → M3a–f → M4 → M5)**: M1 starts at once. M2 follows the `db` track. M3b runs first, then **the other five M3 pieces run in parallel** with each other and with E, F and G. M4 touches only `rust/crates/multi` and `directory`. M5 also deletes the owned wire in `flight-sql`, `node`, `tx`, `types`, `search` and `server`. Its only overlap with other pieces is the deletion of whole files and of owned arms in `flight-sql/src/{actions.rs,service.rs}`, so it runs last on the track.
- **P0 needs** the harness (section 4.14) on Logkeeper `main` together with the writer-driven stack.

Per the owner's rule, format only the changed files. Never run workspace `cargo fmt`.

## 10. Open questions for the owner

None remain. The coordinator decided on 2026-11-29:
- one journal and one engine, with the hosted cell ported onto `MultiServing` (section 4.12);
- `rtdb-logkeeper` is deleted;
- the harness is Logkeeper's (section 4.14);
- salvage is the preferred recovery source, backed by A8 (section 4.8).

The owner decided on 2026-11-29 to fold `rtdb.owned` into `rtdb.v1` with no compatibility layer (section 0, A.6). Two readings in this spec follow from it and are recorded for review:
- **Deployment forks move into `rtdb.v1`** as `rtdb.v1.ForkDeployment` (W9), because the decision names them as `rtdb.v1` operations. `rtdb.admin.v1` keeps the rest of the deployment lifecycle.
- **The owned engine half on `rtdb_node::Node` is deleted** with the wire (section 6), because nothing else calls it. The default mode's Kafka/XTDB engine, its SQL surface and the `kafka` crate are unchanged.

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

   The port therefore **maps** owned concepts onto these concepts. It does not copy `OwnedForkCut`, `HeldTextCorpus` or the overlay machinery into `MultiServing`.
7. **The spec's M5 list had two mistakes.** `lease.rs` is the member liveness lease (`RenewLease`/`ExpireLease`), which is cell-specific: it stays, and only `reclaim_logkeeper` goes. `store/exact_retirement.rs` is ordered-provider retirement: it is deleted in M5, not edited in M4.

### A.2 Feature inventory

For each feature: where it lives today, its journal-native form under this spec, the files that move or go, and its tests. `T` is the number of in-file unit tests. Integration tests are in `rust/crates/multi/tests`.

| # | Feature | Lives today | Journal-native form in `MultiServing` | Files moved / deleted | Tests |
| --- | --- | --- | --- | --- | --- |
| F1 | **Deployment fork** (latest checkpoint, past block, time after the checkpoint; same-org by reference, cross-org by copy) | cell `admin.rs` (`fork*`, `fork_with_tail`, ~587–950), `reference.rs` + `reference/**`, `archive.rs` (`reference_fork_checkpoint`, `copy_fork_checkpoint`), `replay_broker` (`enroll_fork`, `record_fork_basis`); engine `rtdb_replication::ForkEvents`, `logs::transactions_until`, `rtdb_logkeeper::open_reader/open_writer` | Child incarnation stream bound in the cell root stream. The parent writer runs `pin_managed_checkpoint(base, target = child)`. The child installs a restore `Checkpoint` from `restore_managed_checkpoint`, plus the parent records `(base.through, cut]` read with `read_through` and verified under the parent's `AuthenticatedCut`, then writes its own checkpoint and `record_native_checkpoint_drain`. The parent releases the pin on the drain. Same-org sharing becomes native dependent custody (`native_dependent_custody*`). Cross-org becomes `claim_native_checkpoint_copy`. Only the `(base, cut]` suffix is new (A.3.4). | new `db/src/multi/fork.rs`, `node/src/multi_serving/fork.rs`. Cell `admin.rs` `fork*` is rewritten (M4). Deleted: `reference.rs`, `reference/{custody.rs,custody/admission.rs,manifest_step.rs}`, the fork half of `archive.rs`, `archive/stage.rs` | cell.rs `a_fork_starts_from_its_parents_data_and_diverges_and_a_deletion_leaves_nothing_readable`, `a_fork_at_a_past_block_holds_that_blocks_state_and_diverges_from_it`, `a_fork_at_a_time_after_the_checkpoint_holds_the_tail_up_to_it`, `a_fork_publishes_and_trims_only_after_adopting_a_block_from_its_own_log`, `a_cross_organisation_fork_owns_its_checkpoint_and_survives_erasure_of_its_source`; s3.rs `a_cell_keeps_its_deployments_forks_and_deletions_in_s3`; `reference.rs` T16, `admin.rs` T13 (fork part) |
| F2 | **World fork** (writable child world over a retained parent cut; retained, overlay, drop, renewal) | cell `archive/writable_world.rs`, `writable_world/fork_pin.rs`, `process/owned_worlds.rs` (`fork_world_checked`, `commit_world_batch`); engine `OwnedWorldFork`, `OwnedForkCut`, `OwnedWorldSection`, `OwnedWorldEffect`, `OwnedRootSection` | A branch in the deployment's own stream. The world is `Op::Fork { child: world, from: (MAIN, cut), writable, expires_at }`. Overlay writes are branch `Put`/`Delete`. Drop is `DropBranch`. Renewal is `Renew`. A retained parent is the branch's base cut, which the index keeps while the branch lives. No overlay merge is needed: a branch is one index view. | no new serving module: branch ops already apply in `db/src/multi/pipeline.rs`, and the wire is `rtdb.v1` (A.6.2, worlds). Deleted: `archive/writable_world.rs`, `writable_world/fork_pin.rs`, `process/owned_worlds.rs` | `writable_world.rs` T4; ordered_journal.rs `installed_owned_reads_hold_their_cut_and_retry_a_discarded_reply` (behaviour only; the test file is deleted); flight_gateway.rs `applied_owned_read_pins_the_catalog_without_reserving_or_delegating_a_present`. Bijection's `crates/world/src/owned/conformance/{worlds,world_cuts}.rs` is the external conformance suite. |
| F3 | **World clock** (`Retained`, `Held { start }`, `Proposal`; clock slots; decision clock) | engine `WorldClockRequest`, `rtdb_types::WorldClockMode`, `rtdb_tx::OwnedClockSlot`, `DecisionClock`/`CertifiedDecisionClock`; cell `archive/writable_world{,/held}.rs` (`ClockCut`), `receiver_clock.rs` (directory-published decision clock) | **Gap A.3.1.** A branch has `expires_at` but no clock. Proposed: `BranchClock` on `Op::Fork` and an `Op::SetClock`. The clock source stays the certified decision clock. The cell's directory publisher (`receiver_clock.rs`) is kept as that source. | `tx/src/transact.rs`, `db/src/multi/pipeline.rs` (apply), `flight-sql/src/v1/transact.rs` + `rtdb.v1.proto` (wire). `receiver_clock.rs` is ported (M4). | `archive/writable_world/held.rs` T4 (the `temporal_admission` Verus area covers `held.rs`); Bijection world-cut conformance |
| F4 | **Proposal settlement** (a world lands into Root under capacity and uniqueness checks and witnesses) | engine `OwnedWorldWitness`, `OwnedWorldObservations`, `OwnedRootSection.checks`, `rtdb_tx::HostedControlWrite`, `WorldConstraintArchive` (implemented by cell `held.rs` `WorldArchive`) | **Gap A.3.1.** `Op::Merge { from, into }` has no read-set checks. Proposed: `Merge { from, into, checks }`, where the checks are the world's witnesses, validated at apply against `into`. Capacity and uniqueness are `Op::Declare` declarations checked at apply. | as F3. Deleted: `held.rs` `WorldArchive` | `held.rs` T4; Bijection `crates/world/src/owned/worlds.rs` |
| F5 | **Owned reads on a held world** (range, count, measure, identity pages, path columns, versions, shared-column census) | engine `range_owned_cut`, `count_owned_cut`, `measure_owned_cut`, `stable_owned_path_columns`, `path_columns_at_cut`, `OwnedIdentityPageOutput`, `archived_versions_at_cut`, `archived_path_touch_at_cut` (`node/src/ordered_index/**`, `node/src/node/owned_identities.rs`); cell `archive/writable_world/{held,held_overlay_merge,held_shared_columns}.rs` | Queries on the branch's `QueryView` (`retained_view` at the branch cut). A past cut is read through `pin_checkpoint_at` + `open_pin`. The owned ordered-index pages become the branch index's own pages. | `rtdb.v1.Query` on the branch (`flight-sql/src/v1/query.rs`); no new serving module. Deleted: `held.rs`, `held_overlay_merge.rs`, `held_shared_columns.rs`, `journal/owned_read.rs`, `journal/read_selection.rs` | `held_overlay_merge.rs` T1; ordered_journal.rs installed owned reads; Bijection `ReadHeld*` actions |
| F6 | **Owned search and text** (ranked search, nearest, held text corpus, text shadows, declared search paths) | engine `rtdb_search::{OwnedSearchBatch, HeldTextCorpus, TextShadows, owned_text_column, owned_search_analyzer, rank_owned_overlay_batch, nearest::{HeldVectorOverlay, owned_nearest_batch}}`; cell `held.rs`, `held_projection.rs` | Queries on the branch view with `MultiServing`'s existing `sql.search`, `sql.nearest-table` and ranked IVF. A search path is an `Op::Declare` declaration. `HeldTextCorpus`, `TextShadows` and `HeldVectorOverlay` are not ported: they merge a parent archive with a world overlay, and a branch view is already merged. The journal is unchanged. | `rtdb.v1.Query` (`RTDB_SEARCH`, `RTDB_NEAREST`, `RTDB_HYBRID`, `ranked_ivf`). Deleted: `held_projection.rs` | `held_projection.rs` T2; cell.rs `a_local_cell_retains_search_history_without_directory_page_release`, `prepared_statements_keep_their_bound_search_path_across_a_move` (search path is pgwire, kept) |
| F7 | **Merged and archived changes at a cut** (Root plus world relations, after/through edges, reverse) | engine `OwnedMergedChanges`, `OwnedChangeEdge`, `ChangeEdgeOrder`, `archived_changes_at_cut`, `OWNED_MERGED_CHANGE_RELATIONS` (`node/src/node/owned_changes{,/group}.rs`); cell `held.rs`, `process/owned_worlds.rs` | `MultiServing::changes(Changes { branch, tables, after, until, order })` over the index view at the cut (`ChangeHistory`). A cut behind the retained view reads the pinned checkpoint's index. Edges map to `Basis`. The journal is unchanged. **This corrects section 4.12's earlier "`read_through` to the cut".** | `rtdb.v1.Changes` (`flight-sql/src/v1/changes.rs`). Edges become `Basis` bounds, so no edge-mapping module exists. | `held.rs` T4; Bijection change-feed conformance |
| F8 | **Read fences** (linearizable read, deposed holder refused, active-call and transaction-custody holds, hosted source receipt, applied read floor) | engine `rtdb_node::ReadFence` (`node.rs:73`: `confirm`, `archive_history`, `hold_active_call`, `hold_transaction_custody`, `confirm_hosted`), `AppliedReadFloor`, `ReplicaReadIndex`/`ProtectedReadIndex` (`resources.rs:19,37`), `rtdb_replication::TermFence`; cell `process.rs` `FenceSlot`, `logs.rs` `LogletReadIndex`/`OrderedReadIndex`, `journal/log.rs` | `confirm` on the writer: after reading, `head()` must equal the writer's own last committed LSN, otherwise `NOT_HELD`. On a follower: wait until `applied >= head()`. `hold_active_call` and `hold_transaction_custody` are `WritePipeline` admission under the seal. `confirm_hosted` returns `(incarnation, applied Basis)`. `AppliedReadFloor` is `check_delivery(basis)`. The `ReplicaReadIndex` protection is `retained_view` + `Hold`. `TermFence` is replaced by seal + `Lease` order and deleted. | new `node/src/multi_serving/read_fence.rs`. Ported: `process.rs`. Deleted: `logs.rs`, `journal/log.rs` | cell.rs `a_deposed_holder_refuses_a_linearizable_read_instead_of_serving_it_stale`, `a_linearizable_subscriber_refuses_to_pin_a_basis_after_its_ensemble_is_sealed`, `a_partitioned_holder_cannot_commit_once_another_member_takes_over`, `the_hosted_source_barrier_refuses_a_missing_directory_checkpoint`, `a_frozen_checkpoint_confirms_only_await_tokens_it_covers` |
| F9 | **Recovered partitions** | engine `rtdb_replication::RecoveredPartition`; cell `archive/replica_suffix.rs`, `archive/read_world.rs`, `archive/reader/owned_inventory.rs` | **None needed.** Replay is `find_base` + replay (`MultiFollower`, `replay_follower`). A past cut is `open_pin`. A restored cut is `restore_managed_checkpoint` / `install_portable_backup`. | Deleted: `replica_suffix.rs`, `replica_artifact.rs`, `read_world.rs`, `reader.rs`, `reader/owned_inventory.rs`, `table_history.rs` | `replica_suffix.rs` T6, `read_world.rs` T1, `owned_inventory.rs` T1; cell.rs `a_recovering_subscriber_keeps_its_suffix_through_a_concurrent_trim` (rewritten as a follower re-base after trim, P6) |
| F10 | **Assertion families** (family vault, fences, native and root landings, response release holds, transfer, world-rank transfer, retired-Original reads, assertion deadlines) | engine `node/src/node/hosted_control{,/retired_original}.rs`, `hosted_observation.rs`, `serving/custody_release*`; cell `keys/assertion*/**`, `process/owned_worlds/assertion_families/**`, `family_custody.rs` | **Gap A.3.2.** Families map onto custody groups. A family is one `CustodyGroupId`. Its members are `PlaceCustodyRow` rows. A landing is `LandCustodyBranch` / the `rtdb.v1` original-family landing. A fence is `RevokeCustodyGroup`, which is permanent. A response hold is `CustodyRelease` + `AdmitCustodyResponse`. The vault is `TokenAuthority::custody_vault()`. Retired-Original reads have no form yet. | custody-group ops in `tx`/`db` and `rtdb.v1.CustodyRelease` (`flight-sql/src/v1/custody.rs`); no new serving module. `keys/assertion/family/managed.rs` (already on `MultiServing`) moves to `src/managed_transfer.rs`. Deleted: every other `keys/assertion*` file, `keys/occurrence.rs`, `keys/s3/{assertion_deadline,assertion_family}.rs`, `process/owned_worlds/assertion_families/**`, `family_custody.rs` | `keys/assertion/family.rs` T5, `world_rank_transfer.rs` T8, `assertion_deadline.rs` T4, `family/{release,transfer}.rs` T2 each, `native_landing.rs`, `root_landing.rs`, `managed.rs`, `issuer.rs`, `assertion.rs` T1 each, `retired_world_rank.rs` T2, `inherited_rank.rs` T1, `family_custody.rs` T2 |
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

**A.3.1 World clocks and Proposal checks (F3, F4).** Branches have no clock and `Merge` has no read-set checks.

Proposed transaction changes, in `tx/src/transact.rs` with apply in `db/src/multi/pipeline.rs`:

```rust
pub enum BranchClock {
    Retained,                          // the branch reads its base cut; no clock
    Held { start: Option<Timestamp> }, // clock starts at `start` (or the fork's commit time) and moves only by SetClock
    Proposal,                          // like Held, and may only end by Merge or DropBranch
}
Op::Fork { child, from, writable, expires_at, clock: BranchClock }
Op::SetClock { branch, at: Timestamp, proposal: bool } // refused if `at` < current clock or the branch is Retained; `proposal` turns Held into Proposal, one way (A.6.4 W4)
Op::Merge { from, into, checks: Vec<BranchCheck> }   // all checks validated against `into` at apply; any failure refuses the whole merge
pub enum BranchCheck {
    Absent { table, id, valid_at },                  // OwnedWorldWitness::Point with no revision
    Unchanged { table, id, revision },               // OwnedWorldWitness::Point with a revision
    RangeUnchanged { table, range, frontier },       // OwnedWorldWitness::Relation / range witness
}
```

The clock value comes from the engine's certified decision clock (`CertifiedDecisionClock`). The cell's `receiver_clock.rs` directory publisher remains the clock source for cell deployments, and server Multi uses its own. Capacity and uniqueness stay `Op::Declare` declarations, checked at apply, as for any table. Every guarantee is checked in the deployment's own ordered apply, so G3 holds without any journal change. M3b owns this change and runs after the `db` track.

**A.3.2 Assertion families on custody groups (F10).** Most of the mapping exists (F10 row). Two pieces are missing.
- *Assertion deadline.* After the deadline, a fenced family is replaced by a durable denial. Proposed: `CustodyRelease` gains a `deny_after: Timestamp`. Apply records the denial once the decision clock passes it.
- *Retired-Original reads* (`RetiredOriginalFamilySource`). After an Original deployment retires, its families' copies must stay readable. Proposed: `retire_deployment` (`DeploymentRetirement`, which exists) pins the final checkpoint under a managed pin whose target is the custody vault. Retired family reads open that pin (`open_pin`). Erasure of the retired deployment waits for the family's last copy to settle, through the same native dependent custody roster.
- The vault stays the engine's `TokenAuthority` custody vault. The cell's separate S3/Dynamo assertion vault records (`keys/s3/assertion_*`) are deleted. The cell keeps only deployment keys.

**A.3.3 Scan fragments (F15).** No `MultiServing` hook exists, and none is proposed. Fragments split a scan by trie prefix across cell readers. That is a default-engine layout optimisation, and branch storage has no trie prefixes. Large deployments scale reads through followers (`assign_follower`, read width). If a benchmark later shows a single-follower scan bound, the design would be a `MultiServing` query option that splits by branch-index key range over followers. That is not part of this plan.

**A.3.4 Deployment fork after the base (F1).** `pin_checkpoint_at` pins only exact checkpoint bases. A fork at a time after the checkpoint needs the parent records `(base.through, cut]`. Proposed `db/src/multi/fork.rs`:

```rust
pub struct ForkExport { base: PinnedExport, cut: AuthenticatedCut, suffix: Vec<VerifiedLeaf> } // suffix = records (base.through, cut]
impl MultiDatabase {
    pub async fn fork_export(&mut self, cut: Lsn, target: ManagedCheckpointTarget) -> Result<ForkExport>;      // parent writer: pin + read_through + inclusion
    pub async fn restore_fork(&mut self, export: &ForkExport, reservation: ManagedCheckpointReservation) -> Result<BranchCut>; // child: restore base, replay suffix, own checkpoint
}
```

The suffix is verified leaf by leaf against the parent's anchor, and replay is the ordinary apply. The parent's pin is released by the existing drain protocol. The tail check that refuses owned schemas in a fork tail (`fork_with_tail`) is no longer needed, because owned relations are ordinary tables on branches. Same-org versus cross-org is the existing native dependent custody versus native copy choice.

**A.3.5 Owned wire surface (decided 2026-11-29).** The owner decided to retire `rtdb.owned.*` and leave RTDB with one client protocol, `rtdb.v1`. No `OwnedWorldHost` implementation is written, `node/src/multi_serving/owned.rs` does not exist, and no compatibility layer is kept. A.6 maps every owned action to its `rtdb.v1` form, and A.6.4 lists the ten wire gaps with designs. Bijection is unaffected, because it no longer calls `rtdb.owned` (section 8).

**A.3.6 Replay broker re-basing (M4).** The broker stays (section 4.12), but today its payload model is default-engine:
- `rtdb_storage::log` replica payloads;
- `ordered_logkeeper::ordered::Placement` in `replay_broker/domain.rs`;
- `rtdb_logkeeper` certified ranges in `staging.rs` and `transfer.rs`;
- fork events and erasure origins.

Under one engine, its read-tier replay reads the deployment stream (`read_through` + `HistoryInclusion`). Its fork duties go to F1, and its erasure duties go to F13. M4 rewrites `replay_broker.rs` and `replay_broker/{domain,staging,transfer}.rs` on these terms. `replay_broker/fork_resolution.rs` (Verus) stays.

### A.4 Tests

- `tests/ordered_journal.rs` (12 tests): deleted (provider).
- `tests/cell.rs` (112 tests): rewritten on H1 (Logkeeper's local writer-driven cluster). The cases that test deleted behaviour are deleted:
  - logkeeper placement, drain and decommission: `a_drained_logkeeper_is_balanced_off_released_and_decommissioned_while_its_deployment_keeps_serving`, `a_draining_logkeeper_keeps_its_lease_and_its_deployments_leave_it_at_their_next_claim`, `an_evacuated_logkeeper_is_decommissioned_only_once_no_deployment_retains_its_journal`, `a_journal_placement_moves_a_held_deployment_onto_the_named_journals_and_keeps_its_history`, `a_new_holder_moves_a_degraded_stream_to_live_logkeepers`, `deletion_drops_a_recorded_copy_outside_the_current_ensemble`, `acceptance_audit_matches_one_exact_entry_after_quorum_recovery`;
  - log trim and replacement: `a_stream_is_trimmed_below_its_last_published_block_and_still_recovers`, `journal_replacement_keeps_acknowledged_history_after_interrupted_trim` (covered by P6/P7 tests);
  - packs, compaction and fragments: `a_small_flush_writes_one_pack_and_its_catalog`, `a_compaction_worker_compacts_a_deployment_its_holder_does_not`, the three fragment tests (F15);
  - the archive tests in F11, which are rewritten on portable backup where the behaviour survives (restore, cold snapshot mismatch) and deleted where it is pack-specific.
- `tests/s3.rs` (9 tests): `a_flush_recovers_a_pack_whose_s3_completion_reply_was_lost`, `a_holder_paused_at_a_pack_upload_cannot_replace_its_successors_block`, `the_hosted_reaper_retires_only_the_archived_version_of_an_original_replay_pack`, `the_hosted_reaper_tombstones_an_original_replay_pack_in_an_enrolled_bucket` and `ordered_index_erasure_retires_the_old_hosted_provider_generation` are deleted (pack format or provider). The other four are rewritten.
- `tests/chaos.rs`, `flight_gateway.rs`, `footprint.rs`, `load.rs`, `common/mod.rs`: rewritten on H1. `common/mod.rs` drops `rtdb_logkeeper::ServerOptions` and `SearchFileFormat`.
- Unit tests go with their files (A.5). The owned-surface tests (F2–F7, F10, the `flight-sql/src/owned_actions/*_tests.rs` files and the owned case in `tests/flight_gateway.rs`) are deleted with the wire. The behaviours they cover are rewritten as `rtdb.v1` conformance tests in the M3 pieces on H2, one per A.6 row group. Bijection's external owned conformance suite (`crates/world/src/owned/conformance/**`) runs over Bijection's own store and is unaffected.

### A.5 Exact cell file lists

All paths are under `rust/crates/multi/src`. The 162 files split into three lists:
- **delete**: 120 files, 58.3k lines;
- **port**: 25 files, 23.3k lines, edited in M4;
- **keep**: 17 files, 3.8k lines, unchanged.

**Delete (M5, after M3a–f and M4 have replaced what they serve):**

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
keys/assertion/family/world_rank_transfer.rs keys/assertion/family/world_rank_transfer/landed.rs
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
relay.rs replica_retention.rs residence_trace.rs
store/exact_retirement.rs store/exact_retirement/tombstones.rs store/publication_retirement.rs
store/replay_retirement.rs store/replay_retirement/hosted.rs
```

Also deleted: `rust/crates/multi/tests/ordered_journal.rs`, the A.4 test cases, and these `Cargo.toml` dependencies of `rtdb-multi`: `rtdb-logkeeper`, `ordered-logkeeper`, `rtdb-replication`, `rtdb-maintenance` (used only by `archive/table_history.rs` and `store.rs` pack retirement). `rtdb-storage` stays for object stores and sealing.

**Port (M4, edited in place):**

| File | What changes |
| --- | --- |
| `agent.rs` | Inlines `pressure_candidate` from the deleted `directory_bypass.rs`, whose other predicates exist only for installed names. Open, await leadership, subscribe and snapshot go onto `MultiServing` + `DirectoryAssignment`. Deleted: `activate_ordered`, `subscribe_ordered_fresh`, `await_ordered_cut`, `reconcile_ordered`, `flush_and_adopt`, `publish_checkpoint`, `publish_and_trim`, `bound_tails`, `reconcile_compaction`, `pin_suffix_at`, and logkeeper range certification. Kept: claim, park, residency, pressure, activation limits, quarantine and `Handler`. |
| `agent/writer_handoff.rs` | The audience writer handoff becomes `WriterRelease` by the old holder and `seal` by the new one (section 4.12) |
| `process.rs` | `start_node` builds `MultiServing` (no `Node`, `FenceSlot`, `HolderRelay` or `LogkeeperLogFactory`) and serves `rtdb.v1` through it. No `owned_world_host` is wired. Deleted: `start_logkeeper`, `RunningLogkeeper`, `LogkeeperSettings`. |
| `process/standalone.rs` | Uses the default local log for non-Multi work, or three loopback keepers (section 4.13). No embedded logkeeper. |
| `admin.rs` | `fork*` on F1. Deleted: `audit`, `audit_acceptance_quorum`, `flush_checkpoint`, and the logkeeper copy/retire calls in disposal and `prepare_cell_move`. |
| `deployment.rs` | Keeps `CellStorage`, namespaces and replica ranking. `DatabaseConfig` becomes MultiDatabase options. Deleted: `LogkeeperLogConfig`, `select_logkeepers`, `ensemble_servers`, `journal_endpoint`, `write_quorum`. |
| `install.rs` | Install binds and commissions the stream in the cell root stream. Deleted: the `with_installed_cell` branch. |
| `capability.rs` | The attachment is the `MultiServing` attachment. Deleted: the ordered placement grant. |
| `control.rs` | Deleted: the `OrderedActivation`, `OrderedPredecessor`, `EnrollInstalledFork` and `SqlErasureStaged` variants |
| `gateway.rs` | Deleted: `route_ordered*`, `ordered_placement`, installed routes. Absorbs `GatewayRoutes` lookup from `journal/hosted.rs` if still needed. |
| `flight_gateway.rs` | Deleted: the ordered enrollment cookie field |
| `store.rs` | Keeps `GarbageStore`, the reaper and `ScopedWriter`, adapted to `rtdb_store::ObjectStore`. The reaper's pack/block reachability becomes `Reachability`. Deleted: `FencedStore`, `CellStoreFactory`'s `RemoteStorageFactory` impl, `DirectoryPublications` slot sealing. |
| `lease.rs` | Deleted: `reclaim_logkeeper` (`MemberRole::Logkeeper`). The member lease stays. |
| `keys.rs`, `keys/unit.rs`, `keys/s3.rs` | Deployment keys stay. Deleted: assertion, journal-payload and capture hooks, and the ordered `Placement` scope. |
| `keys/assertion/family/managed.rs` | Moves to `src/managed_transfer.rs` (already a `ManagedCheckpointProvider` over `MultiServing`) |
| `load.rs` | The tail metric comes from the new `MultiServing` tail accessor (F18) |
| `receiver_clock.rs` | Publishes the certified decision clock that `BranchClock` reads (A.3.1) |
| `replay_broker.rs`, `replay_broker/{domain,staging,transfer}.rs` | Re-based per A.3.6 |
| `main.rs`, `lib.rs` | Deleted subcommands: `ordered-journal`, `initialize-ordered-journal`, `ordered-route`, `ordered-reserve-repair`, `ordered-seal-repair`, `ordered-install-repair`, `ordered-enroll`, `ordered-withdraw`, `ordered-dispose-worker`, `ordered-dispose-expired-worker`, `ordered-archive-identity`, `prepare-ordered-deployment`, `logkeeper`, `decommission-logkeeper`, `release-journal-copy`, `place-journals`, `bind-journal-inventory`, `audit-log`, `audit`, `audit-acceptance`, `custodian`, `custody-enroll-installed-fork`, `stage-sql-erasure`, `capture`, `stage-checkpoint`, `read-checkpoint-stage`, `restore`. Deleted flags: `--installed-journals`, `--installed-cell`, `--journal-balance`, `--journals`. `lib.rs` drops the deleted modules. |

**Keep (unchanged):**

```text
admin/cell_attempts.rs admin/holder.rs admin/holder_handoff.rs agent/writer_handoff_decision.rs
cell_attempt.rs cells.rs cells/dynamo.rs hold_release.rs keys/delivery.rs keys/dynamo.rs
keys/s3/units.rs member_probe.rs read_width.rs replay_admission.rs replay_broker/fork_resolution.rs
replay_deadline.rs session.rs
```

`session.rs` relies on `rtdb_node::{NOT_HELD, REPLICA_BEHIND, IDEMPOTENCY_KEY_PARAMETER}`, and `MultiServing` must keep their meaning.

**Verus areas that follow the deleted files** (`verification/verus/<area>`, removed in M5 together with their `verification/run.py` entries):
- `catalog_cut`, `catalog_reader_admission`, `checkpoint_copy_budget`, `checkpoint_metadata`, `erasure_commit`, `exact_reclamation`, `held_world_fork_pin`;
- `installed_append_binding`, `installed_custodian_retention`, `installed_directory_bypass`, `installed_owned_read`, `installed_read_selection`;
- `journal_custody`, `key_enrollment`, `ordered_recovery_cursor`, `owned_archive_files`, `pack_extent`;
- `reference_manifest`, `reference_read_admission`, `replica_trim`, `serving_prefix_retirement`, `serving_replay_handoff`, `survivor_checkpoint`, `temporal_admission`.

`installed_adapter` keeps only `admin/holder_handoff.rs` and drops `journal/adapter_command.rs`. These areas stay: `audience_writer_handoff`, `cell_transfer_attempt`, `fork_custody`, `member_probe`, `receiver_clock`, `replay_admission`, `replay_deadline`. `verification/lean/JournalCustody.lean` models the deleted `admin/{decommission,release}.rs` and goes too. `verification/multi/**` goes as in section 6.

### A.6 Owned action mapping (`rtdb.owned` → `rtdb.v1`)

2026-11-29, from RTDB `main` `4a170a2c98`, for the owner decision in section 0. Scope:
- all 173 `rtdb.owned.<Name>.v<N>` action types in `rust/crates/flight-sql/src` (`owned_actions.rs`, `owned_actions/**`, `owned_family.rs`);
- the 40 `rtdb.owned.<key>` metadata keys that owned replies carry.

Every action either gets an `rtdb.v1` form or is deleted because the engine already does its job. Where a form needs a small `rtdb.v1` addition, A.6.4 lists it as one of ten gaps (W1–W10). None stays a special case.

#### A.6.1 Conventions

**Requests.** An owned request is a hand-framed big-endian body, usually starting with a 16-byte held handle and carrying Arrow IPC groups. An `rtdb.v1` request is a protobuf message from `rust/proto/rtdb.v1.proto`. `Query` and `Changes` are DoGet tickets that return Arrow frames and then a protobuf trailer. Every other verb is DoAction `rtdb.v1.<Verb>`. The consumer contract is `dev/doc/rtdb-v1.allium`.

**Identities.**
- A held handle becomes a `Basis`. `OpenExactRead` retains that basis while the client reads.
- A world UUID becomes a branch name. The cell uses `w/<uuid hex>`. The Root is `main`.
- A held read of a world sets `Source.branch` to the world's branch.
- A family UUID becomes a 16-byte `CustodyGroupId`.

**Metadata keys become columns or trailer fields.**

| Owned key | `rtdb.v1` |
| --- | --- |
| `present_micros` | `QueryTrailer.system_time_micros` |
| `revision_micros`, `version_micros`, `version_revision` | the row's `_system_from` column. Its `Basis` is a `Guard.version.written` value. |
| `valid_micros`, `valid_from_micros`, `valid_to_micros` | `_valid_from`, `_valid_to` and the query's valid-time selection |
| `event_position`, `change_position` | `observe_applied_position` (Query) and `observe_applied_positions` (Changes) |
| `receipt_tx_id`, `receipt_clock` | `Receipt.basis`, `Receipt.system_time_micros` |
| `range_witness`, `world_point_witness`, `world_range_witness`, `search_witnesses` | `QueryTrailer.claim`, checked by `Guard.unchanged` or by `BranchCheck` at merge |
| `identity_more`, `spatial_more` | `QueryTrailer.next` (resume with `Page.after`) |
| `change_complete`, `change_coverage_micros` | `ChangesTrailer.complete`, `ChangesTrailer.through` |
| `change_edge_kind`, `change_time_projectable` | dropped. A change's edge is its `Basis` bound, and every change has a system time. |
| `world_shadowed`, `frozen_world_winner` | a `LAYER_LOCAL` read of the branch: a row there is the overlay winner |
| `assertion_line`, `assertion_ordinal`, `assertion_ordinals` | the custody occurrence in `xt.custody_placements` |
| `assertion_held_reading_micros`, `until_micros` | `DecisionClockOffer.reading_micros`, `Window.before_micros` |
| `search_total`, `search_scope`, `nearest_approximate`, `spatial_exact`, `spatial_next_distance_m`, `spatial_filter` | result columns and arguments of `RTDB_SEARCH`, `RTDB_NEAREST` and spatial SQL (`ORDER BY` distance, `WHERE` filters) |
| `expiry_candidate_state`, `expiry_candidate_through`, `expiry_diagnostic_cutoff`, `expiry_next_eligible_micros` | `_valid_to` and the table's `Ttl` declaration |
| `protected_carrier_coverage`, `revealed.v1` | `QueryTrailer.custody_release_inventory` and `rtdb.v1.CustodyRelease` |

**Errors.** Owned refusals travel as `xtdb-anomaly-bin` JSON with `rtdb.owned/*` codes. `rtdb.v1` refusals travel as `rtdb-error-bin`, the protobuf `rtdb.v1.Error { category, code, message, feature, retry_after_millis }`, and the gRPC status follows the category. The **error class** is `Error.category`. RTDB has no `x-rtdb-class` header. The tables give each class as `Category / code`. A code is only promised to clients if it is in the stable list of `flight-sql/src/v1/error.rs::detail`. A.6.3 lists the codes this fold adds to it. Some refusals are common to every row and are not repeated:
- a malformed body: `Incorrect / rtdb/invalid-request`;
- a missing credential or grant: `Forbidden / rtdb/forbidden`;
- a feature that is off: `Unsupported / rtdb/unsupported` with `feature` set;
- a memory or slot limit: `Busy / rtdb/busy` with `retry_after_millis`;
- no live writer: `Unavailable / rtdb/no-writer`. This replaces `rtdb.world/unavailable`.

#### A.6.2 Mapping

**Schema and layout (17).**

| Owned actions | `rtdb.v1` form | Request | Response | Error classes |
| --- | --- | --- | --- | --- |
| `Create.v1`, `DeclareRelation.v1`, `DeclareRelation.v2`, `DeclarePath.v1` | `Transact { ops: [Declare { table, schema }], [Declare { table, index: ORDERED }] }` | relation name → `table`; the Arrow schema → `Schema.arrow_schema_ipc`; an ordered path → `Index { kind: ORDERED, columns }` | `Receipt { basis, system_time_micros }` (was `tx_id`, `system_time_micros`) | `Conflict / rtdb/index-exists`, `Incorrect / rtdb/schema-type`, `Incorrect / rtdb/invalid-index` |
| `DeclareSearchPath.v2`, `DeclareVectorPath.v1`, `DeclareSpatialPath.v1`, `DeclareSpatialPath.v2`, `DropSpatialPath.v1`, `DropSpatialPath.v2` | `Transact { ops: [Declare { table, index }] }` | `Index { kind: SEARCH \| VECTOR \| SPATIAL, columns, options }`. A drop is `Declare { table, drop }` on the index's name. | `Receipt` | as above |
| `DeclareCapacity.v2`, `DeclareUniquePath.v1` | `Transact { ops: [Declare { table, constraint }] }` | capacity → `Constraint.count_range` or `grouped_count { n }`; a unique path → `grouped_count { column, n: 1 }` | `Receipt` | `Conflict / rtdb/constraint-exists`, `Incorrect / rtdb/invalid-constraint` |
| `DeclareFixedRange.v1` | **gap W7**: `Declare { table, index: ORDERED, valid_at_micros }` | `path`, `column`, `valid_micros` → `Index.columns`, `Index.valid_at_micros` | `Receipt` | as above |
| `RelationLayout.v1` | `Query` of `SELECT * FROM t LIMIT 0` at the basis. The Arrow schema is the layout. | relation → table | Arrow schema + `QueryTrailer` | `NotFound / rtdb/unknown-table` |
| `LayoutCapabilities.v1`, `SharedSearchText.v1` | `Capabilities.features`. Today both return constants. | empty | `CapabilitiesResponse` | — |
| `SpatialPathReadiness.v1` | deleted. An index exists from its `Declare` receipt's basis, so a client reads with `At::AtLeast(receipt.basis)`. | — | — | — |

**Held reads: open and close (7).**

| Owned actions | `rtdb.v1` form | Request | Response | Error classes |
| --- | --- | --- | --- | --- |
| `OpenRead.v3`, `OpenAppliedRead.v5` | `OpenExactRead { basis, ttl_millis, track }`. The basis comes from a `Query` at `At::Latest`. An applied read adds `observe_applied_position`. | the held handle is gone | `OpenExactReadResponse { scope, cut: ExactReadCut { basis, system_time_micros, applied_position } }` | `NotFound / rtdb/unknown-basis`, `Busy / rtdb/busy` |
| `OpenFreshRead.v2` | `Query` with `At::Linearizable`, then `OpenExactRead` on the returned basis | — | as above | `Unavailable / rtdb/no-writer` (a deposed holder refuses instead of serving stale data) |
| `OpenReadAsOf.v2`, `OpenReadAtPublication.v1` | `Query` with `At::AsOfMicros(t)` or `At::Exactly(basis)`. A publication position is a `Basis`. | requested instant or position → `At` | `QueryTrailer { basis, system_time_micros }` | `NotFound / rtdb/unknown-basis` (behind the retained view) |
| `OpenOwnedScopedRead.v2` | `rtdb.v1.ScopedHold` and then `Query.scoped_hold` | scope relations → the hold's tables | the scoped hold token | `Forbidden / rtdb/scoped-branch` |
| `CloseRead.v1` | `CloseExactRead { scope }` | handle → scope | `Empty` | `NotFound / rtdb/cursor-expired` |

**Root reads (33).** Each row is one `Query` with `Source { branch: "main", at: Exactly(basis) }`, the SQL shown and `exact_read_scope`. The reply is Arrow rows plus `QueryTrailer { basis, claim, next }`. Every row shares these classes:
- `NotFound / rtdb/unknown-table` (was `rtdb.owned/unknown-relation`);
- `NotFound / rtdb/unknown-basis` (was `history-floor`, `version-floor`, `applied-below-floor`);
- `NotFound / rtdb/erased-under-view` (was `read-purged`, `purge-history-reset`);
- `NotFound / rtdb/cursor-expired` (was `read-expired`);
- `Incorrect / rtdb/invalid-request` (was `path-uncovered`, `historical-uncovered`, `read-size`, `range-bound`, `identity-size`).

| Owned actions | SQL shape |
| --- | --- |
| `ReadPoint.v1`, `ReadPoints.v1`, `ReadHeldPoint.v1`, `ReadHeldPoint.v2`, `ReadHeldFixedPoint.v1`, `ReadHeldRootCutPoint.v1` | `SELECT … FROM t FOR VALID_TIME AS OF $v WHERE _id IN (…)` |
| `ReadHeldAbsentKeys.v1` | the same point query. An absent key returns no row. The later write guards it with `Version { expect: absent }`. |
| `ReadHeldHistoricalPoint.v1`, `ReadHeldPositionPoint.v1` | the point query with `FOR SYSTEM_TIME AS OF` or at `At::Exactly(position basis)` |
| `ReadRanges.v1`, `ReadSelection.v1`, `ReadHeldRange.v1`, `ReadHeldRange.v2`, `ReadHeldRange.v3`, `ReadHeldRange.v4` | `SELECT … WHERE k >= $lo AND k < $hi ORDER BY k` with `Page`. v3's fixed valid instant and v4's history time are the `FOR VALID_TIME` and `FOR SYSTEM_TIME` clauses. |
| `CountHeldRange.v1`, `CountHeldRange.v2` | `SELECT count(*) … WHERE` range |
| `MeasureHeldRange.v1`, `MeasureHeldRangeAt.v1` | `SELECT sum(c), min(c), max(c) …` over the range, at the basis or at `At::Exactly` |
| `ReadHeldValidDuring.v2`, `ReadHeldValidRegion.v1`, `ReadHeldPositionValidDuring.v1` | `SELECT _valid_from, _valid_to, … FOR VALID_TIME BETWEEN $a AND $b WHERE _id = $id` |
| `ReadHeldIdentityPage.v1`, `ReadHeldIdentityPageAllValid.v1` | `SELECT _id … ORDER BY _id` with `Page`. "All valid" is `FOR VALID_TIME ALL`. |
| `ReadHeldVersions.v2` | `SELECT … FOR SYSTEM_TIME ALL WHERE _id = $id ORDER BY _system_from` |
| `ReadHeldUnique.v1`, `ReadHeldUniqueWindow.v1` | a point query on the unique column (`WHERE c = $v`), optionally over a valid window. The constraint itself is the `grouped_count { n: 1 }` declaration. |
| `ReadHeldTablePublicationSequence.v1`, `LookupHeldPublication.v1` | `Changes { tables, progress_only: true, observe_applied_positions: true }` instead of a Query. `ChangesTrailer.through` is the table's latest publication. |
| `ReadHeldExpiryCandidates.v1` | `SELECT _id, _valid_to … WHERE _valid_to <= $t`. Expiry itself is the table's `Ttl` (next row). |
| `NominateHeldExpiry.v1`, `ApplyHeldExpiry.v1` | deleted. `Declare { table, ttl }` makes the engine expire rows in its ordered apply, so no client verb exists. |
| `ReadHeldStorageUsage.v1` | **gap W6**: `SELECT * FROM xt.table_usage WHERE branch = 'main' AND "table" IN (…)` |

**Search, nearest, hybrid and spatial on the Root (14).** Each is a `Query` on `main` at `At::Exactly(basis)`. Reply: Arrow rows plus `QueryTrailer { basis, claim, next, ranked_ivf }`. Classes are the Root read classes, plus `Incorrect / rtdb/invalid-index` for an index that is missing or of the wrong kind.

| Owned actions | `rtdb.v1` form |
| --- | --- |
| `SearchHeld.v7` | `SELECT … FROM RTDB_SEARCH('t', 'index', $q) LIMIT $k OFFSET $o`. Staged rows are written to the branch before the read, not sent with it. |
| `NearestHeld.v4` | `RTDB_NEAREST` in SQL, or `QueryRequest.ranked_ivf` for a proved IVF generation |
| `HybridHeld.v4` | `RTDB_HYBRID` (reciprocal rank fusion, `k = 60`) |
| `SpatialHeld.v1`, `SpatialHeld.v2`, `SpatialHeld.v3`, `SpatialProbe.v1` | spatial predicates in `WHERE` on the `SPATIAL` index |
| `SpatialOpen.v1`, `SpatialGather.v1`, `SpatialNext.v1`, `SpatialClose.v1` | the same Query with `Page`. Open is the first page, Next and Gather resume with `Page.after`, and Close is `CloseExactRead`. |
| `SpatialRankOpen.v1`, `SpatialRankOpen.v2`, `SpatialRankNext.v1` | `ORDER BY` distance with `Page` (v2's rank window is `LIMIT`) |

**Commits and clocks (8).**

| Owned actions | `rtdb.v1` form | Request | Response | Error classes |
| --- | --- | --- | --- | --- |
| `Commit.v1`, `Commit.v3`, `Commit.v4`, `Commit.v7`, `CommitOrdered.v1` | `Transact` | `key` = idempotency key. The deadline goes in `Window.before_micros`. `_op` `create` / `replace` / `delete` / `check` become `Put { if_absent: true }`, `Put`, `Delete { valid }` and a guard. Range witnesses become `Guard.unchanged(claim)`, point checks `Guard.version`, and final counts `Guard.count_at_most { when: AFTER }` (v7). Groups are several ops in one transaction. Grouped Arrow rows use `Put.rows_ipc` (**gap W1**). | `Receipt { key, basis, system_time_micros, outcome, replayed }` | `Conflict / rtdb/requirement-failed` (was `stale-point`, `range-witness`, `count-bound-exceeded`), `Conflict / rtdb/already-present`, `Conflict / rtdb/grouped-count-constraint` (was `unique-taken`), `Conflict / rtdb/count-constraint` (was `capacity-exceeded`), `Conflict / rtdb/window-expired` (was `expired`), `Incorrect / rtdb/idempotency-key` |
| `OfferClockSlot.v2` | `OfferDecisionClock { transaction, predecessor }`, then `Transact.decision_clock_offer` | the held Root handle → `predecessor` basis | `DecisionClockOffer { booking, predecessor, reading_micros, before_micros }` | `Conflict / rtdb/decision-clock-offer` (was `clock-slot-missed`) |
| `OfferFundedMutationClock.v1` | `PrepareFundedAppointment` → `ActivateFundedAppointment` → `Transact { funded_appointment, decision_clock_offer }`. Funded-call semantics are unchanged: one booked reading, one ordered append, one receipt. | as today's funded appointment messages | `FundedAppointment`, then `Receipt.funded_appointment` | `Conflict / rtdb/funded-appointment`, `Unavailable / rtdb/funding-kernel-unavailable` (was `funded-mutation-clock`) |
| `FootprintGrant.v1` | `Transact` on an application table of grants: `Put` plus `Guard.version`. `AcquireOrWait` waits with `Changes { wait_millis }` on that row. The SS8 grant is application state, so the engine keeps no special op. | `OwnedFootprintGrantOp` fields → row cells | `Receipt` | `Conflict / rtdb/requirement-failed` |

**Hosted decisions and controls (12).** A hosted control write is an ordinary write to an allow-listed table. The `flightSql.hostedControls.owner` admission becomes the database's write-scope grant, and a write outside it is refused with `Forbidden / rtdb/write-scope`.

| Owned actions | `rtdb.v1` form | Request | Response | Error classes |
| --- | --- | --- | --- | --- |
| `DecideHosted.v4`, `DecideHostedImportPage.v1`, `DecideHostedPacked.v1`, `DecideHostedStream.v1` | `Transact` (Root facts, controls and catalog changes as `Put`, `Delete`, `Erase` and `Declare` in one transaction; refusal groups as `otherwise`). The packed, import-page and streamed bodies become `Put.rows_ipc` sent over DoPut (**gap W1**). | flags byte → `require`; authority proof → the session's write-scope grant; range evidence → `guards`; deadline → `window` | `Receipt` (`then`, `otherwise { failed }` or `refused`) | as Commit, plus `Forbidden / rtdb/write-scope` |
| `ValidateFreshHosted.v1`, `ObserveHeldHosted.v1` | **gap W2**: a check-only `Transact` (guards, no ops) | positions → `Guard.version.written`; ranges → `Guard.unchanged` | `Receipt { basis: the head checked, outcome }`, with nothing appended | `Conflict / rtdb/requirement-failed` |
| `SealHostedRanges.v1` | deleted. A `Claim` is already sealed, opaque read evidence. | — | — | — |
| `ConfirmAppliedHosted.v6`, `ConfirmHostedSource.v1` | `Query` with `At::Linearizable` and `observe_applied_position` (the F8 read fence) | held handle, source and floor → `Source` and `At` | `QueryTrailer { basis, applied_position, follower_progress }` | `Unavailable / rtdb/no-writer`, `NotFound / rtdb/unknown-basis` (was `applied-floor`, `applied-catalog-unretained`) |
| `ReadHeldHostedControl.v3`, `ReadHeldHostedControlAtPublication.v1`, `ReadHeldRootCatalog.v1` | `Query` of the control table or the catalog (`information_schema.tables`) at `At::Exactly(basis)` | relation and position → table and `At` | Arrow rows + `QueryTrailer` | Root read classes |

**Worlds: lifecycle (15).** World `w` is branch `w/<uuid>`. Its clock and checks are A.3.1's `BranchClock`, `SetClock` and `BranchCheck`.

| Owned actions | `rtdb.v1` form | Request | Response | Error classes |
| --- | --- | --- | --- | --- |
| `PrepareHeldWorldOverlay.v5` | `Transact { ops: [Fork { child: w, from: BranchBasis { main, basis }, writable: true, expires_at_micros, clock: Held { start } }] }` | publication key → `from.basis` | `Receipt` | `Conflict / rtdb/already-present`, `NotFound / rtdb/unknown-basis` |
| `DecideWorldCut.v2` | one `Transact` with `Fork { clock: Retained }` and the Root `Put`s at the same basis | | `Receipt` | as above |
| `PublishWorldCut.v2` | **gap W3**: `Transact { ops: [DropBranch { w }, Fork { child: w, from: main@new, clock: Retained }] }` (re-basing a Retained branch) | new verified Root cut → `from.basis` | `Receipt` | `Conflict / rtdb/branch-clock` (older cut, or local writes on the branch) |
| `PublishHeldWorldRetention.v5` | `Transact { ops: [Renew { branch: w, expires_at_micros }] }` | | `Receipt` | `NotFound / rtdb/unknown-branch` |
| `DecideHeldWorlds.v3` | one `Transact` with up to eight world publications: `Put`s on each branch, `SetClock { branch, at }`, optional Root `Put`s and guards, and `Merge { from: w, into: main, checks }` for a settling Proposal. A Proposal's capacity and uniqueness are the target table's constraints, checked at apply. | world sections → ops per branch; witnesses → `BranchCheck`; offered clock → `decision_clock_offer` | `Receipt` | `Conflict / rtdb/requirement-failed` (a failed `BranchCheck`), `Conflict / rtdb/merge-conflict`, `Conflict / rtdb/branch-clock`, the constraint codes |
| `SwitchPreparedProposal.v2` | **gap W4**: `Transact { ops: [SetClock { branch: w, at, proposal: true }], decision_clock_offer }` | | `Receipt` | `Conflict / rtdb/branch-clock` |
| `OpenWorldRead.v6`, `CloseWorldRead.v1` | `OpenExactRead` / `CloseExactRead` on a basis read from branch `w` | world UUID → `Source.branch` on the first Query | `OpenExactReadResponse` | `NotFound / rtdb/unknown-branch`, `NotFound / rtdb/cursor-expired` |
| `ReadHeldWorldHead.v1`, `PreflightHeldWorldAt.v2`, `SelectHeldWorldAsOf.v2`, `SelectHeldWorldParentAsOf.v1` | **gap W4**: `Query` of `xt.branches WHERE branch = 'w/<uuid>'` at `At::Latest`, `At::Exactly` or `At::AsOfMicros`. The parent variant reads `main` at the branch's base. | instant or position → `At` | Arrow row `{ base, clock_mode, clock_micros, expires_at, writable }` + `QueryTrailer { basis, system_time_micros }` | `NotFound / rtdb/unknown-branch`, `NotFound / rtdb/unknown-basis` |
| `PrepareReplayParent.v1`, `FinishReplayParents.v1`, `RetainReplayedWorld.v5` | deleted. Branches travel in checkpoints and the journal, so a restore or fork carries every world with no client replay. | — | — | — |

**Worlds: reads (30).** Each is a `Query` with `Source { branch: w, at, layer }`. Reply: Arrow rows plus `QueryTrailer { basis, claim, next }`. Classes: the Root read classes, plus `NotFound / rtdb/unknown-branch` for a world that does not exist (was `ordered-world-unheld`, `world-identities`). The name tells the source:
- plain `…World…`: `LAYER_MERGED` (effective view) at the branch head;
- `…Overlay…`: `LAYER_LOCAL`;
- `…At`: `At::Exactly(basis)`;
- `…ParentAt`: `Source { branch: parent, at: Exactly(branch base) }`.

| Owned actions | SQL shape (as for the Root rows) |
| --- | --- |
| `ReadHeldWorldPoint.v2`, `ReadHeldWorldPointAt.v2`, `ReadHeldWorldParentPointAt.v1` | point |
| `ReadHeldWorldRange.v1`, `ReadHeldWorldParentRangeAt.v1`, `ReadHeldWorldOverlayRange.v1`, `ReadHeldWorldOverlayRangeAt.v1` | range with `Page` |
| `CountHeldWorldRange.v1`, `CountHeldWorldParentRangeAt.v1`, `MeasureHeldWorldRange.v1` | count and measure |
| `ReadHeldWorldIdentityPage.v1`, `ReadHeldWorldIdentityPageAt.v1`, `ReadHeldWorldOverlayIdentityPage.v1`, `ReadHeldWorldOverlayIdentitiesAt.v1`, `ReadHeldWorldParentIdentityPageAt.v1` | identity page |
| `ReadHeldWorldValidDuring.v2`, `ReadHeldWorldValidDuringAt.v1`, `ReadHeldWorldParentValidDuringAt.v1` | valid-during |
| `ReadHeldWorldVersion.v2`, `ReadHeldWorldParentVersionsAt.v1` | versions |
| `ReadHeldWorldSharedColumnCensus.v2` | `SELECT carrier, count(*) … GROUP BY carrier` over the shared-column table joined to `xt.custody_placements` |
| `SearchHeldWorld.v4`, `SearchHeldWorldAt.v3`, `SearchHeldWorldParentAt.v3` | `RTDB_SEARCH` |
| `NearestHeldWorld.v3`, `NearestHeldWorldAt.v3`, `NearestHeldWorldParentAt.v3` | `RTDB_NEAREST` |
| `HybridHeldWorld.v3`, `HybridHeldWorldAt.v3`, `HybridHeldWorldParentAt.v3` | `RTDB_HYBRID` |

**Changes and touches (13).** Each is a `Changes` ticket. Reply: Arrow change rows plus `ChangesTrailer { through, complete }`. Classes: `NotFound / rtdb/unknown-branch`, `NotFound / rtdb/unknown-basis`, `NotFound / rtdb/cursor-expired`, `Incorrect / rtdb/invalid-request` (was `merged-change-relations`, `merged-change-limits`, `change-region`).

| Owned actions | `ChangesRequest` |
| --- | --- |
| `ReadHeldChanges.v3`, `ReadHeldMergedChanges.v4`, `ReadHeldMergedChangesDescending.v2` | `{ branch: main, tables, after, until, order }`. A merged Root-plus-world feed is one request per branch, because a branch's history already includes what it merged. |
| `ReadHeldWorldChanges.v4`, `ReadHeldWorldChangesDescending.v2` | `{ branch: w, … }` |
| `ReadHeldWorldAncestorChanges.v2`, `ReadHeldWorldParentChangesAt.v2` | `{ branch: parent, until: branch base }` |
| `ReadHeldWorldRegionChanges.v1` | **gap W5**: `{ branch: w, valid: Interval }` |
| `ReadHeldPathTouch.v2`, `ReadHeldWorldPathTouch.v1`, `ReadHeldWorldTouchImages.v1`, `ReadHeldWorldParentTouchImagesAt.v1`, `ReadHeldWorldParentTouchKeysAt.v1` | `{ images: IMAGES_KEYS }` for touch keys, or `IMAGES_BEFORE` / `IMAGES_BOTH` for touch images. The `ParentAt` forms use the parent branch up to the base. |

**Protected rows and carriers (4).**

| Owned actions | `rtdb.v1` form | Response | Error classes |
| --- | --- | --- | --- |
| `ReadHeldProtectedCarrierCoverage.v2`, `ReadHeldProtectedCarrierPage.v2` | `Query { custody_release_evidence: true }` over the carrier table at `At::Exactly` | Arrow rows + `QueryTrailer.custody_release_inventory` | `Forbidden / rtdb/forbidden`, `NotFound / rtdb/erased-under-view` |
| `ReadHeldRowCarrierExists.v2` | `SELECT 1 FROM xt.custody_placements WHERE …` over the row's whole valid extent | one row or none | as above |
| `ReadHeldSealedSearchUnitRows.v2` | `Query` of the sealed search unit table with `Page`. A terminal page carries the `claim`. | rows + `claim` | as above |

**Assertion families on custody groups (20).** Family `F` in the attached deployment is custody group `F`. Deployment scoping comes from the database, so the vault-record hash and the scope reply are no longer needed. Every member write is a `Transact`, and every check is a guard or a `Query` of `xt.custody_groups` / `xt.custody_placements`.

| Owned actions | `rtdb.v1` form | Request | Response | Error classes |
| --- | --- | --- | --- | --- |
| `AssertionFamilyScope.v1` | deleted. `Capabilities` and the session's attachment name the deployment and incarnation. | — | — | — |
| `EnrollAssertionFamily.v1`, `EnrollFamilyWorldRow.v1`, `RegisterAssertionFamily.v1` | `Transact { ops: [CreateCustodyGroup { group }, Put { branch: w, rows: [Row { custody_group, protected_columns }] }] }`. The position is bound by apply (`Receipt.basis`), so there is no separate register step. A rewrite is another `Put` of the same row in the group. | family → `group`; the stage capability is gone, because the engine seals protected columns at commit | `Receipt` | `Conflict / rtdb/custody-placement` (was `assertion-family-mismatch`), `NotFound / rtdb/erased-under-view` (fenced family) |
| `ReserveFamilyLanding.v1` | `Transact { ops: [ReserveCustodyPlacement \| ReserveReviewedCustodyPlacement] }` | `reservation` → `{ group, original_occurrence_sha256, source_occurrence_sha256, destination, link, target, review_sha256 }` | `Receipt` | `Conflict / rtdb/custody-placement`, `Conflict / rtdb/custody-review` |
| `ActivateFamilyLanding.v2`, `SealFamilyLandingLink.v2` | `Transact { ops: [PlaceCustodyRow { reservation_sha256, carrier_column, link_column }] }`, or `LandCustodyBranch` for a reviewed branch landing. The link is a protected cell sealed at commit. | `placement` → `PlaceCustodyRow`; `intent` and `review slot` → link cell content | `Receipt` | as above |
| `SealFamilyLandingPayload.v1`, `OpenFamilyLandingPayload.v1` | `rtdb.v1.OriginalFamilyLanding` and `rtdb.v1.OriginalPrivateReplay` (both exist) | as today's `rtdb.v1` landing messages | as today | `Conflict / rtdb/custody-payload` |
| `SealWorldOverlayRow.v1`, `OpenWorldOverlayRow.v1` | sealing: `Row.protected_columns` in the `Put`. Opening: `Query { custody_release_evidence }` followed by `rtdb.v1.CustodyRelease` `Check` / `Admit`. | | protected cells released under the custody vault | `NotFound / rtdb/erased-under-view` (fenced, settled or retired) |
| `ResolveFamilyMember.v1`, `RequireLiveFamilyOccurrence.v1`, `RequireFamilyPositionOpen.v1` | `Query` of `xt.custody_placements` / `xt.custody_groups`. A write that depends on liveness carries `Guard.version` on that row. | family + assertion or occurrence → `WHERE` | the occurrence row, or none | `NotFound / rtdb/erased-under-view` |
| `RegisterFamilyDerived.v1` | `PlaceCustodyRow { derived_reservation }` in the same `Transact` as the derived row | `derived` entries → `DerivedCustodyReservation` | `Receipt` | `Conflict / rtdb/custody-placement`, `Busy / rtdb/busy` (was `assertion-family-size`) |
| `PlanAssertionFamilyFence.v1` | `Query` of `xt.custody_groups` for `inventory_sha256`, then `Transact { ops: [RevokeCustodyGroup { group, inventory_sha256 }, Erase …] }` | order and position → the erase ops | the inventory row, then `Receipt` | `Conflict / rtdb/custody-inventory-changed` |
| `FamilyResponseRelease.v2` | `rtdb.v1.CustodyRelease` (renamed from `rtdb.custody.v1.Release`) `Prepare` / `Stage` / `Promote` / `Check` / `Admit` / `Dispose` | `family_release()` → `CustodyReleaseRegistration`, plus `deny_after_micros` (**gap W10**) | the release phase | `Conflict / rtdb/custody-release`, `NotFound / rtdb/erased-under-view` |
| `SettleAssertionFamily.v1` | deleted. Apply records the durable denial once the decision clock passes `deny_after` (A.3.2). | — | — | — |
| `RetiredOriginalFamily.v1`, `RetiredOriginalWorldRank.v1` | **gap W8**: `rtdb.v1.ManagedOriginalFamilyReadback { retired_pin }` and `Query { custody_review, retired_pin }` | | readback projection / ranked rows | `NotFound / rtdb/erased-under-view`, `NotFound / rtdb/unknown-basis` |

Total: 17 + 7 + 33 + 14 + 8 + 12 + 15 + 30 + 13 + 4 + 20 = 173.

#### A.6.3 `rtdb.v1` additions and renames

- **Proto, `rust/proto/rtdb.v1.proto`:**
  - `BranchClock` (`Retained`, `Held { start }`, `Proposal`) and `Fork.clock`;
  - `SetClock { branch, at_micros, proposal }` as `Op` 15;
  - `BranchCheck` and `Merge.checks`;
  - `Put.rows_ipc`;
  - `Index.valid_at_micros`;
  - `ChangesRequest.valid`;
  - `QueryRequest.retired_pin` and the readback request's `retired_pin`;
  - `ForkDeploymentRequest`, moved from `rtdb.admin.v1`;
  - the `CustodyRelease` request with `deny_after_micros` on registration.
- **Verbs:**
  - `rtdb.v1.ForkDeployment` (moved; `rtdb.admin.v1` keeps `CreateDeployment`, `DeleteDeployment`, `ExportCheckpoint` and `RestoreDeployment`);
  - `rtdb.v1.CustodyRelease` (renamed from `rtdb.custody.v1.Release`);
  - `rtdb.v1.Transact` over DoPut for bodies above the action limit.
- **System tables:** `xt.branches` and `xt.table_usage`.
- **Capability features:** `branches.clock`, `branches.merge-checks`, `transact.check-only`, `transact.rows-ipc`, `changes.valid`, `custody.deny-after`, `deployment.fork`. They replace `owned.hosted`, `owned.retired-original-family` and `owned.retired-original-family-recovery`.
- **Stable error codes** added to `v1/error.rs::detail`:
  - new: `rtdb/branch-clock`;
  - now promised to clients: `rtdb/unknown-table`, `rtdb/unknown-basis`, `rtdb/merge-conflict`, `rtdb/write-scope`, `rtdb/decision-clock-offer`, `rtdb/no-writer`, `rtdb/custody-placement`, `rtdb/custody-review`, `rtdb/custody-payload`, `rtdb/custody-release`, `rtdb/custody-inventory-changed`, `rtdb/constraint-exists`, `rtdb/invalid-constraint`, `rtdb/invalid-index`, `rtdb/index-exists`, `rtdb/schema-type`, `rtdb/scoped-branch`.

  The others in the tables are already stable.

#### A.6.4 Gaps and proposed designs

Each gap is an owned capability that has no clean `rtdb.v1` form on `main` today. Each design adds the fewest fields to an existing message, and every one is open to any `rtdb.v1` client.

| # | Owned actions | Gap | Proposed design | Piece |
| --- | --- | --- | --- | --- |
| W1 | `DecideHostedImportPage.v1`, `DecideHostedPacked.v1`, `DecideHostedStream.v1`, grouped `Commit.v3/v4/v7`, `CommitOrdered.v1` | `Put.rows` is one protobuf `Cell` per value, too slow for bulk Arrow rows, and a `Transact` must fit one DoAction body | `Put.rows_ipc: bytes` holds one Arrow IPC stream with the table's columns and `_id`, and excludes `rows`. A `Transact` above the action limit goes over DoPut: the descriptor is `rtdb.v1.Transact`, the first message's app metadata carries the `TransactRequest` with empty `rows_ipc` fields, and each following batch fills the next `rows_ipc` in op order. The reply is the same `Receipt`. | M3b |
| W2 | `ValidateFreshHosted.v1`, `ObserveHeldHosted.v1` | No way to check guards without writing | A `Transact` with empty `ops` and `otherwise` and at least one guard is **check-only**. The sealed writer confirms that `head()` equals its own last committed LSN (the F8 fence), evaluates the guards at that head, appends nothing and records no idempotency key. It returns `Receipt { basis: head, outcome }`. A follower forwards the request to the writer. | M3b |
| W3 | `PublishWorldCut.v2` | No way to move a Retained branch to a newer base | One `Transact` may `DropBranch { w }` and then `Fork { child: w }` again. Apply admits reusing a name dropped earlier in the same transaction, and only for a branch with clock `Retained` and no local writes. Otherwise it refuses with `rtdb/branch-clock`. No new op is added. | M3b |
| W4 | `ReadHeldWorldHead.v1`, `PreflightHeldWorldAt.v2`, `SelectHeldWorldAsOf.v2`, `SelectHeldWorldParentAsOf.v1`, `SwitchPreparedProposal.v2` | A.3.1 gives clocks no read path and no Held → Proposal step | `xt.branches` is a system table (`branch`, `parent`, `base`, `writable`, `expires_at`, `clock_mode`, `clock_micros`) that can be read at any `At`. `SetClock` gains `proposal: bool`: `true` turns a Held branch into a Proposal, one way only. It refuses on a Retained branch or a backwards clock with `rtdb/branch-clock`. | M3b |
| W5 | `ReadHeldWorldRegionChanges.v1` | `Changes` cannot filter by valid time | `ChangesRequest.valid: Interval`. A change is returned when its row's valid interval overlaps `valid`. | M3d |
| W6 | `ReadHeldStorageUsage.v1` | No storage accounting is readable | `xt.table_usage` (`branch`, `table`, `rows`, `bytes`) at the query's basis, computed from branch-index statistics | M3c |
| W7 | `DeclareFixedRange.v1` | An ordered index cannot pin a valid instant | `Index.valid_at_micros`. The index orders the rows valid at that instant, as `CountRangeConstraint.valid_at_micros` does for counts. | M3b |
| W8 | `RetiredOriginalFamily.v1`, `RetiredOriginalWorldRank.v1` | No wire to read a retired Original's families | A.3.2's managed retirement pin (target: the custody vault) is named by an opaque `retired_pin`. `ManagedOriginalFamilyReadback` and `Query` (with `custody_review`) accept it, and the reads open that pin (`open_pin`). | M3f |
| W9 | deployment forks (cell `admin::fork*`, `rtdb.admin.v1.ForkDeployment`) | The owner wants forks open to any `rtdb.v1` client, and the admin verb takes only checkpoint pins | `rtdb.v1.ForkDeployment` with the existing `ForkDeploymentRequest` fields. `basis` may be after the parent's base (A.3.4). The caller needs read access to the parent at `basis` and create authority for the child name. `rtdb.admin.v1.ForkDeployment` is deleted. | M3a |
| W10 | `FamilyResponseRelease.v2`, `SettleAssertionFamily.v1` | Custody release is in a second namespace and has no deadline | `rtdb.custody.v1.Release` becomes `rtdb.v1.CustodyRelease`. Its registration gains `deny_after_micros`, which A.3.2 applies as a durable denial. | M3f |
