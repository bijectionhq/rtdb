# Boundary 1: the log-fold kernel (deterministic indexing, checkpoints, recovery), consumer lens

> **Historical names.** This document predates the EG-W3 cutover.
> `format/src/certified_checkpoint.rs`, `replay_order::admits_checkpoint` and `collect_recovery_file` no longer exist: the block catalog and its checkpoints went in d90bf7cfbc and 8075cc1083, and storage collection is now reachability through `DomainStorage::collect`.
> Passages that name them describe the design as it was planned, not current code; the Verus area `certified_checkpoint` survives over `replication/src/catalog_cut.rs`.

2026-12-02. Draft C for step 1. It builds on the converged guarantee list `../00-guarantees.md` (cited as **G1–G22**, **OD-n**, **DEC-n**, **row n** of its section 6).
RTDB snapshot: `79843c049f`, read only through `git show`, `git ls-tree` and `git grep`.
`origin/main` has since moved one commit to `4a06298adb` ("feat(store): drive closure scans from the Multi writer"). That commit touches only Store closure files (`tx/src/transact/address_close*`, `db/src/multi/pipeline.rs`, `node/src/multi_serving.rs`, `index/src/branches/store/closure_fence.rs`, two allium files), none of which this boundary relies on.
Logkeeper's converged `00-guarantees.md` and `2-takeover.md` under `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/` are cited as **LK Gn** and **LK-T §n**.
Nothing was built or run.

New owner decisions in this draft are numbered **LF-OD-n** (section 7). New repository findings are numbered **F-n** (section 0.3).

---

## 0. Summary

### 0.1 The design in one paragraph

Every consumer of this boundary observes one thing: *the state a node serves at cut `c` is `Fold(H_d[..c])`*. Clients see it as answers and tokens (G4, G5), operators as honest readiness and recoverable restarts (G8), auditors as reproducible re-runs, and Bijection as exact successors (G16).
No consumer observes images, blocks, packs, listings, slots, omissions or the order in which a node rebuilt itself.
So the kernel is a fold over the history, plus a way to **skip a prefix with a certificate**.
It has one state (`Kst = { pos, s }`), one positioned delivery rule (`deliver`), one image codec (`checkpoint`/`restore`), one history record that binds an image into `H` (`announce`), one installation function over a **verified cut** (`install`), and one pure choice among candidate cuts (`select`).
Every recovery path in the repository (default-mode block recovery and its seven `BlockDiscovery` variants, local repair, primary reset, detached checkpoint export, erasure-survivor checkpoints, Multi portable backups in three formats, salvage, prepared replay) becomes one call: `install(select(candidates))`.
The journal is an abstract port that yields `H` and a *prefix certificate*; Kafka and Logkeeper are its two instances.

### 0.2 The hypotheses, tested

| # | Starting hypothesis | Verdict | Why (evidence) |
| --- | --- | --- | --- |
| H1 | Primitives `apply`, `checkpoint`, `restore` | **Confirmed, insufficient.** Add `deliver` (positioned), `announce`, `install`, `select`. | `restore` alone cannot tell which history an image belongs to. Multi already binds images into the history with a `Checkpoint` record (MW §4.3 "Announce", C2); default mode does not (finding F-1). |
| H2 | Same log prefix gives the same state on every node | **Confirmed for logical state; refuted for physical state.** | Representation depends on producer timing: blocks cut "at 102,400 rows or 15 minutes" (`replication/README.adoc`), and `BlockStore::restore` loads the trie catalog with a wall-clock `now` (`replication/src/blocks.rs:399`, `TrieCatalog::load(..., now)`). G4 already makes the *answer* the guarantee and byte identity a lemma (row 22). |
| H3 | Idempotent replay | **Refuted as stated; true for positioned delivery.** | `apply` is not idempotent (two increments are two increments; REC "use an operation such as increment to expose duplicate application"). What the code does is position-guarded delivery: `TermFence::admit` discards `sequence < expected` (`replication/src/admission_step.rs`), `AppliedPrefix::applied` refuses a second apply (`replication/src/applied_prefix.rs`), `TransactState::apply(position, record)` (`tx/src/transact.rs:2243`). The law is "a delivery sequence with retries applies each position exactly once" (L3). |
| H4 | `restore(checkpoint(fold p))` folded over `s` equals `fold(p ++ s)` | **Confirmed as needed; today proved only trivially.** | `verification/multi/lean/CheckpointReplay.lean` `replay_suffix_from_checkpoint` *defines* the checkpoint as `(history.take checkpoint).foldl`; there is no codec, no image, no binding. The real content is codec round trip (L4), binding of image to cut (L5) and suffix exactness (L3). |
| H5 | Every acknowledged transaction is in every recoverable prefix | **Refuted.** | An older retained checkpoint is a recoverable prefix that omits later acknowledgements; a G9 successor deliberately omits the uncertified tail (MW §4.8 "Writes the predecessor acknowledged after the selected cut may be lost"). Correct form: every *installed and reported-ready* recovery within `F(mode)` covers every acknowledgement (L8), and beyond `F(mode)` the cut is declared (G9). |
| H6 | The journal is an abstract ordered log serving both modes | **Confirmed.** | The port needs exactly: committed records by position, a linearizable head (G5.3), a floor, and a prefix certificate. Kafka's certificate is trivial (trust A-log, filtered by the term fence); Logkeeper's is an inclusion proof under the anchor (LK G10, G11). |
| H7 | Salvage, portable cuts, greatest certified cut, authenticated omissions and DUR-2 reduce to "this image is a certified fold of a prefix of the history" | **Confirmed, with three residues and one deletion.** | See section 2.5. Residues: the **declaration** of a successor (a decision, G9/G16, not a certificate), **readiness** (a shell predicate, L9), and the **producer premise** (A-node: the announcing writer encoded its own fold), which LF-OD-3 turns from a premise into a check. "Authenticated omissions and shadows" (SR DUR-2) serve custody only and are deleted (LF-OD-8). |

### 0.3 Repository findings (all at `79843c049f`)

- **F-1. Default mode chooses its recovery base by listing, Multi by history.** `blocks.rs::latest_stored_block` lists `blocks/` or probes forward with `head_fresh`; `BlockDiscovery` has seven variants (`List`, `From`, `FromPublished`, `FromRestored`, `At`, `AtPublished`, `AtErasure`). TOUR line 92: nodes "check the latest transaction written as part of a block in the object store". MW §4.3 C2 states the opposite rule for Multi: "`B(F)` is a function of the committed history alone". Listing-based discovery is why `RecoveryDiscovery.tla`, `mcrl2/CheckpointDiscovery.mcrl2`, `lean/CheckpointDiscovery.lean` and Verus `checkpoint_discovery` exist.
- **F-2. Default-mode durability is warned, not enforced.** `kafka/src/lib.rs:237` auto-creates the topic with `TopicReplication::Fixed(1)`. For a topic with fewer than 2 replicas the config check is skipped (`if replicas < 2 && !default_erasure { return Ok(identity); }`); `min.insync.replicas < 2` and `unclean.leader.election.enable=true` only emit warnings; `retention.ms=-1` is required only for `default_erasure` topics (`ERASURE_TOPIC_CONFIG`). RTDB never trims the replica topic. So G3's fault model in default mode, and G6.3, depend on broker configuration nobody checks.
- **F-3. Two `Apply` functions and two state representations.** Default mode applies `ResolvedTx` through `rtdb_tx::decode_replica` into the live index inside the 3,208-line `replication/src/driver.rs`. Multi applies `TransactionRecord` through `TransactState::apply` into a `BranchIndex` plus receipts (`tx/src/transact.rs:981`, `:2243`), with a separate SQL read image (`db/src/multi/sql_checkpoint.rs`). G1's header says "both modes, one implementation".
- **F-4. Checkpoint codec zoo in `TransactState`.** `encode_checkpoint`, `encode_checkpoint_at`, `encode_native_checkpoint_at`, `encode_binary_checkpoint(_with_index)`, `encode_authenticated_portable_checkpoint`, `decode_binary_checkpoint(_with_index)`, `decode_checkpoint`, `restore_native_checkpoint`, `restore_in`, `pipeline_seed`, `verify_repaired_checkpoint`, `require_authenticated_portable_checkpoint`, `require_native_checkpoint_receipts` (`tx/src/transact.rs:1080–1320`). `PortableBackup` adds three on-disk formats (`Checkpoint`, `CheckpointWithFiles`, `PreparedTail`, `db/src/multi/backup.rs:79`).
- **F-5. A portable checkpoint is not the fold.** `encode_authenticated_portable_checkpoint` calls `normalize_portable_receipts`, which drops booked decision-clock receipts (`tx/src/transact.rs`, `if offer.booked() { return None; }`). `project_held_replica` strips receipt tables and placed-attempt witnesses from replayed frames (`tx/src/replica.rs:36`). Both contradict G10.5 ("receipts are part of `Fold`, so they survive G8") unless their mechanisms are deleted (rows 5, 7, 10), which this draft assumes.
- **F-6. Records are applied out of log order in default mode.** `applied_prefix.rs`: "a record held behind a pending block or an in-flight resolution is applied after records that follow it in the log". This is sound only if the overtaking records commute with the held batches under the abstraction `α`. No model states that lemma. L2 states it.
- **F-7. Restore reads the wall clock.** `BlockStore::recover(config, source_floor, now, discovery)` passes `now` to `TrieCatalog::load` (`blocks.rs:317`, `:399`). It feeds garbage classification for the XTDB garbage window (row 11). A recovered `α` must not depend on it; one negative control (section 5.3) varies `now`.
- **F-8. A lease is a safety conjunct of promotion.** `recovery_promotion.rs::may_promote` requires `holds_grant`, and Verus `replica_admission` has the control `promote_without_grant`. OD-2 makes grants liveness.
- **F-9. Time ties still in recovery models.** `verification/lean/ReplicaPrefix.lean:29` uses `before.time ≤ after.time`; `verification/tla/PositionNamedRecovery.tla` header: "The writer's clock may repeat micros (ties are admitted)". Both contradict OD-4 (strict).
- **F-10. Stale verification README.** `verification/README.adoc` links Verus areas `journal_custody`, `survivor_checkpoint`, `fork_custody`, `installed_adapter` and `lean/JournalCustody.lean`; none exists at `79843c049f`.
- **F-11. Historical upload repair.** On restart, a default-mode writer "walks backward across contiguous older catalogs" and re-appends missing `BlockUploaded` records (`replication/README.adoc`, "Ownership and assembly"). No client, operator or auditor observes it; it exists because a produced block is not a checkpoint until its record is in the log.
- **F-12. LK makes salvage conflicts impossible.** LK G11.3: "two survivors never disagree at or below either cut". RTDB's salvage rule R5 (MW §4.8) re-checks this and fails closed (`rtdb/recovery-source-conflict`). It is a cheap assertion and stays, folded into `select` (L7).

---

## 1. What this boundary delivers, to whom, and what it assumes

### 1.1 Consumers first

| Consumer | What they do | What they observe and rely on | G-ids |
| --- | --- | --- | --- |
| SQL / pgwire / Flight / ADBC client | Commits, reads with tokens, reconnects after failover | The answer at a cut is the same on the writer, a follower, a cold checkpoint reader and a recovered node. A synchronous ack survives restarts. A token issued before a crash still works after it, or refuses definitely. | G1.1, G3, G4, G5.4, G13 |
| Client with a lost reply | Retries with a key | The retry returns the original outcome after any lossless recovery, so receipts must be in every image. | G10.5 |
| Recovery operator | Restarts, scales to zero, restores from backup, declares loss | "Ready at `c`" is true; restart from *any* retained checkpoint gives the same state; an incomplete base refuses; the chosen cut is the greatest one that verifies; a backup restores exactly. | G8, G9, G14.2 |
| Platform operator | Sizes storage, configures Kafka | The replica log is never trimmed past a checkpoint; a broker configuration that cannot meet the fault model is refused, not warned. | G6.3, G7, G3 |
| Auditor | Re-runs a report at a token; compares replicas; checks a restore | Re-running is deterministic; two replicas at one cut agree, and disagreement is *detectable*; a restore names the cut it came from. | G4, G5.4, G18 (Multi) |
| Bijection | Moves, forks and recovers deployments | A successor starts at exactly the predecessor's fold at a verified cut; the cut is declared and linkable. | G16.3, G16.4, G9, G18 |
| Hosted tenant | Parks and wakes databases | Wake is install-from-checkpoint plus a bounded replay; nothing else differs. | G14, G20.5 |

**Guarantees nobody relies on (deleted or demoted here):**
byte-identical blocks or images (row 22, lemma only);
the order in which a node applied control records (F-6, an internal lemma);
a recovery base chosen by object listing (F-1);
re-uploading historical block records (F-11);
"authenticated omissions and shadows" and "original slots and recorded readings" in DUR-2 (custody and funding, LF-OD-8);
distinct restore formats per source (F-4).

**Needs the 22 guarantees under-specify (this draft proposes clauses):**
1. **Backups as a product.** G8 and G9 mention backups only as a *source* of recovery. Operators need "an exported backup at cut `c` restores exactly `Fold(H_d[..c])`, offline" (LF-OD-5).
2. **Detectable divergence.** G4 promises equal answers, but nothing lets an operator or auditor detect that two replicas diverged (a nondeterminism or codec bug). Deterministic indexing is only actionable if checkable (LF-OD-3).
3. **The codec window.** G8.2 says "across every supported codec version" without saying which (LF-OD-6).
4. **Recovery progress.** G8.4 says what "ready" means, but operators also need the target cut and remaining replay while not ready (LF-OD-10).
5. **Default-mode substrate enforcement.** G3 in default mode rests on Kafka configuration that the code does not enforce (F-2, LF-OD-2).

### 1.2 Delivered guarantees

| G | What this boundary contributes | Laws (section 3) |
| --- | --- | --- |
| **G8** (all clauses) | exact recovery from any retained checkpoint; refuse incomplete bases; honest readiness | L3–L6, L9 |
| **G1.1** | a node reporting applied `p` holds `Fold(H_d[..p])` | L1–L3 |
| **G4** (recovery and indexing half) | the fold is a function of the history only, so every node, tier and recovered node agrees; semantics of `Ref` belong to the query boundary | L1, L4, L11 |
| **G3** (recovery half) | an acknowledged position is covered by every ready recovery within `F(mode)` | L7, L8 |
| **G9** (kernel half) | one `install(VerifiedCut)` path for both modes, fail closed | L5, L6, L7 |
| **G10.5** | receipts survive checkpoints and recovery | L4 |
| **G11 / G12** (image half) | an image built after an erasure carries no erased material | L4e |
| **G6.3** (coverage predicate) | a trim through `T` is allowed only if an announced image covers `T` | L10 |
| **G13** | every refusal of install or replay is typed and changes no served state | L3, L6 |
| **G16.3** (kernel half) | successor and fork start states | L12 |
| **G14.2–3** (enabledness) | recovery is enabled from any retained announced image; a cold reader serves from an image without the writer | L9 + TLC |

Not delivered here: the term fence and Logkeeper fencing (journal-port boundary), `Ref` and the representation map `α` (query/representation boundary, P4), the reference ledger and reclamation (P6), key destruction (P7), declaration and lineage records (Multi, G16/G18).

### 1.3 Assumptions

From `00-guarantees.md` §1: **A-det** (apply and codecs deterministic for a fixed codec version), **A-log(mode)**, **A-obj** (create-once objects, complete reads), **A-keys** (image keys readable while the key generation lives), **A-node** (non-Byzantine compute).
Two refinements specific to this boundary:
- **A-producer.** An `announce` record is appended only by a writer that has encoded its own state at `through`. This is A-node applied to one action. LF-OD-3 adds a check so that a violation (codec bug, nondeterministic apply) is detected rather than assumed away.
- **A-port.** The journal port's `PrefixCert.verify` is sound: a verifying certificate names records that are in `H_d` at the stated positions. Kafka instance: true by A-log and the term fence (records read from the admitted replica log). Logkeeper instance: LK G10 (inclusion under the anchor) and LK G11.3 (survivor cuts are prefixes).

No law of this boundary uses A-clock. F-7 is a violation to remove.

---

## 2. The minimal kernel

### 2.1 State

```
Record   ::= batch(b : Batch) | ctl(c : Ctl)       -- what the journal stores at a position
Ctl      ::= ann(a : Ann) | other                   -- other = lease, hold, block boundary, compaction notice, …
Ann      ::= { through : Pos, img : Digest, codec : Version, sd : Digest }
Kst      ::= { pos : Pos, s : S }                   -- S includes receipts and erase effects (G10.5, G11)
```

`S` is the **logical** database state of the guarantee list (`Fold = foldl Apply`).
`Ctl` records do not change `S`: holds, leases, block boundaries and compaction notices change the ledger or the representation, which are folds of their own owned by other boundaries.
This is the split `verification/multi/lean/CheckpointReplay.lean` already makes with `ReplayEvent.transaction | compaction` and `logicalApply`.

`Img` is an immutable, content-addressed byte object (with its object closure). An image is *about* a `Kst`; the representation behind it (block catalog, tries, writer pack, primary runs) is opaque to this kernel and related to `S` only through the representation boundary's `α`.

### 2.2 Primitives (exact signatures)

All are pure and total. Rust names are in section 4.

| # | Signature | Meaning |
| --- | --- | --- |
| K1 | `apply : S → Batch → S` | logical apply; an aborted batch records only its outcome (G2). Owned by `tx`; this boundary consumes it. |
| K2 | `deliver : Kst → Pos → Record → Delivery` where `Delivery ::= applied(Kst) \| duplicate \| gap` | `p = pos+1` applies (`ctl` advances `pos` only); `p ≤ pos` is a duplicate and changes nothing; `p > pos+1` is a gap and refuses. |
| K3 | `checkpoint : Version → Kst → Img` and `digest : Img → Digest` | encode under codec version `v`. |
| K4 | `restore : Img → Except Refusal Kst` | decode; refuses an unsupported version or a corrupt image (`rtdb/codec-unsupported`, `rtdb/image-corrupt`). |
| K5 | `δ : S → Digest` | canonical logical-state digest (LF-OD-3). |
| K6 | `announce : Kst → Img → Ann` | `{ through := k.pos, img := digest i, codec := version i, sd := δ k.s }`; appended as an ordinary record at some `a > through`. |
| K7 | `install : VerifiedCut → Except Refusal Kst` | see 2.3. |
| K8 | `select : List Candidate → Selection` where `Selection ::= chosen(i) \| none \| conflict` | the greatest verifying candidate; `conflict` if two verifying certificates disagree on a shared position (R5). |
| K9 | `base : List (Pos × Ann) → Pos → Option (Pos × Ann)` | the base for floor `F`: the announcement with `through = F − 1` (MW C2), else none. A function of the history only. |
| K10 | `ready : Kst → Target → Readiness` where `Readiness ::= ready(c) \| replaying(pos, target) \| refused(e)` | honest readiness (G8.4). The writer adds "fence confirmed" (journal port); a grant is not a conjunct (OD-2). |
| K11 | `may_trim : Pos → List (Pos × Ann) → (Digest → Bool) → Bool` | `T` is coverable iff some retained announcement has `through ≥ T` with a readable image closure. Shared with the reclamation boundary (P6), which adds holds. |

### 2.3 The verified cut

```
Candidate  ::= { source : live | survivor(keeper) | archive(bytes) | genesis,
                 cert : PrefixCert, annPos : Pos, ann : Ann, img : Img,
                 suffix : List (Pos × Record) }
VerifiedCut ::= a Candidate for which `check` returned ok
cut(c)     := c.cert.covers
```

`check(c)` (all pure, all must hold, any failure is a typed refusal):
1. `PrefixCert.verify c.cert` (journal port; Kafka: the records come from the admitted replica log; Logkeeper: `HistoryArchive::verify(anchor)` and leaf hashes, as `PortableBackup::verify_history_for` and salvage R1–R3 do today).
2. `c.annPos ≤ cut(c)` and the certified record at `annPos` is `ctl(ann(c.ann))` (the image is bound into `H`).
3. `digest c.img = c.ann.img` and `c.ann.codec ∈ Supported`.
4. `c.suffix` is exactly the certified records at positions `c.ann.through + 1 … cut(c)`, contiguous.
5. `restore c.img = ok k` with `k.pos = c.ann.through` and `δ k.s = c.ann.sd`.

`install c = foldM deliver (restore c.img) c.suffix`, which by (4) ends at `pos = cut(c)`.
`genesis` is the candidate `{ img = checkpoint(⟨0, s0⟩), suffix = H[1..c] }`; it needs no announcement.

### 2.4 Shell

The shell does I/O only and branches on no epoch, cut or digest:
`list candidates (journal head/floor, survivors, archives, optional listing hint)` → fetch announcement and suffix → `select` → fetch image and closure → `check` → `install` → run `deliver` on the live tail → report `ready`.
Producing an image: capture `k` at a cut, `checkpoint`, upload, read back, `announce` through the normal append path (MW §4.3 "Announce"), then (separately) `may_trim`.

### 2.5 How each recovery mechanism reduces

| Mechanism today | Reduction | Residue |
| --- | --- | --- |
| Default-mode recovery (`BlockStore::recover`, 7 `BlockDiscovery` variants, `latest_stored_block`) | `base(H, floor)` + `install`; listing becomes a cache hint for which object names to fetch | none |
| `FromRestored { compaction_cutoff }`, `AtErasure` | an `install` whose image is the restored or post-erasure image; compaction notices are `ctl` (L2) | none |
| DUR-2 (SR) "authenticates a checkpoint fold and a contiguous suffix … under the current recovery authority" | `check` (1)–(5) | "omissions and shadows", "original slots, recorded readings": deleted (LF-OD-8) |
| Multi base selection (MW §4.3 "Select", C2) | `base` | none |
| Portable backup (3 formats) | `Candidate { source = archive }`; `PreparedTail` is a candidate whose image is an earlier announced image and whose suffix is longer | none |
| Salvage (`SalvagedBackup::collect`, R1–R5) | `Candidate { source = survivor(k) }`; R1 = check (1), R2 = `base` + check (2)–(3), R3 = check (4), R4 = a `select` filter on `cut ≥ lineage floor` (Multi), R5 = `select → conflict` | lineage floor is a G16 input |
| Greatest certified cut (`RecoveryBackup::select`) | `select` | none |
| Lossless move / unknown-tail recovery (MW §4.8 steps 1–6) | `install` into a fresh incarnation | **declaration** and lineage record: Multi (G9.2–3, G16.4) |
| Default-mode repair zoo (`replication/src/repair.rs`: `LocalRepair`, `PrimaryReset`, `RepairCheckpoint`, `RetainRepairBase`, `RetainedLocalRepair`; `repair_decision.rs`) | `install` from a `genesis` or archived candidate into a fresh store | none |
| Detached checkpoint export and local restore (`replication/src/checkpoint_admin.rs`, `node/src/node/default_restore.rs`) | export = serialized `Candidate { source = archive }`; restore = `install` | pin/release is a hold (P6) |
| Erasure-survivor checkpoint (`replication/src/sql_survivor.rs`, `snapshot_replay.rs`, `compose/SurvivorCheckpoint.lean`) | an ordinary `checkpoint` of `Fold(H[..c])`, `c ≥ e`; L4e guarantees no erased material | none |
| Writer activation after replay (`recovery_promotion.rs`, `catalog_cut.rs::completes_snapshot_replay`, `applied_prefix.rs`) | `ready` | fence confirmation (journal port) |

### 2.6 Delete, merge, move

**[Codex]** marks rows inside the Codex lane (`server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement). Those rows are proposals to that lane.

| # | Mechanism (where) | Verdict | Destination |
| --- | --- | --- | --- |
| D1 | Listing-based base discovery: `blocks.rs::latest_stored_block`, `BlockDiscovery::{List, From}`, `checkpoint_discovery.rs::newer_checkpoint` retry loop | **Delete** as a safety path (LF-OD-1) | `fold::base`; listing survives as a fetch hint |
| D2 | `BlockDiscovery::{FromPublished, FromRestored, At, AtPublished, AtErasure}` | **Merge** | one `Candidate`; `At(c)` stays as the exact-read selector for G5.4 |
| D3 | Historical upload repair walk-back (F-11) | **Delete** | an unannounced block is garbage (G7) |
| D4 | `replication/src/repair.rs`, `repair_decision.rs` (897 + 37 lines) | **Merge** | `install` from `genesis`/archive |
| D5 | `replication/src/checkpoint_admin.rs` export/materialize/seed (769) | **Merge** | `Candidate { archive }` + `install`; pins → P6 holds |
| D6 | `node/src/node/default_restore.rs` (275) | **Merge** **[Codex]** (node) | `install` |
| D7 | `replication/src/sql_survivor.rs` (+`selection.rs`), `snapshot_replay.rs` erasure sources (1,191 + 618) | **Merge** | ordinary checkpoint after erase (L4e) |
| D8 | `replication/src/fact_history.rs`, `table_replay.rs` owned-relation replacement (290 + 225) | **Delete** with row 7 (owned worlds) | — |
| D9 | `TransactState` codec zoo (F-4) | **Merge** to one `checkpoint`/`restore` pair; `encode_checkpoint_at(basis)` = `checkpoint(Fold(H[..basis]))` | `tx` (borders Codex callers) |
| D10 | `normalize_portable_receipts`, `project_held_replica`, `decode_held_replica` (F-5) | **Delete** with rows 5, 7, 10; forks use one named projection `π_fork` (LF-OD-7) | `fold::inherit` |
| D11 | `PortableBackup` formats, `SalvagedBackup`, `PreparedRecoveryBackup`, `PreparedReplaySource`, `PreparedCheckpointCache`, `prestage.rs`, `files.rs` relocation (`db/src/multi/backup/**`, ~3,800 lines) | **Merge** to `Candidate` + one archive format | **[Codex]** |
| D12 | `db/src/multi/backup/custody.rs`, `require_durable_custody`, custody checks in `require_authenticated_portable_checkpoint` | **Move** | key domains (P7, G12) and Bijection custody (G22) **[Codex]** |
| D13 | `server/src/multi/activation/recovery.rs` source selection and recovery work (2,123 + 949 + 291 lines) | **Shrink** to shell: candidates → `select` → `install` → declaration | **[Codex]** |
| D14 | `holds_grant` in `may_promote` (F-8) | **Move** to liveness (OD-2) | lease policy |
| D15 | Wall-clock `now` in `BlockStore::restore` (F-7) | **Delete** with the garbage window (row 11) | — |
| D16 | Two `Apply` paths (F-3) | **Merge** to one logical `apply` (LF-OD-4) | `tx` |
| D17 | Out-of-order apply of held records (F-6) | **Keep** as an optimization, justified by L2 | — |
| D18 | `replication/src/crash_log.rs` (XTDB `CrashLogger` parity) | **Move** out of the kernel; shell diagnostics | `replication` shell |
| D19 | Kafka warnings for RF < 2, `min.insync < 2`, unclean election; no retention check (F-2) | **Replace** by a fail-closed check plus RTDB-owned trim (LF-OD-2) | `kafka`, `replication` |
| D20 | Replay-budget constants (131,072 / 196,608 / 262,144 records, MW §4.3) | **Param** (OD-21) | — |
| D21 | `Checkpoint { restore: true, recovery_operation }` at position 2 of a successor (MW §4.4) | **Keep**, restated as the successor's genesis announcement (L12) | **[Codex]** |

---

## 3. Core laws (ready to become Lean theorems)

Notation: `H : List Record` is `H_d`, 1-indexed positions; `H[..c] = H.take c`; `Fold H = (H.filterMap batch?).foldl apply s0`; `K(c) = ⟨c, Fold H[..c]⟩`.

### 3.1 Fold and delivery

- **L1 `fold_append`.** `Fold (A ++ B) = (B.filterMap batch?).foldl apply (Fold A)`. Hence for `i ≤ j ≤ |H|`, folding `H(i..j]` from `K(i)` gives `K(j)`. (Generalizes `replay_suffix_from_checkpoint`.)
- **L2 `ctl_commutes`.** For a `ctl` record `r` and batch `b`, delivering `r` then `b` and `b` then `r` give the same `S`; hence any interleaving that keeps batches in position order yields `K(j)` (justifies F-6). *Control:* let a held **batch** overtake a later batch (section 5.3, C7).
- **L3 `exact_once`.** Let `D` be any delivery sequence over `H(i..j]` in which every element is `(p, H[p])`, positions may repeat or arrive late, and every position in `(i, j]` occurs. Then `foldM deliver K(i) D = ok K(j)` if every element arrives no earlier than its predecessor first does, and otherwise returns `gap` at the first early element, with the state unchanged since the last `applied`. No position is applied twice. (Generalizes `CursorReplay`/`cursor_replay_covers_exact_segment`.)

### 3.2 Images

- **L4 `codec_roundtrip`.** For every `v ∈ Supported` and every `k`, `restore (checkpoint v k) = ok k`. Equality is on `Kst`, so it includes receipts (G10.5) and erase effects (G11). *Control:* drop receipts in `checkpoint` (F-5).
- **L4e `erased_absent`.** If `Erased e k.s` (an `ERASE` of scope `E` is in the folded prefix), then for every payload `x` of `E`, `¬ Mentions (checkpoint v k) x`. `Mentions` is the byte-level relation the G12 boundary uses for its inventory.
- **L4w `codec_window`.** `Supported = {cur, prev}` (LF-OD-6); `restore i = error codec-unsupported` for any other version; it never decodes with a different version's rules.

### 3.3 Binding and installation

Premises, stated as hypotheses of the theorems (never axioms):
- `PortSound H cert`: if `verify cert` then every record the certificate authenticates is `H` at that position, and `covers cert ≤ |H|`.
- `Honest H`: for every position `a` with `H[a] = ctl(ann α)`, `α.through < a` and `α.img = digest (checkpoint α.codec K(α.through))` and `α.sd = δ (Fold H[..α.through])` (A-producer).

- **L5 `install_sound`.** `PortSound H c.cert → Honest H → install c = ok k → k = K(cut c)`.
- **L5' `install_sound_checked`** (with LF-OD-3). Replace `Honest H` by the weaker `AnnHonestDigest H` (only `α.sd = δ (Fold H[..α.through])`) plus `δ` injective on reachable states: then `install c = ok k → k = K(cut c)`, and if the image does not decode to the announced state, `install` refuses. A codec bug becomes a refusal, not a wrong state.
- **L6 `install_refuses_cleanly`.** If any of `check` (1)–(5) fails, `install` returns the corresponding typed refusal and no `Kst` is produced (the shell keeps its last served state).
- **L6' `install_complete`.** If `cert` certifies `H[..c]`, `H[a] = ann α` with `a ≤ c`, the image bytes are those announced and readable, and `α.codec ∈ Supported`, then `install` succeeds. (No spurious refusal: G14 enabledness.)
- **L13 `any_base_same_state`** (G8.2). For two verifying candidates `c₁, c₂` with `cut c₁ = cut c₂`, `install c₁ = install c₂`, whatever their announcements, sources or codec versions.

### 3.4 Selection and acknowledgement

- **L7 `select_greatest`.** `select cs = chosen i → check cs[i] = ok ∧ ∀ j, check cs[j] = ok → cut cs[j] ≤ cut cs[i]`; `select cs = none ↔ ∀ j, check cs[j] ≠ ok`; `select cs = conflict ↔ ∃ j k p, both verify, p ≤ min cuts, and they certify different records at p`. Under LK G11.3, `conflict` is unreachable in Multi; it remains a fail-closed assertion (F-12).
- **L7' `select_function`** (replaces HyperLTL `CheckpointRecovery`): `select` and `base` are functions of their inputs; two nodes observing the same candidate set and the same history choose the same cut and base.
- **L8 `ready_covers_acks`** (G3 composition). If `ack p` was sent and the journal premise `LiveCover p` holds (some verifying candidate has `cut ≥ p`: within `F(mode)` the live journal is such a candidate, LK G4/G5; Kafka A-log), then every `install (select cs)` that is reported ready has `cut ≥ p`. Beyond `F(mode)`, `LiveCover` fails and G9's declaration names the cut instead.

### 3.5 Readiness, trimming, successors

- **L9 `ready_honest`** (G8.4). In the abstract node machine (`RTDB.Recovery.Node`), the shell emits `ready c` only from a state reached by `install` and `deliver` with `pos = c`, and a writer only after fence confirmation; invariant: `reported(ready c) → served = K(c)`.
- **L10 `trim_covered`** (G6.3). `may_trim T anns readable → ∃ (a, α) ∈ anns, α.through ≥ T ∧ readable α.img`; together with the retention rule "the announcement at `a > T` is itself retained" (MW C1), every floor `F` has `base H F ≠ none`.
- **L11 `no_hidden_input`.** `apply`, `deliver`, `restore`, `install`, `select`, `base` take no clock, randomness or environment argument; in Lean this is their type; in Rust the `fold` crate has no dependency that can read one (section 4.1).
- **L12 `successor_exact`** (G16.3). `inherit successor (install c) = K_src(cut c)` re-labelled to the new incarnation at position 0 of its own history; `inherit fork = π_fork`, where `π_fork` drops only retry receipts (LF-OD-7).

### 3.6 Lean module structure

One Lake package `RTDB` (as in `00-guarantees.md` §7), new lakefile at `verification/lean/lakefile.lean`; flat legacy files stay until ported.

| Module | Contents | Status |
| --- | --- | --- |
| `RTDB/Core/History.lean` | `Record`, `Pos`, `Fold`, `K`, L1 | new (shared with other boundaries) |
| `RTDB/Recovery/Deliver.lean` | `Kst`, `deliver`, L2, L3 | new; ports `multi/lean/CheckpointReplay.lean` (`CursorReplay`, `replay_suffix_from_checkpoint`, `restored_replay_preserves_transaction_history`) |
| `RTDB/Recovery/Image.lean` | `Codec` class (`checkpoint`, `restore`, `digest`, `Supported`), `Mentions`, L4, L4e, L4w | new; ports `lean/ReplicaPrefix.lean` (frame round trip), fixing F-9 |
| `RTDB/Recovery/Port.lean` | `PrefixCert` class (`verify`, `covers`, `recordAt`), `PortSound`; instances `Kafka` (trust, via the term-fence filter) and `Logkeeper` (imports LK `Attest`) | new |
| `RTDB/Recovery/Install.lean` | `Ann`, `Candidate`, `check`, `install`, `Honest`, L5, L5', L6, L6', L13 | new |
| `RTDB/Recovery/Select.lean` | `select`, `base`, L7, L7', L8 | new; ports `lean/PublishedCheckpoint.lean` (`agreesOrAdvances` becomes monotone `base`) |
| `RTDB/Recovery/Node.lean` | abstract node machine (deliver, crash, announce, trim, install, report), L9, L10; refinement map to `RTDB.tla` | new; ports `lean/ReceiptedCheckpointStartup.lean` |
| `RTDB/Recovery/Successor.lean` | `inherit`, `π_fork`, L12 | new |
| `RTDB/Link/Recovery.lean` | Verus-to-Lean equivalences (section 4.3) | new |

### 3.7 Existing models: keep, port, retire

| Model | Verdict | Reason |
| --- | --- | --- |
| `multi/lean/CheckpointReplay.lean` | **Port** to `Deliver` | its two theorems are L1 and L3 |
| `multi/lean/CheckpointTrim.lean` | **Port** to `Node` (L10) / P6 | trim-covered-by-same-stream checkpoint |
| `multi/lean/ReplayClosure.lean` (690) | **Port** the closure function to the reclamation boundary; keep L4 independent of it | object closure is P6 |
| `multi/lean/RecoveryWinner.lean`, `RepairPrefix.lean` | **Retire** | pre-Logkeeper winner selection and repair; LK owns |
| `multi/compose/SurvivorCheckpoint.lean` | **Retire** with D7 | erasure-survivor filter becomes L4e |
| `multi/compose/NativeAcknowledgement.lean` | **Keep** for G3 (other boundary); L8 imports it | |
| `lean/ReplicaPrefix.lean` | **Port** to `Image` with strict time | F-9 |
| `lean/PublishedCheckpoint.lean`, `ReceiptedCheckpointStartup.lean` | **Port** to `Select`, `Node` | |
| `lean/CatalogRecovery.lean` | **Keep** as a representation lemma (P4 boundary) | rebuild of pending trie index |
| `lean/CheckpointReplayClosure.lean`, `CheckpointTableManifest.lean`, `CheckpointMetadataRetention.lean`, `CheckpointCopyEvidence.lean`, `ReplicaTrimAdmission.lean` | **Hand to P6** (closure and retention) | not fold laws |
| `lean/CheckpointDiscovery.lean` | **Retire** with D1 | listing retries |
| `lean/RepairAnchorRetention.lean`, `RepairArchiveCustody.lean`, `RecoveryCustodyHandoff.lean` | **Retire** with D4, D12 | repair and custody |
| `lean/PrivateReplay.lean` | **Move** with funding (row 5) | cutoff markers |
| `lean/StagedPrefix.lean` | **Keep** in the Resolve boundary (G2) | private resolution view |
| TLA `Kernel.tla` | **Keep**, rewrite as `RTDB.tla` (DEC-15): `Crash` already sets `applied' = checkpoints[liveRoot]`; add `Announce`, `Select`, `Install`, `Declare`, a `Mode` constant | composed model |
| TLA `Checkpoint.tla` | **Fold** into `RTDB.tla` (`CompletePublishedRoot`) | |
| TLA `RecoveryReplay.tla`, `PreparedReplay.tla` | **Keep** for bounded exploration, refined to `RTDB.tla` | trim races during replay |
| TLA `RecoveryDiscovery.tla` | **Retire** with D1 | listing |
| TLA `PositionNamedRecovery.tla` | **Retire** (F-9); L3 covers grouping by position | |
| TLA `ReplayedReset.tla` | **Retire** (R5 roots replace compactor reset) | |
| TLA `RecoveryCollection.tla`, `InstalledCheckpoint.tla`, `CheckpointSourceHandoff.tla`, `CheckpointPhysicalOwners.tla`, `ReplaySourceHandoff.tla`, `*ReplayPackRetirement.tla` | **Hand to P6** | retention, not fold |
| TLA `FundedRecoveryEndgame.tla` | **Move** to Bijection | G21 |
| mCRL2 `CheckpointDiscovery.mcrl2` | **Retire** (D1) | |
| HyperLTL `CheckpointRecovery*.{hltl,smv}` | **Retire**; its property ("same stable head ⇒ same candidate") is L7' | |
| `verification/recovery_trace.py` | **Keep and extend** (section 5.2) | trace checker for `RTDB.tla` |

---

## 4. Rust shape

### 4.1 The verified kernel versus the shell

New crate **`rust/crates/fold`** (`rtdb-fold`), pure and sans-IO: dependencies limited to `rtdb-types` and `sha2`; no `tokio`, no `rtdb-storage`, no clock type in any signature (L11; checked by a `cargo tree`-based test and a `clippy::disallowed_types` list containing `SystemTime`, `Instant`, `Timestamp::now`). Both modes depend on it: `replication` (default) and `db/src/multi` (Multi).

| Function (in `rtdb-fold`) | Replaces | Verus |
| --- | --- | --- |
| `deliver(pos: Pos, at: Pos, kind: RecordKind) -> Delivery` | `replay_floor::missing_replay_offset`, `AppliedPrefix::{admit, applied}`, the position guard in `TransactState::apply` | `fold` |
| `check(c: &CandidateSummary, decoded: Option<(Pos, Digest)>) -> Result<CutPlan, Refusal>` where `CandidateSummary { cert_ok: bool, covers: Pos, ann_pos: Pos, ann: Ann, img_digest: Digest, suffix: &[Pos] }` | `certified_checkpoint::matches_catalog`, `catalog_cut::matches_snapshot_root`, `repair_decision::matches_root`, salvage R1–R3 | `fold` |
| `select(cs: &[Verified]) -> Selection` | `RecoveryBackup::select`, salvage descending-order loop, R4/R5 | `fold` |
| `base(anns: &[(Pos, Ann)], floor: Pos) -> Option<usize>` | `checkpoint_discovery::accepts_published_checkpoint`, MW "Select" | `fold` |
| `may_trim(t: Pos, anns: &[(Pos, Ann)], readable: &[bool]) -> bool` | MW T1 `certify_checkpoint` | `fold` (shared with P6) |
| `ready(pos: Pos, target: Pos, fence_confirmed: bool, writer: bool) -> Readiness` | `recovery_promotion::{may_promote, publish_installed_prefix, WriterActivation::installed}`, `catalog_cut::{completed_prefix, completes_snapshot_replay}` | `fold` |
| `supported_codec(v: Version) -> bool` | scattered version checks (`checkpoint_version`, `BackupFormat::parse`) | `fold` |

Not in Verus, and why: `apply` (the index mutation) and the codecs are too large for Verus today. They are bound to Lean by **differential evidence** (section 5): a Lean `#eval` of `Fold`/`checkpoint`/`restore` over generated histories against the Rust implementation. The kernel functions above are small enough to verify whole.

`admission_step.rs` (`TermFence`) stays in `replication` as the **Kafka instance of the journal port**; it is what turns the raw replica topic into `H`. Its Verus area `replica_admission` stays, minus the `promote_without_grant` control (D14).

**Shell size targets.** Recovery shells contain no branch on positions, digests or epochs other than through the functions above:
default mode `replication/src/recovery.rs` (new; carved from `blocks.rs` restore, `driver.rs` replay start, `repair.rs`, `checkpoint_admin.rs`) under 600 lines;
Multi `db/src/multi/backup.rs` + `salvage.rs` + `prepared_replay.rs` under 1,000 lines together (from ~3,400) **[Codex]**.

### 4.2 Verus laws (`verification/verus/fold/laws.rs`)

- `deliver_applies_only_next` (`applied ⇔ at = pos + 1`), `deliver_duplicate_is_noop`, `deliver_gap_refuses`.
- `check_binds_announcement` (ok ⇒ `img_digest == ann.img ∧ ann_pos ≤ covers ∧ ann.through < ann_pos`).
- `check_requires_exact_suffix` (ok ⇒ `suffix == [ann.through+1 ..= covers]`).
- `check_requires_decoded_state` (ok ⇒ `decoded == Some((ann.through, ann.sd))`).
- `check_requires_supported_codec`.
- `select_is_greatest`, `select_conflict_refuses`, `select_none_iff_no_candidate`.
- `base_is_exact_floor` (`base = Some(i) ⇒ anns[i].through + 1 == floor`), `base_is_deterministic`.
- `may_trim_requires_cover`.
- `ready_only_at_target` (`ready(c) ⇔ pos == target ∧ (¬writer ∨ fence_confirmed)`), `ready_needs_no_grant` (a writer is ready without any grant input: the signature has none).

`area.json` controls (each must fail at its declared function): `apply_duplicate` (deliver applies `at ≤ pos`); `skip_gap` (`at > pos+1` applies); `unbound_image` (drop the digest comparison); `suffix_off_by_one` (suffix may start at `through + 2`); `skip_state_digest`; `accept_any_codec`; `select_first` (returns the first verifying candidate); `ignore_conflict`; `base_newest` (returns the newest announcement instead of the one at `floor − 1`); `ready_before_replay`; `trim_uncovered`.

### 4.3 Verus-to-Lean links

Reuse Logkeeper's pattern (`verification/link/specs.json`, `Equivalences.lean`, `mappings.py`, `Bridge.lean`; LK-T §4.3), new in RTDB as `verification/link/` plus `RTDB/Link/Recovery.lean`.

| Rust `spec fn` (Verus) | Lean definition |
| --- | --- |
| `fold::deliver` | `RTDB.Recovery.Deliver.deliver` (on `Pos` and record kind) |
| `fold::check` | `RTDB.Recovery.Install.check` (on summaries: the Lean `check` factors through `CandidateSummary`) |
| `fold::select` | `RTDB.Recovery.Select.select` |
| `fold::base` | `RTDB.Recovery.Select.base` |
| `fold::may_trim` | `RTDB.Recovery.Node.mayTrim` |
| `fold::ready` | `RTDB.Recovery.Node.ready` |
| `fold::supported_codec` | `RTDB.Recovery.Image.Supported` |

`Delivery`, `Selection` and `Readiness` are enum-valued specs; they need projections in `mappings.py` (as LK-T notes for `Tenure`). Each link has one control per side (mutate the Rust spec; mutate the Lean definition) and both must break the generated equivalence check.

---

## 5. Other evidence

### 5.1 Native replays (both modes)

1. **Crash at every checkpoint step.** Inject a crash after each of: capture, encode, upload, read-back, `announce` append, trim. Recover; compare the recovered `δ` and a canonical dump with a reference fold computed from a **client ledger** of acknowledged operations independent of the nodes (REC "Use remote S3 and a production-like directory with a client ledger of acknowledged operations"). Counter-based batches (increments) expose double apply.
2. **Recover from every retained base.** For a history with several announcements, install from each and from `genesis`; all must give the same `δ` at the same cut (L13).
3. **Codec window.** Write images with codec `prev`, restore with `cur`; restore an image with version `prev − 1` and expect `rtdb/codec-unsupported`.
4. **Erasure then checkpoint.** Commit, erase, checkpoint; scan every image byte for the erased payload (L4e).
5. **Salvage and archive (Multi) [Codex].** DST over `db/src/multi/backup/salvage/dst.rs`: survivors with different cuts, a truncated suffix, a substituted image, a conflicting survivor.
6. **Kafka substrate.** Open against a mock admin reporting RF=1, `min.insync=1`, unclean election, finite retention; expect refusal unless `durability = development` (LF-OD-2).

### 5.2 Differential and trace tests

- **Lean oracle vs Rust.** `lake exe fold-oracle` evaluates `Fold`, `deliver`, `select`, `base` on a seeded corpus (start from PRG W4's 4,096-observation pattern and `traces/temporal.tsv`); a Rust test in `rtdb-fold` and one in `replication` read the same fixture and must agree on positions, selections and `δ` of the logical state.
- **Cross-mode.** The same batch sequence through the default-mode driver and through Multi `TransactState` must yield the same `δ` at every cut (the interim check for LF-OD-4).
- **Cross-replica.** Two followers of one default-mode database compare `δ` at each announced cut (LF-OD-3).
- **Trace validation.** Extend `verification/recovery_trace.py` (today: revisions gap-free, checkpoint never rewinds, trim only below a covering manifest, floors monotone) with: every `install` names a cut `≥` every acknowledged position in the trace; `ready c` follows an `install` or `deliver` reaching `c`; the base used equals `base(H, floor)`; no `deliver` applies a position twice. Emit the same trace shape from both modes.

### 5.3 Negative controls (mutations that must break a law)

| # | Mutation | Must fail |
| --- | --- | --- |
| C1 | `deliver` applies `at ≤ pos` | L3; Verus `deliver_duplicate_is_noop`; native replay 1 |
| C2 | `deliver` skips the gap check | L3; Verus; `replay_floor` test |
| C3 | `checkpoint` drops receipts (F-5 pattern) | L4; native replay 1 with a retry after recovery |
| C4 | `checkpoint` keeps erased payload | L4e; native replay 4 |
| C5 | `restore` accepts version `prev − 1` | L4w; native replay 3 |
| C6 | `check` skips the image digest | L5; Verus `unbound_image` |
| C7 | a held **batch** overtakes a later batch | L2; driver trace test |
| C8 | base chosen by listing (newest object) | L7'; `RTDB.tla` with a fenced-term upload |
| C9 | `select` returns the first verifying candidate | L7; Verus `select_first` |
| C10 | `ready` before replay reaches target | L9; existing `promote_with_unapplied_prefix` |
| C11 | trim past the newest announcement | L10; `Kernel.tla` `undurable_publish` |
| C12 | `apply` reads a clock (inject `now` into one value) | L11 via cross-replica `δ`; F-7's `now` varied in recovery gives a different `δ` only if it leaks into `S` |
| C13 | Kafka open with RF=1 and no development flag | LF-OD-2 refusal test |

`Kernel.tla`'s existing mutations (`duplicate_retry`, `stale_term`, `torn_batch`, `early_ack`, `undurable_publish`, `move_pin`, `collect_pinned`) are kept in `RTDB.tla`.

---

## 6. Implementation steps

Rules: crate-scoped `cargo test --locked -p <crate> <filter>` only, no workspace runs, no Gradle (`AGENTS.md` "Fast iteration mode"). Tidy commits separate from behavior commits. Each step lists its file set (one owner) and an objective gate. Lean and TLC gates are run with the programme toolchain (`verification/PROGRAMME.md` "Toolchain").

| # | Step | Files | Gate | Codex lane? |
| --- | --- | --- | --- | --- |
| S1 | Lean kernel | `verification/lean/lakefile.lean`, `verification/lean/RTDB/Core/History.lean`, `RTDB/Recovery/{Deliver,Image,Port,Install,Select,Node,Successor}.lean` | `lake build RTDB` succeeds; `#print axioms` shows only `propext`, `Classical.choice`, `Quot.sound` for L1–L13; a `RTDB/Recovery/Controls.lean` with C1, C3, C6, C9 restated fails to prove (checked by `run.py`) | No |
| S2 | `RTDB.tla` | `verification/tla/RTDB.tla`, `RTDB.cfg` (from `Kernel.tla`) with `Mode ∈ {"kafka","logkeeper"}`, `Announce`, `Select`, `Install` | TLC passes safety (`AckHasDurableBatch`, `ReadyHonest`, `TrimCovered`, `BaseIsHistorical`) and `EventuallyAcknowledged` with fairness; each of C8, C10, C11 and the seven inherited mutations produces a counterexample | No |
| S3 | `rtdb-fold` crate + Verus | `rust/crates/fold/**`, `verification/verus/fold/{area.json,laws.rs,proof.rs}`, workspace `Cargo.toml` member line | `cargo test --locked -p rtdb-fold`; Verus verifies `min_verified_functions` and every control in 4.2 fails at its declared function; dependency test proves no clock/IO crate | No |
| S4 | Link | `verification/link/{specs.json,mappings.py}`, `verification/lean/RTDB/Link/Recovery.lean` | the link check passes; a one-token mutation on each side of each row fails it | No |
| S5 | Default-mode base from history | `rust/crates/replication/src/{blocks.rs,checkpoint_discovery.rs,driver.rs}` and new `recovery.rs` | `cargo test --locked -p rtdb-replication recovery`; new test: an uploaded but unannounced block of a fenced term is never chosen (C8); new test: restore with two different `now` values gives equal `δ` (F-7) | No |
| S6 | Default-mode repair/export fold | `replication/src/{repair.rs,repair_decision.rs,checkpoint_admin.rs,sql_survivor*.rs,snapshot_replay.rs,fact_history.rs,table_replay.rs}` | `cargo test --locked -p rtdb-replication install`; native replays 1–4 for default mode; line count of deleted modules recorded | No |
| S6b | Default-mode local restore | `rust/crates/node/src/node/default_restore.rs` | `cargo test --locked -p rtdb-node default_restore` | **Yes** (`node`) |
| S7 | One `TransactState` codec | `rust/crates/tx/src/transact.rs`, `tx/src/transact/{checkpoint_input.rs,checkpoint_pages.rs,encoding.rs}`, `tx/src/replica.rs` (delete held projection) | `cargo test --locked -p rtdb-tx checkpoint`; property test L4 over generated states with receipts and erasures; C3 fails it | No, but every caller is in `db/src/multi`: land after S8 agrees the signature |
| S8 | Multi `Candidate` unification | `rust/crates/db/src/multi/backup/**`, `db/src/multi/{backup.rs,checkpoint_view.rs,writer_checkpoint.rs,sql_checkpoint.rs}`, `db/src/replay.rs` | `cargo test --locked -p rtdb-db multi::backup`; salvage DST with a conflicting survivor returns `conflict`; a substituted image refuses | **Yes** |
| S9 | Activation recovery shell | `rust/crates/server/src/multi/activation/{recovery.rs,recovery_work.rs,recovery/delta.rs}` | `cargo test --locked -p rtdb-server multi::activation::recovery`; the shell calls only `fold::select`/`install` for cut choice (grep gate: no `Lsn` comparison outside `fold`) | **Yes** |
| S10 | Kafka enforcement and owned trim (LF-OD-2) | `rust/crates/kafka/src/lib.rs`, `rust/crates/replication/src/logs.rs` (trim via `deleteRecords` below `may_trim`) | `cargo test --locked -p rtdb-kafka topic_config` (C13); `cargo test --locked -p rtdb-replication trim` | No |
| S11 | State digest `δ` (LF-OD-3) | `rust/crates/tx/src/digest.rs` (new), `format` announcement field, `replication` follower comparison; Multi announcement in `db/src/multi/writer_checkpoint.rs` | `cargo test --locked -p rtdb-tx digest` (equal states, equal digests, across representations); follower mismatch raises `rtdb/state-divergence` (C12) | Partly (the `db/src/multi` part) |
| S12 | Differential oracle | `verification/lean/RTDB/Oracle.lean`, `verification/traces/fold/*.tsv`, test in `rust/crates/fold/tests/oracle.rs` and `replication/tests/oracle.rs` | Lean and Rust agree on the whole fixture; a seeded Rust `apply` mutation is detected | No |
| S13 | Trace checker | `verification/recovery_trace.py` | accepts traces emitted by S5 and S8 tests; rejects four hand-mutated traces (install below ack, ready before install, base ≠ `base(H,F)`, double apply) | No |
| S14 | One `Apply` (LF-OD-4) | `tx`, `replication/src/driver.rs`, `db/src/multi/pipeline.rs` | cross-mode `δ` test of 5.2 passes; then the second path is deleted | Partly (`db/src/multi`) |
| S15 | Retire models and fix docs | files listed in 3.7; `verification/README.adoc` (F-10), `dev/doc/high-level-tour.adoc` line 92, `replication/README.adoc` | `run.py` no longer references retired files; README links resolve (`check_consumer_names.sh`-style script) | No |

Order: S1 → S2 → S3 → S4 can run in parallel with S10 and S11's `tx` part. S5–S7 need S3. S8–S9 need S3 and S7 and belong to the Codex lane. S14 last, after S11 makes divergence observable.

---

## 7. Owner decisions

Each changes an existing product guarantee, owner decision, documented behavior or a repository contract. Recommendations argue from the ideal design and the strongest guarantee.

**LF-OD-1. The recovery base is chosen from the history in both modes** (changes default-mode behavior described in TOUR line 92 and `BlockDiscovery::List`; extends MW C2 to default mode).
(a) Keep listing in default mode. (b) Base = the announcement at `floor − 1` in the replica log; listing is a hint only.
**Recommend (b).** Listing makes the base depend on object-store state that may include blocks of fenced terms or unannounced uploads, and needs four models (F-1) to argue safe. With (b) G8.2 is one function.

**LF-OD-2. Default-mode substrate is enforced, not warned** (changes the Kafka contract in `kafka/src/lib.rs`; G3's fault model and G6.3 in default mode).
(a) Today: warnings, auto-create with RF=1, broker-owned retention. (b) Refuse to open unless RF ≥ 3, `min.insync.replicas ≥ 2`, unclean election off, `retention.ms = -1` and `retention.bytes = -1`; RTDB trims with `deleteRecords` only below `may_trim`; an explicit `durability = development` opt-out is shown in health and in the open log line. (c) (b) without any opt-out.
**Recommend (b).** Critical infrastructure must not acknowledge under a fault model it cannot meet; the opt-out keeps local development cheap and is visible.

**LF-OD-3. Every announcement carries a canonical logical-state digest `δ`, checked on restore and by followers** (new mechanism; makes G4 determinism and G13 observable).
(a) No digest (trust A-producer). (b) Check on restore only (catches codec bugs). (c) Restore and followers at each announced cut; a mismatch withdraws the node with `rtdb/state-divergence`.
**Recommend (c).** It converts a premise (A-producer, A-det) into a detected fault, which is the only form in which "deterministic indexing" is useful to an operator. Cost: one canonical digest per checkpoint, incrementally maintainable.

**LF-OD-4. One logical `Apply` and one image codec family for both modes** (F-3; G1 "one implementation").
(a) Keep two engines, each refining the Lean `apply` with differential tests. (b) Converge Multi's `TransactState`/`BranchIndex` fold onto the default-mode engine (with OD-18 moving Store to an adapter), keeping one representation per tier.
**Recommend (b), with (a) as the interim** (S11–S14). Two folds double the refinement obligations of G4 and G8 forever.

**LF-OD-5. Backups become a product guarantee: G8.5 "An exported backup at cut `c` restores exactly `Fold(H_d[..c])` into a fresh incarnation, and its cut is verifiable without the source cluster"** (new clause).
(a) Backups stay a recovery input only. (b) Adopt G8.5 in both modes; Multi verifies against the journal anchor (G18), default mode against `δ` and the announcement.
**Recommend (b).** Operators depend on backups more than on any other recovery path; one `Candidate` format makes it free.

**LF-OD-6. The supported codec window is `{current, previous}`** (makes G8.2's "every supported codec version" finite; extends OD-20).
**Recommend:** older images refuse with `rtdb/codec-unsupported`; an upgrade re-announces a fresh image before the window moves.

**LF-OD-7. Forks inherit the predecessor fold minus retry receipts; successors inherit it whole** (amends G16.3 "starts at exactly `Fold(H_src[..s])`").
(a) Forks inherit receipts too. (b) `π_fork` drops receipts, since retry keys are scoped to a database (G10.1).
**Recommend (b).** It is the only projection the kernel keeps, and it replaces the held-world projections of F-5.

**LF-OD-8. Delete DUR-2's "authenticated omissions and shadows" and "original slots and recorded readings"** (changes SR DUR-2 text).
**Recommend: delete.** Erasure is an `H` operation (G11), so an erased entity is absent from the fold; slots and readings belong to funding (OD-11). DUR-2 becomes L5 + L6 + L7.

**LF-OD-9. Delete default-mode repair, primary-reset and historical-upload repair commands; one `install` path** (changes operator CLI and `replication/README.adoc`).
**Recommend: delete**, replacing them with "restore from backup or from genesis" through `install`. No guarantee needs a second path; each extra path has needed its own model.

**LF-OD-10. Readiness surface** (G8.4, G14; under-specified operator need).
**Recommend:** health reports `{ role, applied cut, target cut, remaining positions, last refusal }`; `ready` is reported only per L9; a writer's readiness has no grant input (with OD-2).

**LF-OD-11. G3 wording** (clarifies H5).
**Recommend:** state G3.1 as "every recovery that reports ready covers every acknowledged position, within `F(mode)`", and keep "recoverable prefix" out of the guarantee text, since retained older checkpoints and declared successors are recoverable prefixes that do not cover all acknowledgements.

---

## Appendix: paths read

`AGENTS.md`; `dev/doc/{high-level-tour.adoc,structural-redesign.adoc,rtdb-recovery-properties.md,rtdb-multi-writer-driven.md (§4.1, §4.3, §4.4, §4.8),rtdb-engine-proof-properties.md (LOG, STORE),rtdb-formal-verification-design.adoc (DUR-2 lines)}`; `verification/{PROGRAMME.md,README.adoc,recovery_trace.py}`; `verification/lean/{ReplicaPrefix,History,CatalogRecovery,CheckpointReplayClosure,PrivateReplay,ReceiptedCheckpointStartup,PublishedCheckpoint,StagedPrefix,CheckpointDiscovery}.lean`; `verification/multi/lean/{CheckpointReplay,CheckpointTrim,RecoveryWinner,ReplayClosure,RepairPrefix}.lean`, `verification/multi/compose/SurvivorCheckpoint.lean`; `verification/tla/{Kernel,Checkpoint,RecoveryReplay,RecoveryDiscovery,RecoveryCollection,InstalledCheckpoint,PositionNamedRecovery,PreparedReplay,ReplayedReset,ReplaySourceHandoff,CheckpointSourceHandoff,CheckpointPhysicalOwners}.tla`; `verification/hyperltl/CheckpointRecovery.hltl`; `verification/verus/{certified_checkpoint,replica_admission}/{area.json,laws.rs}`; `rust/crates/replication/{README.adoc,src/lib.rs,src/admission_step.rs,src/checkpoint_discovery.rs,src/replay_closure_algorithm.rs,src/readback_identity.rs,src/catalog_cut.rs,src/applied_prefix.rs,src/repair_decision.rs,src/replay_floor.rs,src/replay_progress.rs,src/recovery_promotion.rs,src/sql_survivor/selection.rs,src/blocks.rs (240–400)}`; `rust/crates/tx/src/{transact.rs (960–1320, 2225–2330),replica.rs (1–60)}`; `rust/crates/db/src/multi/{backup.rs (36–380),sql_checkpoint.rs (head)}`; `rust/crates/kafka/src/lib.rs (205–275)`; `rust/crates/node/src/node/default_restore.rs (head)`; module headers of `replication/src/{repair,checkpoint_admin,snapshot_replay,fact_history,sql_survivor}.rs`, `db/src/{replay,journal}.rs`, `db/src/multi/backup/salvage.rs`, `server/src/multi/activation/recovery.rs`. Logkeeper: `00-guarantees.md` (G5, G6, G11, §3), `2-takeover.md` (§0.1, §3.5–§4.3).
