# Boundary 1: the log-fold kernel (deterministic indexing, checkpoints, recovery), minimalist draft

> **Historical names.** This document predates the EG-W3 cutover.
> `format/src/certified_checkpoint.rs`, `replay_order::admits_checkpoint` and `collect_recovery_file` no longer exist: the block catalog and its checkpoints went in d90bf7cfbc and 8075cc1083, and storage collection is now reachability through `DomainStorage::collect`.
> Passages that name them describe the design as it was planned, not current code; the Verus area `certified_checkpoint` survives over `replication/src/catalog_cut.rs`.

2026-12-02. Lens: **minimalist**: the fewest primitives and laws, with every mechanism challenged.
RTDB snapshot: `79843c049f`, the commit the task names, read only through `git show`, `git ls-tree` and `git grep`.
`origin/main` has since moved one commit, to `4a06298adb` ("feat(store): drive closure scans from the Multi writer (unverified)").
That commit touches 37 files, including `server/src/multi/portable_backup/**`, so the Codex lane is active in the area section 2.6 folds.
Nothing was built or run.

Inputs:
- the converged guarantee list `../00-guarantees.md` (**GL**: G1–G22, DEC-n, rows 1–31, OD-1–22);
- Logkeeper `lk-kernel-design/verification/kernel/00-guarantees.md` (**LK G1–G14**) and `2-takeover.md` (**LK-T**), which now exists;
- the RTDB sources cited inline.

Abbreviations follow GL: **SR** `dev/doc/structural-redesign.adoc`, **REC** `dev/doc/rtdb-recovery-properties.md`, **MW** `dev/doc/rtdb-multi-writer-driven.md`, **PRG** `verification/PROGRAMME.md`, **VR** `verification/README.adoc`.
Paths without a prefix are relative to the RTDB repository root.

---

## 0. Summary

### 0.1 The design in one paragraph

A database incarnation is a **log** of entries at contiguous positions.
A node's state is the pair (cut, fold of the log through that cut), and the kernel has exactly one way to change it: `advance`.
`advance` applies the entry at `c + 1`, ignores a re-delivery at or below `c`, and refuses a gap.
A **checkpoint** is a codec image of that pair.
An **in-band certificate** in the log names the image's cut and digest: `BlockUploaded` in default mode, `Record::Checkpoint` in Multi.
**Recovery** is one function, `recover(cert, image, view)`: decode a certified image, check it against the certificate and the log view, then `advance` through the view's head.
**Trim** is admissible only if the new floor is covered by a retained certified image.
Every other recovery mechanism in the repository is an instance of these, or is deleted, or moves to a named layer:
- seven `BlockDiscovery` modes;
- the Multi backup, salvage and portable types;
- `InstallationSource`;
- the restored-archive compaction cutoff;
- held-world projections;
- "authenticated omissions and shadows";
- at least four independent position guards.

The kernel is **parametric** in the state machine `(init, step)`.
It does not know SQL, tries or receipts.
That is what makes the same kernel serve the Kafka default mode and Multi on Logkeeper, which differ only in how the log port is instantiated (section 2.4).

### 0.2 Verdicts on the starting hypotheses

| # | Hypothesis | Verdict | Correction |
| --- | --- | --- | --- |
| H1 | Primitives `apply(state, txn)`, `checkpoint(state) → image`, `restore(image) → state` | **Refined** | `apply` must be **positioned**: the kernel primitive is `advance(folded, pos, entry)`, not `apply(state, txn)`. Without the position, neither idempotent replay nor gap refusal is a property of the kernel. Increment-style batches are not idempotent: REC line 78 asks for "an operation such as increment to expose duplicate application", and `Kernel.tla`'s `duplicate_retry` mutation does exactly that. Checkpoint and restore operate on the folded pair `(d, c, s)`, not on bare state. Otherwise an image cannot be bound to its cut, the bug class that `certified_checkpoint`'s `substitute_root_digest` control and `admits_checkpoint` (`db/src/journal/replay_order.rs`) exist to catch. |
| H2 | Deterministic indexing: same log prefix, same state on every node | **Confirmed at the logical level; trivial there** | Once every state is constructed only by `restore` and `advance`, `node_agreement` (L9) is a corollary of `recover_exact`. The non-trivial content is (i) `step` has **no hidden inputs** and (ii) every representation abstracts to the logical state (GL P4, another boundary). Finding F2: `restore` takes a wall clock today. |
| H3 | Idempotent replay | **Confirmed as a property of `advance`, refuted as a property of `apply`** | L3 (`duplicate_is_noop`) and L5 (`replay_any_redelivery`). |
| H4 | `restore(checkpoint(fold p))` folded over `s` equals `fold(p ++ s)` | **Confirmed, with two premises made explicit** | (a) The codec round-trips for every supported version (G8.2), and the image's object closure is complete (G8.3). (b) The suffix `s` is exactly the log through the view's head, so the view's floor must be at or below `c + 1`. The physical form is stated up to `α` (representation), since a restored trie catalog is not byte-equal to the live one (DEC-20). |
| H5 | Every acknowledged transaction is in every recoverable prefix | **Refuted as stated; true for writable and fresh readiness** | A checkpoint-only reader at an exact cut `c` legitimately serves below acknowledged positions (GL G4 lists "checkpoint-only reader"; REC S5: "A checkpoint-only snapshot serves supported reads at or below its checkpoint"). The law is: readiness `Writable` or `Fresh` implies `c ≥` every acknowledged position (L7). A read-only exact-cut node never claims freshness. |
| H6 | The journal is an abstract ordered log serving both modes | **Confirmed**, with one change | Default mode's history is not the raw Kafka topic. It is the deterministic **term-filtered projection** of it (`replication/src/admission_step.rs` `TermFence::admit`). Fenced, voided and discarded raw records become **inert** entries at their positions, so positions stay contiguous (section 2.4). |
| H7 | Salvage, portable cuts, greatest certified cut, authenticated omissions and DUR-2 reduce to "this image is a certified fold of a prefix of the history" | **Confirmed for four of the five; one is deleted.** The statement needs three conjuncts, not one. | A recovery path is valid iff (1) the image is a certified fold of `H[..c]`, (2) the suffix is the contiguous segment `H[c+1..h]` of the **same** incarnation, and (3) the image's closure is complete under live keys. "Greatest" is a loss-minimizing choice, not a safety condition (L11). Salvage and portable backups differ only in where the certificate's evidence comes from (section 2.5). "Authenticated omissions and shadows" (SR line 67) are a mechanism of hosted replay worlds (`tx/src/hosted_control/replay_worlds.rs:24` `omitted_shadows`), which GL row 7 deletes; under G10.5 receipts expire inside `Fold`, so no omission remains. |

### 0.3 Repository findings (all at `79843c049f`)

| # | Finding | Evidence | Consequence |
| --- | --- | --- | --- |
| F1 | **Default-mode startup recovers from an uncertified listing.** Production default nodes start with `BlockDiscovery::List`, the latest catalog by listing, while A-obj says listings may be stale or incomplete. | `node/src/resources.rs:504`; `replication/src/blocks.rs:247-267` | Safe only because any listed catalog is a fold of *some* prefix and the replica suffix is retained. It is not tied to a certificate in `H`, so a catalog from another storage epoch or a half-written root is excluded only by ad-hoc checks (`accepts_published_checkpoint`, `require_recovery_floor`). OD-LF1. |
| F2 | **Restore reads a wall clock.** `BlockStore::restore` passes `now` to `TrieCatalog::load(.., file_size_target, as_of)`. Production passes `self.now()`; tests and other call sites pass `Timestamp(0)`. | `replication/src/blocks.rs:383-397`; `index/src/trie_catalog.rs:565`; `node/src/node.rs:790` vs `replication/src/repair.rs:368`, `checkpoint_admin.rs:503` | `restore` is not a function of the image alone, which is a hidden input against H2. It is probably only GC-window bookkeeping, which OD-7 deletes, but nothing proves that it does not affect answers. |
| F3 | **At least four independent position guards** implement "apply the next position, refuse otherwise": `AppliedPrefix::admit/applied`, `replay_progress::applied_update`, `acknowledged::admits_entry` (`next+offset == at && writer_epoch == entry_epoch`) and `replay_order::admits_entry` (`position == next && current_epoch <= entry_epoch`). The last two have the same name and **different epoch rules**. | `replication/src/{applied_prefix,replay_progress}.rs`; `db/src/acknowledged.rs`; `db/src/journal/replay_order.rs` | One `classify` (section 2.2) replaces all of them. |
| F4 | **Out-of-order application.** `AppliedPrefix` exists because "a record held behind a pending block or an in-flight resolution is applied after records that follow it". The unit test applies 14 and 13 before 11. | `replication/src/applied_prefix.rs:1-12, :62-71` | Safe only if the overtaking entries commute with the held one; no law states that. OD-LF3. |
| F5 | **Seven discovery modes.** `List`, `From`, `FromPublished`, `FromRestored{compaction_cutoff}`, `At`, `AtPublished` and `AtErasure` all mean "start from some image". | `replication/src/blocks.rs:247-267` | They fold into one `recover(cert, …)` plus a candidate finder (section 2.6, rows D1–D3). |
| F6 | **Same-stream archive restore needs a compaction cutoff** that suppresses old physical notices. Lean proves the logical fold is unaffected, assuming notices are inert. | `blocks.rs:257-259`; REC "Archive restore and physical replay"; `verification/multi/lean/CheckpointReplay.lean` `replayRestored` | The cutoff exists only because restore reuses the predecessor's log. Restoring as a successor incarnation deletes it (OD-LF2). |
| F7 | **The Multi backup family has six types and three formats.** Types: `PortableBackup`, `RecoveryBackup`, `SalvagedBackup`, `VerifiedBackup`, `PreparedRecoveryBackup`, `PreparedRestore`. Formats: `BackupFormat::{Checkpoint, CheckpointWithFiles, PreparedTail}`. MW §4.8 already says "Both sources produce the same `VerifiedBackup` input, a base checkpoint plus a suffix through a cut". | `db/src/multi/backup.rs:17-60, :74-95`; `backup/salvage.rs:90-243`; MW line 960 | That sentence is the kernel's `RecoveryPath`; the type family collapses to it (row D4). |
| F8 | **The replica log mixes logical and physical entries** and nothing classifies them. Default mode has `ResolvedTx`, `TriesAdded`, `BlockBoundary`, `BlockUploaded`, `NoOp`, `TriesDeleted`, `ArtefactsAdded/Removed` and `TablesRetired`. Multi has 19 `Record` variants, from `Tx` to `Unhold`. `ResolvedTx` itself carries placed and funded fields (`placed_attempt`, `acceptance_stage`, `placed_slot_terminal`, `placed_direct_admission`). | `core/src/main/proto/xtdb/log/proto/replica-log.proto:9-70`; `format/src/journal.rs:178-262` | The kernel needs one total classification `kind : Entry → Batch ∣ Inert`, with a law per kind (L8). `TablesRetired` "supersedes each named table's tries … at `as_of_micros`". If that changes answers, G6.2 requires it to be a named history operation (`Batch`), not a physical notice; this needs confirming. |
| F9 | **Restore and replay differ between modes in code but not in law.** Default mode has `RecoveredPartition::apply_archive`, `decode_replica` and the live-index `PartitionState::apply`. Multi has the CBOR `TransactState::decode_binary_checkpoint` and `replay.rs`. | `replication/src/blocks.rs:53-97`; `db/src/multi/backup.rs:141-152`; `db/src/replay.rs` | One parametric kernel serves both; two images remain (OD-LF5). |
| F10 | **Stale references.** VR cites Verus areas that do not exist (`survivor_checkpoint`, `installed_custodian_retention`, `journal_custody`, `ordered_recovery_cursor`, `installed_append_binding`). PRG W2 "Start from" names `multi/src/{archive,recovery_holds,replica_retention}.rs`, which are absent. `dev/lean/*` and `dev/tla/RTDBRecovery*.tla` duplicate `verification/multi/*` with small diffs. | `git ls-tree` at the pin; `git diff --stat` of the pairs | Retire the duplicates (section 3.4). |
| F11 | **The engine never trims Kafka.** `kafka/src` has no `DeleteRecords`; the replica topic's retention is broker configuration. | `git grep` over `rust/crates/kafka/src`, `storage/src/log` | G6.3 ("a journal trim never removes a position that no durable, readable checkpoint covers") is unenforced in default mode. Recovery detects a missing range (`replay_floor::missing_replay_offset`) and fails closed. OD-LF4. |
| F12 | **The log port carries funded-time machinery.** `GuardedAppend { clock, staged_upper, cutoff, journal_before }` and `AppendTimestampSource` sit in `storage/src/log/mod.rs:22-58`. | same | Moves with GL row 5 (Timed Store). Not a kernel concern. |

---

## 1. Guarantees delivered, and assumptions

### 1.1 Delivered (owner: engine kernel unless stated)

| G | Clause this boundary proves | Law |
| --- | --- | --- |
| **G1** | .1 "a node reporting applied position `p` holds `Fold(H_d[..p])`"; .2 refused, fenced and duplicate records never change a served prefix (they are inert entries or duplicates); .3 a node that observes a regression stops (`regressed`) | L2, L3, L6, L8, L12 |
| **G3** | .1 consumer half: an acknowledged position is in every history any node recovers. Durability itself is the log's (LK G4, Kafka replication). | L7 |
| **G4** | deterministic indexing at the logical level: every node at `(d, c)` holds the same state. The representation half (`α`) is boundary P4's. | L9 (+ P4) |
| **G6.3** | trim never removes a position no retained certified image covers | L10 (with the G6 ledger boundary) |
| **G8** | all four clauses: .1 recovery reaches `h ≥` acks; .2 recovery from any retained checkpoint and codec version; .3 refuse rather than start from an incomplete base; .4 honest readiness | L4, L5, L7, L13, L14 |
| **G9.2** | the verified-cut install path, one function for both modes; the successor starts at exactly `H[..s]` | L11, L15 |
| **G10.5** | receipts survive recovery and trims because they are part of `S`, not a projection | L4 (receipts in `S`) |
| **G13.2** | a failed decode, missing range, regressed head or gap returns a typed refusal, never advances applied progress, and leaves state unchanged | L6, L12, L13 |
| **G14** | enabledness only: `recover` does not refuse a valid path (L5). Bounds are TLC's (GL §7). | L5 |
| **G16.3** (consumer) | a successor or fork at `s` starts at exactly `Fold(H_src[..s])` | L15. Naming, lineage and activation are Multi's (Codex lane). |

Not delivered here: G2 (resolver), G5 tokens (the read boundary, which uses L9 and L13), G6.1 reachability (ledger boundary), G7, G11, G12 (except the recoverability guard L16), G18 (Multi plus LK G10).

### 1.2 Assumptions (from GL §1; nothing new)

- **A-det.** `step`, `encode`, `decode` and the term filter are total, deterministic functions of their arguments. This boundary makes it checkable: no clock, node identity or configuration enters them (F2).
- **A-log(mode)** as the abstract `LogView` contract (section 2.4):
  - a view's records are a contiguous slice `[floor, head]` of the one committed history (LK G1, G5 `read`; Kafka offsets immutable within one topic epoch);
  - a linearizable view covers every acknowledged append (LK G5; default mode: a read of the topic's high-water mark after the acknowledgement).
- **A-obj.** Create-once, digest-named objects; a full read returns exact bytes or fails.
- **A-node.** No Byzantine compute. In particular, the writer appends a certificate `Announce(c, root)` only after reading back an image whose decode equals its folded state at `c` (MW §4.3 "uploads and reads back the manifest"). This is the **certificate soundness** premise (CS) of L4. In Multi a third party can additionally check certificates through G18; that is outside this kernel.
- **A-keys.** Decode needs the key generation named in the image. Destroyed keys make decode fail closed (L16).
- **Codec premise (CP).** For each supported codec version `v`: `decode(encode_v(f)) = some f`. This is proved per codec by Verus where the codec is small (framing decoders) and by differential tests otherwise (section 5). It is never assumed silently.

No safety law in this boundary uses A-clock or A-sync.

---

## 2. The minimal kernel

### 2.1 State

```
Pos       := ℕ                       -- 0 = genesis (empty prefix); entries at 1, 2, …
Inc       := opaque identifier       -- one incarnation: LK StreamId = H(genesis); default mode: (topic, replica epoch)
Folded S  := { d : Inc, c : Pos, s : S }
Cert      := { d : Inc, c : Pos, root : Digest, codec : Version }
LogView E := { d : Inc, floor : Pos, head : Pos, read : Pos → Option E }   -- floor ≥ 1, floor ≤ head + 1
```

That is the whole kernel state: the folded pair. There is no "installed prefix", "applied prefix", "recognized prefix", "confirmed", "held suffix" or "published checkpoint" flag.
Each of those is either `Folded.c`, a comparison of `Folded.c` with a view, or shell bookkeeping (section 2.6).
The parameter `S` is the engine's logical state: data, receipts, erase effects and retention floor (GL §2), plus the latest in-band certificate, so that a later image knows its base.

### 2.2 Primitives (exact signatures)

The Lean forms are the reference. The Rust forms are the sans-IO kernel in section 4.

| # | Lean | Rust (`rtdb-logfold`) | Notes |
| --- | --- | --- | --- |
| K1 | `structure Machine (E S) where init : S; step : S → E → S` | `trait Machine { type Entry; type State; fn step(&self, s: &Self::State, e: &Self::Entry) -> Result<Self::State, Halt>; }` | **Total in Lean.** In Rust, `Err(Halt::Resource)` is retryable and leaves state unchanged. `Err(Halt::Invalid)` is deterministic on every node, so the database stops (G13.2). |
| K2 | `kind : E → Kind` where `Kind := batch ∣ inert` | `fn kind(e: &Entry) -> Kind` | Total classification of every record type of both modes (L8). |
| K3 | `classify (c q : Pos) : Step := if q = c + 1 then .apply else if q ≤ c then .dup else .gap` | `fn classify(applied: u64, at: u64) -> Step` | Replaces the four guards of F3. |
| K4 | `advance m (f : Folded S) (q : Pos) (e : E) : Except Gap (Folded S)` | `fn advance<M: Machine>(m: &M, f: Folded<M::State>, at: u64, e: &M::Entry) -> Result<Folded<_>, Refusal>` | `.apply` ⇒ `{f with c := q, s := step f.s e}`; `.dup` ⇒ `f`; `.gap` ⇒ error. **The only constructor of a non-initial `Folded` besides `decode`.** |
| K5 | `encode : Folded S → Image`, `decode : Image → Option (Folded S)`, `root : Image → Digest` (a `Codec` structure carrying `roundtrip`) | `trait Codec { fn encode(..); fn decode(..) -> Result<Folded<_>, Refusal>; fn root(..) }` | The checkpoint and the restore. `decode` refuses an incomplete closure or a digest mismatch (G8.3), and has **no clock parameter** (F2). |
| K6 | `recover m cd (cert : Cert) (img : Image) (v : LogView E) : Except Refusal (Folded S)` | `fn admit_base(cert: &Cert, image: &ImageHeader, view: &ViewHeader) -> Result<(), Refusal>` (pure) plus the shell loop over `advance` | `root img = cert.root`; `decode img = some f`; `f.d = cert.d = v.d`; `f.c = cert.c`; `v.floor ≤ cert.c + 1` (else `Trimmed`); `cert.c ≤ v.head` (else `Regressed`). Then `advance` for every `q ∈ (cert.c, v.head]`. |
| K7 | `readiness (f : Folded S) (sealed : Option Pos) (observed : Pos) : Readiness` | `fn readiness(applied: u64, sealed: Option<u64>, observed: u64) -> Readiness` | `Writable ⇔ sealed = some f.c`; `Fresh ⇔ observed` is a linearizable head and `f.c ≥ observed`; `AtCut f.c` otherwise. `Regressed ⇔ observed < f.c` (G1.3). |
| K8 | `mayTrim (floor' head : Pos) (d : Inc) (base : Option Cert) (lowestHold : Option Pos) : Bool` | `fn may_trim(..) -> bool` | `floor' ≤ head + 1`; and (`floor' = 1`, or `base = some b` with `b.d = d` and `b.c + 1 ≥ floor'`); and every hold is `≥ floor'`. An inherited (fork) certificate has another `d` and authorizes nothing (REC S3 "A fork checkpoint from the parent's stream grants no permission to trim the child's stream"). |
| K9 | `select (cands : List (Cert × Evidence)) (lineageFloor : Pos) : Option (Cert × Evidence)` | `fn select(..) -> Option<usize>` | The greatest admissible candidate. Admissibility is K6's guard plus `c ≥ lineageFloor` (MW R4). Maximality is a quality, not safety (L11). |
| K10 | `genesis (pred : Cert) (img : Image) (d' : Inc) : Folded S` | `fn genesis(..)` | A successor or fork incarnation's first entry installs `decode img`, re-labelled `d'`. Its positions restart at 1; the pre-image positions are `pred.c` in `pred.d` (lineage is Multi's record, GL G16.4). |

That is ten primitives. Five of them (K3, K7, K8, K9 and K6's guard) are small total functions over integers and digests, which is the shape Verus handles best.
K4 is generic in `step`, which Verus treats as an uninterpreted spec function.
K5 has one instance per codec, and K1's instance is the whole SQL engine, which is verified elsewhere (P3/P4).

### 2.3 Certificates are in-band

A certificate is a log entry `Announce(c, root, codec)` at a position `a > c`, which `kind` classifies as inert for the data component of `S`.
`step` records it as `S.latest_cert`.
That gives one rule for both modes:
- default mode: `BlockUploaded` names the catalog, and `checkpoint_digest(catalog)` is the root (`replication/src/blocks.rs:199-211`);
- Multi: `Record::Checkpoint { manifest, through, key_generation, restore }` is appended "at position `a > T` through the normal append path" (MW §4.3 "Announce"; `format/src/journal.rs:97`).

Because the certificate is in `H`, it inherits G1 (one history) and G18 (in Multi) for free.
No separate "published checkpoint" authority is needed.

The **Evidence** that a candidate certificate is in `H` takes one of two forms:
- `InBand(a)`: the view reads `Announce` at `a ∈ [floor, head]`, or `S.latest_cert` of a decoded image names it;
- `Anchored(proof)`: an LK G10 inclusion proof of the announcement, or of the base plus records, under the source anchor.

Salvage and portable backups use `Anchored`; startup, takeover and cold readers use `InBand`.
The kernel checks either with the same `admit_base`.
Only how the evidence is obtained differs, and that lives in the shell.

### 2.4 The log port and its two instances

The kernel consumes a `LogView E`.

**Multi on Logkeeper.**
- `v` comes from LK `head(s, Linearizable)` (fresh or writable readiness) or `head(s, Acknowledged)` (cold reads), plus `read(s, from, max, wait)` (LK G5).
- `floor` is the LK floor (LK G6).
- Every RTDB `Record` is an entry, and LK links take no LSN (LK G1).
- The writer's `Writable` readiness uses `sealed = seal(s, e)`'s returned head (LK G2.1: "`h` covers every append acknowledged before the seal was invoked").

**Default mode on Kafka.**
- The raw topic yields `(offset, raw)`.
- The port computes `entry(offset) = if TermFence.admit(raw) = Apply then decode raw else Inert` (`admission_step.rs:96-145`), so fenced, voided and discarded raw records are inert entries at their offsets.
- Positions are `ReplicaPosition::from_epoch_offset(replica_epoch, offset)` (`driver.rs:1412`; `verification/lean/MessagePosition.lean` proves the packing order).
- `floor` is the broker's log-start offset; `head` is the high-water mark (the linearizable view).
- `sealed` is the first position of the writer's own term after its claim record wins (`admission.opens_term()`, `driver.rs:1453`).

The term filter is itself a deterministic fold over the raw topic, so every node derives the same `H` (L14).
This is the only place default mode differs from Multi in this boundary.
Writer fencing is the log's job (GL OD-1): the kernel sees only committed entries.

### 2.5 Recovery machinery reduced to `recover`

| Mechanism (where) | Certificate and evidence | Image | Suffix | Result |
| --- | --- | --- | --- | --- |
| Default startup (`BlockDiscovery::List`/`From`; `node/src/resources.rs:504`) | `BlockUploaded` naming the listed catalog, read in the view (`InBand`); **today not required** (F1) | the block catalog DAG | replica log `(c, head]` | `recover` |
| Published startup (`FromPublished`, `AtPublished`; `node/src/node.rs:790`) | the directory's `PublishedCheckpoint` is a cache of `InBand` evidence | same | same, or empty for `At*` | `recover`, or `decode` only for an exact-cut reader |
| Exact-cut reader (`At(b)`) | `InBand` | catalog at `c` | none | `decode`; readiness `AtCut c` |
| Erasure-rewritten root (`AtErasure`) | the erasure decision record is the `Announce` of the rewritten root (`blocks.rs:264-266`) | rewritten catalog (fold of `H[..c]` with `c ≥` the erase position) | suffix | `recover`. The image is still a certified fold; only the certificate's record kind differs. |
| Restored archive (`FromRestored{compaction_cutoff}`) | archive manifest | archived catalog | the **predecessor's** sealed journal with notices suppressed below the cutoff | **deleted**: restore as a successor, `genesis` + `recover` (OD-LF2) |
| Multi writer takeover and cold read (`db/src/replay.rs` `ReplayBase`, "classic base announced at the floor", "deferred base announced later in the retained suffix") | `Record::Checkpoint` at `a` (`InBand`). MW §4.3 "Select": "verifies that the record is a checkpoint with `through == F - 1`". | CBOR `TransactState` + SQL pack | `[F, head]` | `recover` |
| Portable backup (`PortableBackup::verify_history_for`, `backup.rs:184-201`) | `HistoryArchive::verify(anchor)` (`Anchored`) | encrypted `TransactState` at `through_lsn` | none, or `PreparedTail` records | `recover` under `Anchored` |
| Salvage (`SalvagedBackup::collect`, `salvage.rs:178-243`; MW R1–R5) | R1: the cut verifies under the anchor. R3: records match leaves (`Anchored`). R2: base `B(F)` announced at or below `S` (`InBand` inside the anchored range). | `B(F)` | `[F, S]` from one survivor | `recover`, then `genesis` of the successor at `S` |
| Greatest certified cut (`RecoveryBackup::select`, `salvage.rs:154-176`) | — | — | — | `select` (K9). R5 (no conflicting prefix) is LK G10.1's no-fork law, checked by the shell, not the kernel. |
| Lossless recovery (MW §4.8 step 6) | the predecessor sealed at `h` (LK G2) | any `InBand` certificate | `(c, h]` | `recover`, then `genesis` at `h` |
| DUR-2 (SR line 66: "authenticates a checkpoint fold and a contiguous suffix … under the current recovery authority") | — | — | — | **exactly** L4 + L13, minus the deleted clauses (OD-LF6) |
| "Authenticated omissions and shadows" (SR line 67; `replay_worlds.rs` `omitted_shadows`) | — | — | — | **deleted** with GL row 7 |
| Held projections (`project_held_replica`, `decode_held_replica`, `apply_held_transaction`, `recover_held`, `TableCatalog::load_held`; MW §4.3 "projects retained receipts and entity histories into the successor") | — | — | — | **deleted**. Receipts are part of `S` (G10.5) and expire inside `step` by history time (GL OD-8), so a successor inherits them by inheriting `S`. |

### 2.6 Delete, merge, move (this boundary)

**[Codex]** marks rows whose code lies in the lane `codex/funded-recovery-hosted-integration`: `server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement.
Because "recovery" is named in the lane, every row that changes a recovery call path is flagged **[coordinate]** even outside those directories.

| # | Mechanism | Verdict | Destination / reason |
| --- | --- | --- | --- |
| D1 | `BlockDiscovery` (7 variants), `refresh_allowed`, `erasure_checkpoint`, `published_checkpoint` fields of `RecoveredPartition` (`replication/src/blocks.rs:32-43, 247-267`) | **Merge** into `recover(cert, image, view)` plus a shell `candidates()` iterator (listing, directory hint, explicit block). Listing is never evidence by itself (OD-LF1). | `rtdb-logfold` (K6, K9) and the `replication` shell. **[coordinate]** |
| D2 | `FromRestored`, `compaction_replay_cutoff`, `replayRestored` (`blocks.rs:257-259`; `CheckpointReplay.lean:113-150`) | **Delete** | Restore is a successor (OD-LF2). |
| D3 | `RecoveredBlockConfirmation`, `historical_confirmations`, `prove_historical_confirmations`, `next_recovery_write` (the recovered writer re-appends confirmations of recovered blocks; `driver.rs:1043-1117, 1530-1545`) | **Delete pending audit** | A certificate is needed once in `H`. If the re-append exists because the base's `BlockUploaded` lies below the floor, K8 forbids that state: the floor never passes the base's announcement unless `S.latest_cert` carries it. |
| D4 | Multi backup family (F7): 6 types, 3 `BackupFormat`s, `SalvageEvidence`, `InstallationSource::{Backup, Salvage{keeper}}` (`server/src/multi/activation/recovery.rs:128-163`) | **Merge** into `RecoveryPath { cert, evidence: Evidence, image, suffix: Vec<Entry> }` with one encoding. The keeper ID moves to the G18 attestation as provenance, not kernel data. | `db/src/multi/backup/**`, `server/src/multi/portable_backup/**`. **[Codex]** |
| D5 | Held-world replay: `tx/src/replica.rs` `project_held_replica`, `decode_held_replica`; `tx/src/replica/worlds.rs`; `hosted_control/replay_worlds.rs`; `RecoveredPartition::apply_held_transaction`; `BlockStore::recover_held` | **Delete** (GL row 7) | Receipts in `S` (G10.5). `tx` is outside the lane but borders funding: **[coordinate]**. |
| D6 | Position guards (F3): `AppliedPrefix`, `replay_progress::applied_update`, `catalog_cut::completed_prefix`/`completes_snapshot_replay`, `acknowledged::admits_entry`, `replay_order::{admits_entry, after_page, admits_page_position}`, `recovery_promotion::publish_installed_prefix` | **Merge** into K3/K4/K7 | `rtdb-logfold`. The `db/src/journal/*` and `db/src/acknowledged.rs` call sites are **[coordinate]** (Multi journal adapter). |
| D7 | Out-of-order application (F4) | **Delete** in favour of in-order commit with out-of-order *preparation* | OD-LF3 |
| D8 | `recover`/`restore` clock parameter (F2) | **Delete** | Uses the image's recorded cut time if the catalog needs a time at all. |
| D9 | Two `Checkpoint` "restore" semantics: `Checkpoint.restore: bool` + `Commissioned` + `recovery_operation` (`format/src/journal.rs:97-108`), and `replay_order::admits_checkpoint(.., restore)` | **Fold** into one successor `Genesis(pred_cert, image)` entry (K10). `recovery_operation` becomes a G6 hold on the image, owned by the ledger boundary. | **[Codex]** |
| D10 | Recovery orchestration in `server/src/multi/activation/recovery.rs` (2123 lines): `GrantWindows`, `RecoveryGrantDrain`, `HostedRecoverySource`, `SourceFence`, `PlannedRecovery{budget, expires_at_micros}`, `standby_reserved` | **Move** out of the recovery kernel. The kernel needs `(LossPolicy → s, RecoveryPath)`; grant drains and residence are G17/G20 hosted orchestration. | hosted platform. **[Codex]** |
| D11 | `LossPolicy::{Lossless, AcceptUnknownTail}` | **Keep** as the G9 declaration input; the kernel sees only the cut `s`. | Multi (G9.3 visibility per GL OD-9). **[Codex]** |
| D12 | Replay budgets (131,072 / 196,608 / 262,144 records; byte quotas; MW §4.3) | **Param** | When to checkpoint is liveness (GL OD-21). The law L10 is independent of them. |
| D13 | `GuardedAppend`, `AppendTimestampSource` in the log port (F12) | **Move** with the Timed Store (GL row 5) | Bijection. `storage` is outside the lane; the Timed Store callers are **[Codex]**. |
| D14 | Physical notices in the log (`TriesAdded`, `TriesDeleted`, `ArtefactsAdded/Removed`, `BlockBoundary`, `NoOp`) | **Keep in the log as `Inert`** | One ordered channel for the representation catalog is simpler than a second ledger. They are logically inert (L8), and `α`-preservation is boundary P4's. |
| D15 | Multi `Record` variants: `Lease`, `WriterRelease`, `HoldingRelease` (takeover), `Pin/Unpin/Hold/Unhold/StoreHold` (retention), `KeyRotate/KeyRetirement` (keys), `Settle/Refuse` (funding), `StorePurgeFloor/Reclaim` (Store floor), `DeploymentRetirement`, `Commissioned`, `RankedCatalog` | **Classify, do not model here.** Takeover records are `Inert`. Retention, key and floor records are `Batch` for their own components of `S` (the ledger boundary owns `step` there). `Settle/Refuse` become ordinary batches of Bijection's schema (GL row 5). `RankedCatalog` is an `Announce` of a derived artefact (P4). | **[Codex]** for the record set |
| D16 | Duplicated model trees `dev/lean/*`, `dev/tla/RTDBRecovery*.tla` (F10) | **Delete** | Keep `verification/**` until ported (section 3.4). |
| D17 | Readiness flags in the driver: `recognized_prefix`, `confirmed`, `prefix_applied`, `installed == Some(received)` (`recovery_promotion.rs`) | **Merge** into K7 | `recognized_prefix` disappears once an unrecognized frame is an `Inert` entry, or a definite `Halt::Invalid` for the current writer (`driver.rs:1439-1460`). |

---

## 3. Laws, Lean structure, and model verdicts

### 3.1 Notation

`H : List E` is the committed history of incarnation `d`, with entry `q` being `H[q-1]`.
`m : Machine E S`.
`fold m l := l.foldl m.step m.init`.
`Exact H f :⇔ f.c ≤ H.length ∧ f.s = fold m (H.take f.c)`.
`Sound H v :⇔ v.head ≤ H.length ∧ 1 ≤ v.floor ≤ v.head + 1 ∧ ∀ q ∈ [v.floor, v.head], v.read q = H[q-1]?`.
`Certifies H cert img :⇔ root img = cert.root ∧ ∃ f, decode img = some f ∧ f.d = cert.d ∧ f.c = cert.c ∧ Exact H f`.

### 3.2 Core laws (each one Lean theorem; names are the theorem names)

**Fold and advance (`RTDB.Core.History`)**
- **L1 `fold_append`**: `fold m (p ++ q) = q.foldl m.step (fold m p)`. (`List.foldl_append`; the base of every other law.)
- **L2 `advance_exact`**: `Exact H f → H[q-1]? = some e → advance m f q e = .ok f' → Exact H f'`.
- **L3 `duplicate_is_noop`**: `q ≤ f.c → advance m f q e = .ok f`.
- **L4 `gap_is_refused`**: `q > f.c + 1 → ∃ g, advance m f q e = .error g`, and the state is unchanged (it is not in the result).
- **L5 `replay_any_redelivery`**: for every finite delivery list `δ` whose elements are `(q, H[q-1])` in any order, with any duplicates and retries (generalizing `CursorReplay` in `verification/multi/lean/CheckpointReplay.lean`): if `advanceAll m f δ = .ok f'` and `Exact H f`, then `Exact H f'`. If `δ` is the ascending segment `(f.c, n]` then `f'.c = n`.

**Recovery (`RTDB.Recovery.Recover`)**
- **L6 `recover_refuses_bad_base`**: each guard of K6 that fails gives its typed refusal (`RootMismatch`, `Undecodable`, `WrongIncarnation`, `WrongCut`, `Trimmed`, `Regressed`). The refusal carries no state.
- **L4R `recover_exact`** (the recovery law; REC line 79; H4): `Sound H v → Certifies H cert img → recover m cd cert img v = .ok f → Exact H f ∧ f.c = v.head ∧ f.d = v.d`.
- **L13 `recover_complete`** (G8.3 and G14 enabledness): `Sound H v → Certifies H cert img → v.floor ≤ cert.c + 1 → cert.c ≤ v.head → v.d = cert.d → ∃ f, recover m cd cert img v = .ok f`. With L4R, `recover` neither refuses a valid path nor accepts an invalid one.
- **L7 `acks_covered`** (G3.1 consumer, G8.1, H5): let `Acked p` mean the log acknowledged `p` before the view was taken (premise: LK G5 Linearizable / LK G2.1 for `sealed`). Then `readiness f sealed observed ∈ {Writable, Fresh} → ∀ p, Acked p → p ≤ f.c`. The converse example `checkpoint_only_reader_may_lag` shows that `AtCut c` with `c < p` is reachable, so H5 as stated is false.
- **L9 `node_agreement`** (G4 kernel half): `Exact H f → Exact H g → f.d = g.d → f.c = g.c → f.s = g.s`.
- **L11 `select_sound_and_greatest`**: `select cs lf = some x → Admissible x ∧ ∀ y ∈ cs, Admissible y → y.c ≤ x.c`. `Admissible` implies L13's premises. Safety (L4R) never uses maximality, which is the formal content of "greatest is a loss bound, not a safety condition" (LK G11.4).
- **L12 `regression_stops`** (G1.3): `observed < f.c → readiness f _ observed = Regressed`, and no `advance` follows in the shell model.

**Codec (`RTDB.Recovery.Image`)**
- **L14C `codec_roundtrip`**: a field of `Codec` (premise CP).
- **L14U `upgrade_preserves`**: for each supported `v`, `decode_cur (upgrade_v img) = decode_v img`. This is a structure field per pair; G8.2's "every supported codec version".

**Log instances (`RTDB.Log.*`)**
- **L14 `kafka_history_is_a_function`**: `H_default = admitAll TermFence.init raw`. Every node computing it from the same raw prefix gets the same `H`, and fenced, voided and discarded records map to `Inert` at their own offsets (ported from `verification/multi/lean/FencedTermAdmission.lean`).
- **L14L `logkeeper_view_sound`**: LK G1 + G5 `read` + G6 ⇒ `Sound` for every view. This is an `RTDB.Log` fact importing `Logkeeper.Kernel`, as GL §7 states.

**Classification (`RTDB.Core.Kinds`)**
- **L8 `inert_is_transparent`**: `kind e = inert → obs (m.step s e) = obs s`, where `obs` is the query-visible projection of `S`, the only part `Ref` reads. Corollary `inert_filter`: `obs (fold m H) = obs (fold m (H.filter (kind · = batch)))`. This is `restored_replay_preserves_transaction_history` without the cutoff.

**Retention coupling (`RTDB.Recovery.Trim`)**
- **L10 `always_recoverable`** (G6.3, REC S3): over any interleaving of `append`, `announce`, `trim` (guarded by K8), `hold`/`unhold`, `fork` and `destroy` (guarded by L16), the invariant `∃ cert ∈ Retained, cert.d = d ∧ ClosureComplete cert ∧ KeysLive cert ∧ floor ≤ cert.c + 1` (or `floor = 1`) holds, where `Retained` is the set of certificates whose evidence is still readable. This ports `trimmed_prefix_has_durable_same_stream_checkpoint` (`verification/multi/lean/CheckpointTrim.lean`) and adds the key and fork cases.
- **L16 `destroy_preserves_recoverable`** (G8 × G12): `destroy g` is admissible only if some retained certificate has an image not under `g` with `cert.c ≥ lastPos g` (the last log position whose frame is sealed under `g`). Then L10 is preserved. This is the law behind `AtErasure`: a rewritten clean root must be certified before the old generation dies.

**Successor (`RTDB.Recovery.Successor`)**
- **L15 `successor_exact`** (G9.2, G16.3 consumer): if `Certifies H_pred cert img` and `H_succ = Genesis(cert, img) :: rest`, then for every `k ≥ 1`, `obs (fold m_succ (H_succ.take k)) = obs (fold m (H_pred.take cert.c ++ batches (rest.take (k-1))))`. With L4R, a successor's state is the fold of the predecessor's prefix through exactly `s` followed by its own entries. No predecessor entry above `s` is ever folded.

Every law is a total statement over finite lists. Liveness, such as "recovery eventually completes", is not a Lean theorem here: L13 is its enabledness lemma, and TLC checks fairness on `RTDB.tla` (GL §7).

### 3.3 Lean module structure (inside GL's single `RTDB` package)

```
verification/rtdb/lakefile.lean                package RTDB (shared with the other boundaries)
RTDB/Core/History.lean        Pos, Inc, Machine, fold, Folded, Exact, classify, advance      L1–L5
RTDB/Core/Kinds.lean          Kind, kind, obs, inert transparency                             L8
RTDB/Log/Port.lean            LogView, Sound, Acked, readiness                                L7, L12
RTDB/Log/Kafka.lean           TermFence fold, admitAll, MessagePosition lemmas                L14
RTDB/Log/Logkeeper.lean       imports Logkeeper.Kernel (LK G1, G2, G5, G6) as a structure     L14L
RTDB/Recovery/Image.lean      Codec, Cert, Certifies, upgrade                                 L14C, L14U
RTDB/Recovery/Recover.lean    recover, select                                                 L4R, L6, L9, L11, L13
RTDB/Recovery/Trim.lean       mayTrim, ledger steps, destroy guard                            L10, L16
RTDB/Recovery/Successor.lean  genesis, successor fold                                         L15
RTDB/Recovery/TraceCheck.lean executable checker (Trace.lean pattern) for native traces       —
RTDB/Link/LogFold.lean        Verus spec mirrors and equivalences                             section 4.4
```

`RTDB.Core.History` must be **the** history module of GL §7 (`H, batch, cut, Fold, Apply`).
The resolve boundary adds system time (G1.4) to the batch type `E`.
`RTDB.Core.Temporal` instantiates `S` and `obs`.
This boundary fixes only the generic fold and must not import either of them.

Every file carries `#print axioms` for its theorems (as `CheckpointReplay.lean` does today).
It also carries one `#guard` or `example` witness per refusal and one model control per law, written as a theorem `¬ law` under the mutated definition (section 5.3).

### 3.4 Existing models: keep, port or retire (this boundary's share)

Verdicts on files whose contents were read are marked (read). The rest were judged by name and header and must be confirmed in step 1.

| Model | Verdict | Reason |
| --- | --- | --- |
| `verification/multi/lean/CheckpointReplay.lean` (read) | **Port** `replay_suffix_from_checkpoint`, `CursorReplay`, `certified_checkpoint_with_retried_delivery`, `snapshotAt`, `activateFromImage` → L1, L5, L4R, `AtCut`, L7. **Drop** the `replayRestored`/cutoff half. | It is the seed of this boundary; the cutoff dies with OD-LF2. |
| `dev/lean/CheckpointReplay.lean`, `dev/lean/CheckpointTrim.lean`, other `dev/lean/*` | **Retire** | Older copies (F10). |
| `verification/multi/lean/CheckpointTrim.lean` (read: `Valid`, `Reachable`, `trimmed_prefix_has_durable_same_stream_checkpoint`) | **Port** → L10 | Adds keys (L16) and in-band certificates. |
| `verification/multi/lean/FencedTermAdmission.lean` | **Port** → `RTDB.Log.Kafka` (L14) | Default-mode port. |
| `verification/lean/MessagePosition.lean` (read) | **Keep** as a lemma file under `RTDB.Log.Kafka` | Position packing. |
| `verification/lean/PublishedCheckpoint.lean` (read: `agreesOrAdvances`) | **Port** as the `select` monotonicity lemma, then retire | A published checkpoint is a cached `InBand` evidence. |
| `verification/lean/CheckpointDiscovery.lean` (read: `newer`, `attempts_strictly_increase`) | **Port** as the termination lemma of the shell's candidate loop, then retire | The selection function becomes K9. |
| `verification/lean/ReceiptedCheckpointStartup.lean`, `verification/lean/ReplicaPrefix.lean` | **Retire** after L4R and L5 land | Startup schedules and decoded-prefix apply are instances of `recover`/`advance`. |
| `verification/lean/CatalogRecovery.lean`, `CheckpointTableManifest.lean` | **Hand to P4** (representation) | Trie and table catalog restore is `decode`'s `α` obligation. |
| `verification/lean/CheckpointReplayClosure.lean`, `multi/lean/ReplayClosure.lean`, `CheckpointSourceHandoff`, `CheckpointMetadataRetention` | **Hand to the ledger boundary** (G6) | They define `ClosureComplete`, a premise of L10, not its proof here. |
| `verification/lean/StagedPrefix.lean`, `QueuedReadBack.lean`, `ReadBackInterleaving.lean`, `multi/compose/NativeAcknowledgement.lean` | **Hand to the resolve/ack boundary** (G2, G3) | The writer's speculative overlay and read-back. `ReadBackInterleaving`'s `a_visible_frame_can_apply_before_its_receipt` must be re-examined under OD-LF3. |
| `multi/compose/SurvivorCheckpoint.lean` (read: origin and marker filters) | **Retire** | It selects events by world origin and marker, a mechanism of D5. Salvage becomes L4R over an LK-certified view. |
| `multi/lean/RecoveryWinner`, `RepairPrefix`, `RepairBoundary`, `Quorum`, `OrderedQuorum`, `ReplicaPromise`, `RetainedJournal`, `TerminalJournal`, `OrderedJournal` | **Discard** | LK's Lean owns them (GL §7). |
| `verification/lean/CheckpointCopyEvidence.lean` (read: copy budgets) | **Move** with hosted backup staging (D10) | — |
| `verification/tla/Kernel.tla` (read: `Crash` resets `applied` to `checkpoints[liveRoot]`; mutations `collect_pinned`, `duplicate_retry`, `early_ack`, `move_pin`, `stale_term`, `torn_batch`, `undurable_publish`) | **Keep**, rewritten as `RTDB.tla` (GL DEC-15). This boundary owns its `Crash`/`Recover`/`WriteReplacement`/`PublishReplacement`/trim actions and refines them to K6/K8. | Its mutations become TLC controls 1:1 with the Lean controls (section 5.3). |
| `verification/tla/RecoveryReplay.tla` | **Keep** for bounded exploration refining `RTDB.tla` | GL §7 |
| `dev/tla/RTDBRecovery.tla`, `verification/multi/tla/RTDBRecovery.tla` + configs | **Retire** after porting: `EarlyTrim` → a K8 control in `RTDB.tla`; `LostQuorum` → the G9 witness; `PartialSync` → LK; `Witness` → a reachability config | The journal half is LK's `StreamJournal`. |
| `RTDBRecoveryIdentity.tla` | **Move** to LK (journal identity, REC S6 is an LK premise per GL) | — |
| `Checkpoint.tla`, `InstalledCheckpoint.tla`, `PublishedCheckpoint.tla`, `ReceiptedCheckpointStartup.tla`, `RecoveryDiscovery.tla`, `PositionNamedRecovery.tla`, `PreparedReplay.tla`, `ReplicaTrimAdmission.tla`, `ReplicaTrimArchive.tla` | **Retire** once their invariants map to L4R, L10 and L13 (names only; confirm) | Interleavings live in `RTDB.tla`. |
| `ArchiveCustodyTransitions`, `ArchiveEnvelopeReads`, `RepairArchiveCustody`, `RecoveryCustodyHandoff`, `ReplaySourceHandoff`, `ResidenceCompositionReplay`, `*ReplayPackRetirement`, `CheckpointPackEvidence`, `CheckpointPhysicalOwners`, `FundedRecoveryEndgame` | **Not this boundary** | Hosted, ledger or Bijection (GL §7). |
| `verification/mcrl2/CheckpointDiscovery.mcrl2` | **Retire** (GL §7) | K9 |
| `verification/hyperltl/CheckpointRecovery*.{hltl,smv}` | **Retire** | The 2-safety property is L9, an equality of functions. |
| `verification/recovery_trace.py` (read: revision continuity, monotone checkpoint and authorization, no trim over a replay hold, trim needs a covering manifest, floor ≤ authorized + 1, monotone floor) | **Port** its six checks to `RTDB/Recovery/TraceCheck.lean`, then retire the Python | One reference: a trace check is `#eval` of the K8/L10 definitions, not a second implementation. |

---

## 4. Rust shape

### 4.1 Verified kernel versus shell

**New crate `rust/crates/logfold` (`rtdb-logfold`).**
- It has no `async`, no I/O and no `tokio`/`arrow`; its only dependency is `rtdb-types` for `Anomaly`.
- It is outside the Codex lane.
- It holds K2's trait, K3, K4, K6's guard, K7, K8, K9, K10's guard, the `Folded<S>`, `Cert`, `Evidence`, `ViewHeader` and `ImageHeader` types, and the `Refusal` enum.
- Target: under 600 lines, every public function `verus_spec`'d in the style already used (`#[cfg_attr(verus_keep_ghost, verus_spec(...))]`, as in `replication/src/admission_step.rs`).

**Shells (thin; no branch on positions, floors or roots, they call the kernel):**

| Shell | File | Owns |
| --- | --- | --- |
| Default replica driver | `replication/src/driver.rs` (`consume_record` at 1409, today 3208 lines) | I/O. `consume_record` becomes: read raw → port computes the entry (`TermFence`) → `logfold::advance` → `step` = `PartitionState::apply`. The readiness, `applied_prefix` and `recognized_prefix` fields go. |
| Default recovery | `replication/src/blocks.rs` (`recover`, `restore`, `load_selected_checkpoint`) | Candidate discovery (listing and hints), object reads, `decode` = catalog load; calls `admit_base`. **[coordinate]** |
| Kafka port | `replication/src/{logs,admission}.rs` | Raw-to-entry projection (L14). |
| Multi replay | `db/src/replay.rs`, `db/src/journal/{replay_order,record_frame}.rs`, `db/src/acknowledged.rs` | Page reads under LK views; calls `advance`. **[coordinate]**: outside `db/src/multi/**`, but on the Multi recovery path. |
| Multi recovery paths | `db/src/multi/backup/**`, `server/src/multi/activation/recovery.rs`, `server/src/multi/portable_backup/**` | Evidence acquisition (anchored archive, survivor reads) and the `RecoveryPath` codec. **[Codex]** |
| Codecs | `format/src/catalog.rs` (block catalog), `tx/src/transact` (`TransactState::decode_binary_checkpoint`) | K5 per image kind. |

### 4.2 The machine instances

- **Default mode:** `Entry = ReplicaBody` after admission. `State` is `PartitionState` together with `AppliedProgress` and `S.latest_cert`. `step` is `decode_replica` + `PartitionState::apply` for `ResolvedTx`, and the catalog update for notices.
- **Multi:** `Entry = format::journal::Record`. `State` is `TransactState` together with the ledger components.

`Machine::step` returns `Result<State, Halt>` and must be **atomic**: on `Err`, the caller's state is untouched.
The live index makes in-place mutation the natural form.
The Verus-checkable contract is therefore placed on `Folder::feed`, which commits `step`'s result only on `Ok`.
The in-place `PartitionState::apply` must prove the same "no partial effect on `Err`" (an obligation for P4; today `apply_archive` mutates progress after `self.partition.apply(&writes)?`, which is correct ordering but unproved).

### 4.3 Verus laws (`verification/verus/logfold/{area.json,laws.rs,proof.rs}`)

| Verus law | Function | Lean |
| --- | --- | --- |
| `classify_is_total_and_exact` | `classify` | `RTDB.Core.History.classify` |
| `advance_applies_only_the_next_position`, `advance_duplicate_is_identity`, `advance_gap_leaves_state` | `advance` (generic, `step` as an uninterpreted `spec fn`) | L2–L4 |
| `feed_is_atomic` | `Folder::feed` | L4 (state unchanged on `Err`) |
| `admit_base_iff_guard` | `admit_base` | `RTDB.Recovery.Recover.guard` (L6) |
| `trim_requires_own_covering_base`, `fork_cert_never_trims`, `trim_respects_holds` | `may_trim` | `RTDB.Recovery.Trim.mayTrim` (K8) |
| `writable_iff_sealed_equals_applied`, `regressed_iff_head_below_applied` | `readiness` | `RTDB.Log.Port.readiness` (L7, L12) |
| `select_returns_greatest_admissible`, `select_respects_lineage_floor` | `select` | `RTDB.Recovery.Recover.select` (L11) |
| `destroy_requires_newer_clean_base` | `may_destroy` | `RTDB.Recovery.Trim.mayDestroy` (L16) |
| `term_projection_is_inert_for_fenced` | `TermFence::admit` (existing, moved behind the port) | `RTDB.Log.Kafka.admit` (L14) |

`area.json` controls (each must fail at its named function):
- `apply_duplicate`: `q ≤ c` treated as apply;
- `accept_gap`;
- `skip_floor_check`;
- `off_by_one_cover` (`b.c ≥ floor'` instead of `b.c + 1 ≥ floor'`);
- `ignore_incarnation`, so a fork certificate trims;
- `root_compared_with_itself` (the existing `certified_checkpoint` control, moved);
- `writable_below_sealed`;
- `select_ignores_lineage_floor`;
- `destroy_without_clean_base`;
- `partial_commit_on_err`.

Existing areas: `replica_admission` is **kept** and re-linked (the Kafka port).
These areas are **merged into `logfold`**, their files deleted with D6:
- `checkpoint_discovery`;
- `catalog_cut`;
- `replay_floor`;
- `replay_progress`;
- `recovered_writer_activation`;
- `hosted_checkpoint_replay` and `hosted_replay_driver` (both on `db/src/journal/replay_order.rs`, **[coordinate]**);
- `certified_checkpoint` (its `matches_catalog` stays in `format` as K5's root check).

These stay with other boundaries:
- `readback_identity`, `native_acknowledgement` (ack boundary);
- `replay_closure` (ledger);
- `local_repair`, `ordered_replay`, `replayed_reset` (representation);
- `maintenance_class` (its funded settlement budget moves with GL row 5).

### 4.4 Verus-to-Lean link

RTDB has no mechanical link today.
`verification/verus/replay_closure/README.md` says "The translation between the two proof languages is reviewed by source inspection."
Logkeeper has one: `verification/link/specs.json`, `Equivalences.lean`, `mappings.py` and `Bridge.lean` (LK-T §4.3).
**Adopt the same tooling** (shared or vendored) as `verification/rtdb/link/`.

| Rust spec (Verus `spec fn` or `ensures`) | Lean definition | Equivalence theorem |
| --- | --- | --- |
| `logfold::classify` | `RTDB.Core.History.classify` | `link_classify` |
| `logfold::advance` (for a fixed abstract `step`) | `RTDB.Core.History.advance` | `link_advance` (needs the `Machine` projection in `Bridge.lean`) |
| `logfold::admit_base` | `RTDB.Recovery.Recover.guard` | `link_admit_base` |
| `logfold::may_trim` | `RTDB.Recovery.Trim.mayTrim` | `link_may_trim` |
| `logfold::readiness` | `RTDB.Log.Port.readiness` | `link_readiness` (first enum-valued RTDB spec; needs a `mappings.py` projection, as LK-T notes for `Tenure`) |
| `logfold::select` | `RTDB.Recovery.Recover.select` | `link_select` (list-valued; if the translator cannot emit it whole, split into `select_admissible` and `select_maximal`, each linked) |
| `logfold::may_destroy` | `RTDB.Recovery.Trim.mayDestroy` | `link_may_destroy` |
| `TermFence::admit` | `RTDB.Log.Kafka.admit` | `link_term_admit` (replaces the README table in `verus/replica_admission/README.md`) |

Each link has one control per side: a Lean-side mutation and a Rust-side mutation, each of which must break its `link_*` theorem.

---

## 5. Other evidence

### 5.1 Native replays (crate-scoped `cargo test`)

1. **Restore-anywhere** (`replication/tests/logfold_restore_anywhere.rs`, new).
   - Generate a seeded log of 200–2000 entries mixing batches (increments, conditional puts, erases), notices, fenced-term records and checkpoint announcements.
   - For every announced cut `c`, recover from that image with the full suffix.
   - Compare `obs` with a full replay from genesis, using the digest of `SELECT *` at the head plus the receipt table.
   - Increments expose double application, which is REC line 78's design.
2. **Redelivery storm**: the same log, with every delivery duplicated and reordered within the at-least-once window; expect the same `obs`.
3. **Clock independence** (F2): restore the same image at `now = 0`, `now = 10^15` and `now = i64::MAX`; the `obs` digests and the catalog's derived tries must match. This test is expected to **fail today** if `as_of` matters; the fix is D8.
4. **DUR-2 acceptance observations** (PRG W2 "Done when"), as native tests against `recover`:
   - a lost announcement reply, after which the writer retries the same announcement (identical-retry, LK G3);
   - an omitted listing entry, so the candidate finder falls back and the result is still `Exact`;
   - a pending copy, so `decode` refuses (`Incomplete`).
5. **Multi** (`db` crate, **[coordinate]**): the same generator over `MemoryJournal`, recovering from each `Record::Checkpoint`, from a portable `RecoveryPath` and from a salvage path. Assert identical `obs` and identical receipt lookups (G10.5).

### 5.2 Differential and trace checks

- **Lean `#eval` versus Rust.**
  - `RTDB.Core.History.advanceAll` with `step` instantiated as a counter map.
  - The Rust `logfold` with the same toy machine.
  - Compared on 4,096 seeded traces, the PRG W4 template: `verification/traces/temporal.tsv` is the existing format.
- **Mode differential.** The same logical batch list through the default port (a Kafka mock with interleaved stale-term records) and the Multi port (`MemoryJournal`) must give equal `obs` at every cut (L14 + L14L).
- **Trace validation.** The default driver and the Multi replay emit `(event, pos, floor, head, cert)` JSON lines behind a test feature, and `RTDB/Recovery/TraceCheck.lean` checks them against K3/K6/K7/K8. This replaces `recovery_trace.py` and the "source inspection" links.
- **JVM oracle** (GL OD-20, optional): XTDB replay of the same source log as a differential answer oracle at block boundaries, not as a guarantee.

### 5.3 Negative controls (mutations that must break a law)

Each row is a Lean theorem `¬ Law` under the mutated definition, a Verus `area.json` control on the shipped function, and, where one exists, a TLC config of `RTDB.tla`.

| Mutation | Law broken | Existing ancestor |
| --- | --- | --- |
| Apply a delivery at `q ≤ c` | L3, L5 (increment doubled) | `Kernel.tla` `duplicate_retry` |
| Apply a delivery at `q > c + 1` | L2 | — |
| Treat a stale-term record as `Batch` | L14 | `Kernel.tla` `stale_term`; `replica_admission` controls |
| Apply half a batch (`step` partial on `Err`) | L4, L4R | `Kernel.tla` `torn_batch` |
| Report `Writable` before `f.c = sealed` | L7 | `Kernel.tla` `early_ack`; `recovered_writer_activation` |
| Publish a certificate before the image is durable | L10 | `Kernel.tla` `undurable_publish`; `RTDBRecoveryEarlyTrim.cfg` |
| Trim to `floor' = b.c + 2` | L10 | `recovery_trace.py` "authorizes a trim without a covering manifest" |
| Trim using a fork's (parent's) certificate | L10 | `CheckpointTrim.lean` inherited-checkpoint case |
| Accept an image whose `root` equals its own stored digest | L4R | `certified_checkpoint` `substitute_root_digest` |
| Accept `through == F` instead of `F - 1` | L4R | MW §4.3 "Select" |
| `select` ignores the lineage floor | L11, L15 | MW R4, `below_lineage_floor` |
| Destroy a key generation before a clean base exists | L16 | `RecoveryDiscovery`/`AtErasure` (new) |
| Classify `ResolvedTx` as inert, or `TablesRetired` as inert if it changes answers | L8 | `restored_replay_preserves_transaction_history` (inverse) |
| Fold a predecessor entry above `s` into a successor | L15 | `a_survivor_installs_through_its_certified_cut_and_excludes_the_uncertified_tail` (`salvage.rs:811`) |
| Pass a wall clock into `decode` | native clock-independence test | F2 |

---

## 6. Implementation steps

Rules from `AGENTS.md`: no Gradle; Rust verification is `cargo test --locked -p <crate> <filter>` only; no `--workspace`; tidy-first commits; regression tests in the same commit; anything not run is reported as unverified.
Lean, Verus and TLC runs use the pinned toolchain in VR ("Lean 4.36.0, Verus 0.2026.11.20.9da409b …") under `BIJECTION_LOCAL_EXECUTION=owner-authorized`.
Each step names one owner per file set.

| # | Step | Files (owner) | Acceptance gate (objective) | Codex? |
| --- | --- | --- | --- | --- |
| 1 | **Lean kernel.** Create the `RTDB` Lake package if absent, and the modules of section 3.3 except `Link` and `TraceCheck`. | `verification/rtdb/**` (this boundary; coordinate the package skeleton with the other step-1 boundaries) | `lake build RTDB.Core.History RTDB.Core.Kinds RTDB.Log.Port RTDB.Log.Kafka RTDB.Recovery.*` succeeds. L1–L16 are proved. `#print axioms` shows only `propext`, `Classical.choice` and `Quot.sound`. Every control in 5.3 has a `¬`-theorem that builds. | No |
| 2 | **Lean ports and retirements.** Port the `CheckpointReplay` and `CheckpointTrim` content, `FencedTermAdmission` and `MessagePosition`. Delete `dev/lean/*` and `dev/tla/RTDBRecovery*`. | `verification/rtdb/**`; deletions in `dev/lean`, `dev/tla` | `git grep -l 'dev/lean\|dev/tla/RTDBRecovery'` finds no remaining doc links (fix REC links in the same commit). Step 1's gate still passes. | No |
| 3 | **`rtdb-logfold` crate**, pure (K2–K10 and types), with unit tests per refusal. | `rust/crates/logfold/**`, workspace `Cargo.toml` member line | `cargo test --locked -p rtdb-logfold` passes; `cargo tree -p rtdb-logfold` shows no `tokio`, `arrow` or `object_store`. | No |
| 4 | **Verus area `logfold`** with the laws and controls of 4.3. | `verification/verus/logfold/**` | Verus verifies at least the declared `min_verified_functions`. Every control fails at its declared function with "postcondition not satisfied". | No |
| 5 | **Link.** Adopt LK's link tooling, `specs.json` and `Equivalences.lean` for the rows of 4.4. | `verification/rtdb/link/**`, `verification/rtdb/RTDB/Link/LogFold.lean` | `lake build RTDB.Link.LogFold`. The link checker regenerates the `spec fn` mirrors with no diff. Each per-side control breaks its `link_*` theorem. | No |
| 6 | **Native tests 5.1.1–5.1.3 against today's default driver**, before any refactor. | `rust/crates/replication/tests/logfold_*.rs` | `cargo test --locked -p rtdb-replication logfold_` passes, except `clock_independence`, which may fail (F2). Record the result as evidence. | No (**[coordinate]**: recovery) |
| 7 | **Tidy: remove the restore clock** (D8). Drop `now` from `BlockStore::{recover, restore, empty_snapshot_base}` and `TrieCatalog::load`, or replace it with the image's recorded cut time. | `replication/src/blocks.rs`, `index/src/trie_catalog.rs`, call sites (`node/src/node.rs:790` is **node**: Codex territory; the conformance, kafka and pg-source tests are outside the lane) | `cargo test --locked -p rtdb-replication logfold_clock_independence` and `-p rtdb-index trie_catalog` pass. | **Yes** (`node` call site) |
| 8 | **Default driver onto `advance`** (D6, D17, OD-LF3). `consume_record` calls `logfold::advance`; `AppliedPrefix`, `replay_progress` and the readiness flags go; the Kafka port makes fenced records `Inert`. | `replication/src/{driver,applied_prefix,replay_progress,catalog_cut,recovery_promotion,admission}.rs` | `cargo test --locked -p rtdb-replication` filtered to `driver_trace logfold_ replica_admission` passes. The `replica_admission` and `logfold` Verus areas verify. Deleted areas are removed from `run.py`'s registry. | No (**[coordinate]**) |
| 9 | **Default recovery onto `recover`** (D1–D3, OD-LF1). Candidates come from listing and hints; evidence is the in-band `BlockUploaded`; delete `FromRestored`; `At*` become `recover` with an empty suffix. | `replication/src/{blocks,checkpoint_discovery,checkpoint_admin,repair,snapshot_replay}.rs`; `node/src/{resources,database,node}.rs` call sites | `cargo test --locked -p rtdb-replication logfold_ recover_` passes; DUR-2 observations 5.1.4 pass natively. | **Yes** (`node` call sites) |
| 10 | **Multi replay onto `advance`/`recover`** (D6 for `db/src/journal/*`, `db/src/acknowledged.rs`, `db/src/replay.rs`). | `db/src/{replay.rs, journal/**, acknowledged.rs}` | `cargo test --locked -p rtdb-db logfold_` (5.1.5) passes. `hosted_checkpoint_replay` and `hosted_replay_driver` are retired in favour of `logfold`. | **Yes**: Codex lane owns Multi recovery. Proposal only; hand to the lane. |
| 11 | **Multi recovery paths unified** (D4, D9, D10, D11; OD-LF2, OD-LF6, OD-LF7). One `RecoveryPath`; `Genesis(cert)`; orchestration moves to hosted. | `db/src/multi/backup/**`, `db/src/multi.rs`, `server/src/multi/activation/recovery.rs`, `server/src/multi/portable_backup/**`, `format/src/journal.rs` (`Record::Checkpoint`) | `cargo test --locked -p rtdb-db backup` and `-p rtdb-server recovery` pass, including `a_survivor_installs_through_its_certified_cut_and_excludes_the_uncertified_tail` and `chooses_the_greatest_restorable_survivor_cut` rewritten against `select`/`recover`. | **Yes**. Proposal only. |
| 12 | **Delete held projections** (D5) after GL row 7 lands. | `tx/src/replica.rs`, `tx/src/replica/worlds.rs`, `tx/src/hosted_control/**`, `replication/src/blocks.rs` (`apply_held_transaction`, `recover_held`), `index/src/catalog.rs` (`load_held`) | `cargo test --locked -p rtdb-tx replica` and `-p rtdb-replication logfold_` pass. `git grep -n 'held_replica\|load_held\|omitted_shadows'` returns nothing. | Borders funding: **[coordinate]** |
| 13 | **Trace checker** replacing `recovery_trace.py`; the native tests emit traces. | `verification/rtdb/RTDB/Recovery/TraceCheck.lean`; trace emission behind a test feature in `replication` and `db` | `lake exe rtdb-tracecheck < trace.jsonl` accepts the passing traces and rejects the six mutated traces (one per old Python check). `verification/recovery_trace.py` is deleted. | No (the `db` emission is **[coordinate]**) |
| 14 | **`RTDB.tla` actions** for crash, recover, announce and trim, refining K6/K8, with the Kernel.tla mutations as configs. | `verification/tla/RTDB.tla` (the composed-model owner; this boundary supplies the actions) | TLC: baseline passes. Each mutation config fails its named invariant. The `Witness` config reaches a post-crash read and write. | No |
| 15 | **Retire the models** in 3.4 that are marked Retire or Move, as each one's replacement lands. | `verification/{tla,lean,mcrl2,hyperltl}/**`, `run.py` registry, `VR`, `PRG` | `run.py`'s registry lists no deleted file. VR and PRG cite only files that exist (fixes F10). | No |

Order: steps 1–5 are independent of any product change and can land first.
Step 6 records today's behaviour; steps 7–9 are the default-mode cutover.
Steps 10–12 are proposals to the Codex lane, gated on its agreement and on GL rows 5 and 7.

---

## 7. Owner decisions

Each changes an existing product guarantee, owner decision, documented contract or recovery behaviour. Recommendations argue from the ideal design.

**OD-LF1. Recovery starts only from a certified image** (changes default-mode startup by listing, `BlockDiscovery::List`, which is XTDB's behaviour).
- (a) Keep listing as evidence.
- (b) Listing only proposes candidates; a candidate is admitted only with an in-band `BlockUploaded` (or erasure decision) naming its root.
- (c) Also require a directory-published pointer in default mode.
**Recommend (b).** It makes G8 a theorem (L4R) under A-obj's "listings may be stale" without adding an authority. (c) adds a second ledger that `H` already is.

**OD-LF2. A restore into new storage or a new journal is always a successor incarnation** (changes REC "Archive restore and physical replay": "Restore seals the serving journal and durably retains the last sealed replica position as the cutoff for compaction notices"; deletes `FromRestored` and the compaction cutoff).
- (a) Keep same-stream restore with the cutoff.
- (b) Successor with `Genesis(cert)`, new `d`, lineage to the predecessor cut.
**Recommend (b).** It deletes a mechanism and a Lean theorem whose only job is to neutralize stale physical notices. Clients see a new history id, which G16 already requires for every recovery (MW §4.8: "Every recovery produces a fresh successor stream"), so default mode simply aligns with Multi. **[coordinate]**

**OD-LF3. Entries commit to the fold strictly in log order** (changes the driver's out-of-order application, F4).
- (a) Keep `AppliedPrefix`.
- (b) Commit in order, prepare out of order.
- (c) Keep out-of-order apply but prove commutation per record kind.
**Recommend (b).** The fold law is then L2 with no side condition. Pipelining keeps its benefit, because the expensive work (decode, block upload, search delta) is preparation. Cost: a held block delays visibility of later inert notices only, never of batches.

**OD-LF4. Default-mode log trimming is governed by K8** (G6.3; today broker retention is configuration, F11).
- (a) Status quo: operator-configured retention; recovery detects missing ranges.
- (b) Brokers run with unbounded retention; the engine alone trims, with Kafka `DeleteRecords` gated by `may_trim`.
- (c) Never trim.
**Recommend (b).** (a) makes G6.3 an operator promise, not a guarantee. (c) makes storage grow without bound, violating G7.

**OD-LF5. One image format for both modes** (today the default-mode block catalog DAG and the Multi CBOR writer pack plus SQL pack, MW §4.3).
- (a) Two codecs under one `Codec` interface.
- (b) One content-addressed manifest image in both modes, with Multi's receipt and entity trees as components.
**Recommend (b) as the target, (a) for this boundary.** The kernel is already codec-parametric, so (a) loses nothing now. (b) halves the round-trip proof surface (CP) and the restore-anywhere test matrix. **[Codex]** for the Multi side.

**OD-LF6. Replace SR DUR-2's text with this boundary's laws** (changes the SR guarantee DUR-2).
- (a) Keep DUR-2 as written.
- (b) DUR-2 := L4R + L13 + L10: "every recovery path is a certified image of `H[..c]`, a contiguous suffix of the same incarnation, and a complete closure; it is accepted iff valid".
**Recommend (b).** Clauses that (b) deletes:
- "receiver-resolved effects", "recorded readings" and "original slots": receiver and funded concepts, GL rows 5 and 10;
- "authenticated omissions and shadows": hosted worlds, row 7;
- "pointer in a fenced journal range confers no access to a detached payload": access is a G19 capability check, not recovery.
"Predecessor exclusion and continuity through the certified terminal" becomes L15 plus LK G2. **[Codex]** for the Multi wording.

**OD-LF7. Successors inherit receipts and entity histories by inheriting `S`; the prepared-successor projection is deleted** (changes MW §4.3 "For a prepared successor, the checkpoint reader projects retained receipts and entity histories into the successor incarnation", and the held-replica decoders).
**Recommend:** adopt, with GL row 7 and OD-8. A retry with an old key against the successor returns the original outcome while within `W` (G10.2, G17), with no projection code. **[Codex]**

**OD-LF8. A certificate is an in-band log entry; directory-published checkpoints are caches** (changes the SR mechanism "Catalog admission uses a monotone floor recorded by the residence ledger", and `PublishedCheckpoint` as an authority).
**Recommend:** adopt. One source of truth for certificates is `H`, which already has G1 and, in Multi, G18. The directory may cache, never authorize.

**OD-LF9. Classify `TablesRetired`.**
- (a) It is physical (inert): it must not change any `Ref` answer, and a test proves that.
- (b) It changes answers: it becomes a named retention-floor batch (G6.2), resolved by the writer.
**Recommend:** determine which by the L8 control. If (b), the change is visible to clients as a floor in `H`, as G6.2 requires.

---

### Appendix: what was read

- **RTDB at `79843c049f`:** `AGENTS.md`; `dev/doc/rtdb-recovery-properties.md` (whole); `dev/doc/structural-redesign.adoc` lines 1–77; `dev/doc/rtdb-multi-writer-driven.md` §4.3 and §4.8.
- **Rust:**
  - `replication/src/{lib,admission,admission_step,applied_prefix,catalog_cut,checkpoint_discovery,readback_identity,replay_floor,repair_decision,recovery_promotion,replay_progress}.rs` (whole); `replication/src/blocks.rs` lines 28–270 and 383–420; `replication/src/driver.rs` outline and lines 738–752, 1406–1545;
  - `tx/src/{lib,replica}.rs` (head);
  - `db/src/{acknowledged,journal/replay_order}.rs`; `db/src/journal.rs` and `db/src/replay.rs` outlines; `db/src/multi/backup.rs` lines 1–200; `db/src/multi/backup/salvage.rs` outline;
  - `server/src/multi/activation/recovery.rs` outline and lines 20–170;
  - `format/src/journal.rs` lines 85–330; `core/src/main/proto/xtdb/log/proto/replica-log.proto`; `index/src/trie_catalog.rs` lines 555–600; `storage/src/log/mod.rs` outline; `node/src/node.rs:784-792`; `node/src/resources.rs:500-508`.
- **Verification:**
  - `verification/multi/lean/CheckpointReplay.lean`, `verification/multi/compose/SurvivorCheckpoint.lean`, `verification/lean/CheckpointReplayClosure.lean`, `verification/recovery_trace.py` (whole);
  - `verification/tla/Kernel.tla` (head and mutation list);
  - declaration outlines of the 18 Lean files cited in 3.4;
  - Verus `certified_checkpoint`, `replica_admission`, `replay_closure` (README and laws); `area.json` summaries of 16 areas;
  - `verification/README.adoc` (run and evidence sections); `verification/PROGRAMME.md` W2; `verification/run.py` CLI.
- **Logkeeper:** `00-guarantees.md` G1–G11 and §3; `2-takeover.md` §0, §3.5–§4.3.
