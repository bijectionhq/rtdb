# Boundary 1: the log-fold kernel (deterministic indexing, checkpoints, recovery), proof-first draft

> **Historical names.** This document predates the EG-W3 cutover.
> `format/src/certified_checkpoint.rs`, `replay_order::admits_checkpoint` and `collect_recovery_file` no longer exist: the block catalog and its checkpoints went in d90bf7cfbc and 8075cc1083, and storage collection is now reachability through `DomainStorage::collect`.
> Passages that name them describe the design as it was planned, not current code; the Verus area `certified_checkpoint` survives over `replication/src/catalog_cut.rs`.

2026-12-02. Lens: **proof-first** (draft **P** for boundary 1).
RTDB snapshot: `79843c049f`, read only through `git show`, `git ls-tree` and `git grep`.
`origin/main` has since moved one commit, to `4a06298adb` ("drive closure scans from the Multi writer", `tx/src/transact/address_close*`). That commit is outside this boundary, and nothing below depends on it.
Nothing was built or run.
Inputs:
- `00-guarantees.md` (cited as **G1–G22**, **DEC-n**, **OD-n**, "row n" for its section 6 table).
- Logkeeper `verification/kernel/00-guarantees.md` (**LK G1–G14**) and `2-takeover.md` (**LK-T**). Both exist now. `2-takeover.md` only touches this boundary through its §3.5 composition rules C1–C3, which are about writer takeover and do not change any law here.

Abbreviations are the ones `00-guarantees.md` uses (SR, FV, REC, MW, PRG, RR, TOUR, DBA), plus:
- **RRD**: `rust/crates/replication/README.adoc`.
- **CR**: `verification/multi/lean/CheckpointReplay.lean`.

---

## 0. Summary

### 0.1 The design in one paragraph

The boundary is one generic theorem and five small decision functions.
The theorem: for any deterministic machine `Apply`, any codec whose `restore ∘ checkpoint` is the identity up to the abstraction `α`, and any history `H`, **installing a certified image of `Fold(H[..c])` and replaying the positioned suffix `H(c..s]` yields `Fold(H[..s])`**, whichever node, mode or recovery source supplies the pieces.
The five decisions are where code can go wrong: `step` (apply, skip a verified overlap, or refuse a gap or a regression), `base_for` (which announced image covers the floor), `rank` (which certified cut is greatest, or a conflict), `readiness` (readable or writable only at an exact cut), and `may_acknowledge` (durable and applied).
Each one is a first-order pure function. It is proved in Lean, implemented once in a new sans-IO crate `rtdb-fold`, verified in Verus, and linked to Lean by the generator Logkeeper already uses (`verification/link/`).
Everything else is a shell: reading pages, fetching image bytes, decoding codecs, and calling the kernel.
Every recovery path in the repository (restart, follower catch-up, cold reader, salvage, portable backup, local repair, fork, lossless successor) becomes a constructor of one value, `VerifiedCut`, whose only source-specific field is the **prefix evidence**: who vouches that the suffix is `H_src(c..s]`.

### 0.2 Hypotheses from the brief: verdicts

| # | Hypothesis | Verdict | Why |
| --- | --- | --- | --- |
| H1 | Primitives `apply(state, txn) → state`, `checkpoint(state) → image`, `restore(image) → state` | **Confirmed, with three refinements** | (a) `apply` must be **positioned**. A cursor `(state, cut)` steps on `(position, entry)`, otherwise replay cannot be made safe against overlap and gaps. (b) The log carries entries that are not batches (`Checkpoint`, `Hold`, `Lease`, trie notices), and they must not touch logical state (law L2). (c) `restore ∘ checkpoint` holds **up to `α`**, the representation abstraction, not up to bytes or physical layout (DEC-20). |
| H2 | Deterministic indexing: same prefix, same state on every node | **Confirmed, but the Lean side is trivial.** The real content is three obligations | `Fold` is a function, so equality is definitional. The obligations are: (i) `Apply` has no ambient input; (ii) every representation step preserves `α`; (iii) decoding is a function of bytes and codec version. Finding F2 shows one live violation of (i). A runtime fold digest is proposed to turn (ii) into a fail-closed check (OD-L6). |
| H3 | Idempotent replay | **Refuted as stated; restated** | `Apply` is not idempotent: two increments are two increments (REC S2 asks for exactly that test). What holds is that **position-guarded** replay is overlap-idempotent. A delivered entry at or below the cursor is skipped only if its digest matches the one already applied, and any other case refuses (`gap`, `regressed`). Laws L4–L6. |
| H4 | `restore(checkpoint(fold(p)))` folded over `s` equals `fold(p ++ s)` | **Confirmed, and already proved** for an abstract `applyEvent` in CR (`replay_suffix_from_checkpoint`, `certified_checkpoint_with_retried_delivery`) | It is ported, generalized to positioned entries, codecs and `α`, and made the single core law (L3, L8). |
| H5 | Every acknowledged transaction is in every recoverable prefix | **True only as qualified** | It holds within `F(mode)` and within one incarnation. A successor created by a declared loss (G9) may lack it by design, and then the acknowledgement must report `unknown`. A recovery must also replay to a **linearizably observed head** (LK `seal`, or the Kafka claim read-back), not stop at the image. Law L10. |
| H6 | The journal is an abstract ordered log serving both modes | **Confirmed, with an asymmetry** | In Multi, `H` is Logkeeper's committed sequence `C(s)` (LK G1). In default mode, `H` is **derived**: it is the subsequence of the raw replica topic that the term fence admits (`replication/src/admission_step.rs`, `TermFence::admit`). The port has to expose `committed(raw)` as a pure fold, and Lean has to prove it prefix-monotone (K1). |
| H7 | Salvage, portable cuts, greatest certified cut, authenticated omissions and DUR-2 reduce to "this image is a certified fold of a prefix of the history" | **Confirmed, with two residues that are parameters, not mechanisms** | (1) The prefix evidence differs by source: LK `seal` head, Kafka claim read-back, LK G11 survivor certificate, LK G10 signed archive, a fork's source cut. (2) Whether the result is the same incarnation (restart) or a successor (G9, G16) is Multi's decision. DUR-2's remaining nouns dissolve, as §2.4 shows: "original slots" are suffix positions, "recorded readings" are `t_i` in the batch (G1.4), "shadows" are erased winners inside `Fold` (G11), and "authenticated omissions" and "selected effects" belong to the owned/world surface that row 7 deletes. |

### 0.3 Repository findings that shape the design (re-verified at `79843c049f`)

| # | Finding | Evidence | Consequence |
| --- | --- | --- | --- |
| F1 | **There is no single `Apply`.** Multi folds journal records in `db::replay::Committed::apply` into a `TransactState` over a `BranchIndex`. Default mode folds replica records into `LiveIndex`/tries in the replication driver and **also** into a `TransactState` for native serving. The node's ordered index is a fourth derived fold with its own checkpoint. | `rust/crates/db/src/replay.rs:538-605,1057-1120`; `rust/crates/tx/src/transact.rs:981` (`TransactState { index: BranchIndex, receipts, … }`); `rust/crates/replication/src/serving.rs:1-40` (imports `TransactState`, `BranchIndex`); `rust/crates/node/src/ordered_index/checkpoint.rs`; Verus `ordered_replay` | G4's "either mode, one implementation" is not true today. The kernel is generic over `Apply`, so its laws hold per fold. One logical fold is OD-L1, which depends on OD-18. |
| F2 | **Restore reads the wall clock.** `BlockStore::recover(…, now, …)` passes `now` to `TrieCatalog::load(…, as_of)`, which stamps `Garbage { as_of }` on tries. | `replication/src/blocks.rs:317,383,399`; `index/src/trie_catalog.rs:41,71,565` | `restore` is not a function of the image. The stamp only feeds the time-based garbage window that OD-7 deletes, so it vanishes with OD-7 (step 7). |
| F3 | **Default mode cuts blocks boundary-first.** The boundary record goes into the log before upload, resolution pauses, records are held behind a pending block and applied out of order, and a restarted writer walks back through older catalogs to re-upload missing blocks. Multi announces **after** a durable upload and read-back. | RRD: "A cut queues the boundary in append order and pauses further resolution until its matching upload is adopted"; "walks backward across contiguous older catalogs"; `replication/src/applied_prefix.rs` test comment "11 is held behind a pending block"; MW §4.3 "uploads and reads back the manifest, then appends `Checkpoint { … }` at position `a > T`" | Two checkpoint protocols exist for one law. OD-L2 makes announce-after-durable the only one, and that deletes `AppliedPrefix`, `PendingBlock` hand-over, deferred boundaries and the historical upload repair. |
| F4 | **Default mode finds its base by listing the object store.** Multi finds it from the log floor (C1, C2). | `replication/src/blocks.rs:271` `latest_stored_block` (lists `blocks/`); Lean `CheckpointDiscovery.lean`, mCRL2 `CheckpointDiscovery.mcrl2`, Verus `checkpoint_discovery` all model listing retries | Base selection should be a pure function of `H` (`base_for`, law L7), as MW C2 already states for Multi. |
| F5 | **Default-mode durability depends on Kafka settings the engine only warns about.** Auto-created topics use replication factor 1. `min.insync.replicas < 2` and `unclean.leader.election.enable = true` only warn. Infinite retention is set only on the erasure route. No engine trim path for Kafka exists. | `kafka/src/lib.rs:219-223` (`ERASURE_TOPIC_CONFIG`), `:237` (`TopicReplication::Fixed(1)`), `:262-266` (warnings); `git grep -i delete_records` finds nothing | `F(default)` is whatever the operator configured. An unclean election can rewrite committed offsets, and default mode has no "different record at an applied position" check (MW §4.8 has one for Multi). This needs OD-L3, OD-L4 and OD-L5. |
| F6 | **The Verus-to-Lean link in RTDB is prose.** Area READMEs say the correspondence "is stated here and checked … case by case". Logkeeper has a mechanical generator and equivalence theorems. | `verification/verus/replay_closure/README.md` §"Contracts and boundaries"; Logkeeper `verification/link/{README.md,specs.json,Equivalences.lean,Bridge.lean,mappings.py}` | Port Logkeeper's link tool (step 3). Both packages pin `leanprover/lean4:v4.35.0` (`verification/multi/lean-toolchain`; Logkeeper `verification/lean/lean-toolchain`). |
| F7 | **RTDB Lean is not one package.** `verification/lean/*.lean` has no lakefile; `run.py` compiles files one by one with `LEAN_PATH`. `verification/multi` is a separate Lake package (`rtdb-multi-recovery`). | `git ls-tree verification/lean`; `verification/run.py:320-390`; `verification/multi/lakefile.lean` | This is the `RTDB` Lake package of `00` §7. This boundary seeds `RTDB.Core.History`, `RTDB.Core.Fold`, `RTDB.Recovery.*` and `RTDB.Log.*`. |
| F8 | **`FencedTermAdmission.lean` is the default-mode term fence, not a Logkeeper law.** `00` §7 lists it under "Discard where LK's Lean owns the law". | `verification/verus/replica_admission/README.md` (maps `TermFence::admit` to `FencedTermAdmission`) | **Correction to `00` §7: port it** to `RTDB.Log.Kafka` and extend it to the sequence and void rules, which today are Verus-only (`classify_sequence`). |
| F9 | **Salvage selection interleaves I/O with the decision.** `select_backup` restores candidates inside the ranking loop and decides conflicts on the fly. | `db/src/multi/backup/salvage.rs:317-372` | The rule (greatest verified cut at or above the lineage floor that restores, and fail on a prefix conflict) becomes the pure `rank` plus a shell that tries candidates in rank order (law L9). |
| F10 | The Multi replay guards are already scalar Verus specs: `admits_entry` (`position == next && current_epoch <= entry_epoch`), `admits_checkpoint`, `after_page`. | `db/src/journal/replay_order.rs`; Verus `hosted_checkpoint_replay` | These are the seed of `step`'s decision and are re-linked, not rewritten. |

---

## 1. Guarantees delivered, and assumptions

### 1.1 Delivered (owning layer: engine kernel, unless marked)

| G | Clause this boundary proves | Proof artefact |
| --- | --- | --- |
| **G8** (all of it) | 8.1 reach `Fold(H[..h])` with `h` ≥ every acknowledged position; 8.2 from any retained checkpoint and any supported codec; 8.3 refuse an incomplete base; 8.4 honest readiness | L3, L7, L8, L10, L11 |
| **G1.1, G1.2** | A node reporting applied position `p` holds `Fold(H[..p])`. Refused, aborted, fenced, voided or duplicate records never change a served prefix. | L1, L2, L4, K1–K3 |
| **G1.3** (detection half) | A regression (head below applied, or a different record at an applied position) stops serving | L6; K4 plus OD-L5 in default mode |
| **G3.1, G3.2** (recovery half) | An acknowledged `p` is in every history recovered within `F(mode)`, and is acknowledged only when durable **and** applied | L10, L12 |
| **G4** (recovery and replica half) | Followers, cold readers, recovered successors and fork children answer from `α(repr) = Fold(H[..c])` | L1, L13, consuming the representation boundary's `α` laws |
| **G9.1, G9.2** (engine half) | Fail closed. Install a **verified** cut `s` and nothing else (one `VerifiedCut` path for both modes, DEC-8). | L8, L9 |
| **G10.5** | Retry receipts are part of `Fold`, so they survive restore and replay | L3 instantiated with receipts in the state; differential control D4 |
| **G13.2** (decoder and replay half) | A failed decode, gap, regression or digest mismatch never advances applied progress | L5, L6 |
| **G16.3** (state half; **Multi owns identity**) | A successor or fork at source cut `s` starts at exactly `Fold(H_src[..s])` | L8 |
| **G17** (state half) | Takeover recovery is G8 | L10 with LK G2.1 |

Not delivered here (consumed as premises from other boundaries): G2 (`Resolve`); the `Ref`/`α` laws of G4 (representation boundary); G5 admission (read boundary); G6 and G7 (reclaim boundary, P6), except that **G6.3 is this boundary's premise** for law L7; G11 and G12 (erasure boundary); G14 liveness (TLC on `RTDB.tla`).

### 1.2 Assumptions

| ID | Statement | Used by |
| --- | --- | --- |
| A-det | `Apply`, `decode_v`, `restore_v` and `admit` (Kafka) are functions of their arguments for a fixed codec version `v`. They take **no** clock, randomness, environment, node identity or configuration except what is recorded in `H` or in the image. | L1, L3, L13 |
| A-log(Multi) | LK G1 (one history), G2.1 (`seal` covers every acknowledged append), G3 (exact append outcome), G5 (linearizable `head`, exact `read`), G6 (floor monotone; trim drops records only), G10 (no fork, third-party proofs), G11 (survivor certificates) | K5, L8, L9, L10 |
| A-log(default) | Within `F(default)`, the raw replica topic is append-only and offsets are never rewritten (Kafka `acks=all`, `min.insync ≥ 2`, no unclean election). The term fence then defines `H`. | K1–K4, L10 |
| A-obj | Create-once puts; a completed object reads back whole (`00` §1) | L3 (image bytes) |
| A-keys | The image key generation is readable at install (`custody_keys.check_readable`, `backup.rs:256-262`) | L8 |
| A-crypto | The image and record digests are collision resistant. **In Lean this is an explicit premise `DigestInjective` on the images actually produced**, never an axiom. | L3, L6, L8 |
| WH (writer honesty) | An `Announce { through: c, digest: d }` is appended only by a node whose cursor was at `c` with state `Fold(H[..c])` when it captured, and `d = digest(checkpoint(state))`. This follows from A-node (no Byzantine compute) plus the Verus law `capture_at_cursor` (§4.2). | L3 |
| C-codec | For every supported codec pair `v ≤ v'`: `restore_{v'}(checkpoint_v(r))` is `ok r'` with `α r' = α r` | L3, L13 |
| G6.3 premise | A trim through `T` happens only when a `Checkpoint`/`Announce` with `through = T` is retained at some `a > T` (MW C1, T1) | L7 |

**Proof rule** (as in `00` §1): L1–L9, L11–L13 use only A-det, A-crypto (as a premise), WH and C-codec, because they are properties of pure functions over a given `H`. Only L10 and K1–K5 mention the log. None mention a clock.

---

## 2. The minimal kernel

### 2.1 Objects

```
Position   = Nat                          -- 1-based; cut c names the prefix H[..c]
Batch      = { ops, outcome, time t_i, retry? }      -- G1.4: t_i recorded, never re-sampled
Announce   = { through : Position, image : Digest, codec : CodecVersion, closure : Digest, fold : Digest? }
Entry      = Batch b | Announce a | Foreign k        -- Foreign: Lease, WriterRelease, Hold, Unhold, Pin,
                                                     --   KeyRotate, Commissioned, Kafka claim, … owned by other folds
History    = List Entry                              -- H_d
Cursor S   = { state : S, cut : Position, seen : window of (Position, Digest), chain : Digest }
Image      = opaque bytes, with through/codec/digest in its header
VerifiedCut S = { base : Image, c, s, suffix : [(Position, Entry)], evidence : PrefixEvidence }
```

`Foreign` entries matter to other boundaries. The kernel only orders them: it hands each one, at its position, to the product component that owns it (ledger, writer, keys), so every component steps at the same cut. Law L2 says logical state ignores them.

### 2.2 Primitives (exact signatures)

Lean (the reference; §3 states the laws):

```lean
class Machine (S : Type) (Op : Type) where
  init  : S
  apply : S → Batch Op → S                 -- total; an aborted batch records only its outcome (G2)

def applyEntry [Machine S Op] (s : S) : Entry Op → S
  | .batch b => Machine.apply s b
  | _        => s

def fold [Machine S Op] (h : History Op) : S := h.foldl applyEntry Machine.init

inductive Decision | apply | skip | gap | regressed
def decide (cut : Nat) (seen : Option Digest) (at : Nat) (d : Digest) : Decision :=
  if at = cut + 1 then .apply
  else if at ≤ cut then (if seen = some d then .skip else .regressed)
  else .gap

def step [Machine S Op] (c : Cursor S) (at : Nat) (e : Entry Op) : Except ReplayError (Cursor S)

class Codec (S Img : Type) where
  checkpoint : S → Img
  restore    : Img → Except DecodeError S
  digest     : Img → Digest

def baseFor (h : History Op) (floor : Nat) : Option (Nat × Announce)   -- first a ≥ floor with through = floor - 1
def rank (lineageFloor : Nat) (cs : List Candidate) : Except Conflict (List Candidate)
def install [Codec S Img] [Machine S Op] (v : VerifiedCut S Op Img) : Except InstallError S
def readiness (cut sealedHead : Nat) (complete confirmed writer : Bool) : Readiness
def mayAcknowledge (at durableThrough appliedThrough : Nat) (readbackMatches : Bool) : Bool
```

Rust (`rust/crates/fold`, crate `rtdb-fold`: no `async`, no `tokio`, no `std::time`, no I/O, `#![forbid(unsafe_code)]`):

```rust
pub trait Machine: Sized {
    type Batch;
    type Fault;
    /// Consumes the state: on Err the caller has nothing left to serve (G13.2).
    fn apply(self, at: Position, batch: &Self::Batch) -> Result<Self, Self::Fault>;
}

pub enum Decision { Apply, Skip, Gap, Regressed }
pub fn decide(cut: Position, seen: Option<Digest>, at: Position, digest: Digest) -> Decision;       // linked

pub struct Cursor { cut: Position, seen: DigestWindow, chain: Digest }
pub enum Delivered<'a, B> { Batch(&'a B), Announce(Announce), Foreign }
pub enum Stepped { Applied, Skipped, Announced(Announce), Foreign }
pub fn step<M: Machine>(cursor: Cursor, state: M, at: Position, digest: Digest, entry: Delivered<'_, M::Batch>)
    -> Result<(Cursor, M, Stepped), ReplayError<M::Fault>>;                                         // by value

pub fn base_for(floor: Position, announced: &[(Position, Announce)]) -> Option<(Position, Announce)>; // linked
pub fn rank(lineage_floor: Position, candidates: &[Candidate]) -> Result<Vec<usize>, Conflict>;      // linked
pub fn plan_install(base_through: Position, cut: Position, first: Position, last: Position) -> Result<(), InstallError>; // linked
pub fn readiness(cut: Position, sealed_head: Position, complete: bool, confirmed: bool, writer: bool) -> Readiness; // linked
pub fn may_acknowledge(at: Position, durable_through: Position, applied_through: Position, readback_matches: bool) -> bool; // linked
pub fn capture(cursor: &Cursor) -> Capture;     // { through: cursor.cut, chain }: the only way to name an image's cut
```

`DigestWindow` is bounded. A delivery below the window cannot be checked, so `decide` receives `seen = None` and the outcome is `Regressed` (fail closed). The shell then re-reads from `cut + 1`. It never skips an unchecked record.

`Candidate { cut, verified, agrees_with_highest, restorable_hint, source }`. `agrees_with_highest` is computed by the shell through LK `HistoryArchive::agrees_with` (Logkeeper's own verified function). The kernel never sees signatures (MW §1 "RTDB never sees keys, ensembles or signatures").

**Default mode only** (in `rtdb-fold::kafka`, linked to `RTDB.Log.Kafka`): `TermFence::admit` moves here unchanged from `replication/src/admission_step.rs`, so `H(raw)` is computed in the kernel.

### 2.3 What the shell keeps

Per mode, the shell reads pages (`Stream::read_through`, `LogReplayTail`), fetches and decrypts images, runs the codec, calls `Machine::apply` implementations (the indexer, `TransactState`), uploads images, appends `Announce`, and reports readiness. It never compares positions, epochs or digests itself. Target: the replay loop in `replication/src/driver.rs` and in `db/src/replay.rs` each delegate every such comparison to `rtdb-fold`. A grep gate (§6, step 5) forbids the current helper names outside the kernel.

### 2.4 Deleted, merged, moved

| Mechanism (where) | Verdict | Destination / reason |
| --- | --- | --- |
| Boundary-first block cut, held records behind a pending block, `PendingBlock` across role changes, deferred boundaries, `AppliedPrefix` out-of-order tracking (RRD; `replication/src/{state.rs,applied_prefix.rs}`) | **Delete** (OD-L2) | Announce-after-durable (one protocol, both modes). Apply becomes strictly in order, so there is nothing to track. |
| Historical missing-upload repair, walking back across older catalogs (RRD; `replication/src/repair.rs`, Verus `local_repair` anchor laws) | **Delete** (OD-L2) | An announced image is durable before it is announced, so nothing is ever missing. A missing closure object is a G8.3 refusal. |
| Object-store listing discovery (`blocks.rs:271` `latest_stored_block`; `checkpoint_discovery.rs` `newer_checkpoint`; Lean `CheckpointDiscovery`, `PublishedCheckpoint`, `ReceiptedCheckpointStartup`; mCRL2 `CheckpointDiscovery`) | **Delete** after OD-L2 and OD-L3 | `base_for(floor)` over the retained log (MW C2, extended to default mode) |
| `SalvagedBackup` beside `PortableBackup`; `RecoveryBackup::select` with I/O inside the ranking (`db/src/multi/backup/{salvage.rs,backup.rs}`) | **Fold** (row 19) **[Codex]** | `VerifiedCut::{of_survivor, of_backup}` plus `rank` plus a shell that tries candidates in rank order |
| `LocalDefaultRestoreSeed`, `DetachedDefaultCheckpoint` (`replication/src/checkpoint_admin.rs`), local repair (`replication/src/repair.rs`), `node/src/node/default_restore.rs` | **Fold** (`node/…` is **[Codex]**) | `VerifiedCut::of_backup` (default mode) |
| DUR-2's "authenticated omissions", "selected effects", world omissions (live-index.allium lines 38-39) | **Delete** with row 7 | Owned surface |
| DUR-2's "shadows" (FV SNAP-1 "erased winner keeps its precedence through its certified shadow") | **Fold** into `Apply` | The erased-winner mask is logical state (G11). Restore of `Fold` preserves it by L3. |
| DUR-2's "original slots", "recorded readings" | **Fold** into definitions | Suffix positions are `H` positions; `t_i` is in `Batch` (G1.4) |
| Checkpoint "certificate binds ancestry, codec, catalog, terminal publication and coverage" (SR DUR-2) | **Fold** into `Announce` | `through` (coverage), `codec`, `image` (catalog digest), `closure` (dependency manifest digest); ancestry is `H` itself |
| Two different replay guards for Multi (`replay_order.rs`) and default (`admission_step.rs` plus `applied_prefix.rs` plus `catalog_cut.rs`) | **Merge** into `decide`/`step` | One cursor law for both modes |
| `restore(…, now)` (F2) | **Delete** the parameter (with OD-7) | A-det |
| The default-erasure **rewrite** of existing checkpoint files to exclude erased events (DBA header, "Default erasure rewrite …") | **Recommend replacing** with "new checkpoint at `c ≥ e`, then key destruction of the older image" (erasure boundary to decide) | A rewritten image needs a law of its own (erasure commutation, §3.3 L-ER). A fresh checkpoint is just L3. |
| Writer-side "recovery image" in CBOR plus SQL run packs plus extents (MW §4.3) as a second image family | **Keep as codecs** | They are representations under `α`. The kernel sees `Image` plus `codec`. Read-path accelerators (scan extents, point directories) are the representation boundary's. |
| `TransactState`/`BranchIndex` as a parallel fold (F1) | **Move** to a derived representation (OD-L1, with OD-18) | One `Machine`; the Store index is built under `α` |

---

## 3. Core laws, Lean structure, and existing models

### 3.1 Notation

`h : History Op`; `h.take c` is `H[..c]`; `(h.take s).drop c` is `H(c..s]`; positions are 1-based, so entry `p` is `h[p-1]`.
`Agrees h k` means: `k.cut ≤ h.length`, `k.state = fold (h.take k.cut)`, and every digest in `k.seen` equals `digest h[p-1]`.
`deliver h i j` is the list `[(p, h[p-1]) | i ≤ p ≤ j]`.

### 3.2 Laws (each is one Lean theorem; names are the Lean names)

**Core (`RTDB.Core.Fold`), A-det only.**

- **L1 `fold_append`**: `fold (p ++ q) = q.foldl applyEntry (fold p)`. This is the deterministic-indexing statement: `fold` depends on the entry list alone. `fold_congr : h₁ = h₂ → fold h₁ = fold h₂` is listed separately because it is the link target of the cross-node differential test D2.
- **L2 `control_invariance`**: `fold h = fold (h.filter Entry.isBatch)`. Announcements and foreign entries never change logical state. Generalizes CR `restored_replay_preserves_transaction_history`.
- **L2b `product_fold`**: for machines `M₁ M₂` stepping the same entries, `fold_{M₁×M₂} h = (fold_{M₁} h, fold_{M₂} h)`. The ledger, writer and keys folds of other boundaries compose here.

**Replay (`RTDB.Recovery.Replay`).**

- **L3 `checkpoint_suffix`** (the core law): `restore img = .ok s₀ → s₀ = fold (h.take c) → c ≤ n → n ≤ h.length → ((h.take n).drop c).foldl applyEntry s₀ = fold (h.take n)`. Port of CR `replay_suffix_from_checkpoint`.
- **L4 `replay_exact`**: `Agrees h k → replay k (deliver h i j) = .ok k' → i ≤ k.cut + 1 → Agrees h k' ∧ k'.cut = max k.cut j`. Overlap-idempotence is the case `i ≤ k.cut`. This generalizes CR `cursor_replay_covers_exact_segment` and `certified_checkpoint_with_retried_delivery`, whose `retry` constructor is the skip.
- **L5 `gap_refused`**: `k.cut + 1 < at → step k at e = .error (.gap k.cut at)`. Corollary `no_progress_on_error`: on any error the caller holds no cursor (by value), so applied progress never advances (G13.2).
- **L6 `regression_refused`**: `at ≤ k.cut → k.seen at ≠ some (digest e) → step k at e = .error (.regressed at)`. With `DigestInjective`, an accepted overlap is the identical entry.

**Images (`RTDB.Recovery.Image`).**

- **Def `Certified h img c`** := `∃ a, c < a ∧ a ≤ h.length ∧ h[a-1] = .announce ⟨c, digest img, codecOf img, _, _⟩`.
- **L3c `certified_restore`**: `WH h → DigestInjective (images h) → Certified h img c → restore img = .ok (fold (h.take c))`. Up to `α` when the state is a representation: `α <$> restore img = .ok (fold (h.take c))`.
- **Codec law, as a class field**: `restore_checkpoint : restore (checkpoint s) = .ok s`. Cross-version: `∀ v ≤ v' ∈ supported, restore_{v'} (checkpoint_v s) = .ok s` (OD-L7 fixes the window).

**Selection (`RTDB.Recovery.Select`).**

- **L7 `base_for_exact`**: `baseFor h F = some (a, ann) → F ≤ a ∧ ann.through = F - 1 ∧ h[a-1] = .announce ann ∧ ∀ a' ∈ [F, a), h[a'-1]` is not such an announcement. And **`base_for_total`**: `TrimRule h F → (baseFor h F).isSome`, where `TrimRule` is the G6.3 premise (MW C1). `base_for` reads only `h.drop (F-1)`, so every reader of the same retained log picks the same base (MW C2).
- **L9 `rank_greatest`**: if `rank floor cs = .ok order`, then `order` lists exactly the candidates with `verified ∧ cut ≥ floor`, sorted by `cut` descending. Composed with the shell's first-restorable rule (**`first_restorable_is_greatest`**), the installed cut is the greatest restorable verified cut at or above the floor. **`rank_conflict`**: `rank … = .error _ ↔ ∃ c ∈ cs, c.verified ∧ ¬ c.agrees_with_highest`. Under LK G10 (no fork), `rank_never_conflicts_without_fork`, so a `Conflict` is evidence of a broken premise and is a G9/G13 fault (`rtdb/recovery-source-conflict`).

**Installation (`RTDB.Recovery.VerifiedCut`).**

- **Structure** `VerifiedCut` carries the ghost history `src`, plus `hcert : Certified src base c`, `hsuf : suffix = deliver src (c+1) s` and `hle : c ≤ s ≤ src.length`.
- **L8 `install_exact`**: `install v = .ok (fold (v.src.take v.s))`. The proof is L3c plus L4.
- **Sources** are definitions returning `VerifiedCut` from their evidence, each proving `hsuf` from its own premise:
  - `ofRestart` (same incarnation: the floor and head from `head(Linearizable)`, LK G5; or the Kafka claim read-back, K3);
  - `ofSurvivor` (LK G11 certificate plus `salvage_read`);
  - `ofBackup` (LK G10 signed archive in Multi; in default mode a checkpoint plus a suffix whose chain digest matches, OD-L5);
  - `ofFork (src, s)`;
  - `ofLossless` (LK G2.1 `seal` head).
  **`successor_starts_exact`** (G16.3, state half) is L8 applied to the successor's first install.

**Durability and readiness (`RTDB.Recovery.Durability`, `RTDB.Recovery.Readiness`).**

- **L10 `ack_in_every_recovery`**: let `Log` be a model with committed histories `C t` that grow within `F` (`t ≤ t' → C t <+: C t'`). Suppose `ack(p)` was sent at `t` under `AckRule` (`p ≤ appliedThrough t ∧ p ≤ (C t).length`), and a recovery at `t' ≥ t` installs `ofRestart` through a head `h` observed linearizably at `t'`. Then `p ≤ h`, and the recovered state is `fold ((C t').take h)`, which contains `H[p]`. In Multi, the head is LK `seal` (G2.1 covers acknowledgements). In default mode, it is the position of the node's own claim read back (K3). **It does not hold across a G9 successor**: that is `declared_loss_reports_unknown`, a definition-level statement owned by Multi.
- **L11 `writable_exact`**: `readiness cut sealed complete confirmed true = .writable c → c = sealed ∧ complete ∧ confirmed`; with `Agrees h k`, `k.state = fold (h.take c)`. **`readable_exact`** likewise, without `confirmed`. Replaces Verus `recovered_writer_activation`/`catalog_cut` scalar specs and FencedTermAdmission's `may_promote`.
- **L12 `ack_gate`**: `mayAcknowledge at d a m = true ↔ at ≤ d ∧ at ≤ a ∧ m`. Port of `compose/NativeAcknowledgement.lean` (`enqueued_does_not_acknowledge`, `native_acknowledgement_refines_applied_record`).

**Representations (consumed; stated here as the interface, owned by the representation boundary).**

- **L13 `alpha_replay`**: given `Repr R S` with `applyR` and the field `refines : α (applyR r b) = apply (α r) b`, every physical step `φ` with `α ∘ φ = α`, and `α r₀ = fold (h.take c)`, then any interleaving of `applyR` over `H(c..n]` and physical steps yields an `r` with `α r = fold (h.take n)`. This is deterministic indexing for every node, tier and flush schedule. Byte identity is not claimed (DEC-20).

**Default-mode log (`RTDB.Log.Kafka`), A-log(default).**

- **K1 `committed_prefix_mono`**: `raw₁ <+: raw₂ → committed raw₁ <+: committed raw₂`, where `committed = filterMap` of the admitted verdicts of the `admit` fold.
- **K2 `stale_never_committed`**: a record whose term is below the fence's high-water mark is `Fenced` and never in `committed` (port of `a_superseded_record_is_fenced`, `a_superseded_term_stays_fenced`).
- **K3 `void_after_gap`, `claim_opens_term`**: a sequence gap voids the rest of that term, and a sequence-0 record of a higher term opens it (today Verus-only `classify_sequence`). Corollary **`ack_survives_claim`**: an old leader's record that lands after a newer claim is fenced, so the old leader's read-back never shows `Apply`, and it never acknowledges.
- **K4 `regression_detected`** (OD-L5): if replica records carry `prev = chain(H[..p-1])`, then a rewritten offset below the applied cut fails `decide` or the chain check.

**Multi log (`RTDB.Log.Logkeeper`).**

- **K5**: `RTDB.Log.Port` instantiated from Logkeeper's `Kernel.Committed` (LK G1), using the `seal` coverage (LK G2.1) and `head` (LK G5) facts. They are imported from the Logkeeper Lean package pinned to a pushed Logkeeper `main` SHA, not restated.

### 3.3 Laws deliberately not in this boundary

- **L-ER (erasure commutation)**: `e ≤ c → fold (redact E (h.take c)) ≈_Obs fold (h.take c)`. It is needed only if images may be **rewritten** to drop erased material (§2.4). The recommended design makes key destruction wait until a certified image at `c ≥ e` exists **and** the journal floor is above every frame sealed under the destroyed generation. Replay then never crosses a destroyed frame, and recovery needs no omission concept. The rule belongs to the erasure boundary; it is OD-L8 here because it restates SR DUR-2.
- Trim safety (`TrimRule`) is the reclaim boundary's theorem. L7 consumes it.

### 3.4 Lean module structure (new Lake package `verification/RTDB`, toolchain `leanprover/lean4:v4.35.0`)

| Module | Contents | Imports |
| --- | --- | --- |
| `RTDB/Core/History.lean` | `Batch`, `Entry`, `Announce`, `History`, `deliver`, positions | — |
| `RTDB/Core/Fold.lean` | `Machine`, `applyEntry`, `fold`, L1, L2, L2b | History |
| `RTDB/Recovery/Replay.lean` | `Cursor`, `Decision`, `decide`, `step`, `replay`, L3–L6 | Fold |
| `RTDB/Recovery/Image.lean` | `Codec`, `Certified`, `WH`, `DigestInjective`, L3c, codec window | Replay |
| `RTDB/Recovery/Select.lean` | `baseFor`, `rank`, `Candidate`, L7, L9 | Image |
| `RTDB/Recovery/VerifiedCut.lean` | `VerifiedCut`, `install`, sources, L8, `successor_starts_exact` | Select |
| `RTDB/Recovery/Readiness.lean` | `readiness`, `mayAcknowledge`, L11, L12 | Replay |
| `RTDB/Recovery/Durability.lean` | L10 over `RTDB.Log.Port` | VerifiedCut, Log.Port |
| `RTDB/Log/Port.lean` | committed histories that grow within `F`, linearizable head, floor | History |
| `RTDB/Log/Kafka.lean` | port of `TermFence::admit` (term, sequence, void), `committed`, K1–K4, `MessagePosition` packing lemma | Port |
| `RTDB/Log/Logkeeper.lean` | K5 instance (`require logkeeper` pinned to a pushed Logkeeper `main` SHA) | Port |
| `RTDB/Repr/Interface.lean` | `Repr`, `α`, `refines`, L13 statement (the representation boundary fills in its proofs) | Fold |
| `RTDB/Recovery/Oracle.lean` | executable `fold`/`replay`/`install` over JSON traces for the differential tests (reuses `verification/lean/Trace.lean`'s reader) | all |
| `RTDB/Link/Equivalences.lean` | `link_*` theorems against the generated Verus specs (§4.3) | Replay, Select, Readiness, Kafka |

Every module ends with `#print axioms` for each theorem; the runner rejects anything beyond `propext`, `Classical.choice`, `Quot.sound` (the Logkeeper link runner's rule). Lean-side mutation controls are in §5.3.

### 3.5 Existing models: keep, port, retire (this boundary's share)

| Model | Verdict | Target / reason |
| --- | --- | --- |
| `multi/lean/CheckpointReplay.lean` | **Port** (it is L3/L4) | `RTDB.Recovery.Replay`. `snapshotAt`/`activateFromImage` become L11 cases. |
| `multi/lean/FencedTermAdmission.lean` | **Port and extend** (**corrects `00` §7**, F8) | `RTDB.Log.Kafka` |
| `multi/compose/NativeAcknowledgement.lean` | **Port** (agrees with `00` §7) | `RTDB.Recovery.Readiness` (L12) |
| `lean/ReplicaPrefix.lean` (`a_linked_prefix_replays_to_the_same_published_state`) | **Port** as a Kafka-mode instance of L4, then retire | `RTDB.Log.Kafka` |
| `lean/MessagePosition.lean` | **Keep** (one lemma) | `RTDB.Log.Kafka` |
| `lean/CheckpointTableManifest.lean`, `lean/CheckpointCopyEvidence.lean` | **Keep** as image-digest lemmas under `Codec` | `RTDB.Recovery.Image` |
| `lean/CatalogRecovery.lean` (`any_current_suffix_matches_catalog_scan`) | **Move** to the representation boundary as an L13 instance for the trie catalog | `RTDB.Repr` |
| `multi/lean/ReplayClosure.lean`, `lean/CheckpointReplayClosure.lean` | **Move** to the reclaim boundary (`RTDB.Reclaim.Closure`). This boundary imports `ClosureComplete img` as the G8.3 premise. | `RTDB.Reclaim` |
| `multi/lean/CheckpointTrim.lean`, `lean/ReplicaTrimAdmission.lean`, `lean/CheckpointMetadataRetention.lean`, `lean/RepairAnchorRetention.lean` | **Move** to the reclaim boundary; `TrimRule` is exported to L7 | `RTDB.Reclaim` |
| `lean/PublishedCheckpoint.lean`, `lean/ReceiptedCheckpointStartup.lean`, `lean/CheckpointDiscovery.lean` | **Retire** after OD-L2 (listing discovery and monotone published anchors are replaced by L7) | — |
| `multi/lean/RecoveryWinner.lean`, `multi/lean/RepairPrefix.lean` | **Discard** (Logkeeper's laws; the writer-driven journal has no RTDB winner selection, MW §4.8) | LK |
| `multi/compose/SurvivorCheckpoint.lean` | **Discard** (selected origins and inherited events are the owned surface, row 7; the rest is L8) | — |
| `lean/PrivateReplay.lean`, `lean/StagedPrefix.lean`, `lean/SystemTime.lean` | Not this boundary (G10, G2, G1.4) | other boundaries |
| `tla/Kernel.tla` | **Keep** as the seed of `RTDB.tla` (DEC-15). This boundary adds `Announce`, `Adopt`, `Trim`, `RecoverFromBase`, `InstallVerifiedCut` and invariants `AckHasDurableBatch` (kept), `RecoveredIsFold`, `ReadyIsExact`, plus `EventuallyReady` under fairness. | `RTDB.tla` |
| `tla/RecoveryReplay.tla` | **Keep** as a bounded refinement of `RTDB.tla` (agrees with `00`) until L7 lands, then retire with listing | — |
| `tla/{Checkpoint,InstalledCheckpoint,RecoveryDiscovery,PreparedReplay,ReplaySourceHandoff,PositionNamedRecovery}.tla` | **Retire.** `Checkpoint`/`InstalledCheckpoint` invariants become `RTDB.tla` invariants. `RecoveryDiscovery` and `PreparedReplay` model listing and prepared-restore mechanisms that are deleted or turned into shell. `PositionNamedRecovery`'s witness is tied transactions, which OD-4 makes impossible. | `RTDB.tla` |
| `multi/tla/RTDBRecovery*.tla`, `RTDBSetupReplay`, `RTDBReplayResolver` | **Retire.** Quorum behaviour is LK's; the RTDB part is L8 and L10 in `RTDB.tla`. | LK, `RTDB.tla` |
| HyperLTL `CheckpointRecovery*.hltl/.smv` | **Retire.** The hyperproperty "same stable head ⇒ same candidate" is `fold_congr` plus L7 determinism. | Lean |
| mCRL2 `CheckpointDiscovery.mcrl2` | **Retire** (listing discovery deleted) | — |
| `verification/recovery_trace.py` | **Restate** as the trace validator for `RTDB.tla`'s recovery and trim actions (`Announce`, `Trim`, `Hold`). Keep its checks: monotone checkpoint, trim below a covering manifest, floor ≤ authorized + 1. | RR R9 "one composed model" |

---

## 4. Rust shape, Verus laws, Verus-to-Lean link

### 4.1 Verified kernel versus shell

| Function | File (target) | Verus area | Today |
| --- | --- | --- | --- |
| `decide`, `step`, `Cursor`, `DigestWindow` | `rust/crates/fold/src/cursor.rs` (new) | `fold` (new) | `db/src/journal/replay_order.rs` `admits_entry`, `after_page`; `replication/src/applied_prefix.rs` |
| `capture` | `rust/crates/fold/src/cursor.rs` | `fold` | implicit in `writer_checkpoint.rs`, `blocks.rs` |
| `base_for` | `rust/crates/fold/src/base.rs` (new) | `fold` | `replay_order.rs` `admits_checkpoint`; `checkpoint_discovery.rs` `accepts_published_checkpoint`; `db/src/replay.rs` `BaseSearch` |
| `rank` | `rust/crates/fold/src/select.rs` (new) | `fold` | `db/src/multi/backup/salvage.rs:317` `select_backup` |
| `plan_install` | `rust/crates/fold/src/install.rs` (new) | `fold` | `catalog_cut.rs` `completes_snapshot_replay`; `repair_decision.rs` `exclusive_replay_end` |
| `readiness` | `rust/crates/fold/src/ready.rs` (new) | `fold` | `recovery_promotion.rs` `may_promote`, `publish_installed_prefix`, `writer_activation`; `catalog_cut.rs` `completed_prefix` |
| `may_acknowledge` | `rust/crates/fold/src/ack.rs` (new) | `fold` | Verus `native_acknowledgement`, `readback_identity` |
| `TermFence::admit`, `classify_sequence`, `claim_term` | moved to `rust/crates/fold/src/kafka.rs` | `replica_admission` (re-pointed) | `replication/src/admission_step.rs` |
| `Machine` impls | `tx` (`TransactState`), `index`/`replication` (live index) | **not verified by Verus**; covered by D1–D4 and the fold digest (OD-L6) | — |
| Codecs (`checkpoint_v`, `restore_v`) | `format`, `replication/src/blocks.rs`, `db/src/multi/{writer_checkpoint,sql_checkpoint}.rs` | `certified_checkpoint`, `framing_decoders` (kept) for digest binding and decoding limits | — |
| Shell: page reading, image fetch, upload, announce, readiness publication | `replication/src/driver.rs`, `db/src/replay.rs`, `db/src/multi/backup/*` **[Codex]**, `server/src/multi/activation/recovery.rs` **[Codex]**, `node/**` **[Codex]** | trace validation against `RTDB.tla` | — |

**Thinness target.** The shell never branches on positions, epochs or digests except through a kernel call. Verus checks the kernel. The shell is checked by trace validation (`RTDB.tla`), the grep gate (step 5) and the native replays (§5.1).

### 4.2 Verus laws (`verification/verus/fold/laws.rs`; `area.json` with controls)

- `decide_apply_iff_next` (`Apply ⇔ at == cut + 1`), `decide_skip_iff_seen_equal`, `decide_regressed_otherwise_below`, `decide_gap_above`.
- `step_advances_exactly_on_apply` (`cut' == cut + 1`, and `Machine::apply` is called exactly once, with `at`), `step_skip_preserves`, `step_announce_preserves_state` (L2), `step_errors_consume` (by-value signature; no cursor is returned on `Err`).
- `window_unknown_is_regressed` (below the window, `seen = None`, gives `Regressed`, never `Skip`).
- `capture_at_cursor` (`capture(c).through == c.cut`; the only constructor of `Capture`, so WH reduces to "the announcer captured from its own cursor").
- `base_for_exact`, `base_for_first`, `base_for_none_iff`.
- `rank_sorted_desc`, `rank_filters` (`verified && cut >= floor`), `rank_conflict_iff`.
- `plan_install_contiguous` (`first == base_through + 1 && last == cut && base_through <= cut`).
- `readiness_writable_iff`, `readiness_readable_iff`.
- `may_acknowledge_iff`.
- Kafka: the existing `replica_admission` laws plus `admit_sequence_gap_voids` and `admit_claim_opens_term`.

### 4.3 Verus-to-Lean link (port Logkeeper's `verification/link/` to RTDB `verification/link/`)

Same mechanism as Logkeeper: `specs.json` names the Rust spec functions; the generator emits `RTDB.Generated.Verus`; `Equivalences.lean` proves one `link_<name>` per spec; the runner audits axioms; each link has one control per side.

| Rust spec | Lean definition | Link theorem |
| --- | --- | --- |
| `fold::cursor::decide` | `RTDB.Recovery.Replay.decide` | `link_decide` |
| `fold::cursor::step` (decision projection: `(cut, seen, at, digest) ↦ (cut', outcome)`) | `RTDB.Recovery.Replay.stepCut` | `link_step_cut` |
| `fold::base::base_for` | `RTDB.Recovery.Select.baseFor` (over the retained suffix as a list of `(position, through)`) | `link_base_for` |
| `fold::select::rank` | `RTDB.Recovery.Select.rank` | `link_rank` |
| `fold::install::plan_install` | `RTDB.Recovery.VerifiedCut.planOk` | `link_plan_install` |
| `fold::ready::readiness` | `RTDB.Recovery.Readiness.readiness` | `link_readiness` |
| `fold::ack::may_acknowledge` | `RTDB.Recovery.Readiness.mayAcknowledge` | `link_may_acknowledge` |
| `fold::kafka::TermFence::admit` (as a pure function of fence and record) | `RTDB.Log.Kafka.admit` | `link_admit` |
| `fold::kafka::classify_sequence` | `RTDB.Log.Kafka.classifySequence` | `link_classify_sequence` |

The generic parts (`Machine`, `fold`, L3, L8) stay in Lean only. The Rust side is linked through the first-order decision functions, and Verus proves that `step` follows `decide` and calls `apply` exactly on `Apply`. That is the whole bridge, and every function on it is first-order, which is the subset Logkeeper's generator already handles.

---

## 5. Evidence besides proofs

### 5.1 Native replays (crash injection; crate-scoped tests only)

One deterministic harness per mode, each driving the real shell over a simulated log (default mode: `storage` in-memory log; Multi: the existing `db/src/multi/tests/dst` harness **[Codex]**). It crashes at each of: after append before read-back; after read-back before apply; after apply before acknowledgement; during image build; after upload before `Announce`; after `Announce` before trim; after trim; during restore; mid-suffix; during `rank` (one candidate unreadable). After each crash it recovers on an empty cache.

The oracle is a client ledger of acknowledgements plus `RTDB.Recovery.Oracle` (Lean `#eval` over the emitted trace). Pass condition: `recovered == fold(H[..h])`, every acknowledged position ≤ `h`, and readiness never reported before the exact cut. The increment workload of REC S2 exposes double application.

### 5.2 Differential tests

- **D1 Lean versus Rust kernel**: 4,096 generated delivery traces (overlaps, gaps, regressions, announcements, foreign entries) run through `rtdb-fold::step` and `RTDB.Recovery.Oracle`. Outcomes and cuts must match. The PRG W4 4,096-observation comparison is the template.
- **D2 cross-node**: leader, follower and cold reader over the same `H`, plus a node recovered from each retained image. `α` states (or fold digests) must be equal at every announced cut.
- **D3 cross-codec**: images written by every supported codec version restore under the current binary to the same `α` state (OD-L7).
- **D4 receipts survive**: a keyed retry after recovery from each image returns the original outcome (G10.5).
- **D5 cross-mode** (after OD-L1): the same batch sequence through default mode and Multi gives equal fold digests at equal cuts.

### 5.3 Negative controls (each mutation must fail the named law; Verus, Lean and native replay where applicable)

| Mutation | Fails |
| --- | --- |
| `decide` accepts `at > cut + 1` | L5, D1, native replay (lost record) |
| `decide` skips an overlap without a digest check, or treats below-window as `Skip` | L6, `window_unknown_is_regressed`, D1 |
| `step` applies an `Announce` to logical state (for example clears receipts) | L2, D4 |
| `base_for` picks the newest announcement instead of `through == floor - 1` | L7, native replay (suffix gap) |
| `rank` sorts ascending, ignores the lineage floor, or ignores `agrees_with_highest` | L9 |
| `plan_install` starts the suffix at `base_through` (double apply) or `base_through + 2` (skip) | L8, REC S2 increment test |
| `readiness` reports writable before `confirmed`, or at `cut < sealed_head` | L11 (as Verus `recovered_writer_activation` controls do today) |
| Acknowledge on enqueue or before apply | L12, `Kernel.tla` `early_ack` |
| `restore` takes `now` and stamps state | A-det lint (step 7) and D2 |
| Kafka `admit` accepts a stale term, or drops the void on a sequence gap | K2, K3 (existing `replica_admission` controls `ignore_sequence_gap`, plus new ones) |
| Checkpoint codec drops the receipt table | D4, codec law |
| Announce before the durable upload | `RTDB.tla` `RecoveredIsFold` (missing closure), native replay |
| Lean side: `fold` skips aborted batches entirely (drops the outcome); `deliver` off by one | L3, L4 proofs break (Lean mutation runner, as `run.py` does for `Ceiling`/`Compaction`) |

---

## 6. Implementation steps (ordered; one owner per file set; objective gates)

Rules: `cargo test --locked -p <crate> <filter>` only, no workspace builds, no Gradle (AGENTS.md "Fast iteration mode"). Lean and Verus runs are per package and per area. **[Codex]** marks steps in the `codex/funded-recovery-hosted-integration` lane (`server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement). Those steps are proposals to that lane, to be scheduled after its current work lands.

| # | Step | Files (owner) | Gate | Codex? |
| --- | --- | --- | --- | --- |
| 1 | Lean core and recovery: `RTDB.Core.{History,Fold}`, `RTDB.Recovery.{Replay,Image,Select,VerifiedCut,Readiness}` with L1–L9, L11, L12; port CR and NativeAcknowledgement | `verification/RTDB/**` (new package) | `lake build` green; axiom audit (`propext`, `Classical.choice`, `Quot.sound` only); the §5.3 Lean mutations each break a named theorem | No |
| 2 | Lean logs: `RTDB.Log.{Port,Kafka,Logkeeper}`, K1–K5, L10; port and extend FencedTermAdmission, ReplicaPrefix, MessagePosition; `require logkeeper` pinned to a pushed Logkeeper `main` SHA | `verification/RTDB/RTDB/Log/**` | `lake build`; axiom audit; K2/K3 controls | No |
| 3 | Link tool: port Logkeeper `verification/link/` (generator, `Bridge.lean`, `mappings.py`, `run.py`); first link the **existing** scalar specs (`admits_entry`, `classify_sequence`, `accepts_published_checkpoint`, `may_promote`, `publish_installed_prefix`) to the step 1–2 definitions | `verification/link/**` (new) | `python3 verification/link/run.py` passes; one control per side fails | No; it reads `db/src/journal/replay_order.rs` (outside `db/src/multi`), with no edits |
| 4 | Kernel crate `rtdb-fold` with §2.2 signatures; move `TermFence` into `fold::kafka` (re-export from `replication` for now); Verus area `fold` with §4.2 laws and §5.3 controls; links of §4.3 | `rust/crates/fold/**` (new), `verification/verus/fold/**` (new), `verification/link/specs.json`, `rust/crates/replication/src/admission_step.rs` (becomes a re-export) | `cargo test --locked -p rtdb-fold`; Verus `fold` area meets `min_verified_functions`, every control fails as expected; `cargo test --locked -p rtdb-replication admission`; link run green; D1 passes | No |
| 5 | Default-mode adoption of the cursor: the replica apply path calls `rtdb_fold::step`; readiness and acknowledgement use `readiness`/`may_acknowledge`; grep gate forbids `admits_entry`, `completes_snapshot_replay`, `completed_prefix`, `may_promote`, `publish_installed_prefix` outside `rtdb-fold` | `rust/crates/replication/src/{driver.rs,recovery_promotion.rs,catalog_cut.rs,readback_identity.rs}` | `cargo test --locked -p rtdb-replication driver_trace` plus the new native-replay tests (§5.1, default mode); grep gate script `verification/fold/shell_gate.sh` | No |
| 6 | **OD-L2, OD-L3**: announce-after-durable in default mode; `base_for` from the log; engine-driven trim through `SharedLog::trim(through)` (Kafka `DeleteRecords`, local log truncate) under the trim rule; refuse finite topic retention. Delete `PendingBlock` hand-over, deferred boundaries, `AppliedPrefix`, historical upload repair, `latest_stored_block` listing. | `rust/crates/replication/src/{blocks.rs,state.rs,driver.rs,repair.rs,checkpoint_discovery.rs,applied_prefix.rs,replay_floor.rs}`, `rust/crates/storage/src/log/{mod.rs,local.rs,memory.rs}`, `rust/crates/kafka/src/lib.rs`, `rust/crates/format` (replica record kinds), `dev/doc/db.allium` (spec update in the same commit) | `cargo test --locked -p rtdb-replication` filters `checkpoint`, `recover`, `driver_trace`; `-p rtdb-storage log`; `-p rtdb-kafka` (unit only); native replay crash points "after upload before Announce" and "after Announce before trim" recover exactly | No |
| 7 | Restore purity: drop `now` from `BlockStore::recover`/`restore` and `TrieCatalog::load` (with OD-7); add a `clippy.toml` `disallowed-methods` lint (`SystemTime::now`, `Utc::now`, `rand::*`) for `rtdb-fold` and the `Machine` impl modules | `rust/crates/replication/src/blocks.rs`, `rust/crates/index/src/trie_catalog.rs`, `rust/crates/fold/clippy.toml` | `cargo test --locked -p rtdb-index trie_catalog`; `cargo clippy --locked -p rtdb-fold`; D2 | No |
| 8 | **OD-L4, OD-L5**: replica records carry `prev` chain digest; `decide`'s `seen` is fed from it; Kafka misconfiguration (`min.insync < 2`, unclean election, RF below the declared bound) refuses to open unless the database explicitly declares a weaker `F(default)`, which is reported to clients | `rust/crates/format` (envelope), `rust/crates/fold/src/kafka.rs`, `rust/crates/replication/src/driver.rs`, `rust/crates/kafka/src/lib.rs` | `cargo test --locked -p rtdb-fold kafka`; a test that rewrites an applied offset raises `rtdb/journal-regressed`; `-p rtdb-kafka` config refusal unit test | No |
| 9 | **[Codex]** Multi adoption: split `db::replay::Committed::apply` into `rtdb_fold::step` (guards) + `TransactState` (`Machine`) + product folds for hold, lease and keys; `select_backup` becomes `rank` plus a shell; `VerifiedBackup`/`SalvagedBackup`/`PortableBackup` produce `VerifiedCut`; activation recovery installs via `install` | `rust/crates/db/src/replay.rs`, `rust/crates/db/src/journal/replay_order.rs`, `rust/crates/db/src/multi/backup/**`, `rust/crates/db/src/multi/backup.rs`, `rust/crates/server/src/multi/activation/recovery.rs` | `cargo test --locked -p rtdb-db` filters `salvage`, `prepared_history`, `checkpoint_handoff`, `protected_replay`; Multi native replays (§5.1); link run green; `hosted_checkpoint_replay` Verus area re-pointed to `fold` | **Yes** |
| 10 | **[Codex]** default restore and local repair as `VerifiedCut::of_backup`; node startup readiness via `readiness` | `rust/crates/node/src/node/default_restore.rs`, `rust/crates/node/src/database.rs`, `rust/crates/replication/src/{checkpoint_admin.rs,repair.rs}` | `cargo test --locked -p rtdb-node default_restore`; `-p rtdb-replication repair` | **Yes** (node); the replication files are not |
| 11 | **OD-L6**: fold digest. `Machine::apply` maintains an incremental multiset hash of logical events (LtHash-style, removal on ERASE); `Announce.fold` carries it; followers compare at each `Announce` and fail closed on mismatch | `rust/crates/tx/src/transact.rs` (`TransactState`), `rust/crates/index` (live index), `rust/crates/fold` (comparison in `step`), `rust/crates/format` | `cargo test --locked -p rtdb-fold digest`; control: a deliberately nondeterministic `apply` (iteration order of a `HashMap`) makes the follower stop; D2, D5 | Partly: the Multi `TransactState` call site sits in `db/src/replay.rs` **[Codex]** |
| 12 | `RTDB.tla` recovery actions (from `Kernel.tla`) and trace validation (`recovery_trace.py` restated); retire the models listed in §3.5 | `verification/tla/RTDB.tla` (new), `verification/tla/*.cfg`, `verification/recovery_trace.py`, deletions under `verification/{lean,multi,tla,hyperltl,mcrl2}` | TLC safety configs green; every §5.3 control that has a TLA analogue yields a counterexample; `run.py` inventory updated; no retired file is still imported | Partly: deleting `verification/multi/**` files the Codex lane cites needs that lane's agreement |

Ordering: 1 → 2 → 3 → 4 → 5 → (7, 8) → 6 → 11; 9 and 10 after 4, scheduled with the Codex lane; 12 can start after 1.

---

## 7. Owner decisions

Each item changes an existing guarantee, owner decision, spec or contract. Recommendations argue from the strongest guarantee (method rule).

**OD-L1. One logical `Apply` for both modes** (changes MW §0 "The default Kafka/XTDB mode … untouched" in scope; F1).
(a) Keep separate folds (live index; `TransactState` in Multi and in default native serving; ordered index), each proved separately against `Fold`.
(b) One `Machine` whose state is the logical bitemporal state plus receipts. `BranchIndex`, the ordered index and search runs become derived representations under `α` (with OD-18).
**Recommend (b).** G4 "either mode" then becomes one theorem plus one fold digest. With (a), G4 needs N refinement proofs and N differential suites, and D5 is impossible. **[Codex]** for the Multi call sites.

**OD-L2. Announce-after-durable is the only checkpoint protocol** (changes `db.allium`'s block-boundary and block-upload message flow, TOUR "Leader election and handover" pending-block hand-over, RRD; F3).
(a) Keep the boundary-first protocol in default mode.
(b) Capture at the cursor, build off a persistent snapshot, upload and read back, then append `Announce { through, image, codec, closure, fold }`. Followers adopt by an `α`-preserving swap.
**Recommend (b).** It deletes the out-of-order apply, the pending-block hand-over and the historical upload repair. It makes G8.3 ("never start from an incomplete base") a property of the protocol rather than of repair code. Determinism is kept, because `through` fixes which rows the image covers on every node. Replica format compatibility is not a constraint (SR).

**OD-L3. Default-mode trim is an engine operation** (changes the replica topic contract, CAT LOG03; F4, F5).
(a) Kafka time or size retention, with object-store listing for the base.
(b) Infinite topic retention, required at open; the writer trims with `DeleteRecords` only under the trim rule (G6.3), so the base is always found by `base_for`.
**Recommend (b).** Under (a), G6.3 and G8 hold only if the operator chose retention well, and a too-short retention loses the replay suffix silently. That is a G9 violation.

**OD-L4. Default-mode fault model is enforced, not warned** (changes today's warnings in `kafka/src/lib.rs`; F5).
(a) Warn, as today.
(b) Refuse to open when `min.insync.replicas < 2`, unclean leader election is enabled, or the replication factor is below the declared bound. A database may explicitly declare a weaker `F(default)` (for example single-broker development); the declaration is readable by clients, like G9's declarations.
**Recommend (b).** With unclean election, Kafka can rewrite acknowledged offsets. That is silent loss beyond the fault model, which G9 forbids. RTDB runs as critical infrastructure.

**OD-L5. Default-mode regression detection by a chain digest** (adds a field to replica records; serves G1.3 in default mode).
(a) None (today: the term fence cannot see a rewritten offset).
(b) Each replica record carries `prev = chain(H[..p-1])`; `decide` and catch-up check it; a mismatch raises `rtdb/journal-regressed`.
**Recommend (b).** It is the default-mode counterpart of MW §4.8 "Detection" and costs one digest per record. It is not third-party verifiability (OD-17 keeps G18 Multi-only).

**OD-L6. Fold digest in every announcement, checked by followers** (new runtime check; turns the unverified part of G4 into a fail-closed invariant).
(a) No runtime check; rely on D1–D5.
(b) An incremental multiset hash of logical state in `Announce.fold`; every follower and every restore compares it.
(c) (b), but sampled (every k-th announcement).
**Recommend (b).** `Apply` over the full indexer is the one component neither Verus nor Lean covers end to end. (b) makes any divergence between nodes a typed refusal (G13), not a wrong answer. Measure its cost in qualification. If the cost is unacceptable, fall back to (c), never to (a).

**OD-L7. Supported image codec window** (fixes G8.2's "every supported codec version"; replaces CAT COMPAT02's open wording).
(a) Every codec ever written.
(b) The current and the previous release, plus an offline `re-checkpoint` that restores under the old codec and writes the new one, verified by the fold digest.
**Recommend (b).** It is a finite, testable set (D3), and hard cutover (MW §0) means no older production images exist.

**OD-L8. DUR-2 is restated as L8 plus a recovery-floor rule for erasure** (changes SR DUR-2 and FV DUR-2's "authenticated omission" and "custody-certified shadow" clauses; coordinates with the erasure boundary).
(a) Keep omissions and shadows as recovery concepts.
(b) DUR-2 becomes "every selectable recovery path is a `VerifiedCut`" (L8). Shadows are erased winners inside `Fold`. Omissions go with row 7. Key destruction waits for a certified image at a cut at or above the erasure and a journal floor above every frame sealed under the destroyed generation, so replay never crosses destroyed material.
**Recommend (b).** It removes the only recovery path that needs erasure-specific reasoning (L-ER), and G12 still holds, because the old images and frames become unreadable exactly when keys are destroyed.

**OD-L9. G3's recovery clause names the incarnation** (wording change to the H5 hypothesis and G3.1).
State: "within `F(mode)`, every history any node serves or recovers **for the same incarnation**". A G9 successor reports `unknown` for acknowledgements above `s` (already G9.3).
**Recommend: confirm.** It is what L10 proves, and it is consistent with G9.

---

## 8. Conflicts with the repository and with `00-guarantees.md` found here

- **`00` §7** says to discard `multi/lean/FencedTermAdmission.lean` with Logkeeper-owned laws. It models RTDB's default-mode `TermFence` (`verification/verus/replica_admission/README.md`). It must be ported (F8).
- **MW §4.3 C2** ("`B(F)` is a function of the committed history alone") is true in Multi but not in default mode, which lists the object store (`blocks.rs:271`). OD-L2 and OD-L3 make it true in both modes.
- **TOUR "Determinism"** (line 112: byte-identical compaction) and RRD ("Partial retries use the boundary log timestamp … so immutable publication does not depend on retry wall time") treat byte identity as a mechanism. This draft needs only `α` equality (DEC-20). Restore still reads `now` (F2), which contradicts A-det until OD-7 lands.
- **REC "Proof status" S2** says "Lean proves checkpoint-plus-suffix replay equals full replay for a complete ordered history". True (CR), but only for an abstract `applyEvent` with no codec, no positions and no overlap or regression handling. L3c, L4–L6 and L8 close those gaps.
- **G4's "either mode, one implementation"** does not hold today (F1). It holds after OD-L1.
- **Kafka durability**: `kafka/src/lib.rs` auto-creates single-replica topics and only warns on `min.insync`/unclean election, while `00` §1 assumes "the configured Kafka replication bound". OD-L4 makes the configured bound a checked fact.
- **`origin/main` drift**: `4a06298adb` (one commit after `79843c049f`) touches only `tx/src/transact/address_close*`; no claim here changes.

---

## 9. Map to the Codex lane

| Step | Touches Codex territory? |
| --- | --- |
| 1, 2, 3, 4, 5, 7, 8, 12 (Lean, link, kernel crate, default-mode replication/storage/kafka/index/format) | No (step 3 only reads `db/src/journal/replay_order.rs`; step 12's deletion of `verification/multi/**` needs the lane's agreement) |
| 6 (default-mode checkpoint protocol and trim) | No |
| 9 (Multi replay split, salvage/backup as `VerifiedCut`, activation recovery install) | **Yes**: `db/src/replay.rs`, `db/src/multi/backup/**`, `server/src/multi/activation/recovery.rs` |
| 10 (default restore and node readiness) | **Yes** for `node/**`; no for `replication/src/{checkpoint_admin,repair}.rs` |
| 11 (fold digest) | Partly: the Multi call site in `db/src/replay.rs` |
