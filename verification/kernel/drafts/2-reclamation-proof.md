# Boundary 2: the reclamation kernel (reachability-based GC), proof-first draft

2026-12-02. This draft uses the proof-first lens.
RTDB snapshot: `79843c049f`, the pin that `00-guarantees.md` uses. It was read only with `git show`, `git ls-tree`, `git grep` and `git log`.
Nothing was built or run.
**Drift:** `origin/main` has since moved to `4a06298adb`, one commit ahead ("drive closure scans from the Multi writer").
That commit touches `db/src/multi/pipeline.rs`, `node/src/multi_serving.rs`, `tx/src/transact/address_close*` and `index/src/branches/store/closure_fence.rs`.
It changes no file cited below.

Inputs:
- `/Users/sachaichbiah/code/rtdb-kernel-design/00-guarantees.md`, cited as **G-n**, **OD-n**, **DEC-n** and "row n" of its §6 table.
- Logkeeper's `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/00-guarantees.md`, cited as **LK G-n**. LK `2-takeover.md` now exists. It covers tenure and fencing only and is not needed here, apart from the fact that LK keeps no holds (LK row 26: "Holds are RTDB records").

Abbreviations follow step 0: **SR** = `dev/doc/structural-redesign.adoc`, **PRG** = `verification/PROGRAMME.md`.

---

## 0. The answer in one paragraph

The hypothesis is **mostly confirmed, with two corrections**.

**What holds.** Holds, pins, recovery holds, checkpoint protection, the residence ledger, deletion grants, GC-1, GC-2, LIVE-2, journal trim (T1, T2) and pack or group "last member" rules are all one relation, *reachability from live roots*, decided at one linearization point.

**Two mechanisms are not reachability:**
- **The XTDB garbage window** is a time-based *guess* at reachability. Lean already proves that no timing-only rule can be both safe and live (`ReaderReclamationMinimality.timing_only_cannot_guarantee_safety_and_progress`), so the window is deleted.
- **Leases** set *root lifetime*, not reachability. They decide *when* `release` happens. Their one useful job is to classify a missing object as a definite refusal, and an exact ledger lookup can do that with no clock.

**The hypothesis needed a third law.** A reclaimed name must never be referenced again.
This law fails today:
- Content-addressed directory pages are deduplicated on `put` (`storage/src/cow_pages.rs`), so an unpublished build can re-reference a page while the collector deletes it.
- Deterministic positional names need a per-store "close admission" step (`ObjectStore::close_classic_trie_admission`).

The kernel therefore makes every physical name fresh: (producer incarnation, sequence).

**The performance objection.** On 2026-11-26 per-read registration was dropped because it put a ledger write on every commit (commit `4a60e15f8a`).
The kernel answers this with *epoch-style process roots*:
- Each process keeps its read roots in memory.
- It publishes only a monotone per-process low cut to the ledger, off the commit path.
- The collector's horizon becomes "the minimum live root cut" instead of "24 h ago".

Because system time is strictly increasing (G1.4), the existing trie-catalog comparison `superseded_at ≤ as_of` then becomes *exactly* "unreachable". This is proved below as R6.

---

## 1. Guarantees delivered and assumptions

### 1.1 Delivered

| G | Clause this boundary delivers | How |
| --- | --- | --- |
| **G6.1** | No log record, object or key slot reachable from a live obligation is deleted. Deletion affects exactly the named identity, and a deleted identity is never recreated. | R1 (safety), R3 (no resurrection), R4 (exactness) |
| **G6.1** (lifetime) | A read that outlives `L`, or whose process was declared dead, fails with `rtdb/basis-retired` and never with a missing object. | R9 (exact classification) |
| **G6.2** | Physical reclamation never removes logically readable history. A retention-floor advance or ERASE is a recorded `release` of the roots it ends. | R1 plus the rule that only an operation in `H_d` (or an explicit root release) ends a root that keeps logical history readable |
| **G6.3** | Journal trim never passes a durable, readable checkpoint. | R7 (trim is reclaim over positions) |
| **G7** | Unreachable storage is eventually reclaimed, and a stuck root retains only what it reaches. | R5 (exact enabledness), R11 (locality); TLC liveness on `RTDB.tla` |
| Contributions | **G5.4**: an exact token refuses rather than substitutes when its manifest root is gone. **G8.2/8.3**: recovery roots keep the checkpoint closure plus suffix present. **G9**: a successor incarnation holds a Fork root on shared bytes. **G11.2**: erasure revokes earlier views after `D` with reason `erased-under-view`. **G12**: old ciphertext and key slots are names, so G7 removes them. **G13**: every reclamation refusal is definite. **G15/G19**: one ledger per database, so roots in one database never retain another's names. **G20**: bounded footprint. **G22**: legal holds are `Hold` roots; the policy itself is Bijection's (OD-14). | Interfaces only |

The owning layer is the **engine kernel**.
The pure kernel goes in a new sans-IO module `rust/crates/storage/src/reclaim/`.
The collector shell goes in `rust/crates/maintenance`.
Ledger adapters go in `storage` (default mode) and in the Multi directory (**Codex lane**).
Legal-hold *policy* (G22) and custody placement (row 8) stay out.

### 1.2 Assumptions (step-0 ids)

- **A-obj.**
  - `put` is create-once.
  - `delete(n)` removes exactly `n`.
  - Listings can be stale or incomplete.
  - The one conditional write is the ledger's CAS.
- **A-node.** Collectors, readers and producers crash, pause and run stale.
- **A-log.** Needed only for roots recorded in `H_d` (Multi `Hold`/`Unhold`, retention-floor operations).
- **A-sync.** Needed only for G7.
- **A-clock(ε).** Used **only** to *trigger* `release` (`L`, hold expiry, membership expiry). No safety law takes a clock argument. A late release delays reclamation (liveness), and an early one becomes a definite refusal (R9). It never causes a missing object.
- **G1.4** (strict system time) is a **premise of R6**. This is one more reason to resolve the SR Coordinates "may tie" conflict in favour of strict (§9, item 6).

---

## 2. The minimal kernel

### 2.1 State (one ledger per database incarnation `d`)

```
Name      = { producer : ProducerId, seq : Nat }      -- fresh by construction (§2.3)
          | Pos  Nat                                  -- journal position (trim = reclaim)
RootId    = opaque 128-bit
Kind      = Read | Inflight | Recovery | Fork | Hold | Head | Process
Target    = Names (Finset Name)                       -- exact closure seed
          | Range { lo : Cut }                        -- every manifest at a cut ≥ lo, through head
          | Point { c : Cut }                         -- exactly the manifest at c
Root      = { kind : Kind, target : Target, reason? : ReleaseReason }

Ledger = {
  ver       : Nat                                     -- bumped by every mutation (CAS identity)
  head      : Cut
  alloc     : Name → Option (Finset Name)             -- allocated names and their immutable edges
  roots     : RootId ⇀ Root                           -- live roots
  producers : ProducerId ⇀ { lastSeq : Nat, live : Bool }
  condemned : Finset Name                             -- deletion granted; never re-referenced
  gone      : Finset Name                             -- provider confirmed delete or conclusive absence
  ended     : RootId ⇀ ReleaseReason                  -- bounded tombstones for classification (R9)
}
```

`reach(s) : Set Name` is the least set that contains the seeds of every live root and is closed under `alloc`-edges.
A `Range lo` seed is `{ manifest(c) | lo ≤ c ≤ head }` plus `{ Pos p | p > lo }`; a `Point c` seed is `{manifest(c)}` plus `{ Pos p | p > c }`.
Allocated but unpublished names of a **live** producer are seeds of that producer's `Inflight` root, which is implicit and created by `alloc`.

That is the whole state.
Everything below is either a root kind, a release reason, or a way of computing `reach` in the shell.

### 2.2 Primitives (pure, total, sans-IO)

```rust
// storage/src/reclaim/decide.rs: every function is pure; IO lives in the shell.
pub fn alloc(s: &Ledger, p: ProducerId, edges: EdgeSet) -> Result<(Ledger, Name), Refusal>;
    // p live; name = (p, lastSeq+1); edges ⊆ reach(s) ∪ pending(p). Adds name to p's Inflight root.
pub fn retain(s: &Ledger, id: RootId, kind: Kind, target: Target, from: RootId) -> Result<Ledger, Refusal>;
    // `from` live, seeds(target) ⊆ reachFrom(s, from). Refusal::BasisRetired otherwise. No other way to create a root.
pub fn publish(s: &Ledger, manifest: Name, cut: Cut) -> Result<Ledger, Refusal>;
    // Head := Point(cut); manifest ∈ alloc; cut > head. The new manifest leaves p's Inflight seed.
pub fn release(s: &Ledger, id: RootId, why: ReleaseReason) -> Ledger;
    // Removes the root; records `ended[id] = why`. Idempotent.
pub fn condemn(s: &Ledger, at: Version, names: &[Name], closure: &Closure) -> Result<(Ledger, Vec<Condemned>), Refusal>;
    // s.ver == at (CAS); `closure` ⊇ reach(s) (checked: closure.version == at);
    // every n ∈ names has n ∈ alloc, n ∉ condemned, n ∉ closure. Returns capabilities.
pub fn settle(s: &Ledger, grant: Condemned, outcome: Deleted | ConclusivelyAbsent) -> Ledger;
    // Moves the name from condemned to gone. The only way a name reaches `gone`.
pub fn end_producer(s: &Ledger, p: ProducerId, why: ReleaseReason) -> Ledger;
    // Releases p's Inflight and Process roots; its unpublished names become candidates.
pub fn trim_bound(s: &Ledger) -> Pos;               // max t with ∀p ≤ t, Pos p ∉ reach(s)
pub fn classify_missing(s: &Ledger, root: RootId) -> Refusal;  // R9

// storage/src/reclaim/roots.rs: per-process, in memory, never touches storage.
pub struct RootTable { live: BTreeMap<LocalId, Cut>, published_lo: Cut, pending_lo: Option<Cut> }
pub fn admit(t: &RootTable, c: Cut) -> Result<(RootTable, LocalId), NeedsLedgerRetain>; // c ≥ max(published_lo, pending_lo)
pub fn drop_local(t: &RootTable, id: LocalId) -> RootTable;
pub fn propose_lo(t: &RootTable, head: Cut) -> Cut;          // min(live ∪ {head}); ≤ every live cut
pub fn adopt_lo(t: &RootTable, acked: Cut) -> RootTable;     // after ledger ack of Range lo

// storage/src/reclaim/closure.rs: the shell prefetches edges, the kernel closes over them.
pub fn close(s: &Ledger, edges: &EdgeMap) -> Closure;
    // Breadth-first search with `decreases`. A name whose edges are not in `edges`
    // is treated as reaching its whole declared scope (conservative custody).
pub fn interval_live(life: (Cut, Cut), roots: &[Target]) -> bool;  // R6 arithmetic for trie lifetimes
```

How the root kinds are used:
- A process's local reads are **not** ledger roots. They are covered by its `Process` root `Range { lo: published_lo }`.
- A local admission needs no ledger write when `c ≥ published_lo`. That holds for every fresh read, because `c = head`.
- An exact-token re-admission below `published_lo` must `retain` from a live `Hold`, `Recovery` or `Point` root, or it refuses with `rtdb/basis-retired`. This is G5.4 "refuse, never substitute".
- A process raises its `lo` at most once per collector cycle, never per read or per commit.

`Condemned` has a private constructor inside `reclaim`.
`ObjectStore::delete` and LK `trim` take `Condemned` (or a `TrimGrant` built by `trim_bound`), never a bare key.
This follows AGENTS.md: "making illegal states unrepresentable".

### 2.3 Name freshness (the third law's mechanism)

Every physical object name embeds `(producer incarnation, seq)`.
A producer incarnation is registered in the ledger before it allocates anything.
It is a node-process incarnation, writer epoch or compaction-job incarnation, and is never reused (as LK G7 does for stream ids).

Logical identities move into the catalog record, not the physical key:
- the positional trie key (level, part, block range);
- the CoW page digest;
- artefact ids.

Deduplication across builds happens only through `retain` (reference an existing reachable page), never through a create-once collision.
This deletes three existing mechanisms:
- the `ConflictingObject ⇒ Ok` path in `cow_pages.rs`;
- `close_classic_trie_admission` "so a retired name is never published again" (`object_store.rs`, `gc.allium` line 54);
- the naming-epoch reset fence (SR "Positional names", already partly deleted by increment 3).
See OD-R3.

### 2.4 What each existing mechanism becomes

| Existing mechanism (path) | Reachability? | Becomes | Destination |
| --- | --- | --- | --- |
| XTDB garbage window, `GarbageConfig::garbage_lifetime` (`maintenance/src/gc.rs:19-35`, `garbage_as_of_through`); "Readers register nothing" (`gc.rs`, `index/src/partition.rs:235-237`, `storage/src/remote_catalog.rs:17-20`, `local_catalog.rs` ledger doc, `object_store.rs` `admit_catalog` doc, `gc.allium` 23-29) | **No**: a time-based guess, unsound (gc.rs says a read "may find its files gone") | **Delete.** The horizon becomes `min lo` over live roots (R6). | OD-R1 (= step-0 OD-7) |
| `ReadLease` clocked cutoff and `classify` (`storage/src/read_lease.rs`), `lease_admits` (`lease_decision.rs`), `IoRegion::leased` (`io_region.rs`) | **No**: root lifetime | **Delete from reclamation.** `L` becomes a shell timer that calls `release(id, Lifetime)`. `classify` becomes the clock-free `classify_missing` (R9). Provider cutoffs (hosted journal, sealed plaintext delivery) are G11/G12 key-lifetime bounds and leave this boundary. | `reclaim::classify_missing`; provider cutoffs go to the G12 boundary (P7) |
| `HeldView`, `IoRegion::retaining`/`reading`/`child_holding`, `IoAdmission.lifetimes` (`io_region.rs`) | **Yes**: in-process Read and Inflight roots held by `Arc` | **Merge** into `RootTable`. A `HeldView` carries a `LocalId`. Provider drain = `drop_local` when the last admitted operation finishes (ReaderIO "release_during_io" is the control). | `storage/src/reclaim/roots.rs` + thin `io_region.rs` |
| `admit_catalog` / `admit_writer_catalog` per-store custody (`object_store.rs`) | **Yes**: a per-read root | **Merge.** Local reads use `RootTable.admit`; below-floor reads use `retain`. | kernel |
| Residence ledger, catalog admission floor (`remote_catalog.rs` `CatalogLedger`, `local_catalog.rs` `LocalCatalogLedger`, Lean `CatalogAdmissionFloor`) | **Yes**: the linearization point | **Keep as ledger adapters.** The "floor" is no longer state: it is a derived lemma (the lowest admissible cut is the lowest live `Range`/`Point` seed). | `storage/src/reclaim/ledger/{object,local}.rs`; Multi adapter **[Codex]** |
| Deletion grants, `advance_catalog_floor`, `release_trie_files`, `permits_search_release`, `release_search_run`, `release_entity_directory_page(s)`, `settle_classic_trie`, `classic_trie_retirement_ready` (`object_store.rs`, `remote.rs`, `sealing/mod.rs`, `disk_cache/store.rs`) | **Yes**: GC-2 | **Fold** into `condemn` + `settle`. The provider-version check becomes a shell check of A-obj that a fresh name is never overwritten. | kernel + shell |
| Checkpoint protection `TrieCollection::protected`, `held_*_directories` (`partition.rs:286-299`), `blocks_to_keep`, `block_is_eligible` (`maintenance/src/retention.rs`) | **Yes**: Recovery roots | **Keep as policy.** The `K` newest checkpoints are `Recovery` roots. `block_is_eligible` remains a Verus-verified policy function deciding *which* checkpoints are roots. | `maintenance` |
| Group and pack last-member rules, `finished_groups`, `all_held_members_scheduled` (`gc.rs`, `retention.rs`) | **Yes**: edges member → shared file/pack | **Lemma** of R1 over `alloc` edges. Keep the Verus law as an instance. | kernel lemma |
| Multi journal `Hold{id,from,until}`, T0–T3 (`db/src/multi/hold.rs`) | T2: **yes**. T1: **yes** (recovery root). T0: LK G2. T3: Store adapter root | **Fold.** Holds are `Hold` roots on `Pos ≥ from`. `trim_bound` replaces `blocks` + `trim_refusal`. Expiry is a recorded `Unhold` judged at history time, not at the writer's lower clock bound (OD-R5). | **[Codex]** `db/src/multi/hold.rs` |
| Recovery gate flock `hold_recovery_open` / `try_lock_recovery_deletion` (`local_catalog.rs:202-216`), `IoRegion::reading_recovery` | **Yes**: a Recovery root during startup | **Merge.** Startup takes `retain(Recovery, Point c₀)` before it opens storage. The exclusive flock is kept only as a local adapter's CAS. | `ledger/local.rs` |
| Search tombstone pruning, pending search intents, `head_drained_search_upload`, `search_staging_drained` (`gc.rs`, `object_store.rs`) | **Yes**: Inflight roots of a staging producer | **Fold** into `end_producer` + `condemn`. | kernel |
| Prefix-listing deletes in `collect_table` ("catches artefacts whose records have yet to reach this catalog", `gc.rs`) | **Partly**: safe only because names are owner-scoped | **Restate.** A listed name is a candidate only if its producer has ended, or its owning trie is condemned. | shell |
| Multi reapers and grace (`multi/src/application/disposal.rs` `connect_reaper`; SR "reaper grace … deleted"; `block-gc.allium` 27-44) | Driver: **no**. Grace: **no** | **The reaper becomes the shell collector loop. Grace is deleted.** Disposal = `release` of every root of the incarnation, then G7 plus P7 key destruction. | **[Codex]** |
| Custody: "keeps a publication in custody whenever … an incomplete inventory" (SR GC-2) | **Yes**: an over-approximated edge set | **Lemma R10.** Missing edges = whole scope. Key custody → P7 (G12). Custody placement → Bijection (row 8, OD-13). | kernel / G12 / Bijection |
| `RenewedResidenceHold`, `CollectorTurnover` first sightings, `reuse_observation`/`restart_window` (TLA) | **No**: time | **Delete** with the timers. Their mutations survive as negative controls (§5). | — |
| Erasure floor in `LocalCatalogLedger` ("only an erasure installs the ledger's floor", `gc.allium` 55-56); default-erasure grant = garbage lifetime (`node/src/database.rs:687-691`) | Release trigger | **Restate.** At `e + D`, `release(id, ErasedUnderView)` for every root whose cut is `< e`. `D` comes from G11 (OD-16), not from `garbage_lifetime`. | kernel + **[Codex: node]** |

GC-1, GC-2 and LIVE-2 map as follows:
- **GC-1** is R1 + R7 + R8.
- **GC-2** is `condemn`'s precondition + R3 + "only `reclaim` constructs `Condemned`".
- **LIVE-2** is R5 + R11 + TLC.

The PRG W1 exit gate becomes "every read path holds a `LocalId` or `RootId`, and every delete site takes `Condemned`". This is a type check, not an audit.
The PRG W2 exit gate becomes R7 + R8 at every trim site.

---

## 3. Core laws (ready to become Lean theorems) and the Lean structure

Notation:
- `s ⟶ s'` is one kernel step: `alloc`, `retain`, `publish`, `release`, `condemn`, `settle` or `end_producer`.
- `Inv s` is the conjunction of: `condemned ∪ gone ⊆ dom alloc`, `condemned ∩ gone = ∅`, every edge target is allocated, and every live producer's `seq ≤ lastSeq`.

| # | Statement | Name |
| --- | --- | --- |
| R0 | `Inv init ∧ (s ⟶ s') ∧ Inv s → Inv s'` | `inv_step` |
| **R1** | **Safety.** `Inv s → reach s ∩ (s.condemned ∪ s.gone) = ∅`, preserved by every step. Corollary: every name reachable from a live root is present (A-obj). | `reach_disjoint_condemned` |
| **R2** | **Unreachability is stable.** `(s ⟶ s') → reach s' ⊆ reach s ∪ (dom s'.alloc \ dom s.alloc)`. Only fresh names become newly reachable. | `reach_monotone_mod_fresh` |
| **R3** | **No resurrection.** `n ∈ s.condemned ∪ s.gone → (s ⟶* s') → n ∉ reach s' ∧ s'.alloc n = s.alloc n` | `condemned_never_rereferenced` |
| R4 | **Exactness.** `settle s g o` changes only `g.name`'s membership. `condemn` changes only `condemned` and `ver`. | `settle_exact`, `condemn_frame` |
| **R5** | **Exact enabledness (maximality).** `n ∈ dom alloc \ condemned ∧ n ∉ reach s → condemn s s.ver [n] (close s E) = ok` for any complete `E`. Conversely, any rule that condemns some `n ∈ reach s` breaks R1. So reachability is the weakest safe rule. (Generalizes `ResidenceReaderRetention.exact_allows_every_floor_deletion`.) | `condemn_enabled_iff_unreachable` |
| R6 | **Interval reach equals the trie-catalog rule.** Every trie `x` has life `[a_x, r_x)` in cuts, and `manifest(c) ∋ x ↔ a_x ≤ c < r_x`. Then `x ∈ reach s ↔ ∃ Range lo, r_x > lo ∨ ∃ Point c, a_x ≤ c < r_x` (plus edges). With **strict** system time `t` (G1.4), `r_x ≤ lo ↔ t(r_x) ≤ t(lo)`. So the existing `TrieState::Garbage { as_of } ∧ as_of ≤ t(min lo) ∧ ¬protected` is exactly unreachability. | `interval_reach_iff`, `garbage_as_of_exact` |
| R7 | **Trim is reclaim on positions.** `trim_bound s = t → ∀ p ≤ t, Pos p ∉ reach s`, and it is the maximal such `t`. With LK G6 (floor monotone, writer-only), every Recovery root's suffix stays readable. This is G6.3. | `trim_bound_safe`, `trim_bound_max` |
| R8 | **Recovery root closure.** For a live `Recovery (Point c₀)`, `closure(checkpoint c₀) ∪ {Pos p | p > c₀} ⊆ reach s`, so G8.2's `Restore(Checkpoint c₀)` and suffix inputs are present (premise of the G8 theorem in `RTDB.Recovery`). | `recovery_inputs_present` |
| R9 | **Exact classification (shell refinement).** In the refined model with physical store `P`: `missing n ∧ n ∈ seed(root) → root ∉ live s` and `classify_missing s root = reason(s.ended root)`. A live root never sees a missing object, by R1 + A-obj. | `missing_implies_released` |
| R10 | **Conservative custody.** If shell edges `E'` over-approximate true edges `E` (`E n ⊆ E' n`, a missing entry = declared scope), then `reach_E ⊆ reach_E'`. So condemning by `E'` is safe for `E`. | `overapprox_safe` |
| R11 | **Locality (stuck roots).** `reach s = ⋃_{r live} reachFrom s r`, and `release r` removes exactly `reachFrom s r \ ⋃_{r' ≠ r} reachFrom s r'`. A stuck root retains only its own closure. This is G7's last sentence. | `reach_union`, `release_frees_exactly` |
| R12 | **Process cover (epoch roots).** If every local root `c` of process `p` has `c ≥ published_lo p`, then adding the local roots to the ledger leaves `reach` unchanged. So the collector needs only ledger roots. | `process_cover` |
| R13 | **CAS refinement.** A `Closure` computed on a snapshot at `ver = v`, committed by `condemn` only if `s.ver = v`, is the closure of the commit state. A concurrent `retain` or `alloc` bumps `ver` and makes the condemnation refuse. | `cas_snapshot_valid` |
| R14 | **Timing alone is insufficient.** Restated from `ReaderReclamationMinimality`: with unbounded reads, no clock-only rule is both safe and eventually reaps. This justifies OD-R1. | `timing_only_cannot` (port) |
| L1–L3 | **G7 enabledness (Lean). L1:** an unreachable allocated name not yet condemned has `condemn` enabled. **L2:** every `condemned` name has `settle` enabled once the provider succeeds or reports conclusive absence. **L3:** the variant `|dom alloc \ gone|` restricted to unreachable names strictly decreases on `settle`. TLC checks `□(released ∧ WF(collector)) ⇒ ◇ gone` on `RTDB.tla`. | `enabled_*`, `variant_decreases` |

### 3.1 Lean module structure (inside the step-0 package `RTDB`)

```
RTDB/Reclaim/Name.lean        Name, ProducerId, freshness (producer, seq) injective; Pos names
RTDB/Reclaim/Graph.lean       edges, reach as an inductive closure, reachFrom, union lemma (R11), R10
RTDB/Reclaim/Ledger.lean      Ledger, Inv, the step functions as *total Lean functions* returning Except
RTDB/Reclaim/Safety.lean      R0–R5, R13
RTDB/Reclaim/Interval.lean    R6, imports RTDB.Core.History (strict time, G1.4)
RTDB/Reclaim/Trim.lean        R7, imports RTDB.Log (LK G6 as a structure field)
RTDB/Reclaim/Recovery.lean    R8, exported to RTDB.Recovery
RTDB/Reclaim/Process.lean     RootTable, admit/propose_lo/adopt_lo, R12
RTDB/Reclaim/Refine.lean      physical store + missing, R9; erasure release reason link to RTDB.Core.Temporal (G11.2)
RTDB/Reclaim/Live.lean        L1–L3 enabledness and variant (consumed by TLC)
RTDB/Reclaim/Minimality.lean  R14 (port of ReaderReclamationMinimality)
RTDB/Reclaim/Controls.lean    each negative control as a `theorem … : ¬ …` (an explicit counterexample)
```

The step functions are *executable* `def`s (`Except Refusal Ledger`), not only relations.
Each theorem is then stated twice: about the relation `s ⟶ s'`, and about the function (`step_fn_sound : f s = .ok s' → s ⟶ s'`).
That gives the Verus link a concrete target and lets `#eval` run differential traces.

### 3.2 Existing models: keep, port, retire

These verdicts come from file contents where noted ("read"), otherwise from names and variables. Step S0 confirms each.

| Model | Verdict |
| --- | --- |
| Lean `GenerationRetention` (read) | **Port** as the seed of `Ledger`/`Safety`. Its `authorize` is `condemn`; `step_preserves_entitlement` is R1. It lacks freshness: `stage` may re-stage a deleted object. Add R3. |
| Lean `ResidenceReaderRetention` (read) | **Port** to `Safety` (R5). `exact_allows_every_floor_deletion` becomes R5's maximality corollary. |
| Lean `ReaderReclamationMinimality` (read) | **Keep and move** to `Minimality` (R14). |
| Lean `ReaderRetention` (read headers) | **Split.** Pin half → R1 instance. `leaseAdmits` half → **retire**. |
| Lean `CatalogAdmissionFloor` (read headers) | **Restate** as the derived-floor lemma in `Process`, then retire. |
| Lean `ReplicaTrimAdmission`, `ReplicaHoldClose`, `CheckpointMetadataRetention`, `RepairAnchorRetention`, `CatalogRecovery` | **Port** as instances of R7/R8, then retire the files. |
| Lean `HostedTrieRelease`, `RecoveryCustodyHandoff`, `RepairArchiveCustody` | **Hosted/Multi.** Restate against R1/R3 in the Codex lane or retire with step-0 rows 4 and 8. **[Codex]** |
| Alloy `Reclamation.als` (read) | **Port** to `Graph`. `SurvivingReferences` is R1 for one detach; `FirstRemovalIsEnough` (expected to fail) becomes a control. Then retire Alloy, as step-0 §7 says. |
| TLA `Kernel.tla` (read) | **Keep** as the seed of `RTDB.tla` (DEC-15). Its `Pin`/`Release`/`Collect` and `collect_pinned` control are the reclamation fragment. Extend it with `alloc`, `condemn`, `settle`, the process `lo` and a collector with weak fairness (G7 liveness). |
| TLA `ResidenceReaderRetention` (read) | **Keep for bounded exploration**, refined to `RTDB.tla`. Its mutations `admit_stale`, `ignore_holds`, `ignore_drain` and `trust_late_release` become controls (§5). |
| TLA `ReaderIO` (read) | **Keep only the `pin`, `release_during_io` and `forget_pin_on_failover` modes** as controls on `RootTable` drain. **Retire** the deadline modes. |
| TLA `LeaseAdmission`, `CollectorTurnover`, `RenewedResidenceHold`, `WriterClockLease` (first two read) | **Retire.** Port their mutation names to controls. |
| TLA `ReclamationAuthority`, `ResidenceComposition`(+`Replay`), `ResidenceRetirement`, `TrieGcRetry`, `RecoveryCollection`, `ReplicaHoldLifecycle`, `ReplicaTrimAdmission`, `CatalogCutPublication`, `OrderedReaderRelease` | **Fold** into `RTDB.tla` actions. Keep `ReclamationAuthority`/`ResidenceComposition` as bounded refinements until the merge, as step-0 §7 says. `TrieGcRetry`'s successor-retry becomes a `condemn` CAS retry after takeover. |
| TLA `HostedPathRelease`, `HostedTrieReclamation`, `HostedTrieRelease`, `OffloadedReplicaReclamation`, `FragmentResidence`, `RepairArchiveCustody`, `ArchiveCustodyTransitions`, `RepairAnchorRetention`, `ReplicaTrimArchive`, `RetainedReleaseReceipt` | **Retire with their mechanisms** (step-0 rows 4, 17). Any surviving property is restated as an R1/R7 instance. **[Codex]** for hosted and archive. |
| TLA `ErasureCustody`, `S3KeyCustody`, `RecoveryCustodyHandoff` | Go to the **G12 boundary** (`RTDB.Erase`), not here. |
| Verus `catalog_reclamation` (read) | **Keep and re-link.** `block_is_eligible` = Recovery-root policy. `all_held_members_scheduled` = R1 group-edge instance. Keep its four controls. |
| Verus `read_lease` | **Retire** (step-0 §7). |
| Verus `footprint_grant_order`, `hosted_replay_custody`, `holder_handoff` | **Retire or move** per step-0 §7. **[Codex]** for hosted. |
| Verus `catalog_cut`, `checkpoint_discovery`, `replay_closure` | **Keep.** Re-link `replay_closure` to R8. |
| mCRL2 `CheckpointDiscovery`, HyperLTL `CheckpointRecovery*` | **Retire** (step-0 §7). R8 + G8.2 cover the reclamation side. |

---

## 4. Rust shape and the Verus-to-Lean link

### 4.1 The verified kernel (sans-IO)

New module `rust/crates/storage/src/reclaim/`, with no `async`, no `tokio`, no `object_store`, no clock:

```
mod.rs        Name, ProducerId, RootId, Kind, Target, ReleaseReason, Refusal, Condemned (private ctor)
ledger.rs     Ledger (BTreeMap-based, serializable); the step fns of §2.2
closure.rs    close(), interval_live()
roots.rs      RootTable and its four fns
ledger/object.rs  encode/decode for the conditional-write object (default mode, classic remote)
ledger/local.rs   encode/decode for the local root (default mode, local); the flock is the CAS
```

Every public function is `fn(&State, input) -> Result<(State, Out), Refusal>`.
`State` is a plain value, so Verus reasons over its `View` (`spec fn view(&self) -> LedgerSpec`).

### 4.2 The shell (thin, async, unverified, trace-validated)

```
maintenance/src/gc.rs        collector loop:
                             read ledger (v) → list candidates (catalog retired set + listed names of ended producers)
                             → fetch edges/pages into EdgeMap → reclaim::close → reclaim::condemn (CAS v)
                             → ObjectStore::delete(Condemned) → reclaim::settle (CAS). On CAS conflict: restart the cycle.
storage/src/io_region.rs     HeldView carries LocalId; drain = drop_local on last admitted op.
storage/src/object_store.rs  delete(&self, grant: Condemned); delete the ~15 release/permit/advance/close hooks.
node (process lifecycle)     register producer and Process root at start; propose/adopt lo once per cycle;
                             membership expiry → end_producer(p, SessionDied); L timer → release(id, Lifetime).
```

Shell obligations, each checked by trace validation against `RTDB.tla` (SR "One composed TLA+ model of the residence is checked against traces emitted at every linearization point"):
- (a) Each ledger CAS emits one event.
- (b) `delete` is called only with a `Condemned` from a committed CAS.
- (c) `EdgeMap` entries are decoded from the object's own immutable bytes. A failed fetch omits the entry, which is conservative by R10.

### 4.3 Verus laws (`verification/verus/reclaim/laws.rs`)

| Law id | Function | `ensures` (mirrors Lean) |
| --- | --- | --- |
| RECLAIM-SAFE | `condemn` | `ok ⇒ ∀ n ∈ out, ¬reach(s@, n) ∧ s'@ == condemn_spec(s@, out)`; `s.ver != at ⇒ Err(Stale)` |
| RECLAIM-FRESH | `alloc` | `name.seq == old.lastSeq + 1 ∧ name ∉ dom(s@.alloc)`; `edges ⊆ reach(s@) ∪ pending(p)` else `Err` |
| RECLAIM-RETAIN | `retain` | `ok ⇒ seeds(target) ⊆ reachFrom(s@, from)`; `from ∉ live ⇒ Err(BasisRetired)` |
| RECLAIM-SETTLE | `settle` | only `grant.name` moves `condemned → gone` |
| RECLAIM-CLOSE | `close` | `result ⊇ reach_spec(s@, edges@)`; terminates (`decreases` unvisited count) |
| RECLAIM-INTERVAL | `interval_live` | `== ∃ root, live_at(root, life)` (R6) |
| RECLAIM-TRIM | `trim_bound` | `∀ p ≤ out, ¬reach(Pos p)` and maximal |
| RECLAIM-LO | `admit`, `propose_lo`, `adopt_lo` | `admit ok ⇒ c ≥ max(published, pending)`; `propose_lo ≤ ∀ live`; `adopt_lo` only raises to an acked proposal |
| RECLAIM-CLASSIFY | `classify_missing` | `== reason(s@.ended[root])`; a live root ⇒ `Fault` (a G6 violation is reported as an engine fault, never as a client refusal) |
| GC-2-LATEST, GC-1-GROUP | existing `catalog_reclamation` | unchanged; re-linked to R1 instances |

### 4.4 The link

Verus `spec fn`s mirror the Lean `def`s one-for-one in a first-order subset:

| Lean | Verus `spec fn` |
| --- | --- |
| `Ledger` (Finmap) | `LedgerSpec` (`Map`/`Set`) |
| `reach` (inductive) | `reach` (`recommends` bounded depth = `dom alloc` size) |
| `condemnOk` | `condemn_spec` |
| `retainOk` | `retain_spec` |
| `intervalLive` | `interval_live_spec` |
| `trimBound` | `trim_bound_spec` |
| `RootTable.admit` | `admit_spec` |

The link is kept in three ways:
1. **Structural.** A generator reads `RTDB/Reclaim/Ledger.lean` and emits `verification/verus/reclaim/spec_gen.rs`. CI compares it with the checked-in file. This reuses the `verification/lean/*.py` projection pattern in reverse (step-0 §7).
2. **Each `laws.rs` header names its Lean theorem**, for example `// LEAN RTDB.Reclaim.Safety.reach_disjoint_condemned`.
3. **Differential.** Lean `#eval` runs seeded random step traces through the executable `def`s. A Rust test runs the same seeds through `reclaim::*`. Both must give equal `Ledger` encodings after every step. This follows PRG W4's 4,096-observation template.

---

## 5. Other evidence

**Native replays** (crate-scoped, `--native-replay` in `verification/run.py`):
1. **Old read survives.**
   - A reader at cut `c` holds across 10 000 commits, compaction and three collector cycles.
   - Every trie it needs stays present.
   - After `release`, the next cycle deletes them.
   - This inverts `partition.rs` test `a_reader_of_a_superseded_catalog_never_protects_a_garbage_trie`.
2. **Paused process.** A process is paused past its membership expiry and `end_producer(SessionDied)` commits. Its next read fails `rtdb/basis-retired`, never `rtdb.storage/missing-object`.
3. **Page collision.** A build writes a page whose digest equals a page of a retired directory root while the collector runs.
   - Today's code can delete it and leave the new root dangling.
   - Under fresh names, the page has a distinct physical name.
   - This replay is a **regression test that must fail on `79843c049f`**. It was found by reading, not reproduced.
4. **Lost provider reply on delete.** `settle` happens only after a retried delete or conclusive absence, and the name is never re-allocated.
5. **Collector takeover mid-cycle.** A stale collector's `condemn` refuses on `ver`. The successor completes the cycle (`TrieGcRetry`'s scenario).
6. **Trim versus hold** (Multi, **[Codex]**). Random holds, releases, checkpoints and trims never remove a held position. The existing `hold.rs` test `random_holds_and_trims_never_remove_a_held_position` is re-targeted at `trim_bound`.
7. **Exact token below the floor.** Re-admission without a covering root refuses `basis-retired`. With a `Hold` root it serves the identical cut.

**Differential tests:**
- Lean `#eval` against `reclaim::*` (§4.4).
- `interval_live` against a brute-force manifest walk over generated trie catalogs (R6).
- `close` against a naive fixpoint.

**Negative controls.** Each is a mutation that must fail the named law: a Verus control in `area.json`, a Lean counterexample in `Controls.lean`, or a TLC invariant violation.

| Control | Mutation | Must fail |
| --- | --- | --- |
| `garbage_window` | horizon `:= latest − lifetime` instead of `min lo` | R1 (TLC + native 1) |
| `ignore_holds` / `ignore_drain` | omit Hold roots / drop the Inflight root before provider drain | R1 |
| `release_during_io` | `drop_local` at handle close while an operation is admitted | RECLAIM-LO / R1 |
| `forget_pin_on_failover` | the successor collector ignores a predecessor's Process root | R1 |
| `admit_stale` | `admit` accepts `c < published_lo` | RECLAIM-LO, R12 |
| `raise_lo_past_live` | `propose_lo` returns `head` | RECLAIM-LO |
| `stale_snapshot` | `condemn` skips the `ver == at` check | RECLAIM-SAFE, R13 |
| `dedup_put` | `alloc` accepts an existing name (content collision) | RECLAIM-FRESH, R3 |
| `orphan_live_producer` | listed names of a live producer become candidates | R1 |
| `trust_late_release` | condemn a name whose release cut is ahead of the snapshot | R1 |
| `trim_past_checkpoint` | `trim_bound` ignores Recovery roots | RECLAIM-TRIM, R7 |
| `tie_time` | allow equal system times in R6's comparison | R6 (`garbage_as_of_exact`) |
| `settle_without_grant` | `delete` callable with a bare key | type error (compile-fail test) |
| `classify_missing_as_missing` | report `missing-object` while the root is ended | RECLAIM-CLASSIFY |
| `first_removal` | Alloy `collectOnFirstRemoval` | R1 (shared member) |
| existing `collect_latest`, `ignore_last_bucket` (+ weakened contract variants) | as in `catalog_reclamation/area.json` | GC-2-LATEST, GC-1-GROUP |

---

## 6. Implementation steps

Every Rust gate is crate-scoped: `cargo test --locked -p <crate> <filter>`.
No Gradle, no `--workspace` (AGENTS.md "Fast iteration mode").
Lean gates: the named theorems prove, `#print axioms` shows only standard axioms, and every control in `Controls.lean` proves its negation.
Verus gates: the area verifies at least the listed function count, and every `area.json` control is rejected at its declared function.

| # | Step | Files (exact ownership) | Gate | Codex lane? |
| --- | --- | --- | --- | --- |
| S0 | Lean `RTDB.Reclaim` (§3.1). Port `GenerationRetention`, `ResidenceReaderRetention`, `ReaderReclamationMinimality`, Alloy `Reclamation`. Confirm each §3.2 verdict. | `verification/lean/RTDB/Reclaim/*.lean` (new); delete nothing yet | R0–R14, L1–L3 proved; 16 controls refuted | No |
| S1 | Pure kernel + Verus area. | `rust/crates/storage/src/reclaim/{mod,ledger,closure,roots}.rs` (new), `storage/src/lib.rs` (one `pub mod`), `verification/verus/reclaim/{area.json,laws.rs,proof.rs,spec_gen.rs}` (new), generator script `verification/lean/reclaim_spec.py` (new) | `cargo test --locked -p rtdb-storage reclaim::`; Verus RECLAIM-* verified, §5 Verus controls rejected; Lean/Rust differential (4,096 seeds) equal | No |
| S2 | Fresh physical names. Logical ids move into catalog records. Delete `cow_pages.rs` collision success and `close_classic_trie_admission`. | `rust/crates/format/src/{keys.rs,cow_tree.rs}`, `storage/src/cow_pages.rs`, `storage/src/{object_store,remote,sealing/mod,disk_cache/store}.rs` (admission hooks), `maintenance/src/{publication,artefact,merge}.rs` (allocation call sites) | `cargo test --locked -p rtdb-format keys`, `-p rtdb-storage cow_pages`; native replay 3 passes (it fails on the pin) | No |
| S3 | Default-mode ledger adapters with roots, producers, `condemned`, `gone`. Delete the "Readers register nothing" doc text and the ignored legacy-holds path. | `storage/src/remote_catalog.rs` → `storage/src/reclaim/ledger/object.rs`; `storage/src/local_catalog.rs` (retirement/erasure ledger part) → `ledger/local.rs` | `cargo test --locked -p rtdb-storage reclaim::ledger`; CAS conflict test; legacy-ledger decode test | No |
| S4 | `RootTable` in `IoRegion`. `HeldView` carries `LocalId`. Delete `ReadLease` clocked path and `lease_decision.rs`. | `storage/src/{io_region,read_lease,lease_decision}.rs` | `cargo test --locked -p rtdb-storage io_region`; controls `release_during_io`, `admit_stale` | No |
| S5 | Process registration, `lo` publication cadence, `L` and membership-expiry release, erasure-deadline release (`D`, not `garbage_lifetime`). | `rust/crates/node/src/{database.rs,node.rs}` (sites `database.rs:687-691`, `node.rs:262,4394-4400`) | `cargo test --locked -p rtdb-node reclaim`; native replays 1, 2, 7 | **Yes: `node` is Codex territory.** Coordinate or hand off |
| S6 | Collector rewrite. Horizon = `t(min lo)` (R6). Candidates = catalog retired set + ended-producer listings. Deletes take `Condemned`. Delete `GarbageConfig::garbage_lifetime` and `garbage_as_of_through`. Invert `partition.rs` test. | `maintenance/src/{gc.rs,retention.rs,retirement_intent.rs}`, `index/src/partition.rs` (`TrieCollection`), `maintenance/tests/gc.rs` | `cargo test --locked -p rtdb-maintenance gc`, `-p rtdb-index partition`; native replays 1, 4, 5; control `garbage_window` | No |
| S7 | Config surface: remove `garbageLifetime` (YAML, EDN, hosted fields); add optional `readLifetime` (`L`). | `rust/crates/server/src/config/{mod.rs,node.rs,edn.rs,hosted-fields.json}`, `config/src/inventory.rs`, `server/tests/config.rs` | `cargo test --locked -p rtdb-server config`, `-p rtdb-config inventory` | No (`server/src/config` is outside `server/src/multi/**`) |
| S8 | Default-mode trim: replica log trim via `trim_bound` with Recovery and Process roots. | `rust/crates/replication/src/{replay_floor,checkpoint_discovery,blocks}.rs` | `cargo test --locked -p rtdb-replication trim`; control `trim_past_checkpoint` | No |
| S9 | Multi: holds become roots, `trim_bound` replaces T2/T3 checks, expiry becomes a recorded `Unhold`. The ledger adapter is the directory record. Reapers become the shell collector; grace is deleted. | `db/src/multi/{hold.rs,store_hold.rs,store_hold/admission.rs}`, `multi/src/application/{disposal.rs,disposal/decision.rs,grants.rs}`, `server/src/multi/dependent_custody/**`, `multi/src/process.rs` | `cargo test --locked -p rtdb-db multi::hold`, `-p rtdb-multi disposal`; native replay 6 | **Yes**, entirely |
| S10 | `RTDB.tla` reclamation fragment with fairness. Trace validation of the shell. Retire models per §3.2. Update docs: `gc.allium`, `block-gc.allium` (the `allium:tend` skill per AGENTS.md), SR GC-1/GC-2/LIVE-2 → R-laws, PRG W1/W2 gates. | `verification/tla/RTDB.tla` (from `Kernel.tla`), `verification/tla/*` retirements, `dev/doc/{gc,block-gc}.allium`, `dev/doc/structural-redesign.adoc`, `verification/PROGRAMME.md`, `verification/README.adoc` | TLC: `ReclaimSafe` invariant, `EventuallyGone` liveness under WF; trace replay of native 1–5 accepted; each retired model's property named in the traceability table | Docs: No. Retiring `multi/*` and hosted models: **Yes** |

Order:
- S0 → S1 → S2 and S3 in parallel → S4 → S6 → S7 → S8.
- S5 and S9 are Codex-lane handoffs after S1 lands, because they consume the kernel API.
- S10 closes.

S6 depends on S5 for live `lo` values. Until S5 lands, S6 runs with a conservative horizon:
- `lo = min(Recovery roots)`, so nothing that any checkpoint needs is collected;
- every live process is treated as holding `Range lo = its registration cut`.

This is safe by R12, only slower.

---

## 7. Owner decisions

**OD-R1. Delete the XTDB garbage window; retention by roots in both modes.** (= step-0 **OD-7**.)
This changes the owner choice recorded in commits `fd210675f4` and `4a60e15f8a` (2026-11-26: "The owner chose XTDB's retention: 10 blocks / 24 h regardless of readers"), `gc.allium` 23-29, and PRG "Reader lifetime".

Options:
- (a) Keep the window. This violates G6.1: `gc.rs` says a read "may find its files gone".
- (b) Roots everywhere, with per-process `Range lo` roots, so there is no per-read or per-commit ledger write.
- (c) Roots in Multi only.

**Recommend (b).** It removes the commit-path regression that motivated the revert: a ledger write happens at most once per collector cycle per process, never per commit. R14 shows a window cannot be safe and live together.

**OD-R2. Default read lifetime `L`.**

Options:
- (a) No default; reads live until release.
- (b) Default `L = 24 h`, ending in a definite `rtdb/basis-retired`.
- (c) Mandatory per-session `L`.

**Recommend (b).** For critical infrastructure it bounds a stuck reader's footprint by the same 24 h operators already plan for. The failure becomes definite instead of `missing-object`. `L` stays operator-configurable and can be disabled.

**OD-R3. Fresh physical names `(producer incarnation, seq)` for every object, including CoW pages and positional trie files.**
This changes SR "Positional names" and drops cross-build content dedup.

Options:
- (a) Fresh names everywhere.
- (b) Keep content addressing and order every dedup-`put` through the ledger as a `retain`.
- (c) Status quo, which has the resurrection race (§9 item 3).

**Recommend (a).**
- R3 then holds by construction.
- `close_classic_trie_admission` and the naming-epoch fence go.
- XTDB storage compatibility is not a constraint.
- Dedup within one producer's build stays.

**OD-R4. Erasure view deadline is `D` (G11), not `garbage_lifetime`.**
This changes commit `1e8143d43b` and `node/src/database.rs:687-691`. It follows from step-0 OD-16.
**Recommend adopting `D`.** Today default-mode erasure keeps the prior generation readable for 24 h, against `D` = 120 s.

**OD-R5. Multi hold expiry is a recorded `Unhold` (release in `H_d`), judged at history time.**
Today `Holds::blocks` judges `until` at the writer's lower clock bound, at trim time.

Options:
- (a) Recorded release.
- (b) Status quo.

**Recommend (a).** It keeps A-clock out of the trim decision. The holder learns of expiry exactly (R9). **[Codex]**

**OD-R6. Who ends a crashed or paused process's roots.**

Options:
- (a) Membership expiry calls `end_producer(SessionDied)` automatically, and the paused process's later reads fail `basis-retired`.
- (b) Operator only.

**Recommend (a).** Without it G7 fails after any crash. Safety is unaffected (R9). Expiry duration is a parameter (step-0 OD-21).

**OD-R7. Names with no known producer** (pre-cutover objects, foreign files under the root).

Options:
- (a) Keep in custody forever and report them as a metric.
- (b) A one-shot authorized operator sweep at cutover.
- (c) Delete by listing.

**Recommend (a) + (b).** (c) is exactly the listing hazard R1 forbids.

**OD-R8. `blocks_to_keep` keeps its name and default (10), but its meaning narrows** to "number of checkpoints held as Recovery roots". It no longer implies any reader protection.
**Recommend adopting.** This is a documentation-level change to an XTDB-compatible key.

**OD-R9. Where Process roots live in Multi.**

Options:
- (a) The directory record (the residence ledger).
- (b) Journal records in `H_d`.

**Recommend (a).** Cold readers cannot append to `H_d`, and LK keeps no holds (LK row 26). Holds that change *logical* retention stay in `H_d` (G6.2). **[Codex]**

---

## 8. Proof obligations this boundary exports and imports

**Exports:**
- R1 and R9 → G6 (client-visible "no missing data").
- R5, R11 and L1–L3 → G7 / TLC.
- R7 → LK G6 consumer side (`RTDB.Log`).
- R8 → `RTDB.Recovery` (G8.2–8.3).
- R6 → `RTDB.Repr` (trie catalog).
- ReleaseReason `ErasedUnderView` → `RTDB.Core.Temporal` (G11.2).
- "old ciphertext names are eventually `gone`" → `RTDB.Erase` (G12).

**Imports:**
- G1.4 strict system time (`RTDB.Core.History`).
- LK G2 and G6 (only the sealed writer trims; floor monotone).
- A-obj.

---

## 9. Repository conflicts found (all at `79843c049f`)

1. **Three-way conflict on reader retention.**
   - **Code:** `gc.rs`, `partition.rs:235-237`, `remote_catalog.rs:17-20`, `local_catalog.rs`, the `object_store.rs` `admit_catalog` doc and `gc.allium` 26-29 all say "Readers register nothing".
   - **SR:** "No reference authority" says "Readers register the exact manifest scope" and lists `garbage_lifetime` as **Deleted**. Increment 4 says classic remote holds "use conditional writes".
   - **PRG line 31:** reads are protected by renewable holds or 1 h leases.
   - Commits `4a60e15f8a` and `fd210675f4` record the owner's later choice of the XTDB window. SR and PRG were not updated.
2. **A test asserts the G6 violation.** `index/src/partition.rs` `a_reader_of_a_superseded_catalog_never_protects_a_garbage_trie`.
3. **Page resurrection race.** `storage/src/cow_pages.rs` `put` treats `ConflictingObject` with equal bytes as success, while `gc.rs` `collect_{entity,term}_directory_pages` releases pages by digest. The collector's reachable set comes only from recorded and checkpoint roots.
   - An unpublished build that reuses a retired page's digest can therefore lose that page.
   - `gc.allium` 47-48 covers pages "no root names", not this case.
   - Found by reading, not reproduced (native replay 3).
4. **Erasure grant tied to `garbage_lifetime`.** `node/src/database.rs:687-691` (commit `1e8143d43b`) conflicts with step-0 G11's single `D`.
5. **Clock in a trim decision.** `db/src/multi/hold.rs` `Holds::blocks(through, lower)` uses the writer's lower clock bound. A-clock allows clocks only for liveness (OD-R5).
6. **R6 needs strict system time.** SR Coordinates says "nondecreasing and may tie", which would make `superseded_at ≤ as_of` unsafe at a tie. SR owner decision 2 and the Verus `system_time` laws are strict. Step 0 §9 already notes this conflict; this boundary adds a safety reason to resolve it as strict.
7. **`ReadLease::classify`** (`read_lease.rs`) decides "expired versus missing" by clock. The test `a_request_that_overruns_its_lease_reports_the_expiry_rather_than_the_missing_object` shows a clock-dependent classification. R9 replaces it with an exact ledger lookup.
8. **PRG W1 step 4** calls `ReadCurrencyAnchor` historical, and `verus/read_currency` was deleted in `fd210675f4`. Step-0 §7 retires `LeaseAdmission` too. They agree; this is noted only so S10 removes the README references.

---

## 10. Traceability (old → new)

| Old | New |
| --- | --- |
| SR/FV GC-1; CAT GC01–GC07; REC S3; MW T0–T3; Alloy `SurvivingReferences`; Lean `GenerationRetention`, `ReaderRetention` (pin) | R1, R7, R8 |
| SR/FV GC-2; "exact provider version" grants; `close_classic_trie_admission` | `condemn` + R3 + R4 + `Condemned` type |
| SR/FV LIVE-2; CAT GC04, COMP11 | R5, R11, L1–L3, TLC `EventuallyGone` |
| SR "No reference authority", residence ledger, catalog admission floor; Lean `CatalogAdmissionFloor` | Ledger adapters + derived-floor lemma (R12) |
| `garbage_lifetime`, `ReadLease`, `RenewedResidenceHold`, `CollectorTurnover`, `LeaseAdmission`; Lean `ReaderReclamationMinimality` | deleted; R14 justifies the deletion |
| PRG W1 / W2 exit gates | `LocalId`/`RootId` on every read, `Condemned` on every delete, R7/R8 at every trim |
| `ResidenceReaderRetention` (TLA + Lean) | R5 + controls |
| `catalog_reclamation` (Verus) | kept, re-linked as R1 instances |
