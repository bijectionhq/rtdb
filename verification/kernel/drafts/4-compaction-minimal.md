# Boundary 4: compaction refinement (minimal draft)

2026-12-02. Lens: **minimalist**.
RTDB snapshot: `79843c049f`, the commit `00-guarantees.md` pins. I read it only through `git show`, `git ls-tree` and `git grep`.
`origin/main` has since moved one commit, to `4a06298adb` ("drive closure scans from the Multi writer"). That diff touches `db/src/multi/pipeline.rs`, `index/src/branches/store/closure_fence.rs`, `node/src/multi_serving.rs`, `tx/src/transact/address_close*` and two allium files. It touches no file this draft relies on.
Nothing was built or run.

Guarantee IDs are those of `/Users/sachaichbiah/code/rtdb-kernel-design/00-guarantees.md`: **G1–G22**, **DEC-n**, **OD-n**, delete-table **row n**, and primitives **P1–P7**.
New owner decisions in this draft are **OD-C1 … OD-C7**.
Source abbreviations follow `00-guarantees.md` (SR, FV, CAT, PRG, TOUR). The additional ones are:

| Short | Path at `79843c049f` |
| --- | --- |
| **CA** | `dev/doc/compaction.allium` |
| **TC** | `dev/doc/trie-cat.allium` |
| **DBA** | `dev/doc/db.allium` (compaction message flow) |
| **MREAD** | `rust/crates/maintenance/README.adoc` |
| **MERGE** | `rust/crates/maintenance/src/merge.rs` (`merge_tasks`, `resolve_same_time`, `execute_job`) |
| **JOB** | `rust/crates/maintenance/src/job.rs` (`available_jobs`) |
| **CAT-RS** | `rust/crates/index/src/trie_catalog.rs` (`TableTries::apply`, `ShardValue::supersede`, `reset_from_primary`, `garbage_tries`) |
| **GC-RS** | `rust/crates/maintenance/src/gc.rs` |

---

## 0. Verdict in one page

1. **COMPACT-1 is one algebraic law, not a property of the merge.** The temporal semantics has a denotation `den`, a map from event multisets into a join-semilattice: per key, an erase frontier plus a pointwise "highest-precedence winner" (§3.1).
   `den (A + B) = den A ⊔ den B` holds for any two event multisets.
   A compaction job is correct when it preserves the **normal form** `norm (den I)` of its inputs `I`.
   The catalog then preserves `norm (den live)` by congruence, whatever else is live.
   Three consequences follow:
   - Correctness does not depend on job selection. **Any** subset of live files is a valid job.
   - Correctness does not depend on the publication route. Every route is one transition of `Fold`.
   - Correctness does not depend on byte identity.
2. **The minimal kernel has four pure functions and one catalog record that matters.**
   - `merge_task`: sort, drop invisible events, route by IID part and recency class.
   - `apply`: the catalog step, with `Replace { base, inputs, outputs, elide }` as the only compaction record.
   - `may_be_visible`: pruning.
   - `deletable`: the interface to the reclamation ledger P6.
   Everything else in compaction is policy (job selection, sizing), shell (I/O, memory, spill, upload) or another boundary (search artefacts, entity directories, table retirement, holds).
3. **Mechanisms to delete.** Each was added to make an implicit protocol safe. With explicit inputs they have no work to do:
   - the `nascent`/`live`/`garbage` state machine, `garbage_as_of`, inferred supersession by block index and partial size, partition-group completion, the L1H-awaits-L1C index (OD-C1);
   - positional epoch-qualified names, the naming-epoch tie policy and byte-identical output (OD-C2);
   - same-time normalization as a correctness step, together with the three tie-breakers (OD-C3);
   - the XTDB `opt_in_221` layout duality (OD-C4);
   - the duplicate `rtdb_trie::EventMerge` heap.
4. **Two current violations come from this area.**
   - **G6:** collection uses a 24 h window, and "Readers register nothing" (GC-RS `GarbageConfig` doc comment), so a read can lose its files. This is already OD-7.
   - **G7:** ordinary-table L0 files are never collected. `TrieCatalog::garbage_tries` filters `trie.key.level() != 0`, and `without_tries` skips level-0 keys. SR's Mechanisms table nevertheless lists "Permanent L0 retention" as deleted.
   Under this kernel, L0 is an ordinary input. Whatever still needs it (recovery roots, ordered-index replay) is a P6 hold.
5. **Verification.**
   - Lean proves `den` is a homomorphism and that `mergeSpec` preserves `norm ∘ den`.
   - Verus proves that the extracted Rust `merge_task` and `catalog::apply` equal their Lean twins `mergeSpec` and `Catalog.step`. Their `spec fn`s are linked one-for-one.
   - TLC explores concurrent, duplicate, crashed and stale jobs against readers and the collector.
   - Retire `CompactionGroup.tla`, `CompactionOverlap.tla` and Verus `tiered_publication`, all of which model the nascent group. This contradicts §7 of `00-guarantees.md`, which keeps `CompactionGroup` (conflict K1, §8).

---

## 1. What this boundary delivers, and what it assumes

### 1.1 Guarantees

| G | Clause this boundary discharges | How |
| --- | --- | --- |
| **G4** | "…before, during and after compaction, collection or artefact changes" and "Determinism of the **answer** is the guarantee. Byte-identical files are not" | Law **R1** (catalog representation invariant), which holds through every accepted `Replace`; laws **M1–M4** for each job; law **Q1** for pruning |
| **G6.2** | "The engine never drops readable history … as a side effect of maintenance" | Same as G4. Compaction can only preserve `norm ∘ den`. Erase-marker elision (**M4**) is allowed only where it cannot change any answer. Table retirement is not compaction (§2.4 row D12) |
| **G6.1** (compaction's share) | "An in-flight operation, through its final use and provider drain"; "a deletion affects exactly the identity it names, and a deleted identity is never recreated" | A job holds its base cut (shell obligation **S1**). **R4:** a name leaves `live` only by an accepted `Replace` and never re-enters it. **R5:** strays are dead before they are deletable |
| **G7** (compaction's share) | Every byte not reachable from a live obligation is eventually deleted | Every written file ends in exactly one of three states: live, retired at a known position, or stray below the floor (**R5**). All three are visible to P6. No level is exempt (fixes the L0 finding) |
| **G1, G8** (catalog half) | Every node holds `Fold(H[..p])`; recovery is exact | The catalog is part of `Fold`: `apply` is a pure function of records in `H`. Recovery mid-compaction is replay. A `Replace` is either in `H` or not |
| **G11.1** | Erased versions never reappear in fresh views | `den` carries the erase frontier, and **M2** never drops a marker except under **M4**'s side condition |
| **G11.2, G5.4** | Earlier views keep their answers or refuse | Lemma **C1** (cut substitution): a later catalog answers an earlier cut exactly when no ERASE lies between them. Otherwise the read uses its held catalog or refuses |
| **G13** | Definite outcomes; fail closed | `apply` returns `Accepted` or `Rejected(reason)`, and a rejected publication changes nothing (**R2**). The merge core returns `OrderError` on unsorted input, never wrong rows. Readers check the content digest recorded in the catalog |

**Not delivered here**, but leaned on:
- G14/G20 (compaction keeps read amplification bounded) is a liveness parameter (OD-C5).
- G12 is unaffected: physical erasure is key destruction (G12.4), and retired files stay in the erasure inventory until deleted.
- G18 is untouched.

### 1.2 Assumptions

| ID | Use here |
| --- | --- |
| **A-det** | Only for `apply` (the catalog step) and for decoding. Merge output bytes need **not** be deterministic (OD-C2). The merge must be correct; it need not be reproducible |
| **A-obj** | Create-once puts (a second create of a name fails) and full reads of a completed object. Stale listings affect only liveness (strays are found eventually) |
| **A-node, A-log** | `Replace`, `Close` and `Forget` are records in `H`, totally ordered by P1 |
| **A-sync** | Liveness only: jobs end, strays get closed |
| **Prec-total** (from OD-4 plus OD-C3) | Every event carries a precedence `(system_time, ordinal)` that is unique within a table history. Without OD-C3, §3.1 needs the list-order precedence of today's `History.lean` |

### 1.3 Dependencies on other boundaries

- **RTDB.Core.Temporal** (W4, `00-guarantees.md` §7) supplies `Event`, `Prec` and the one reference `point`. This boundary proves `point = obs ∘ den` and works with `den` from then on.
- **Flush boundary** (live index to L0): `Add` must satisfy `den (content L0_b) = den (events of block b)`. Its fence is the existing flush CAS on `expected_block_idx` (DBA "a flush is a CAS on the expected block index").
- **Reclamation (P6):** owns holds, the `Close` and `Forget` records, and deletion. This boundary supplies `deletable` and laws R4 and R5.
- **Recovery (P5):** catalog state rides in checkpoints, with `restore ∘ checkpoint = id`.
- **Search/derived indexes (G4 accelerators):** own artefact records, entity and term directories, and search manifests, which today sit inside `TrieCatalog` (TC `TrieCatalog` comment block; CAT-RS `with_tries`). Here they are opaque `FileMeta` fields.

### 1.4 The starting hypotheses, checked

| Hypothesis | Verdict | Evidence |
| --- | --- | --- |
| "Merging tries preserves the history relation defined by the temporal resolver (COMPACT-1)" | **Refined.** Preservation holds up to `norm ∘ den`, not up to rows. The merge drops invisible events (MERGE `let Some(recency) = calculator.visit(...)? else { continue; }`). It fragments same-time events (`resolve_same_time`). For expiring metadata it omits erase markers (`if event.op == EventOp::Erase && job.table.stores_expiring_transaction_metadata() { continue; }`). The relation to preserve must be the Lean `den`, not "the resolver": the resolver (`rtdb_temporal::AdmittedPolygonCalculator`) is itself a refinement, shared by query and compaction | MERGE lines 909–1008; `rust/crates/temporal/src/lib.rs` |
| "…across every publication route, retry and restart" | **Holds only via implicit invariants today; this design makes it structural.** Six routes exist (§2.5) and all reach `TableTries::apply`, which infers what to supersede from block index and file size. The inputs are never named. Safety rests on unstated invariants: at most one partial L1C, and it is the newest; per-bucket floors keep tiered jobs aligned; the L1Hs of one job are applied before its L1C (`outputs.chain(initial)` in `execute_job`). The exact-generation guard was added after "a Rust regression found by the two-generation TLC model" (FV, Compaction row) | CAT-RS 137–209; JOB; FV §"Compaction" |
| "Superseded inputs become unreachable only after the output is published" | **True for `live`, false for deletion.** Inputs leave `live` atomically with the outputs entering it (one `with_tries`). They then become collectable on a 24 h clock, not when holds are released (G6 violation, OD-7). L0 never becomes collectable (G7 violation, §0 item 4). The right statement is R3 plus the P6 hold rule | CAT-RS `apply`, `garbage_tries`; GC-RS `GarbageConfig` |
| "Pure merge functions as Verus targets refining the Lean history relation" | **Holds after an extraction, with a split.** `merge_tasks` interleaves page reads, memory reservations, spill and cancellation, so it is not pure today. Verus should prove `merge_task ≡ mergeSpec`. Lean proves `mergeSpec ⊨ den`. Interval geometry is too heavy for Verus to carry the `den` proof directly | MERGE; Verus `compaction_heap`, `ceiling` |

---

## 2. The minimal kernel

### 2.1 State (per table, part of `Fold`)

```
Name     := { table : TableRef, base : Pos, attempt : u128 }       -- opaque; unique by create-once (OD-C2)
FileMeta := { digest_data, digest_meta : Sha256, sizes,
              part      : IidPrefix,                                -- claim: every event's IID has this prefix
              class     : Current | Historical(ceiling : CivilDate), -- claim: every event's recency ≤ ceiling
              sys_range : [min_sys, max_sys],                       -- claim: every event's system time is inside
              has_erase : Bool,
              layout    : LayoutKey,                                -- (level, block range): policy only, never read by apply
              artefacts : opaque }                                  -- search boundary
Catalog  := { files   : Name ⇀ FileMeta,     -- every name this history ever accepted and has not forgotten
              live    : Set Name,            -- ⊆ dom files: the serving cover
              retired : Name ⇀ Pos,          -- dom = dom files \ live: where each left live
              floor   : Pos,                 -- stray fence: no publication with base < floor is accepted
              next_block : Block }           -- flush CAS (flush boundary)
```

### 2.2 Primitives (exact signatures)

Lean (normative):
```lean
-- RTDB.Repr.Den
def den    : Multiset Event → Den                 -- Den := Key → (WithBot Prec × (Valid → Sys → WithBot (Prec × Image)))
def norm   : Den → Den                            -- clip every winner at or below its key's erase frontier
def obs    : Den → Key → Valid → Sys → Option Value

-- RTDB.Repr.Merge
def mergeSpec (route : Route) (elide : Bool) (inputs : List (List Event)) : List (Class × List Event)

-- RTDB.Repr.Catalog
inductive Record | add (block : Block) (out : Name × FileMeta)
                 | replace (p : Publication)
                 | close (q : Pos)
                 | forget (ns : Finset Name)
structure Publication where base : Pos; inputs : Finset Name; outputs : List (Name × FileMeta); elide : Bool
def accept (c : Catalog) (p : Publication) : Prop :=
  p.inputs.Nonempty ∧ p.inputs ⊆ c.live ∧ p.base ≥ c.floor ∧
  (∀ o ∈ p.outputs, o.1 ∉ c.files.dom) ∧ (p.elide → lowerSet c p.inputs)
def step (c : Catalog) (at : Pos) : Record → Catalog × Outcome
def deletable (c : Catalog) (n : Name) (oldestHold : Option Pos) : Prop
def mayBeVisible (m : FileMeta) (t : Sys) : Bool
```

Rust (one function per Lean definition; sans-IO):
```rust
// rtdb_maintenance::merge::core (new; pure)
pub fn merge_task(pages: &[&[EventHead]], route: Route, elide: Elide)
    -> Result<Vec<(Class, Vec<Piece>)>, OrderError>;
pub struct EventHead { pub iid: Iid, pub key: Option<KeyRef>, pub prec: Prec,
                       pub valid: Interval, pub op: EventOp, pub row: RowRef }
pub struct Piece { pub row: RowRef, pub valid: Interval, pub recency: Timestamp }

// rtdb_index::catalog::kernel (new; pure; replaces TableTries::apply)
pub fn apply(cat: &Catalog, at: Pos, record: &Record) -> (Catalog, Outcome);
pub fn deletable(cat: &Catalog, name: &Name, oldest_hold: Option<Pos>) -> bool;

// rtdb_index::catalog::prune (pure)
pub fn may_be_visible(meta: &FileMeta, system: Timestamp) -> bool;
```

`lowerSet c I := ∀ f ∈ c.live \ I, same table → f.min_sys > max {g.max_sys | g ∈ I}`.
`deletable c n h := (n ∈ dom c.retired ∧ h.all (· ≥ c.retired n)) ∨ (n ∉ dom c.files ∧ n.base < c.floor)`.
Here `h` is the oldest outstanding hold position, from P6.

**The shell (thin, unverified except by trace and replay):**
1. Capture a held catalog cut at `base`.
2. Read the input pages under memory and spill budgets.
3. Call `merge_task` per task.
4. Lay out pages and write both files with create-once puts. Each put returns an `Uploaded { name, digest }` token, which only the store can construct.
5. Build a `Publication` from those tokens.
6. Append it through P1 and await its outcome.

### 2.3 Records: from today's message zoo to four

| Today | Kernel |
| --- | --- |
| `TriesAdded` from a block upload (L0) | `add(block, out)`: the flush CAS (flush boundary) |
| `TriesAdded` from the compactor, with supersession inferred per trie | `replace(p)`: explicit inputs, atomic |
| Compactor reset (`reset_from_primary`, new naming epoch, relocated keys) | `replace` with `inputs = live`. Outputs are rebuilt from a checkpoint and the journal (law M1 is the same) |
| `TriesDeleted` | `forget(ns)` (P6), after the delete |
| Stale-notice high-water mark (`max_block_index`) | `close(q)`, which raises `floor` (P6) |
| `TablesRetired` | Not compaction. A logical history operation (G6.2) owned by the table catalog. It filters `live` by table existence at the cut (§2.4 row D12) |

### 2.4 Delete, fold, move

**[Codex]** marks steps that touch the Codex lane `codex/funded-recovery-hosted-integration` (`server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement).

| # | Mechanism (where) | Which guarantee needs it? | Verdict |
| --- | --- | --- | --- |
| D1 | `TrieState { Nascent, Live, Garbage{as_of} }`; `ShardValue::promote`, `supersede`, `l1h_recencies`; TC rules `InsertTrie_L1H/L1C/L2H/General`, `supersede_partial`, `supersede_by_block_index`, `completed_part_group`, `mark_part_group_live` | None. They exist because the catalog infers what a notice supersedes. G4 needs only atomic replacement | **Delete.** Replaced by `replace` with explicit inputs (OD-C1) |
| D2 | Per-bucket tiered jobs whose four outputs wait as nascent; `index/src/tiered_publication.rs` and Verus `tiered_publication`; `maintenance/src/retention.rs::all_held_members_scheduled` and its law | None. They follow from D1 plus CA's "minimal re-work" goal | **Fold:** one job writes all four buckets in one `Replace` (OD-C1). Within-job parallelism replaces it |
| D3 | Positional names `l02-rc-p0-b05-e01`, naming epoch, `reset_epochs`, `with_epoch`, `XtdbRefusesRtdbExtensionRecords`, key relocation in `reset_from_primary` (TC `TrieKey`; SR "Positional names") | G6's "never recreated" only | **Fold** into opaque `Name` plus create-once plus `floor` (OD-C2). `(level, recency, part, block)` becomes `FileMeta.layout` for policy and pruning |
| D4 | Byte-identical output across workers (CA "Two nodes seeing the same trie catalog must choose the same jobs and produce identical output files"; contract `OutputDeterministic`; MREAD "Repeated publication accepts only identical bytes at an existing object key"; CAT COMP06) | None (DEC-20, row 22) | **Delete** (OD-C2). The catalog records the digest, so readers check content rather than relying on reproducibility |
| D5 | "The presence of the meta file is the marker that the segment is complete" (CA Upload) | None. `Replace` is the completion marker | **Delete** |
| D6 | Same-time resolution as a correctness step: `resolve_same_time`, `needs_same_time_resolution`, the `erase_times` hack ("Splitting an erase from same-time events lets trie precedence override operation order"), `source_precedence`, `page_ordinal` and `scan_precedence` ties, the naming-epoch tie policy (CA `MergePreservesInputScanPrecedence`) | None, once precedence is total | **Delete** (OD-C3). Fragmentation stays allowed as an optimisation covered by M2 |
| D7 | `opt_in_221`, `within_file_recency_branching`, `XTDB_COMPACTOR_221_OPT_IN`, "with the setting off … identical to … a compactor that never writes `_recency`" | XTDB storage parity, which is not a constraint (OD-20) | **Delete the duality.** Choose one layout. `page_size`, `RecencyPartition`, cell widths and run-end IIDs become layout parameters under M3 (OD-C4) |
| D8 | `rtdb_trie::EventMerge` (`trie/src/merge.rs`), a second merge heap used only by `index/tests/live_index.rs` and `trie/tests/contracts.rs` | None | **Delete.** Keep the one verified heap (`maintenance/src/merge/row_heap.rs`, Verus `compaction_heap`) |
| D9 | `garbage_lifetime`, `blocks_to_keep` and `garbage_as_of` used as the trie collection rule (GC-RS) | None. G6 is reachability-based | **Delete** (OD-7). `deletable` plus P6 holds |
| D10 | L0 exemption from collection (`garbage_tries` filter `level() != 0`; `without_tries` `if key.level() == 0 && !expiring_metadata { continue; }`; MREAD "L0 recovery files are excluded") | G8 (recovery roots) and the ordered-index replay, both as **holds** | **Fold** into P6 holds (R5 of PRG). Compaction treats L0 like any input |
| D11 | Positioned/owned history in the merge: `positioned_history`, coordinate dedup, "Owned erasure requires its ordered custody successor", `is_owned_event_data` keyed layout, `is_owned_world_topology`, `EventOp::Redacted`, `commit_position` recency floor, landing assertions (CA; MREAD "positioned assertion"); FactStore census in `replication/src/fact_history.rs` (`needs_census`) and `ReplicationHandle::publish_compaction` | Retired owned worlds and the Store adapter (rows 7, 16; OD-18) | **Delete** with those rows. Store effects become ordinary events. `replication`, `index` and `tx` are not Codex, but coordinate with row 7 |
| D12 | Table retirement inside the catalog (`RetireTable`, `InsertTrie_Retired`, `TableTries::retire`, `TableRetirements::due` with its time-based "retention has passed") | G6.2: removing readable history is a history operation | **Move** to the logical table catalog (P3). `live` is filtered by the table existing at the cut. In-flight `Replace`s for the table are rejected automatically, because their inputs leave `live` |
| D13 | Expiring-transaction-metadata special path (JOB `stores_expiring_transaction_metadata`; CAT-RS `if expiring_metadata && shard == Shard::root(1, None)`; MERGE erase omission) | G10.5 and R8 (receipts physically removed) | **Fold** into the general `elide` flag with the `lowerSet` precondition (M4). Any table may use it |
| D14 | Artefact records on tries, group- and pack-scoped artefacts with "obsolete member" rules, entity and term directories, the search manifest (TC `AddArtefact`, `RemoveArtefact`; CAT-RS `with_tries`, `with_artefacts_at`) | G4 accelerators (FTS) | **Move** to the search/derived-index boundary. Here they are opaque `FileMeta.artefacts`; `apply` never reads them |
| D15 | `CompactionPublisher` vs `CompactionRelay` vs `ReplicationHandle::publish_compaction` with census (`node/src/database.rs` `PublishCompaction`, `RelayCompaction`) | One record kind | **Fold** to one `publish(Publication) → Outcome`. The relay is a transport. **[Codex]** (`node`) |
| D16 | Job selection determinism as a guarantee (CAT COMP01; CA "Coordination-free … Both job selection and output must be deterministic") | None. Any `inputs ⊆ live` is safe (M1, R1) | **Policy** (OD-C5): unverified for safety, with one lemma that every job is acceptable at its base |
| D17 | `HeldView::catalog_at` around a job; the `defers_trie_releases` early abort (`compaction-input-retired`) | G6.1 in-flight (the hold); the abort is an optimisation | **Keep the hold** (shell obligation S1). The abort is advisory, since `apply` re-checks |
| D18 | The `trie_state` column of the inspection system table (`query/src/system.rs`) | Operator visibility | **Fold** to `live`/`retired`. Operator-visible change (OD-C1) |

### 2.5 Publication routes inventory (all collapse to `step`)

1. Writer-local compactor: `PublishCompaction`, then `ReplicationHandle::publish_compaction`, source log, the leader forwards to the replica log, and every node runs `LeaderAppliesOwnTriesAdded` or replica apply (DBA `LeaderProcessesTriesAdded`).
2. Remote worker through `CompactionRelay` (`node/src/database.rs`, "Publishes a compaction a read-only database produced through the database's writer"). This includes Multi cell workers (`multi/src/process.rs` `local_compaction`). **[Codex]**
3. Compactor reset (`reset_from_primary`, DBA "publishes the replacement compacted files under fresh names before submitting the reset").
4. Checkpoint load (`TrieCatalog::load` from table blocks) and follower refresh (TC `FollowerRefreshes`).
5. Multi SQL checkpoints (`db/src/multi/sql_checkpoint.rs` builds a `TrieCatalog`) and ranked serving (`node/src/multi_serving/ranked.rs` filters `TrieState::Nascent`). **[Codex]**
6. FactStore/owned census path (D11, deleted).

In the kernel, routes 1–3 are `step (replace p)` at the position where `p` lands. Routes 4–5 are `restore (checkpoint c)` with `restore ∘ checkpoint = id` (P5). Route 6 is gone.

---

## 3. Core laws (Lean statements), modules and model verdicts

### 3.1 Denotation (`RTDB.Repr.Den`)

```lean
structure Prec where sys : Int; ord : Nat  deriving DecidableEq, Ord   -- lexicographic, total
inductive Op | put (img : Image) | del | erase
structure Event where key : Key; prec : Prec; vt : Span; op : Op
def covers (e : Event) (v : Int) (t : Int) : Bool := e.vt.contains v && e.prec.sys ≤ t   -- rect = vt × [sys, ∞)

def frontier (S : Multiset Event) (k : Key) : WithBot Prec :=
  (S.filter (fun e => e.key = k ∧ e.op = .erase)).sup (·.prec)
def winner (S : Multiset Event) (k : Key) (v t : Int) : WithBot (Prec × Op) :=   -- max by prec
  (S.filter (fun e => e.key = k ∧ e.op ≠ .erase ∧ covers e v t)).sup (fun e => (e.prec, e.op))
def den (S) : Den := fun k => (frontier S k, winner S k)
instance : SemilatticeSup Den      -- pointwise sup
def clip (f : WithBot Prec) (w : WithBot (Prec × Op)) := if w.map (·.1) > f then w else ⊥
def norm (d : Den) : Den := fun k => ((d k).1, fun v t => clip (d k).1 ((d k).2 v t))
def obs (d : Den) (k v t) : Option Image :=
  match clip (d k).1 ((d k).2 v t) with | some (_, .put i) => some i | _ => none
```

| ID | Theorem | Notes |
| --- | --- | --- |
| **D1** `den_add` | `den (A + B) = den A ⊔ den B` | Immediate from `sup` over a union. This is the whole compositionality argument |
| **D2** `obs_den_eq_point` | `obs (den (events H)) k v t = Core.Temporal.point H t k v` | Links this module to the single `Ref`. Ports `History.scan_refines_point` and `erase_masks_older_events` with `Prec` in place of list order |
| **D3** `norm_congr` | `norm a = norm b → norm (a ⊔ c) = norm (b ⊔ c)` | Clipping commutes with join when frontiers are equal. Equal frontiers are part of `norm a = norm b` |
| **D4** `obs_norm` | `obs (norm d) = obs d` | |
| **D5** `den_perm` | `den` depends only on the multiset | Order independence. With total `Prec` there are no ties, so input order, scan precedence and page ordinal are irrelevant |
| **D6** `row_identity` | `winner` returns `(prec, op)`, and `prec` is the event identity | Range answers that expose row identity, endpoints or cardinality are functions of `norm ∘ den` (FV "Point and range answers": "a row origin contributes at most one visible answer"). Fragmentation is therefore unobservable |

### 3.2 Merge (`RTDB.Repr.Merge`)

`mergeSpec route elide pages` takes four steps:
1. Sort by `(iid ↑, prec ↓)`, which is `drain` from today's `CompactionMerge.lean`.
2. Fold a per-key `Ceiling` over the sorted run (today's `Ceiling.lean` and `CompactionIntervals.clip`).
3. Drop events whose visible region is empty. A masked event is dropped. An erase marker is dropped only if `elide`.
4. Route each event by `part` and by `class` (`route = Partition p`, recency to class) or keep the given class (`route = Preserve`).

| ID | Theorem | Notes |
| --- | --- | --- |
| **M0** `merge_perm_sorted` | The output rows of step 1 are a sorted permutation of the input rows | Ports `CompactionMerge.drain_agrees_with_flatten_and_sort` |
| **M1** `merge_preserves_norm` | `¬elide → norm (den (outputs (mergeSpec r false I)).join) = norm (den I.join)` for **any** `I` | The core COMPACT-1 law. Uses D1, D3 and M2 per key |
| **M2** `drop_invisible` | If `e` is never the clipped winner at any point of `den S`, then `norm (den (S.erase e)) = norm (den S)` | Covers both superseded events and events masked by an erase. Fragmenting `e` into its visible pieces (today's `normalize`) is the same law, applied piece by piece: ports `normalization_preserves_visible_winners` and `normalization_preserves_arbitrary_surrounding_history` |
| **M3** `route_partition` | Routing is a partition of the merged multiset: `Σ_class Σ_part outᵢ = merged` | Layout (pages, IID trie, recency cells) preserves the row multiset. Ports `Compaction.partitioned_point_refines_the_reference`, `CompactionPlanner.read_part_preserves_matching_occurrences` and `MemoryTrie.regrouping_preserves_observations` |
| **M4** `elide_sound` | If `elide`, and every event in the context `R` with key `k` has `prec > frontier I k`, then `norm (den (O + R)) = norm (den (I + R))` | The side condition is exactly `lowerSet`, given `sys_range` claims and strict system time (OD-4) |
| **M5** `recency_upper` | `I ⊆ S → trueRecency S e ≤ recency I e` | Recency computed over a subset over-approximates. This makes class routing sound for any job, including one that misses newer superseding files |
| **M6** `claims_hold` | Every output event satisfies its file's `part`, `class.ceiling ≥ recency`, `sys_range`, and `has_erase` claims | Feeds Q1. Erase markers always route to `Current` (CA "Native compaction assigns infinite recency to an erase marker") |

### 3.3 Catalog (`RTDB.Repr.Catalog`)

Let `content : Name → Multiset Event` be the abstract meaning of the stored bytes. It is fixed by the digest under A-obj.
`Rep c E := norm (den (Σ n ∈ c.live, content n)) = norm (den E)`, where `E` is the event multiset of the flushed prefix. The live index joins as one more summand (flush boundary).
`Valid p` holds when `p` is the output of `mergeSpec` over `p.inputs`, as M1 and M4 describe.

| ID | Theorem | Notes |
| --- | --- | --- |
| **R1** `replace_preserves_rep` | `Rep c E → accept c p → Valid p → Rep (step c q (.replace p)).1 E` | Uses D1, D3 and M1 or M4: `live' = (live \ inputs) ∪ outputs` |
| **R2** `reject_noop` | `¬accept c p → (step c q (.replace p)).1 = c` | Definite and side-effect free. Rejected names are known from `H`, so they are dead (R5) without a `close` |
| **R3** `atomic_swap` | For each name, `n ∈ live (step …) ↔ (n ∈ live ∧ n ∉ p.inputs) ∨ n ∈ p.outputs.names`, and `retired n = q` exactly for `n ∈ p.inputs` | Inputs leave `live` at the position where the outputs enter it, and never earlier |
| **R4** `never_relive` | Along any history, a name that has left `live`, or was never accepted and lies below `floor`, is never in `live` again | Needs freshness, `floor` monotonicity, and `forget n` only when `n.base < floor` |
| **R5** `stray_dead` | `n ∉ files ∧ n.base < floor → ∀ later c', n ∉ c'.live` | Lets P6 delete crash leftovers. Today's stale high-water rule is a weaker, policy-dependent version |
| **R6** `retry_idempotent` | `step (step c q₁ (.replace p)).1 q₂ (.replace p) = ((step c q₁ (.replace p)).1, Rejected .inputsNotLive)` when the first was accepted | Lost publication replies need no extra mechanism |
| **R7** `deletable_safe` | `deletable c n h → ∀ hold at position p ≥ h, n ∉ (catalogAt p).live` | The G6 link. P6 proves that no read outside a hold exists |
| **R8** `fold_det` | `catalogAt p = foldl step init H[..p]` | Every node and recovery holds the same catalog at the same position (G1, G8). Trivial, but it is the theorem that route 3 (reset) and routes 4–5 must instantiate |

### 3.4 Pruning and cuts (`RTDB.Repr.Prune`, `RTDB.Repr.Cut`)

| ID | Theorem | Notes |
| --- | --- | --- |
| **Q1** `prune_sound` | `¬ mayBeVisible m t → claims m (content n) → ∀ k v, obs (den S) k v t = obs (den (S - content n)) k v t` | Historical-class files whose `ceiling ≤ t` hold no event visible at `t`. Erase markers are never in a historical file (M6). Same shape for `part` and page statistics (CAT SCAN02, SCAN06) |
| **C1** `cut_substitution` | Let `cut c S := S.filter (·.prec.sys ≤ t_c)`. If no ERASE with `sys ∈ (t_c, t_p]` exists in `E_p` for key `k`, then for all `t ≤ t_c`, `obs (den E_p) k v t = obs (den E_c) k v t` | Lets a token at `c` be answered from a later compacted catalog unless an erase intervened. In that case the reader uses its held catalog or refuses (G11.2, G5.4). Because of strict system time (OD-4), `sys ≤ t_c ↔ position ≤ c`, so compacted files need no positions |

### 3.5 Lean module structure

```
RTDB.Core.Temporal        (W4; imported)  Event, Prec, point
RTDB.Core.Values          (imported)      IID order ↔ base-4 path (TrieSiblingOrder moves here)
RTDB.Repr.Den             D1–D6
RTDB.Repr.Merge           mergeSpec; M0–M6
RTDB.Repr.Layout          pages, IID trie, recency cells preserve the multiset (part of M3)
RTDB.Repr.Prune           Q1
RTDB.Repr.Cut             C1
RTDB.Repr.Catalog         Catalog, step, accept, deletable; R1–R8
RTDB.Repr.Compaction      COMPACT-1 = R1 ∘ M1 ∘ D2: obs over the catalog equals Core.Temporal.point
```
Every model control (§5.2) is a Lean `example` that must fail to elaborate. The harness checks it the way the existing Lean controls are run.

### 3.6 Model verdicts (this boundary)

| Model | Verdict |
| --- | --- |
| `lean/History.lean` | **Replace** with `RTDB.Core.Temporal` plus D2. Port `scan_refines_point`, `erase_masks_older_events` and `erased_history_cannot_change_fresh_answer` |
| `lean/CompactionMerge.lean` | **Port** to M0. It is the Lean twin of Verus `compaction_heap` |
| `lean/CompactionIntervals.lean` (`clip`, `normalize`, `CompactionHistory`) | **Port** to M2. The cohort theorems become instances of `drop_invisible`. Under OD-C3 they stop being correctness-critical |
| `lean/Compaction.lean`, `lean/CompactionPlanner.lean`, `lean/MemoryTrie.lean` | **Port** to M3 and `RTDB.Repr.Layout` |
| `lean/TrieSiblingOrder.lean` | **Move** to `RTDB.Core.Values` |
| `lean/Ceiling.lean` | **Port** as the refinement of the ceiling fold inside `mergeSpec`, shared with query |
| `lean/ExactTemporalCut.lean` | **Move** to the read boundary. It feeds C1 |
| `lean/TrieWirePaths.lean` | **Keep** under Layout if it covers the persisted trie encoding. Not read in detail; confirm |
| `lean/JvmTriePendingLogs.lean` | **Discard** (row 25) |
| `lean/HostedTrieRelease.lean` | **Retire** with hosted retirement routes (row 17); P6 owns the replacement |
| `multi/lean/Recency.lean`, `TemporalCeiling.lean`, `TemporalHistory.lean`, `TemporalProjection.lean`; `ordered-index/Temporal.lean`, `Buckets.lean` | **Merge** into `Core.Temporal`, `Repr.Merge` (M5) and `Core.Values`. Three temporal references collapse to one (`00-guarantees.md` §7) |
| TLA `CompactionGroup.tla`, `CompactionOverlap.tla` | **Retire** under OD-C1: they model nascent groups and watermark promotion, which no longer exist. Conflicts with `00-guarantees.md` §7 (K1) |
| TLA `TrieGcRetry`, `HostedTrieReclamation`, `HostedTrieRelease`, `CatalogCutPublication`, `CatalogAdmissionFloor`; multi `RTDBCatalogReaderBatch*` | **Hand to the reclamation boundary.** `HostedTrie*` retire with row 17 |
| New TLA module `CompactionPublication` inside the composed `RTDB.tla` | **Add:** bounded exploration of R1–R7 with concurrent, duplicate, crashed and late jobs, the collector, `close`, `forget` and held readers. Checks the liveness "every written name is eventually live, retired or below the floor" under fairness |
| Verus `compaction_heap` | **Keep and re-link** to M0. Under OD-C3 the key shrinks to `(iid, sys ↓, ord ↓)`; the `source_precedence` and `page_ordinal` components go |
| Verus `iid_partition`, `trie_leaf_merge`, `trie_leaf_load`, `ceiling`, `temporal_admission` | **Keep and re-link** to M3 and the ceiling fold |
| Verus `tiered_publication` | **Retire** (D2) |
| Verus `catalog_reclamation` | **Split.** `block_is_eligible` goes to P6. `all_held_members_scheduled` retires with groups |
| Verus `trie_retirement_intent`, `trie_removal_receipt` | **Hand to P6.** They become `forget` preconditions |
| Verus `live_iid_contents` | Flush boundary |

---

## 4. Rust shape and the Verus ↔ Lean link

### 4.1 Verified kernel versus shell

| Kernel function (pure, Verus) | File (new or changed) | Lean twin |
| --- | --- | --- |
| `merge_task` | `rust/crates/maintenance/src/merge/core.rs` (new; extracted from `merge_tasks` and `resolve_same_time`) | `Repr.Merge.mergeSpec` |
| `row_heap::{from_pages, take_minimum}` | `maintenance/src/merge/row_heap.rs` (exists) | `Repr.Merge.drain` (M0) |
| `ceiling_step`, `event_step::recency_step` | `rust/crates/temporal/src/{ceiling_step,event_step}.rs` (exist) | ceiling fold in `mergeSpec`; M5 |
| `recency_partition` | `maintenance/src/merge.rs` (move to `core.rs`) | `Repr.Merge.classOf` |
| `base4_bucket`, `matches_path` | `trie/src/partition_step.rs`, `merge/planner.rs` | `Core.Values.bucket` |
| `catalog::kernel::apply`, `accept`, `deletable` | `rust/crates/index/src/catalog/kernel.rs` (new; replaces `TableTries::apply`, `ShardValue::*`, `tiered_publication.rs`) | `Repr.Catalog.step`, `accept`, `deletable` |
| `catalog::prune::may_be_visible` | `rust/crates/index/src/catalog/prune.rs` (new; the trie-key ceiling logic now spread across scan selection) | `Repr.Prune.mayBeVisible` |

**The shell** keeps `SegmentCompactor::execute` and `execute_job` (I/O, budgets, spill, the retry under memory pressure, upload), `available_jobs` (policy), the drivers and observers.
It has three obligations, each enforced by construction rather than proof:
- **S1:** inputs are read only under `HeldView::catalog_at(base)`. This exists today (MERGE `execute`).
- **S2:** a `Publication` is built only from `Uploaded` tokens, which `ObjectStore::create` returns after a completed create-once put of both files.
- **S3:** `base` is the position of the held cut.
Trace validation against `CompactionPublication` covers interleavings.

### 4.2 Verus laws

| Area | `ensures` |
| --- | --- |
| `compaction_merge` (new) | `merge_task(pages, r, e) == Ok(out) ==> out@ == merge_spec(pages@, r, e)`; `!sorted(pages@) <==> result is Err(OrderError)` |
| `catalog_replace` (new) | `apply(c, q, rec).1 == Accepted <==> accept_spec(c@, rec@)`; `apply(c, q, rec).0@ == step_spec(c@, q, rec@)`; `Rejected ==> apply(c, q, rec).0@ == c@` |
| `recency_prune` (new) | `!may_be_visible(m, t) <==> m.class is Historical && ceiling_micros(m.class) <= t` (with the exact-on-ceiling convention of CA `HistoricalPartitionCalendar`) |
| `compaction_heap` (kept) | As today, re-keyed |

### 4.3 Link equivalences

Each Verus `laws.rs` names its Lean definition. A generated check compares the `spec fn` text with a projection of the Lean definition, using the `verification/lean/*.py` projection pattern in reverse, as `00-guarantees.md` §7 prescribes.

| Verus `spec fn` | Lean definition | Representation map |
| --- | --- | --- |
| `prec_lt(a, b)` | `Prec` `Ord` instance | `(Timestamp i64, u32)` ↦ `(Int, Nat)` |
| `ordered_keys` (row_heap) | `Merge.sortKey` order | `(iid u128, sys, ord)` ↦ `(Nat, Int, Nat)`; heap direction documented |
| `merge_spec` | `Merge.mergeSpec` | `RowRef` ↦ event index; `Interval` ↦ `Span` (half-open) |
| `class_of(recency, p)` | `Merge.classOf` | `CivilDate` ↦ epoch day |
| `accept_spec`, `step_spec` | `Catalog.accept`, `Catalog.step` | `OrdSet<Name>` ↦ `Finset Name`; `Pos` ↦ `Nat` |
| `deletable_spec` | `Catalog.deletable` | `Option<Pos>` ↦ `Option Nat` |
| `may_be_visible_spec` | `Prune.mayBeVisible` | |

A differential `#eval` of `mergeSpec` and `Catalog.step` against the Rust functions over seeded cases backs the textual link. PRG W4's 4,096-observation trace is the template.

---

## 5. Other evidence

### 5.1 Native replays and differential tests (crate-scoped)

1. **Random-job refinement** (`maintenance/tests/refinement.rs`, new). Generate a history with puts, deletes, erases, valid-time corrections, many ops per entity per transaction, and boundary IIDs. Flush it to L0. Then repeatedly pick a **random subset** of live files and an `elide` setting allowed by `lowerSet`, run the real `SegmentCompactor` over a local store, and `apply`. After every step, compare SQL answers at every cut and system time with the Lean `#eval` oracle, or its Rust port in `temporal` tests. Include `FOR ALL SYSTEM_TIME` range answers with row identity. M1 says any subset is valid, so this is far stronger than replaying the job calculator.
2. **Route equivalence.** For the same job, publish through the writer, through `CompactionRelay`, after a writer change, and after restart and replay of `H`. Then compare `Catalog` values with `==`, which R8 requires.
3. **Crash matrix.** Kill the job after the data put, after the meta put, after append but before reply, and after reply. Check that no read fails and that every name ends live, retired or stray, with strays deleted after `close`.
4. **Hold interaction.** A reader holds cut `c`. A `Replace` at `q > c` retires its inputs. The collector must not delete them until release. Repeat with an ERASE in `(c, q]` and check C1's refusal after `D`.
5. **Existing evidence to keep:**
   - `maintenance/tests/merge.rs`, minus `compaction_of_a_jvm_checkpoint_matches_the_jvm_output_events` (JVM parity, row 25) and `compaction_uses_scan_precedence_at_every_naming_epoch` (D6);
   - `conformance/src/simulation/compaction.rs`;
   - the FV "mixed IID depths and recency branches … six partitions" replay.

### 5.2 Negative controls (each must fail a named law)

| Mutation | Must fail |
| --- | --- |
| Reverse system-time order in the heap key (exists: `compaction_heap.reverse_system_time`) | Verus `compaction_heap`; M0 |
| Drop an event whose polygon is non-empty (`system_to > event.system_from` changed to `>=`) | `compaction_merge`; replay 1 |
| Omit erase markers with `elide` but without `lowerSet` | M4 (Lean `example`); `catalog_replace`; replay 1 (an old put resurfaces) |
| Compute recency with `min` instead of `max` over ranges, or route at `ceiling − 1 week` | M5 and Q1; `recency_prune`; replay 1 (a historical row goes missing) |
| `apply` adds outputs without retiring inputs | R1 (duplicate range rows); `catalog_replace` |
| `apply` retires inputs without checking `inputs ⊆ live` | R1 (gap); R6 |
| Accept `base < floor` | R4 and R5; TLC `CompactionPublication` (a late job revives a deleted stray) |
| Collector deletes a stray before `close` lands | TLC; crash matrix |
| Collector uses `retired n < now − 24h` instead of holds | R7; replay 4 |
| Publication built before the meta put completes (shell) | trace validation; crash matrix |
| Route an event to the wrong IID bucket (exists: `iid_partition.drop_last_digit`) | `iid_partition`; M3 |
| Close the upper valid-time bound of a fragment | M2; `ceiling` controls |

---

## 6. Implementation steps

These are ordered. Rules for every step:
- Tests are crate-scoped (`cargo test --locked -p <crate> <filter>`). No workspace builds and no Gradle (AGENTS.md "Fast iteration mode").
- Verus and Lean runs use `verification/run.py` with the area filter.
- Tidy (equivalence) commits are separate from behaviour commits.
- **[Codex]** marks steps that touch `node`, `server/src/multi/**`, `db/src/multi/**` or `rust/crates/multi/**`.

| # | Step | Files | Gate (objective) |
| --- | --- | --- | --- |
| 0 | Lean: `RTDB.Repr.{Den,Merge,Layout,Prune,Cut,Catalog,Compaction}` with D1–D6, M0–M6, R1–R8, Q1, C1. Depends on `RTDB.Core.Temporal` existing (W4) | `verification/lean/RTDB/Repr/*.lean` (new package per §7 of `00-guarantees.md`) | `lake build RTDB.Repr.Compaction` succeeds. `#print axioms` shows only `propext`, `Classical.choice` and `Quot.sound`. Every §5.2 Lean `example` control fails to elaborate |
| 1 | **Tidy:** extract `merge/core.rs` (`merge_task`, `EventHead`, `Piece`) from `merge_tasks` and `resolve_same_time` with no behaviour change. Delete `rtdb_trie::EventMerge` and repoint its two tests at `row_heap` | `maintenance/src/merge.rs`, `merge/core.rs`, `trie/src/{lib,merge}.rs`, `trie/tests/contracts.rs`, `index/tests/live_index.rs` | `cargo test --locked -p rtdb-maintenance merge`; `-p rtdb-trie`; `-p rtdb-index live_index`. On the existing `tests/merge.rs` fixtures, output page events are identical before and after |
| 2 | Verus area `compaction_merge` over `core.rs`, linked to `mergeSpec`; re-link `compaction_heap` | `verification/verus/compaction_merge/*`, `maintenance/src/merge/core.rs` annotations | `run.py` area passes with `min_verified_functions`. Each declared control fails at its declared function |
| 3 | **OD-C3:** persist the operation ordinal; `Prec = (system_from, ordinal)` total; delete `resolve_same_time` as correctness, the `erase_times` hack, `source_precedence`, `page_ordinal` and `scan_precedence` tie-breaks, and the naming-epoch tie policy | `types/src/time.rs` (`EventHeader::precedence`), `format/src/data*.rs` (schema), `index/src/live.rs` (flush writes ordinal), `maintenance/src/merge{,/core,/row_heap,/planner}.rs`, `query/src/scan.rs` (heap key) | `-p rtdb-format`, `-p rtdb-index`, `-p rtdb-maintenance`, `-p rtdb-query scan`. Replay 1 at 1,000 seeds agrees with the oracle. Verus `compaction_heap` re-verifies with the shorter key |
| 4 | **OD-C1:** catalog kernel `index/src/catalog/{kernel,prune}.rs`; proto `Publication { base, inputs, outputs, elide }` replaces `TriesAdded` for compaction; delete D1, D2, D13's special path and D18's states; one job per group in `job.rs`; `execute_job` emits one `Publication` | `index/src/trie_catalog.rs`, `index/src/tiered_publication.rs` (delete), `format/src/log` proto, `maintenance/src/{job,merge,publication,driver}.rs`, `replication/src/driver.rs` (`publish_compaction` without census), `query/src/system.rs`, `vector/src/shortlist.rs` (`scan_precedence` user); **[Codex]** `node/src/database.rs` (`PublishCompaction`, `RelayCompaction` types), `node/src/multi_serving/ranked.rs` (`TrieState::Nascent` filter), `node/src/node/owned_usage.rs`, `db/src/multi/sql_checkpoint.rs` (`TrieCatalog` construction) | `-p rtdb-index catalog`; `-p rtdb-maintenance jobs`; new Verus `catalog_replace` passes and its controls fail. **[Codex]** parts land as a patch proposal to the Codex lane, or after it merges, compiled with `-p rtdb-node --no-run` and checked by the lane owner |
| 5 | **OD-C2:** opaque `Name`, create-once `ObjectStore::create` returning `Uploaded`, `floor` and `close`; delete naming epoch, `reset_epochs`, positional keys and D5; compactor reset becomes `Replace(live)` | `format/src/keys.rs`, `storage/src/object_store.rs` (+ s3/gcs/azure create-once), `index/src/{trie_catalog,replayed_reset_epochs}.rs`, `maintenance/src/merge.rs`, `replication` (reset path); **[Codex]** any `node` and recovery callers of `reset_from_primary` | `-p rtdb-storage create_once`; `-p rtdb-index`; crash matrix (§5.1 item 3) passes on the local store; TLC `CompactionPublication` stray mutations fail |
| 6 | Collection under P6: `deletable` replaces `garbage_tries`, `garbage_lifetime` and the L0 exemption (D9, D10). Depends on the reclamation boundary's ledger and OD-7 | `maintenance/src/gc.rs`, `maintenance/src/retention.rs`, `index/src/trie_catalog.rs`; recovery-root holds **[Codex]** where in recovery | `-p rtdb-maintenance gc`, with new tests: a held reader keeps a retired input, and an unheld retired L0 is deleted. Replay 4 passes |
| 7 | Delete owned and positioned compaction branches (D11) with rows 7 and 16 | `maintenance/src/merge.rs`, `replication/src/fact_history.rs`, `format` owned fields | `-p rtdb-maintenance`; `-p rtdb-replication`. Coordinate with the `tx` row-7 owner |
| 8 | **OD-C4:** one layout; delete `opt_in_221` and `within_file_recency_branching`, and make cell width and partition parameters | `maintenance/src/merge{,/layout}.rs`, `server/src/config/*` (non-Multi), `config` | `-p rtdb-maintenance layout`; replay 1 with each parameter value |
| 9 | Native refinement harness (§5.1 items 1–4) and controls | `maintenance/tests/refinement.rs`, `temporal/tests` oracle | Passes at the stated seeds. Every §5.2 native control fails |
| 10 | TLA `CompactionPublication` in `RTDB.tla`; retire `CompactionGroup` and `CompactionOverlap` | `verification/tla/*` | TLC passes the small configuration. Every mutation configuration reports its invariant violation |
| 11 | Allium narrative: `compaction.allium` and `trie-cat.allium` rewritten as non-normative descriptions of §2 (row 27) | `dev/doc/{compaction,trie-cat,db}.allium` | Review only; no build |

Steps 1, 2 and 0 can run in parallel now. Step 3 waits for OD-4 and OD-C3. Steps 4–5 wait for OD-C1 and OD-C2. Step 6 waits for the reclamation boundary.

---

## 7. Owner decisions

**OD-C1. Compaction publishes one atomic `Replace` naming its inputs. The nascent state, inferred supersession and per-bucket groups go.**
Changes TC's state machine and rules, CA's "minimal re-work" design constraint, CAT COMP08 (becomes R3), the persisted `TrieState` and `garbage_as_of`, and the operator-visible `trie_state` values of the inspection table.
- (a) Keep implicit supersession and nascent groups.
- (b) Explicit inputs, one job per complete replacement.

**Recommend (b).** It makes safety independent of selection policy. That independence is what lets a random-subset differential test (§5.1) exercise it. It also deletes the area where TLC already found a Rust regression.

**OD-C2. Names are opaque and unique by create-once. A `floor` fences strays. Byte-identical output is not required.**
Changes SR "Positional names" (the R3 increment on main, `ae7b66e10` per PRG), CA `OutputDeterministic`, MREAD "accepts only identical bytes", and CAT COMP06.
- (a) Keep positional and epoch names, adding create-once adoption.
- (b) Opaque names, with `close(q)` and `forget` under `n.base < floor`.

**Recommend (b).** With deterministic names, closing a crashed job's name blocks that job forever. Byte determinism ties correctness to codec reproducibility, which no reader observes (DEC-20).

**OD-C3. Persist a total event precedence `(system_time, ordinal)`.**
Depends on OD-4. It is a storage-format hard cutover.
- (a) Keep `commit_position` with same-time normalization and the tie-breakers.
- (b) Persist the operation ordinal; same-time normalization becomes an optimisation.

**Recommend (b).** `den` becomes order-free (D5). The heap key loses two components. The `erase_times` special case disappears. Row identity in range answers becomes intrinsic (D6).

**OD-C4. One physical layout.**
Retires `opt_in_221` and the XTDB v2.2.1 interchange, under OD-20. Recency-cell widths, partition granularity, run-end IIDs and page size become parameters covered by M3.

**Recommend: adopt**, choosing the recency-carrying layout.

**OD-C5. Compaction scheduling is policy.**
Retires CAT COMP01 and CA's "Coordination-free … Both job selection and output must be deterministic" as requirements. Any node may run any job without risk to safety. The default scheduler is the writer, or the cell worker in Multi.
- Read amplification (live files per shard) and reclaim lag are G14/G20 SLOs measured in qualification (OD-21), not theorems.

**Recommend: adopt.** **[Codex]** for Multi worker assignment (`multi/src/process.rs` `local_compaction`).

**OD-C6. Erase-marker elision is a general, checked capability (M4), not an expiring-metadata special case.**
No guarantee changes. It needs owner sign-off because it changes when erased payload bytes leave live files. For ordinary tables that remains key destruction (G12.4), unchanged. For the receipt table it keeps R8 working.

**Recommend: adopt.**

**OD-C7. Table retirement leaves the compaction catalog** and becomes a logical history operation (G6.2).
Its "retention has passed" trigger (`TableRetirements::due`) must name its floor in `H` rather than read a clock.

**Recommend: adopt**, jointly with the reclamation boundary.

Existing ODs this draft relies on: OD-4 (strict time; used by C1 and M4), OD-7 (holds, not the window), OD-18 and row 7 (owned and Store paths), OD-20 (JVM parity), OD-21 (liveness parameters).

---

## 8. Conflicts and findings in the repository

- **K1.** `00-guarantees.md` §7 lists `CompactionGroup` among the TLA models "kept for bounded exploration". Under OD-C1 its subject (nascent sibling groups) no longer exists. Recommend retiring it and `CompactionOverlap`, and adding `CompactionPublication`.
- **K2.** SR's Mechanisms table lists "Permanent L0 retention" under **Deleted**. At `79843c049f`, `TrieCatalog::garbage_tries` still excludes `level() == 0`, `without_tries` skips L0 for ordinary tables, and MREAD says "L0 recovery files are excluded". TC's open question "What retains L0 recovery files after an L1C supersedes their serving entries?" is answered by P6 holds (D10).
- **K3.** CA's contract `OutputDeterministic` ("every node that runs the job writes identical files") conflicts with DEC-20 and row 22. MREAD itself says "Cross-JVM Arrow byte identity remains unverified".
- **K4.** CA says erase markers get infinite recency "preserving their merge order in the current output", and MERGE forces `recency = Timestamp::MAX` for erase-adjacent same-time events through `erase_times`. That is a tie workaround, and it disappears under OD-C3.
- **K5.** MREAD vs `block-gc.allium`: "`block-gc.allium` describes a zero-retention sweep followed by failure. The pinned collector validates positive retention… The discrepancy is unresolved". This belongs to P6, but D9 removes the setting either way.
- **K6.** FV and PRG W5 name Verus areas `iid_partition` and `tiered_publication` as compaction evidence. `tiered_publication` verifies `can_publish`, the group-completion predicate D2 deletes, so its proof is evidence for a mechanism, not for COMPACT-1.
- **K7.** `ReplicationHandle::publish_compaction` performs an owned-schema "census" after apply. It compares `data_file_size` and `published_files` and returns `uncovered("The receiver retained the preceding FactStore history")`. A publication outcome is thereby decided outside `apply`, which breaks R8's "one transition" property. It is deleted with D11.
- **K8.** `00-guarantees.md` primitive P4 says "every physical step … proved `α`-preserving". This draft sharpens that to `norm ∘ den`-preserving in every context (D3). Plain `α` equality is false for compaction, because masked and invisible events are dropped, so P4 should be stated up to `norm`.

---

## Appendix: files read (at `79843c049f`)

`AGENTS.md`; `dev/doc/{compaction,trie-cat,db}.allium` (compaction flow sections); `dev/doc/structural-redesign.adoc` (Coordinates, GC-1/2, DUR-2, LIVE-2, Mechanisms); `dev/doc/rtdb-formal-verification-design.adoc` (Point and range answers, Abstraction, COMPACT-1, A07, Compaction rows); `dev/doc/rtdb-engine-proof-properties.md` (SCAN, IDX, COMP); `verification/PROGRAMME.md` (W4, W5, R-increments); `verification/README.adoc` (runner); `rust/crates/maintenance/{README.adoc,src/{lib,job,publication,retention,merge,merge/planner,merge/row_heap,gc}.rs}`; `rust/crates/trie/src/{lib,merge}.rs`; `rust/crates/index/src/{trie_catalog,tiered_publication}.rs`; `rust/crates/temporal/src/lib.rs` (interfaces); `rust/crates/types/src/time.rs` (`EventHeader::precedence`); `rust/crates/node/src/database.rs` (publishers, relay); `rust/crates/replication/src/{driver,maintenance_class}.rs`; `verification/lean/{History,Compaction,CompactionIntervals,CompactionMerge,CompactionPlanner,Ceiling,TrieSiblingOrder,MemoryTrie,ExactTemporalCut}.lean` (headers or full); `verification/tla/{CompactionGroup,CompactionOverlap}.tla`; Verus `area.json` for `compaction_heap`, `trie_leaf_merge`, `ceiling`, `temporal_admission`, `catalog_cut`, `catalog_reclamation`, `trie_retirement_intent`, `trie_removal_receipt`, `iid_partition`, `tiered_publication`.
Logkeeper: `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/00-guarantees.md` and `3-history.md` (headers). `2-takeover.md` now exists. A grep finds no compaction content in it, and nothing in this draft depends on it.
