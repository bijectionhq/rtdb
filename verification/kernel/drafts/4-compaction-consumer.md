# RTDB boundary 4: compaction refinement (consumer-first draft)

2026-12-02. Lens: **consumer-first**.
RTDB snapshot: `79843c049f`, read only through `git show`, `git ls-tree` and `git grep`.
Nothing was built or run.
`origin/main` has since moved to `4c85434948` (7 commits).
In the scope of this boundary, those commits touch only `rust/crates/index/src/branches/store/closure_fence.rs`, which is the Store adapter (step-0 row 16), and one line of `allium/live-index.allium`.
No finding below depends on them.

Inputs:
- step 0: `/Users/sachaichbiah/code/rtdb-kernel-design/00-guarantees.md`, cited as **G1–G22**, **OD-n**, **DEC-n** and **row n** (section 6);
- the sibling reclamation draft: `drafts/2-reclamation-proof.md`, cited as **2-R1 … 2-R14** and **2-OD-Rn**;
- Logkeeper: `lk-kernel-design/verification/kernel/00-guarantees.md`, cited as **LK G6** (retention). Compaction needs nothing else from Logkeeper.

Path abbreviations (all at `79843c049f`):

| Short | Path |
| --- | --- |
| **CA** | `dev/doc/compaction.allium` |
| **TCA** | `dev/doc/trie-cat.allium` |
| **FV** | `dev/doc/rtdb-formal-verification-design.adoc` (COMPACT-1 at line 250, mutation table near line 1286) |
| **CAT** | `dev/doc/rtdb-engine-proof-properties.md` §10 (COMP01–COMP12), §8 (IDX) |
| **PRG** | `verification/PROGRAMME.md` (W5 at lines 51 and 216–230) |
| **TOUR** | `dev/doc/high-level-tour.adoc` (line 17; "If two compactors _do_ pick the same task…") |
| **SR** | `dev/doc/structural-redesign.adoc` (line 142 "Positional names"; line 249 compactor reset) |
| **MW** | `dev/doc/rtdb-multi-writer-driven.md` ("Native SQL reads", lines 597–660) |
| `job.rs`, `merge.rs`, `driver.rs`, `publication.rs`, `gc.rs` | `rust/crates/maintenance/src/…` |
| `row_heap.rs`, `planner.rs` | `rust/crates/maintenance/src/merge/…` |
| `trie_catalog.rs`, `tiered_publication.rs`, `trie_membership.rs`, `partition.rs` | `rust/crates/index/src/…` |
| `log.proto` | `core/src/main/proto/xtdb/log/proto/log.proto` |

---

## 0. The answer in one paragraph

The hypothesis is **confirmed in substance, but the mechanism is wrong in three places, and the hypothesis is incomplete in one.**

**What holds.**
Every way the engine changes the set of files that serve reads preserves the history relation.
Today there are eleven such publication routes (§1.3).
The pure functions that merge, normalize and route events are the right Verus targets.
Lean already proves the hardest piece for point reads: `normalization_preserves_arbitrary_surrounding_history` (`verification/lean/CompactionIntervals.lean:278`).

**Three mechanisms are wrong.**
1. **Supersession is inferred, not stated.**
   A compaction publication (`TriesAdded`, `log.proto:85`) carries its outputs but **not its inputs**.
   The catalog decides what the outputs supersede by rule: by block index, partial size and group completion (`trie_catalog.rs:97` `supersede`, `:140` staleness, `:198` `can_publish`).
   So "the superseded set equals the job's inputs" is a global invariant over `job.rs` and `trie_catalog.rs` together.
   Nothing proves it; it is W5's open obligation 1 (PRG).
   The kernel replaces this with one explicit primitive, `replace(inputs, outputs)`. It refuses unless every input is still serving.
   The invariant then becomes a local precondition, checked where it matters: at apply time, on the writer, in history order.
2. **Precedence lives in file layout, not in the event.**
   Ties are broken by "persisted scan precedence, followed by original row ordinal and metadata leaf visitation order" (CA `MergePreservesInputScanPrecedence`; `merge.rs:877`).
   One special case exists only so that routing cannot reorder an erase cohort: `merge.rs:970` says "Splitting an erase from same-time events lets trie precedence override operation order".
   `EventHeader` already has the total key `position = (transaction, ordinal)` (`rust/crates/types/src/time.rs:258–272`), but only positioned tables store it.
   If every stored event carries its key, a set of files becomes a **set of events**, and file order, scan precedence and tie policies stop mattering.
3. **Byte-identical output is the wrong retry story.**
   TOUR relies on two compactors that pick the same job writing byte-identical files.
   With fresh names (2-§2.3) and an explicit `replace`, the second publication is simply refused and its files are reclaimed.
   No coordination is needed, and no byte identity either.
   CA `OutputDeterministic` already concedes that "two nodes may record different sets" of artefacts, so the identity claim is false at the level of the publication record anyway.

**The hypothesis is incomplete.**
"Superseded inputs become unreachable only after the output is published" is necessary but not sufficient.
Inputs must stay reachable until the output is published **and** every root at a cut before the publication has been released.
Today's default mode violates the second half: `gc.rs:23` "Readers register nothing, so a read of a catalog older than the window may find its files gone".
The kernel gives each file a life interval `[a, r)` in cuts, set atomically by `replace`; this feeds 2-R6 directly.

**Consumer finding.**
No client observes compaction, except through three things:
- answers (G4);
- spurious errors (G6, G13);
- cost and latency.
The third is **under-specified**: no guarantee says compaction makes progress or bounds read amplification (OD-C7).
Several properties the code works hard to keep have no consumer:
- byte identity;
- deterministic job selection across nodes;
- nascent visibility;
- the `opt_in_221` XTDB format flag;
- naming epochs;
- tie policies.

These are deleted (§2.4).

---

## 1. Guarantees delivered, observers, assumptions

### 1.1 Who observes compaction, and what they rely on

| Observer | What they observe | What they rely on | Guarantee |
| --- | --- | --- | --- |
| SQL / pgwire / Flight client | rows at a cut, including `FOR SYSTEM_TIME` / `FOR VALID_TIME` history | the same rows before, during and after any compaction ("Observe the same basis before, during, and after publication of a partition group", FV COMPACT-1) | G4 |
| Client holding a cursor, portal or exact token | continued reads at an old cut | no "file not found", ever; a definite `rtdb/basis-retired` only at `L` | G5.1, G5.4, G6.1, G13 |
| Recovery operator | restart from a checkpoint while compaction was mid-job | recovered catalog = catalog the writer applied; no half-published group | G8.2, G8.4 |
| Operator / finance / hosted platform | object-store footprint, read amplification, compaction CPU | old inputs eventually deleted; backlog bounded | G7, G20; **no guarantee today** for backlog (OD-C7) |
| Hosted tenant | latency under a neighbour's compaction backlog | fair share of node job slots (`driver.rs` `with_job_slots` shares slots across databases) | G15, G20 (scheduler policy, hosted layer) |
| Data subject / DPO | erased data gone from every file by `D` + bound | compaction never re-materializes erased material into a new file; erasure has a rewrite route | G11, G12 |
| Auditor | the same answers on every node, and on re-running at a token | representation independence | G4, G5.4 |

### 1.2 Guarantees this boundary delivers

| G | Clause delivered | How (laws in §3) |
| --- | --- | --- |
| **G4** (representation half) | Every answer equals `Ref(q, Fold(H[..c]))` whether it is served from the live index, L0, L1C/L1H, tiered tries or a Multi checkpoint pack, and before, during or after any `replace`. It holds across retries, overlapping jobs, relayed publications, restarts and erasure rewrites. | Main theorem **C-REF** from C1–C12 |
| **G4** (pruning soundness, export) | File and page summaries (IID scope, temporal bounds, recency label) over-approximate their contents, so a scan that skips by them loses nothing. | C5, C6, C7 (consumed by the scan boundary) |
| **G6.1** (compaction half) | An input stays present while any root at a cut before its supersession lives. An output is reachable from `alloc` onward. | C14 (bridge to 2-R1, 2-R6) |
| **G7** (compaction half) | A refused, cancelled or crashed job leaves only unpublished names, which become unreachable when the producer ends. | C11, C14 with 2-R5 |
| **G8.2** (catalog half) | The catalog at position `p` is a pure fold of the records through `p`; checkpoint encode/decode round-trips it. | C13 |
| **G12** (interface) | No `replace` published after an ERASE re-materializes the material that ERASE masks, and erasure rewrite is a `replace` instance. | C12 |
| **G13** | Every publication ends in `Applied`, `AlreadyApplied` or a typed refusal; a refusal has no effect. | C10, C11 |

Not delivered here:
- scan pruning logic (scan boundary, consumes C5–C7);
- live-index-to-L0 flush correctness (live-index boundary; flush is a `replace` instance, §2.2, but its merge is the memory trie's);
- the collector (2-reclamation);
- key destruction (G12 boundary);
- search artefacts (search boundary; §2.4 row 14).

### 1.3 Publication routes that change the serving set today

W5 says "every route to publication" (PRG line 51); this is the inventory.

| # | Route | Code | Kernel instance |
| --- | --- | --- | --- |
| P-1 | Block flush: live index → L0 | `replication/src/driver.rs` `adopt_block`, `index/src/partition.rs` | `replace({tail[c₁..c₂]}, {L0})` (interface; live-index boundary owns the merge) |
| P-2 | L0 (+ partial L1C) → L1C + L1H, levelled | `job.rs`, `trie_catalog.rs` `(1, None)` arm | `replace` |
| P-3 | L1H (+ partial L2H) → L2H, levelled | `job.rs`, `trie_catalog.rs` `(2, Some)` arm | `replace` |
| P-4 | Tiered L*n* → 4 × L*n+1*, one job per bucket, promotion when the group completes | `job.rs:75`, `trie_catalog.rs:198`, `tiered_publication.rs` | one `replace` with four outputs (OD-C3) |
| P-5 | Expiring transaction-metadata table: everything ≤ block into one successor, erase markers dropped | `job.rs` (expiring branch), `merge.rs:966`, `trie_catalog.rs` `expiring_metadata` arm | `replace` with `closes_below` |
| P-6 | Read-only node compacts, writer appends (`RelayCompaction`) | `node/src/database.rs:421` **[Codex: node]** | same `replace`, checked on the writer |
| P-7 | Compactor reset: relocate compacted pairs to a recovery file epoch, new naming epoch | `trie_catalog.rs:509` `reset_from_primary`, `replayed_reset_epochs.rs`, `retirement_intent.rs` | **deleted** (fresh names, OD-C1 / 2-OD-R3) |
| P-8 | Default-mode erasure rewrite | `replication/src/driver.rs:1696` `adopt_rewritten_block` | `replace` with an erasure mask (C12) |
| P-9 | Checkpoint load and follower refresh | `TrieCatalog::load`, TCA `FollowerRefreshes` | decode, not re-derivation (C13) |
| P-10 | Multi checkpoint pack (primary runs, entity histories, scan extents) built from `BranchIndex` | `db/src/multi/sql_checkpoint.rs:188` **[Codex]** | `replace(previous pack ∪ suffix, new pack)` |
| P-11 | Table retirement (garbage with no successor) | TCA `RetireTable`; `with_retired_tables` | **not** a representation step: it is a history operation (G6.2) and is out of scope here |

Retry and restart cases, each covered by a law:
- duplicate notification: `trie_catalog.rs:140`, by `max_block_index` → C11;
- epoch-stale notification silently filtered: `partition.rs:483` → C11;
- two compactors on one job → C11;
- crash between upload and publish → C14 / 2-R5;
- crash between append and apply → C13;
- cancellation mid-job → C11, G13.3.

### 1.4 Assumptions (step-0 ids, plus two this boundary needs)

- **A-det.** `merge`, `replace` and the codecs are deterministic. This covers *logical* content only; byte identity is not assumed (§2.4 row 1).
- **A-obj**, **A-node**: as step 0. Compactors are any nodes and may be stale (P-6).
- **A-log**: only for ordering publication records in `H` (writer append; LK G2 in Multi, term-fenced replica log by default).
- **G1.4 strict system time (OD-4)** is a **premise**. With it, `system_from` identifies one transaction per database, and the order key below is unique. Under "may tie" (SR Coordinates), two transactions could share a system time, and precedence would again depend on file order. 2-§9 item 6 already needs strict time for the same reason.
- **A-block (new, derived from G1.2).** Every event of one transaction lies in one L0 block. Batches are atomic, and a block boundary falls between batches. This is what makes same-transaction normalization context-safe (C4).
- **A-key (new; OD-C2).** Every stored event carries `position = (transaction, ordinal)`. Today it does so only on positioned tables (`merge.rs` refuses "Positioned history cannot mix with unpositioned primary pages").

---

## 2. The minimal kernel

### 2.1 State

```
Key      = (iid : Iid, entity_key : Option Bytes, tx : Pos, ordinal : Nat)       -- total, unique (A-key, G1.4)
Event    = { key : Key, system_from : Time, op : Put payload | Delete | Erase, valid : Span }
EventSet = Finset Event                                                           -- unique keys; order is derived, never stored
FileId   = Name                                                                   -- 2-§2.3: (producer incarnation, seq), fresh forever

FileEntry = {
  id      : FileId,
  table   : TableRef,
  scope   : IidPrefix,            -- every event's iid extends it
  label   : Current | Historical (ceiling : Time),   -- recency label
  summary : Summary,              -- temporal bounds, row count, per-page summaries
  events  : EventSet              -- ghost: the file's logical content (decode ∘ bytes)
}

Catalog = {
  serving : TableRef → Finset FileId,      -- the only state a reader consults
  files   : FileId ⇀ FileEntry,            -- serving ∪ superseded-but-not-yet-forgotten
  life    : FileId ⇀ (a : Pos, r : Option Pos),   -- published at a, superseded at r (exclusive)
  erased  : TableRef → Pos                 -- position of the latest ERASE applied to the table (C12)
}

α(cat, tail) = (⋃ { f.events | f ∈ serving }) ∪ tail          -- tail = live-index events not yet flushed
```

That is the whole compaction state.
The following are **not** state:
- `nascent`;
- `max_block_index`;
- `naming_epoch`;
- `garbage_as_of` (replaced by `life.r`, which the collector reads as 2-R6's `r_x`);
- `l1h_recencies`;
- part-group membership.

### 2.2 Primitives (exact signatures; pure, total, sans-IO)

```rust
// rust/crates/index/src/catalog_kernel.rs: the only function that changes `serving`.
pub struct Replacement {
    pub table: TableRef,
    pub inputs: BTreeSet<FileId>,          // exactly the files this publication supersedes
    pub outputs: Vec<FileEntry>,           // fresh names allocated by a live producer (2-alloc)
    pub planned_at: Pos,                   // the catalog cut the job read its inputs at
    pub closes_below: Option<Pos>,         // P-5: inputs are every serving file of the table at or below this cut
    pub erasure: Option<Pos>,              // P-8: the ERASE position this rewrite absorbs
}
pub enum Applied { Applied, AlreadyApplied }
pub enum ReplaceRefusal {
    InputNotServing(FileId),               // stale, overlapping, duplicate or reset-crossed job (C11)
    OutputNotFresh(FileId),                // name already known to the catalog (C11, 2-R3)
    ScopeViolation(FileId),                // output scope or label not implied by its inputs (C5, C6)
    IncompleteClosure,                     // closes_below set but inputs ≠ serving ∩ ≤ closes_below (C4)
    ErasedSincePlan { erase: Pos },        // an ERASE on the table lies in (planned_at, p) (C12)
}
pub fn replace(cat: &Catalog, at: Pos, rep: &Replacement) -> Result<(Catalog, Applied), ReplaceRefusal>;
pub fn serving(cat: &Catalog, table: &TableRef) -> Vec<&FileEntry>;          // reader selection (today `select_live`)
pub fn life(cat: &Catalog, id: &FileId) -> Option<(Pos, Option<Pos>)>;     // exported to 2-reclaim (2-R6)

// rust/crates/maintenance/src/merge/kernel.rs: streaming merge as a step function.
pub struct MergeSpec { pub route: RouteSpec, pub closes: bool, pub mask: Option<EraseMask> }
pub struct MergeState { /* per-entity ceiling, erased flag, current tx cohort; bounded by one entity's live polygon */ }
pub fn merge_step(spec: &MergeSpec, s: MergeState, e: Event) -> (MergeState, Vec<(OutputIdx, Event)>);
pub fn merge_finish(spec: &MergeSpec, s: MergeState) -> Vec<(OutputIdx, Event)>;
// Spec-level composition (Lean and Verus spec fn, not shipped as one call):
//   merge(spec, runs) = route(spec.route, normalize(spec, kmerge(runs)))

// rust/crates/maintenance/src/merge/row_heap.rs (exists; re-keyed by `Key`, ties impossible).
pub fn kmerge_next(heap: &mut RowHeap) -> Option<(SourceIdx, RowIdx)>;

// rust/crates/trie/src/{partition_step,leaf_split_step}.rs (exist): IID routing and page layout.
pub fn base4_bucket(iid: &[u8; 16], depth: usize) -> Option<u8>;
pub fn split_subtree(rows: Vec<Row>, path: &[u8], page_limit: usize) -> PageTree;

// rust/crates/trie/src/metadata.rs: conservative summaries.
pub fn summarize(page: &[Event]) -> PageSummary;
pub fn recency_label(computed: Time, partition: RecencyPartition) -> Label;   // today merge.rs `recency_partition`
```

Every serving-set change becomes `replace`:

| Route | `inputs` | `outputs` | Flags |
| --- | --- | --- | --- |
| P-1 flush | the tail segment `[c₁, c₂]` (a pseudo-file of the live index) | one L0 | — |
| P-2, P-3 | the job's exact input files | L1C + 0..n L1H, or one L2H | — |
| P-4 | the four parent-shard files | **four** bucket files, one record (OD-C3) | — |
| P-5 | all serving files of the table at or below `b` | one successor | `closes_below = b` |
| P-6 | as P-2…P-5, produced on a follower | the same | checked on the writer |
| P-8 | every serving file containing material masked by ERASE `e` | rewritten files | `erasure = e` |
| P-10 | previous pack ∪ applied suffix **[Codex]** | new pack | — |

**Job selection** (`job.rs::available_jobs`) is **policy, not kernel**.
Any plan is safe because `replace` checks everything that matters.
It needs no proof beyond termination and the progress fairness of OD-C7.

**The shell** (unverified, trace-validated) does only five things:
1. reads input bytes under the job's read root;
2. decodes them with the verified codecs into ordered `Event` streams;
3. drives `kmerge_next`/`merge_step`, managing memory, spill and retention;
4. encodes and uploads outputs under names from `alloc`;
5. submits one `Replacement`.

It cannot choose the supersession set.
It cannot make an output serve without `replace`.
It cannot drop an event except through `merge_step`.
Today that logic is spread through `merge.rs:909–1009` (`merge_tasks`), interleaved with memory admission; §4 shows the split.

### 2.3 Why this is minimal

Each primitive is forced by a consumer need:
- `replace` is forced by G4's "before, during and after" plus G13: one atomic change to the serving set, with a definite outcome.
- `merge_step` is forced by G4: content equivalence.
- `summarize` and `recency_label` are forced by G4 pruning soundness.
- `life` is forced by G6 and G7: the reclamation bridge.

Removing any of them leaves a guarantee without a mechanism.
Adding the inferred-supersession rules, nascent state or naming epochs adds no observable guarantee (§2.4).

### 2.4 Delete / merge / move

| # | Existing mechanism (path) | Consumer? | Verdict | Destination |
| --- | --- | --- | --- | --- |
| 1 | Byte-identical output and deterministic job selection across nodes (TOUR line 17 and "byte-identical files"; CA "Coordination-free … must choose the same jobs and produce identical output files", `OutputDeterministic`; CAT COMP01, COMP06) | None. Step-0 DEC-20 made byte identity a lemma; with fresh names and C11 it is not even needed for retry. | **Delete** as properties (OD-C4). Logical determinism of `merge` stays a test property (§5). | — |
| 2 | Rule-based supersession: `supersede_partial`, `supersede_by_block_index`, `ShardValue::supersede`, `cover_l0`, the `expiring_metadata` arm (`trie_catalog.rs:97–140`, TCA `InsertTrie_*`) | Indirect (G4), but only as an unproved invariant | **Replace** by `replace(inputs, …)` (OD-C1) | `index/src/catalog_kernel.rs` |
| 3 | Nascent state, `promote`, `completed_part_group`, `mark_part_group_live`, `l1h_recencies`, `tiered_publication.rs::can_publish` (`trie_catalog.rs:92`, `:198`) | None: "not yet used for queries" (TCA) | **Delete** (OD-C3). One record per job makes a partial group unrepresentable. | — |
| 4 | Stale-notice admission by `max_block_index` (`trie_catalog.rs:140`), naming-epoch filter (`partition.rs:483`), `naming_epoch` in blocks | None | **Fold** into `InputNotServing` / `OutputNotFresh` (C11) | kernel |
| 5 | Compactor reset relocation: `reset_from_primary` file epochs, `replayed_reset_epochs.rs`, reset parts of `retirement_intent.rs` (SR line 249) | None: it exists because positional names would be re-planned | **Delete** with positional names (2-OD-R3). Reset becomes "end producer; start a new producer incarnation". | — |
| 6 | Tie policies: scan precedence, row ordinal, leaf visitation order, legacy vs cutover policy by naming epoch (CA `MergePreservesInputScanPrecedence`; `merge.rs:877` `source_precedence`; `row_heap.rs` `left.3 < right.3`) | None once events carry `Key` | **Delete** (OD-C2). The heap orders by `Key`, which is total. | `row_heap.rs` |
| 7 | Erase-cohort routing hack: `erase_times` forces recency `MAX` (`merge.rs:970`) | None once order is in the event | **Delete** (OD-C2) | — |
| 8 | `opt_in_221` / `XTDB_COMPACTOR_221_OPT_IN`, `NoRecencyWrittenWhenBranchingOff`, `FilesReadableWhateverTheSetting`, `RecencyCarriedOnlyWhenEveryInputCarriesIt` (CA config and invariants) | XTDB 2.2.1 compatibility, "not a constraint" (PRG) | **Delete**; one format (OD-C5) | `format` |
| 9 | Meta file presence as the completion marker (CA "Upload") | None: the catalog record is the authority | **Delete** | — |
| 10 | Executor's live-input pre-check only under `defers_trie_releases` (`merge.rs:752`); driver re-check before execute only (`driver.rs:113`) | Efficiency only | **Keep as an optional early abort**; safety moves to `replace` | shell |
| 11 | Owned/positioned/topology/redacted branches in the merge (`merge.rs:953` "Owned erasure requires its ordered custody successor", `is_owned_event_data`, `is_owned_world_topology`, `positioned_history`; CA "Owned landing assertions…", "A redacted owned event…") | Owned worlds are retired (step-0 row 7) | **Delete** with row 7; coordinate with the `tx` owner | — |
| 12 | `garbage_as_of`, `TrieState::Garbage`, `garbage_tries` excluding L0 (`trie_catalog.rs:275`), the TCA open question "What retains L0 recovery files…" | G6 / G7 | **Replace** by `life(id).r` plus reachability. L0 files needed for ordered-index replay or recovery are edges of a `Recovery` root (2-R8), not garbage catalog entries. | 2-reclaim |
| 13 | Page size, file target, cell-width ladder, recency partition, `WriterHoldsAPagePerCell` (CA, CAT COMP12) | G20 resources only | **Param / resource lemma.** COMP12 stays a Verus bound under G20, outside the kernel laws. | `maintenance`, `trie` |
| 14 | Artefact group and pack replacement rules (`group_has_obsolete_member`, pack replacement; TCA `AddArtefact`) | G4, via optional accelerators | **Move** to the search boundary. Compaction's only duty: an artefact names its source `FileId`, so a stale artefact cannot serve a new file (fresh names make mismatch impossible). | search boundary |
| 15 | Search intent, entity-directory and term-directory installs piggy-backed on `with_tries` (`trie_catalog.rs` `with_tries` body) | G4 (search, entity history) | **Move** out of the primary `replace`; they become their own derived-representation records | search / entity-directory boundary |

---

## 3. Core laws (ready to be Lean theorems), Lean structure, existing models

### 3.1 The history relation

FV and PRG speak of "the history relation defined by the temporal resolver" without defining it.
Defining it is the boundary's first job.

- `VH(V) : (Iid × EntityKey) → List (Event × Polygon)` is the **visible history**: for each entity, each event in `V` paired with the region of the (system time × valid time) plane where it wins under `Ref`'s precedence.
  Precedence is by `Key` descending, and ERASE masks every older event of the entity at every system time (G11.1; the current Lean `redact`).
  `VH` is the per-entity fold of today's `Ceiling`/`AdmittedPolygonCalculator` (`rust/crates/temporal/src/lib.rs`).
- **Factoring (imported from the temporal boundary):** for every query `q` and context, `Ref(q, V) = Eval(q, VH(V))`.
  Point, range and history queries all read `VH`.
- `V ≈ W  :⇔  VH(V) = VH(W)`.
- **Contextual equivalence:** `V ≈ctx W  :⇔  ∀ X, Compat(V, X) ∧ Compat(W, X) → VH(V ∪ X) = VH(W ∪ X)`.
  `Compat(V, X)` says three things:
  - no shared keys;
  - no transaction split across `V` and `X` (A-block);
  - if `V` is a *closing* set below `b`, then `X` has no event at or below `b` for an entity that `V` erases.

`≈ctx` is the relation every compaction output must satisfy with respect to its inputs.
The rest of the serving set is the arbitrary context `X`.

### 3.2 Laws

`p` is the position of the publication record; `I`, `O` are a replacement's inputs and outputs.

| # | Statement | Lean name |
| --- | --- | --- |
| **C0** | **Key uniqueness.** Under G1.4 and A-key, `Key` is injective on `events(Fold(H[..c]))` for every `c`, and its order agrees with `Ref`'s `(position, ordinal)` precedence. | `key_injective`, `key_order_is_precedence` |
| **C1** | **Order-freedom.** `VH(V)` depends only on the set `V`: for lists, `l₁ ~ l₂ → VH(sortKey l₁) = VH(sortKey l₂)`. File order, scan precedence and merge-heap tie-breaking are irrelevant. | `vh_perm_invariant` |
| **C2** | **Locality.** `VH(V)(ent) = VHent(V ∣ ent)`, and `VH(V ∪ X)(ent) = VHent((V ∪ X) ∣ ent)`. | `vh_local` |
| **C3** | **Merge exactness.** `kmerge(runs)` is sorted by `Key` and a permutation of `⋃ runs`. This ports and generalizes `drain_agrees_with_flatten_and_sort` (`CompactionMerge.lean`). With `Key` total, the tie theorem `a_tie_allows_either_payload_order` (`CompactionMerge.lean:137`) becomes vacuous and is deleted. | `kmerge_sorted_perm` |
| **C4** | **Normalization soundness (contextual).** `normalize(spec, V) ≈ctx V`, provided A-block holds and, when `spec.closes`, the inputs are complete below `closes_below`. Normalization does three things, each with its own lemma: (a) same-transaction clipping into disjoint fragments (port of `normalization_preserves_visible_winners` and `normalization_preserves_arbitrary_surrounding_history`, generalized from `point` to `VH`); (b) dropping an event whose polygon is empty in `V`, using **shadow monotonicity** `poly(e, V ∪ X) ⊆ poly(e, V)`; (c) dropping events older than a retained erase marker. Dropping the erase marker itself is allowed **only** when closing. | `normalize_ctx_equiv`, `poly_antitone`, `drop_invisible_ctx`, `drop_masked_ctx`, `drop_marker_needs_closure` |
| **C5** | **Routing is an exact partition.** `route(spec, V) = [(o₁, V₁) …]` with `⊎ Vᵢ = V` as a multiset: each event goes to exactly one output. Every event in `Vᵢ` extends `scope(oᵢ)` (port of `partitioned_point_refines_the_reference`, `read_part_preserves_matching_occurrences`, and the IID order lemmas in `TrieSiblingOrder.lean`). | `route_partition`, `route_scope` |
| **C6** | **Recency label soundness.** Let `rec(e, V)` be the least system time after which `e` wins nowhere in `VH(V)`. Then (a) `rec(e, V ∪ X) ≤ rec(e, V)` (antitone in history); (b) the computed label satisfies `rec(e, I) ≤ label(o)` for each `e` routed to a historical `o`; (c) hence `rec(e, α) ≤ label` at every later cut. A label computed from the inputs alone is therefore sound forever. This is the premise of the scan's `minimum_recency < recency` skip (`rust/crates/query/src/scan.rs`). | `rec_antitone`, `label_sound`, `label_sound_forever` |
| **C7** | **Summary soundness.** For each page `P` and output file `f`: `∀ e ∈ P, e ∈ γ(summarize P)`, and `γ(summary f) ⊇ ⋃ γ(pages)`. Temporal min/max, IID range, Bloom and statistics all over-approximate. | `summary_covers` |
| **C8** | **Output refinement.** If `O = merge(spec, decode(I))` (C3–C5) and the summaries come from C7, then `⋃ O.events ≈ctx ⋃ I.events`. | `outputs_ctx_equiv_inputs` |
| **C9** | **Replace preserves the abstraction.** `Inv(cat) ∧ replace(cat, p, r) = ok (cat', Applied) ∧ C8(r) → α(cat', tail) ≈ α(cat, tail)`. Proof: `α(cat) = ⋃I ∪ X` and `α(cat') = ⋃O ∪ X`, where `X` is the rest of the serving set and `Compat` holds by `Inv`. Apply C8. | `replace_preserves_vh` |
| **C10** | **Atomic, exact coverage (no gaps, no duplicates).** `serving'(t) = serving(t) \ I ∪ O`. `Inv` is preserved, where `Inv` includes **Disjoint** (serving files and tail have pairwise disjoint keys) and **Closed** (every serving id has an entry). No catalog state exists in which some of `O` serve and some of `I` do not. | `replace_atomic`, `replace_preserves_inv` |
| **C11** | **Stale and duplicate refusal; idempotent apply.** If some `i ∈ I` is not serving, `replace` refuses with `InputNotServing` and changes nothing. If `r` was already applied (`O ⊆ serving`, `I ∩ serving = ∅`, entries equal), the result is `AlreadyApplied` with no change. If any `o ∈ O` is already known, the result is `OutputNotFresh`. Together these cover two compactors on one job, overlapping jobs, relay retries, lost acknowledgements, replay after restart and a job planned before a reset. | `replace_refuses_stale`, `replace_idempotent`, `replace_fresh_only` |
| **C12** | **Erasure freshness.** `replace(cat, p, r)` refuses `ErasedSincePlan` if `planned_at < erased(table) < p`, unless `r.erasure = Some(erased(table))`. So every output published after an ERASE was computed from inputs that already include the erase marker. No new file re-materializes masked material, and the G12 inventory need only cover files that existed when the ERASE committed. Erasure rewrite (P-8) satisfies C8 at every cut `≥ e`. Earlier views keep the old files through their roots until `D` (G11.2; 2-§2.4 "Erasure floor"). | `replace_erasure_fresh`, `erasure_rewrite_ctx_equiv` |
| **C13** | **Catalog is a fold; recovery is exact.** `cat_p = foldl applyRecord cat₀ (records through p)`, where `applyRecord` calls `replace` (and `append` for batches into `tail`). Also `decode(encode(cat)) = cat`. Recovery from a checkpoint at `c₀` plus replay gives `cat_c` (feeds G8.2). | `catalog_fold`, `catalog_roundtrip` |
| **C14** | **Life intervals (bridge to reclamation).** `replace` at `p` sets `life(i).r = p` for `i ∈ I` and `life(o).a = p` for `o ∈ O`. Hence `manifest(c) = serving at c ⟺ a ≤ c < r`, which is exactly 2-R6's premise. Outputs are seeds of the producer's `Inflight` root from `alloc` until `replace`, and unreachable after a refusal once the producer releases them (2-R5). Corollary with 2-R1: an input is deleted only after `p` **and** after every root at a cut `< p` ends. | `replace_sets_life`, `inputs_reachable_until_released` |
| **C-REF** | **Main theorem (G4, representation half).** For every execution (any interleaving of batch appends, flushes, `replace` attempts with arbitrary stale or duplicate plans, refusals, crashes and recoveries), at every applied position `c`: `VH(α(cat_c, tail_c)) = VH(events(Fold(H[..c])))`. With the factoring lemma, every query at cut `c` answers `Ref(q, Fold(H[..c]))` whichever serving set the node holds while its data prefix is `c`. This is FV COMPACT-1's observation, stated for all routes at once. | `compaction_refines_history` |
| **C15** | **Unrepresentability (controls as theorems).** There is no `cat` reachable by `replace` in which a strict subset of one replacement's outputs serves (the "expose nascent sibling" mutation, FV line 1286). Inferring supersession by block range instead of `I` breaks C10 on a concrete trace (§5). | `no_partial_publication`, `block_range_supersession_counterexample` |

Liveness, for TLC with fairness on the composed `RTDB.tla`, with Lean enabledness lemmas:
- **LC1:** if some job is eligible in `cat` and stays eligible, then eventually a `replace` covering its inputs (that one or another) is applied.
- **LC2:** a refused or cancelled job's outputs are eventually unreachable (2-L1–L3).
- **LC3 (OD-C7):** under bounded ingest, the number of serving files per table stays bounded by a function of the level policy.

### 3.3 Lean module structure (inside step-0 `RTDB.Repr`)

```
RTDB/Repr/Event.lean          Key, Event, EventSet; C0 (imports RTDB.Core.History for G1.4 and A-block)
RTDB/Repr/Visible.lean        VH, VHent, Polygon; factoring Ref = Eval ∘ VH (imports RTDB.Core.Temporal); C1, C2, poly_antitone
RTDB/Repr/Equiv.lean          ≈, ≈ctx, Compat, congruence lemmas
RTDB/Repr/Normalize.lean      clip (port CompactionIntervals), drop_invisible, drop_masked, closing; C4
RTDB/Repr/Merge.lean          kmerge (port CompactionMerge minus the tie theorem); merge_step and its fold; C3, C8
RTDB/Repr/Route.lean          IID buckets (port Compaction, CompactionPlanner, TrieSiblingOrder, IidByteOrder), recency routing; C5
RTDB/Repr/Recency.lean        rec, antitone, label soundness (port Ceiling, multi/lean/Recency, multi/lean/TemporalCeiling); C6
RTDB/Repr/Summary.lean        γ, page and file summaries; C7 (exported to the scan boundary)
RTDB/Repr/Catalog.lean        Catalog, Replacement, replace as a total `def` returning Except; Inv; C9–C12
RTDB/Repr/Replay.lean         applyRecord, fold, encode/decode round trip; C13
RTDB/Repr/Life.lean           life intervals; C14 (imported by RTDB.Reclaim.Interval for 2-R6)
RTDB/Repr/Refinement.lean     C-REF, by induction on the record trace
RTDB/Repr/Live.lean           LC1–LC3 enabledness lemmas (consumed by TLC)
RTDB/Repr/Controls.lean       C15 and each §5 mutation as `theorem … : ¬ …` with an explicit counterexample
```

As in 2-§3.1, each step function is an executable `def`.
Each law is stated about both the relation and the function (`replace_fn_sound : replace c p r = .ok c' → Step c c'`), so `#eval` drives the differential tests in §5.

**One temporal reference.**
`VH` is defined once, in `RTDB.Core.Temporal`.
Today there are three references: `lean/History.lean`, `multi/lean/TemporalHistory.lean` and `ordered-index/Temporal.lean` (step-0 §7).
`History.lean` defines `point` over **list order** (precedence = list position), so it cannot even state C1.
The rewrite defines `VH` on `Finset Event` sorted by `Key`, and keeps today's `point`/`scan` as derived lemmas (`point_eq_eval_vh`).

### 3.4 Existing models: keep, port, retire

| Model | Verdict | Reason |
| --- | --- | --- |
| Lean `CompactionIntervals.lean` | **Port** → `Normalize` | Core of C4. Generalize from `point` to `VH` and add erase dropping. |
| Lean `CompactionMerge.lean` | **Port** → `Merge`; **delete** `a_tie_allows_either_payload_order` | Ties disappear (OD-C2) |
| Lean `Compaction.lean`, `CompactionPlanner.lean`, `TrieSiblingOrder.lean`, `IidByteOrder.lean` | **Port** → `Route` | C5 |
| Lean `History.lean` | **Rewrite** into `RTDB.Core.Temporal` (set-based) | C1 cannot be stated over list order |
| Lean `Ceiling.lean`, `multi/lean/Recency.lean`, `multi/lean/TemporalCeiling.lean` | **Port** → `Recency` | C6 |
| Lean `ordered-index/Temporal.lean`, `ordered-index/Buckets.lean` | **Retire after port** | Duplicate temporal reference |
| Lean `LeafRuns.lean`, `MemoryTrie.lean` | **Keep for the live-index boundary** (flush P-1) | Not compaction |
| Lean `JvmTriePendingLogs.lean` | **Discard** (step-0 row 25) | — |
| Verus `compaction_heap` (`row_heap.rs`) | **Keep, re-key and re-link** | The heap orders by `Key`. Control `reverse_source_precedence` is replaced by `reverse_ordinal`. |
| Verus `iid_partition` (`partition_step.rs`, `leaf_split_step.rs`) | **Keep, re-link** to `Route` | C5 |
| Verus `tiered_publication` | **Retire** | The state it guards no longer exists (OD-C3) |
| Verus `ceiling`, `interval_intersection`, `temporal_admission` | **Keep** (temporal boundary); re-link to `Visible` | C4 premises |
| Verus `catalog_cut` | **Keep** (recovery boundary) | C13 premise |
| Verus `catalog_reclamation` | **Owned by 2-reclaim** | — |
| TLA `CompactionGroup.tla`, `CompactionOverlap.tla` | **Retire** | Their mutations (`early_child`, `early_parent`, `watermark`) become C15 theorems |
| TLA `TrieGcRetry.tla`, `HostedTrieRelease.tla`, `HostedTrieReclamation.tla` | **Defer to 2-reclaim** (retire with timers and row 17) | — |
| TLA `Kernel.tla` → `RTDB.tla` | **Add** a `Compact` action: nondeterministic stale plans and `replace` with C11 refusals, under `WF` | LC1–LC3 |
| `rust/crates/conformance/src/simulation/compaction.rs` | **Keep as a native replay fixture** | Rewrite `EXPECTED` positional keys as logical coverage, since names become fresh |

---

## 4. Rust shape

### 4.1 The verified kernel (sans-IO)

| Function | File (new or existing) | Today |
| --- | --- | --- |
| `replace`, `serving`, `life` | new `rust/crates/index/src/catalog_kernel.rs`; `trie_catalog.rs` delegates | `TableTries::apply`, `ShardValue::{supersede, promote}`, `tiered_publication.rs`, `trie_membership.rs::select_live` (Verus-verified today; kept as `serving`) |
| `kmerge_next`, `RowHeap::{from_pages, take_minimum, sift}` | `maintenance/src/merge/row_heap.rs` | Exists; re-key |
| `merge_step`, `merge_finish` | new `maintenance/src/merge/kernel.rs` | Extracted from `merge.rs::merge_tasks` (`:909–1009`) and `resolve_same_time` (`:693–735`) |
| `normalize_tx`, `drop_masked` | `maintenance/src/merge/kernel.rs` | `resolve_same_time` |
| `route_event`, `recency_label` | `maintenance/src/merge/kernel.rs` | `merge.rs` recency branch and `recency_partition` (`:737`) |
| `base4_bucket`, `group_base4_rows`, `split_subtree` | `trie/src/{partition_step,leaf_split_step}.rs` | Exist, Verus-verified |
| `summarize` | `trie/src/metadata.rs` | Exists; add Verus |
| Polygon step (`recency_step`, `overwrite`, `clip_cell`) | `temporal/src/{event_step,ceiling_step}.rs` | Exist (Kani and Verus) |

`MergeState` is bounded by one entity's live polygon plus the current transaction cohort.
That is the memory `EntityStates` already keeps, so the streaming shape costs nothing.

### 4.2 The shell (thin, trace-validated)

`SegmentCompactor::execute_job` and `merge_inputs` keep:
- download and spill;
- `MemoryBudget` reservations;
- retained versus spilled pages;
- Arrow encode/decode;
- uploads.

`merge_tasks` shrinks to a loop: `heap.next() → merge_step → buffer per output`.
`CompactionDriver` (`driver.rs`) and the publishers keep their async shape, but return a `Replacement` instead of a `TriesAdded`.

The shell is covered by:
- the Verus-verified codecs (`framing_decoders`, step 0);
- trace validation of `driver.rs` against the `Compact` action of `RTDB.tla`.

### 4.3 Verus areas and laws

| Area (new or kept) | Production functions | Laws (`laws.rs`) |
| --- | --- | --- |
| `catalog_replace` (new) | `catalog_kernel::{replace, serving, life}` | `COMPACT-REPLACE-ATOMIC` (C10), `-STALE` / `-IDEMPOTENT` / `-FRESH` (C11), `-ERASURE-FRESH` (C12), `-LIFE` (C14) |
| `merge_kernel` (new) | `merge_step`, `merge_finish` | `COMPACT-STEP-PARTITION` (each input event yields ≤ 1 output event, or a fragment set covering its visible span), `-STEP-ORDER` (emissions sorted by `Key`), `-STEP-DROP` (dropped only if polygon empty or masked), `-STEP-MARKER` (marker dropped only when closing) |
| `compaction_heap` (kept) | `row_heap.rs` | existing `COMP-1-HEAP-*`, re-keyed |
| `iid_partition` (kept) | `partition_step.rs`, `leaf_split_step.rs` | existing `COMPACT-1-FINAL-IID-DIGIT`, `COMPACT-1-BUCKET-COVERAGE` |
| `recency_route` (new) | `route_event`, `recency_label` | `COMPACT-LABEL-SOUND` (C6b), `-LABEL-CALENDAR` (from CA `HistoricalPartitionCalendar`) |
| `page_summary` (new) | `metadata.rs::summarize` | `COMPACT-SUMMARY-COVERS` (C7) |

Each area's `area.json` lists mutation controls in the existing format (`verification/verus/compaction_heap/area.json`).

### 4.4 Verus-to-Lean link

| Verus `spec fn` | Lean definition | Link |
| --- | --- | --- |
| `key_lt(a, b)` | `RTDB.Repr.Event.Key.lt` | Generated projection (step-0 §7 rule). Differential `#eval` over 4,096 random key pairs (PRG W4 template). |
| `replace_spec(cat, p, r)` | `RTDB.Repr.Catalog.replace` | Generated projection of the `Except` result. `#eval` over traces from §5 (2). |
| `step_spec(spec, s, e)` | `RTDB.Repr.Merge.mergeStep` | Generated projection. Lean proves `foldl mergeStep = route ∘ normalize ∘ kmerge` (`merge_step_fold`), so Verus needs only the step law. |
| `poly_step` | `RTDB.Core.Temporal.polyStep` | Re-link of the existing `ceiling` area |
| `bucket(iid, d)` | `RTDB.Repr.Route.bucket` | Re-link of `iid_partition` |
| `covers(summary, e)` | `RTDB.Repr.Summary.γ` | Projection |

The structural argument is: Lean proves the composition theorem over the step function, and Verus proves the Rust step refines the step spec.
This is how "pure merge functions as Verus targets refining the Lean history relation" becomes concrete.
Verus never needs to reason about `VH`.

---

## 5. Other evidence

**Native replays** (crate-scoped integration tests, fixed seeds, `rust/crates/maintenance/tests/refinement.rs`):
1. **Fixed-basis reader across every route.**
   - Ingest a workload with puts, deletes, same-transaction cohorts, erases and erase-then-put in one transaction.
   - Capture an exact token at `c`.
   - Drive P-1 … P-5, P-8, then a checkpoint load (P-9).
   - Re-query at `c` after each step, comparing against two oracles: the full scan with `bypass_temporal_pruning`, and Lean `#eval` of `Eval(q, VH(events(H[..c])))` over the exported event set.
   This is FV COMPACT-1's acceptance, for all routes.
2. **Two compactors, one job.** Both upload; the second `replace` returns `InputNotServing`; its outputs become unreachable when the producer ends (2-R5). Assert no duplicate rows and no lost rows.
3. **Crash points.** Interrupt after upload and before append, after append and before apply, and between the two outputs of a P-2 job. Recover, and assert C13 and C-REF.
4. **Relay (P-6).** A stale follower plans against an old catalog. The writer refuses or applies; the answers never change. **[Codex: node]** for the relay harness.
5. **Erasure race (C12).** Plan a job at `c < e`, commit the ERASE at `e`, publish. Assert `ErasedSincePlan`; the re-planned job's outputs contain no masked event. The `rtdb/erased-under-view` boundary is reached only after `D`.
6. **Reader holds across compaction.** A reader at `c` survives 10,000 commits, every compaction route and three collector cycles (shared with 2-§5). Today this fails in default mode (`gc.rs:23`); the test inverts `partition.rs` `a_reader_of_a_superseded_catalog_never_protects_a_garbage_trie` (2-§9 item 2).

**Differential tests:**
- Lean `#eval` of `merge` against Rust `merge_step` on a fixed corpus of generated event sets (≤ 64 events, ≤ 4 entities, ≤ 6 transactions, every op kind).
- Lean `replace` against Rust `replace` on recorded catalog traces.
- The JVM XTDB compactor may stay a **logical** oracle on pre-OD-C2 inputs (step-0 OD-20). Bytes are not compared.
- `conformance/src/simulation/compaction.rs` stays a fixture but is **not** run unless the owner asks (AGENTS.md lines 14–19).

**Negative controls.** Each mutation must fail the named law, as Verus `controls` or as a Lean counterexample in `Controls.lean`:

| Mutation | Must fail |
| --- | --- |
| Heap orders by `system_from` only, ignoring `ordinal` | `COMPACT-STEP-ORDER`, C1 on the erase-then-put fixture |
| Heap reverses transaction order (`left.1 < right.1`, existing control) | `COMP-1-HEAP-SIGNED-ORDER` |
| Route one event to two outputs | `COMPACT-STEP-PARTITION`, C5 |
| Drop an event with a non-empty polygon | `COMPACT-STEP-DROP`, C4 |
| Drop the erase marker without `closes_below` | `COMPACT-STEP-MARKER`, `drop_marker_needs_closure` |
| Widen a clipped fragment by one tick (`clip_cell` upper + 1) | `ceiling` laws, C4a |
| Recency label from the bucket floor instead of the ceiling | `COMPACT-LABEL-SOUND`, C6 |
| `replace` accepts a superseded input | `COMPACT-REPLACE-STALE`, C11; replay (2) shows duplicate rows |
| Supersede by block range instead of `I` (today's rule) | C15 counterexample: an overlapping job hides a row |
| Publish outputs without superseding inputs | C10 (Disjoint); replay (1) shows duplicate history rows |
| Supersede inputs without outputs | C10; replay (1) shows a gap |
| Publish 3 of 4 tiered outputs | C15 `no_partial_publication` (not representable as a record) |
| Skip the `ErasedSincePlan` check | `COMPACT-REPLACE-ERASURE-FRESH`; replay (5) finds masked material in a new file |
| `summarize` rounds `min_valid_from` up | `COMPACT-SUMMARY-COVERS` |
| `base4_bucket` drops the last digit (existing control) | `COMPACT-1-FINAL-IID-DIGIT` |
| `decode(encode(cat))` loses `life.r` | `catalog_roundtrip`, C13 |
| `replace` sets `life(i).r = p + 1` | `COMPACT-REPLACE-LIFE`, and 2-R6 |

---

## 6. Implementation steps

The rules are those of AGENTS.md lines 11–19:
- no Gradle;
- only `cargo test --locked -p <crate> <filter>` for the changed crate;
- no workspace, property or simulation runs unless the owner asks;
- no build for doc-only steps;
- format changed files only.

Proto edits to `log.proto` are source edits consumed by the Rust build; no Gradle task is run.

| # | Step | Files (owner) | Depends on | Acceptance gate |
| --- | --- | --- | --- | --- |
| S0 | Lean `RTDB.Repr` skeleton. Port `CompactionIntervals`, `CompactionMerge`, `Compaction`, `CompactionPlanner`, `TrieSiblingOrder` and `Ceiling`. Set-based `VH` in `RTDB.Core.Temporal`. | `verification/lean/RTDB/Repr/**`, `RTDB/Core/Temporal.lean` (this boundary; `Core` shared with the temporal boundary) | step-0 package | `lake build RTDB.Repr` with no `sorry`. `#print axioms compaction_refines_history` shows only the standard axioms. `Controls.lean` builds. |
| S1 | Mandatory `position = (tx, ordinal)` on every stored event (OD-C2); strict system time (OD-4) | `types/src/time.rs`, `format/src/data.rs`, `index/src/live.rs` (assignment at write), `temporal` | OD-4, OD-C2 | `cargo test --locked -p rtdb-format event_position`; `-p rtdb-index live` |
| S2 | Extract `merge/kernel.rs` (step function). `merge_tasks` calls it. Delete `erase_times`, `source_precedence` tie-breaking and the `opt_in_221` paths. Remove owned/positioned branches once row 7 lands. | `maintenance/src/merge.rs`, `merge/kernel.rs`, `merge/row_heap.rs` | S1; row 7 coordination with `tx` | `cargo test --locked -p rtdb-maintenance merge`. Verus `merge_kernel`, `compaction_heap` and `recency_route` pass with every §5 control failing at its function. |
| S3 | `catalog_kernel::replace` and the proto `TriesReplaced { table, inputs, outputs, planned_at, closes_below, erasure }`. Delete supersede/promote/nascent, `l1h_recencies`, `max_block_index` admission and `tiered_publication.rs`. `TrieCatalog::load` becomes a decode. | `index/src/{catalog_kernel.rs, trie_catalog.rs, trie_membership.rs, tiered_publication.rs}`, `log.proto`, `format/src/log*` | S0 (spec) | `cargo test --locked -p rtdb-index catalogs`. Verus `catalog_replace` passes; `tiered_publication` is removed from the runner. |
| S4 | Jobs emit `Replacement`. Tiered job = one job with four outputs (OD-C3). The executor returns `Replacement`. `CompactionPublisher::publish(Replacement)`. | `maintenance/src/{job.rs, driver.rs, publication.rs, merge.rs}` | S3 | `cargo test --locked -p rtdb-maintenance jobs drivers failures` |
| S5a | Apply `TriesReplaced` on the replica path; `partition.rs::add_tries` → `apply_replacement` | `replication/src/driver.rs`, `replication/src/{table_replay,snapshot_replay,fact_history}.rs`, `index/src/partition.rs` | S3 | `cargo test --locked -p rtdb-replication tries_replaced` (new tests for C11 and C13) |
| S5b | Publisher wiring: `PublishCompaction`, `RelayCompaction` and the `CompactionRelay` trait | `node/src/database.rs` **[Codex lane: node]** | S4, S5a | Codex runs `cargo test --locked -p rtdb-node compaction` |
| S6 | Fresh names. Compaction producers register an incarnation and `alloc` outputs. Delete `reset_from_primary` file epochs, `replayed_reset_epochs.rs` and the reset parts of `retirement_intent.rs`. Reset = end producer. | `index/src/{trie_catalog.rs, replayed_reset_epochs.rs}`, `maintenance/src/retirement_intent.rs`, `format/src/keys.rs` | 2-reclaim steps for `Name` and `alloc` | `cargo test --locked -p rtdb-index reset`; `-p rtdb-maintenance` |
| S7 | Life intervals feed the collector; `garbage_as_of` is removed | `index/src/trie_catalog.rs`, `index/src/partition.rs` (`TrieCollection`), `maintenance/src/gc.rs` (shared with 2-reclaim, which owns `gc.rs`) | S3, 2-reclaim kernel | §5 replay (6) as `cargo test --locked -p rtdb-maintenance reader_holds_across_compaction` |
| S8 | Erasure rewrite as `replace` with `erasure = e`; the C12 refusal | `replication/src/driver.rs` (`adopt_rewritten_block` path), `maintenance/src/merge/kernel.rs` (mask) | S3; G12 boundary for key generations | `cargo test --locked -p rtdb-replication erasure_rewrite`; §5 replay (5) |
| S9 | Multi checkpoint pack build as a `replace` instance (P-10) | `db/src/multi/sql_checkpoint.rs` **[Codex lane]** | S3; row 16 (Store adapter) | Codex lane's crate test plus §5 replay (1) on a Multi database |
| S10 | Replays and differential suite | `maintenance/tests/refinement.rs`, `verification/lean/RTDB/Repr/Differential.lean` | S2–S5a | `cargo test --locked -p rtdb-maintenance refinement`; `lake env lean --run Differential.lean` matches the recorded corpus |
| S11 | Retire models and docs. CA and TCA marked non-normative (row 27); `CompactionGroup`, `CompactionOverlap`, `tiered_publication`, `JvmTriePendingLogs` removed; PRG W5 rewritten to C0–C15; `conformance/src/simulation/compaction.rs` expectations made logical. | `dev/doc/{compaction,trie-cat}.allium`, `verification/**`, `verification/PROGRAMME.md`, `rust/crates/conformance/src/simulation/compaction.rs` | S3–S10 | Doc-only parts need no build. The conformance fixture change runs `cargo test --locked -p rtdb-conformance compaction` once (fixture, not simulation). |

**Codex-lane summary.**
S5b (`node`) and S9 (`db/src/multi/**`) are inside the Codex lane and must be handed to it or sequenced with it.
S5a (`replication`) and S8 border "recovery". Recovery code there should be coordinated, but the files are not in the listed globs.
Every other step is outside the lane.

---

## 7. Owner decisions

Each changes an existing product guarantee, owner decision or documented contract.
Recommendations argue from the strongest guarantee and the ideal design, not effort.

**OD-C1. Publication names its inputs; supersession is no longer inferred** (changes TCA `InsertTrie_*`, `supersede_*`, `completed_part_group`; the `TriesAdded` record, `log.proto:85`; CAT COMP07–COMP09 as stated).
- (a) Keep rule-based supersession, and prove the global invariant "rule-superseded set = job inputs" over `job.rs` and `trie_catalog.rs`.
- (b) `replace(inputs, outputs)` with apply-time refusal (C10, C11).

**Recommend (b).**
Under (a), every change to the job policy re-opens a safety proof.
Under (b), job policy is untrusted and any plan is safe.
It deletes nascent state, staleness watermarks and naming epochs.
It also makes the relay route safe against stale followers by construction.

**OD-C2. Every stored event carries its total order key `(transaction, ordinal)`** (changes the default-mode data schema; CA `MergePreservesInputScanPrecedence` and its naming-epoch tie policy; depends on OD-4).
- (a) Keep precedence in file layout (scan precedence, row ordinal, leaf order) plus the erase-cohort hack.
- (b) Make `_event_position` (already in `format/src/data.rs:1222` and `EventHeader.position`) mandatory for every table.

**Recommend (b).**
It makes a file set a set of events (C1), deletes every tie policy and makes `Ref`'s `(position, ordinal)` precedence literal in storage.
Cost: one fixed-width position column per event, before compression.
Its width is not measured here.

**OD-C3. A tiered group is one job and one publication record** (changes CA "Tiered compaction writes one bucket per job" and the "minimal re-work" design constraint; deletes nascent state).
- (a) Four bucket jobs plus an explicit staging set and a completing `replace`.
- (b) One job reads the four inputs once and writes four outputs.

**Recommend (b).**
No consumer observes nascent tries.
(b) reads each input once instead of four times.
A partial group becomes unrepresentable rather than guarded (C15).

**OD-C4. Delete byte-identical output and deterministic cross-node job selection as properties** (changes TOUR line 17 and its "byte-identical files" paragraph; CA "Coordination-free … identical output files" and `OutputDeterministic`; CAT COMP01, COMP06; goes beyond step-0 DEC-20, which kept a lemma).
- (a) Keep as a lemma for retry idempotence (DEC-20).
- (b) Delete. Logical determinism of `merge` remains a differential-test property.

**Recommend (b).**
With fresh names and C11, a retry never collides, so the lemma has no user.
Compaction stays coordination-free: the journal orders publications, and the loser is refused.

**OD-C5. One storage format; drop `opt_in_221`** (CA config, `NoRecencyWrittenWhenBranchingOff`, `FilesReadableWhateverTheSetting`).
**Recommend: drop**, per "XTDB compatibility: not a constraint" (PRG owner decisions).

**OD-C6. Erasure freshness: refuse publications planned before an ERASE on the same table** (new refusal; strengthens G12's inventory story; interacts with SR increment 7).
- (a) C12 refusal plus erasure rewrite as a `replace` route.
- (b) No refusal; rely on key-generation rotation and forced rewrite of every file under the old generation.

**Recommend (a).**
It bounds the G12 inventory to files that existed at the ERASE, at the cost of re-planning rare jobs.
(b) needs every output to inherit the oldest input generation, which is harder to audit.

**OD-C7. State compaction progress as a liveness guarantee** (new; closes an under-specified need; extends G14 or G20).
- (a) No guarantee; performance only.
- (b) Add G14.4: under A-sync and bounded ingest, every eligible job is eventually published or superseded (LC1), and the serving-file count per table stays below a published bound (LC3). Expose the compaction backlog as an operator metric. Bounds are SLO parameters (OD-21).

**Recommend (b).**
TOUR itself says that without compaction "the performance would likely be terrible".
Hosted billing (G20) and critical-infrastructure latency depend on it.
Cross-database fairness of shared job slots (`with_job_slots`) belongs to the hosted scheduler under G15/G20.

**OD-C8. Default-mode storage cutover** (follows from OD-C1, OD-C2, OD-C5 and fresh names; narrows G4's "any supported codec or format version").
- (a) Dual-read old and new formats indefinitely.
- (b) A one-shot verified rewrite at cutover: a `replace` of every serving file into the new format, checked by §5 replay (1); then only the new format is supported.

**Recommend (b).**
The rewrite is itself a kernel route, so the cutover is proved by the same theorem.
It confirms step-0 OD-20.

Imported, not re-decided here:
- **OD-4** (strict system time): a premise of C0;
- **OD-6** (logical tokens): needed for tokens to survive `replace`;
- **OD-7** (release-based reader lifetime): needed for C14 to give G6;
- **2-OD-R3** (fresh names): needed for C11's `OutputNotFresh` and for S6.

---

## 8. Repository conflicts and findings (all at `79843c049f`)

1. **Inputs are not in the publication.**
   `TriesAdded` (`log.proto:85–90`) has `tries`, `storage_version`, `storage_epoch` and `source_msg_id`, but no input list.
   Supersession is computed by `TableTries::apply` (`trie_catalog.rs:138–207`).
   W5 obligation 1, "Prove each accepted output piece represents exactly its input coverage" (PRG), is therefore a global invariant, not a local check.
2. **Supersession touches only `Live` entries.**
   `ShardValue::supersede` (`trie_catalog.rs:97–103`) marks `Live` tries ≤ block as garbage, but leaves a `Nascent` trie ≤ block, which a later `promote` could make serving.
   I found no proof that no nascent L1H at or below an L2H's block can exist when that L2H applies.
   This is an open proof obligation, not a demonstrated bug; OD-C1 removes the question.
3. **Liveness of inputs is checked in the wrong place.**
   - The executor checks that its inputs are still live only when `defers_trie_releases()` (`merge.rs:752`).
   - The driver re-checks availability before execution but not before publication (`driver.rs:113`, `:127`).
   - The catalog's only guard is `max_block_index` (`trie_catalog.rs:140`), which silently skips (`return Ok(())`) rather than refusing.

   G13 wants a typed outcome.
4. **Precedence depends on layout.**
   - `merge.rs:877` sorts sources by `scan_precedence`.
   - `merge.rs:970` forces recency `MAX` so routing cannot reorder an erase cohort.
   - CA selects a tie policy by naming epoch.
   - `EventHeader.position` already has the total key (`types/src/time.rs:258–272`), but it is optional.
5. **Byte identity is already false at the record level.**
   CA `OutputDeterministic`: "two nodes may record different sets" of artefacts.
   This contradicts TOUR's byte-identity claim; OD-C4 resolves it.
6. **Readers are unprotected (same as step-0 §9 and 2-§9).**
   - `partition.rs:236`: "Readers register nothing: a trie superseded before the garbage-as-of horizon is eligible whatever catalog an in-flight read captured".
   - `gc.rs:23`.

   The reclamation hypothesis "unreachable only after the output is published" is therefore not enforced in default mode.
7. **L0 retention is an open question in the spec.**
   - TCA ends with "What retains L0 recovery files after an L1C supersedes their serving entries?".
   - `garbage_tries` excludes level 0 (`trie_catalog.rs:275`).

   C14 plus 2-R8 answers it: L0s are edges of `Recovery` and ordered-index roots.
8. **The Lean reference is list-ordered.**
   `History.lean` defines `point` by list position.
   `normalization_preserves_arbitrary_surrounding_history` (`CompactionIntervals.lean:278`) is proved for `point` only (no range or history queries) and for single-commit cohorts without erase dropping.
   PRG W5's "Lean proves … same-time normalization under surrounding history" is accurate but narrower than G4.
9. **Multi has a second representation outside W5.**
   `sql_checkpoint.rs:188` builds packs from `BranchIndex` (MW "Native SQL reads").
   It is a representation step under G4 that no compaction model covers (P-10). **[Codex]**
10. **Owned-world logic is inside the merge.**
    `merge.rs:953` and the keyed/topology/redacted branches serve retired owned worlds (step-0 row 7).

---

## 9. Exported and imported obligations

| Direction | Obligation | Counterpart |
| --- | --- | --- |
| Export | C14 life intervals; outputs are `Inflight` seeds until `replace` | 2-R1, 2-R5, 2-R6 |
| Export | C5–C7 summary, scope and label soundness | scan/pruning boundary |
| Export | C12 freshness; P-8 rewrite route | G12 erasure boundary |
| Export | C13 catalog fold and round trip | recovery boundary (G8) |
| Import | Factoring `Ref = Eval ∘ VH`; polygon step laws | temporal boundary (`RTDB.Core.Temporal`) |
| Import | G1.4 strict time; A-block | `RTDB.Core.History` |
| Import | Codec round trip for event pages | format boundary (`framing_decoders`) |
| Import | Flush (P-1) yields an L0 whose events equal the tail segment | live-index boundary |

---

## 10. Traceability (old → new)

| Old | New |
| --- | --- |
| FV COMPACT-1 (statement and acceptance) | C-REF; §5 replay (1) |
| FV mutation "Expose a nascent sibling as serving output" | C15 `no_partial_publication` |
| CAT COMP01 job selection | deleted as a property (OD-C4); policy |
| CAT COMP02 merge equivalence | C4, C8 |
| CAT COMP03 identity and partitioning | C5 |
| CAT COMP04 metadata fidelity | C7 |
| CAT COMP05 recency agreement | C6 |
| CAT COMP06 output determinism | deleted (OD-C4) |
| CAT COMP07 catalog convergence | C13 |
| CAT COMP08 complete replacement | C10, C15 |
| CAT COMP09 safe adoption | C11 |
| CAT COMP10 safe intermediate states | C-REF |
| CAT COMP11 retry and scheduling | C11, C14, LC1, LC2 |
| CAT COMP12 recency writer bound | resource lemma under G20 (§2.4 row 13) |
| PRG W5 obligations 1–6 | 1 → C8 + C10 · 2 → C4 + C-REF · 3 → C11 + C13 + §5 (2–4) · 4 → Verus `compaction_heap` re-keyed · 5 → C4 (erase) + C5 + C10 · 6 → C14 + §5 (6) |
| Verus `COMPACT-1-EXACT-GROUP`, `-BLOCK`, `-LIVE`, `-PROMOTION` | retired with `tiered_publication`; subsumed by C10, C15 |
| Verus `COMPACT-1-FINAL-IID-DIGIT`, `-BUCKET-COVERAGE` | kept under C5 |
| Verus `COMP-1-HEAP-*` | kept under C3 (re-keyed) |
| TLA `CompactionGroup`, `CompactionOverlap` | C15 theorems; retired |
| CA `HistoricalPartitionCalendar` | `recency_route` law `-LABEL-CALENDAR` |
| CA `MergePreservesInputScanPrecedence` | deleted (OD-C2); C1 |
| CA `OutputDeterministic` | deleted (OD-C4) |
| CA `RecencyCellLayout`, `CellWidth`, `OneEntityStreamsByRecency` | layout parameters; covered by C5 and C7 only |
| TCA `TrieState` nascent/live/garbage, `garbage_as_of` | `serving` plus `life` (C10, C14) |
| TCA `RetireTable` | out of scope: a history operation (G6.2) |
| step-0 row 22, DEC-20 | strengthened to deletion (OD-C4) |
