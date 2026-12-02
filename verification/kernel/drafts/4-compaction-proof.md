# Boundary 4: compaction refinement (proof-first draft)

2026-12-02. This draft uses the proof-first lens.
RTDB snapshot: `79843c049f`, the pin that `00-guarantees.md` uses. It was read only with `git show`, `git ls-tree` and `git grep`.
Nothing was built or run.
**Drift:** `origin/main` is now `4c85434948`, seven commits ahead of the pin.
`git diff --stat 79843c049f origin/main` touches no file in `rust/crates/{maintenance,trie,temporal,format}`, `index/src/trie_catalog.rs`, `replication/src/{driver,blocks,fact_history}.rs`, `node/src/database.rs`, `query/src/scan.rs` or `verification/`.
So nothing cited below depends on that drift.

Inputs:
- `/Users/sachaichbiah/code/rtdb-kernel-design/00-guarantees.md`, cited as **G-n**, **OD-n**, **DEC-n** and "row n" of its §6 table.
- `/Users/sachaichbiah/code/rtdb-kernel-design/drafts/2-reclamation-proof.md`, cited as **B2** with its laws **R1–R13** and decisions **OD-R*n***.
- `/Users/sachaichbiah/code/rtdb-kernel-design/drafts/3-temporal-minimal.md`, cited as **B3** with its laws **L1–L26**, assumptions **T-A1–T-A4** and decisions **OD-T*n***.
- Logkeeper's `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/00-guarantees.md` matters here only because, in Multi, the publication record is an ordinary append to the incarnation's stream (LK G1–G2).

Abbreviations follow 00: **SR** `dev/doc/structural-redesign.adoc`, **FV** `dev/doc/rtdb-formal-verification-design.adoc`, **CAT** `dev/doc/rtdb-engine-proof-properties.md`, **PRG** `verification/PROGRAMME.md`, **TOUR** `dev/doc/high-level-tour.adoc`.
Two more: **CPA** `dev/doc/compaction.allium`, **TCA** `dev/doc/trie-cat.allium`.

---

## 0. The answer in one paragraph

The hypothesis is **right in shape but cannot be proved against today's code**. Four corrections are needed.

**1. A publication does not name what it replaces.**
- `TriesAdded` (`core/src/main/proto/xtdb/log/proto/log.proto` lines 85–90) carries outputs only.
- Every node infers the superseded set from rules about block index and file size: `ShardValue::supersede(block, partial_limit)` and `TableTries::apply` in `rust/crates/index/src/trie_catalog.rs`, which are TCA's `InsertTrie_*`, `supersede_partial` and `supersede_by_block_index`.
- The job's own input list (`CompactionJob::inputs`, `maintenance/src/job.rs`) never reaches the catalog.
- So COMPACT-1 ("without hiding or duplicating rows", FV line 252) holds only because of invariants that span several rules: at most one partial L1C exists, L1H inputs are a block-order prefix, and nascent L1H promotion is ordered.

The kernel replaces all of that with one primitive: **`publish` names its inputs and outputs, and atomically supersedes exactly those inputs if all of them are still live. Otherwise it is a recorded no-op (`Stale`).** This one rule deletes:
- nascent state and group completion;
- the high-water staleness rule;
- size-based supersession;
- naming epochs and compactor reset;
- three verification models.

**2. The relation that compaction must preserve is a family indexed by cut, not one relation at `Basis::MAX`.**
- Compaction resolves at `AdmittedPolygonCalculator::new(None, …)` (`merge.rs` 950–965). Events for which `visit` returns `None` are dropped (`else { continue; }`).
- Under B3's semantics (OD-T1(a): a read meets a later ERASE and refuses), dropping events masked by a *retained* marker is an exact equivalence at every cut. So today's per-merge erase drop is sound *if and only if* the marker is kept.
- Dropping a marker, or dropping anything at a retention floor, is sound only with a **completeness** premise that no code states today. One special job violates it as specified: CPA lines 184–186, `job.rs` line 28, and `merge.rs` lines 966–969, which drop the erase markers.

**3. Recency pruning is cut-sensitive.**
- Recency is computed against the history the job saw.
- At an exact historical cut, pruning by recency (`trie/src/metadata.rs` lines 93–94) is sound only if two things hold: system time strictly increases (G1.4, OD-4), and the scan's system-time window at cut `c` never starts after `t_c`.
- With tied system times (SR Coordinates "may tie"), a token read can lose a row. This is one more reason for OD-4.

**4. The interaction with reclamation is exactly B2's interval law R6, plus one fence.**
- An input is in `manifest(c)` for every `c ∈ [a_x, p)`, where `p` is the publication position, so it stays reachable from any root below `p`.
- An output may be published only while its producer is live and its names are allocated and not condemned. That order is checked **at the record's position in `H`**, not by a lease.
- This fences a zombie compactor without any clock.

The kernel is:
- three pure functions in Rust: `merge_step`, `publish`, `summarize`;
- the existing verified heap and IID partition;
- about 200 lines of Lean definitions in `RTDB.Repr.Compaction` and `RTDB.Repr.Catalog`, on top of B3's `RTDB.Core.Temporal`.

---

## 1. Guarantees delivered and assumptions

### 1.1 Delivered

| G | Clause this boundary delivers | Law(s) |
| --- | --- | --- |
| **G4** (compaction and representation part, 00 primitive P4) | An answer at cut `(d, c)` is the same "before, during and after compaction, collection or artefact changes", whichever manifest the read is admitted on, for every `c` at or above the retention floor. | C6, C8, C11, C12 |
| **G5.4** | A logical token (OD-6) re-admitted over a newer manifest gives exactly the old cut's answer, or refuses for a stated reason. Compaction never turns a token read into a substitution. | C8, C11 (with B3 L19–L20) |
| **G6.1** (compaction side) | A superseded input stays in every manifest below its publication position, so B2's roots keep it. An output appears in a manifest only after its bytes are durable and while its names are allocated and not condemned. | C14, C14b; RTDB.tla `PublishedOutputReadable` |
| **G6.2** | Compaction removes readable history only through a history operation recorded in `H`: an ERASE (C3), or a retention-floor advance (C4, C5), and the floor used is named in the publication record. | C3–C5 |
| **G7** (compaction side) | Superseded inputs, and the outputs of stale or abandoned jobs, become unreachable. Compaction itself makes progress: a stale publication implies another one succeeded (lock-free). | C14, C15, C16; TLC on `RTDB.tla` |
| **G8.2** | The catalog is a fold of publication records. Replay from any checkpoint gives the same manifest. Re-applying a record is a `Stale` no-op. | C10, C19 |
| **G11.1, G11.2** (storage half) | Masked events can go as soon as their marker is stored with them. Markers stay until the floor passes them (B3 OD-T7). | C3, C4 |
| **G13** | Unsorted inputs, a duplicate event key, or overflow cause a definite merge error before any output for that entity. A publication either applies whole or is `Stale` on every node alike. | C7, C17 |
| **G1** (supporting) | Publication records are ordinary records of `H_d`. They change the representation, never `Fold`'s logical state. | C8 |
| **G15** | Catalogs are per database and per table. A publication names one table. | C7 (by type) |

Owner: **engine kernel** (`maintenance`, `index` trie catalog, `trie`), with the publication route in `replication` (default mode) or the Multi writer (Multi).

**Not delivered here:**
- B3 owns `Ref`, `admit` and `step`.
- B2 owns roots, `alloc`, `condemn` and the collector.
- The scan boundary owns the dependent-page closure in `select_pages`. This draft gives it C12 and C13 as premises.
- The search and artefact lane owns posting coverage after relocation (CPA line 126).
- Block flush (live index to L0) owns the flush law C-A9; this boundary uses it.

### 1.2 Assumptions

| ID | Premise | Discharged by |
| --- | --- | --- |
| **C-A1 Positions** | Every stored event carries `pos = (tx, ord)`, total and unique per event. Fragments of one event share `pos`. | B3 T-A1, OD-T3. Today `EventHeader.position` is `Option` and ordinary events carry `commit_position: 0` (for example `index/src/live.rs` line 1573), so the heap key falls back to `(system_from, order)` plus tie-breaks (`merge/planner.rs` `RowHeap::key`). |
| **C-A2 Strict time** | `t` strictly increases with `tx` (G1.4, OD-4). | B3 `assign_time`. A premise of C2 (cohort = one `tx`), C12 and B2 R6. |
| **C-A3 Cohort locality** | All events of one `(iid, tx)` lie in one L0 file. | Block flush. The block cut is decided between records (`replication/src/driver.rs` `block_needs_cut`), so this appears to hold. It is **not proved**. Step S5 adds a regression test, and the S5 gate is the check. |
| **C-A4 A-obj** | Create-once puts, full reads, deletes only by exact name (00 §1). | 00 |
| **C-A5 Order** | Publication records, flush records, retention-floor advances and B2 `end_producer` records are totally ordered in `H_d` (G1, DEC-19). | Replica log (default) or the LK stream (Multi) |
| **C-A6 Fresh names** | Every physical object name is `(producer incarnation, seq)` and is never reused (B2 OD-R3). | B2 S2 |
| **C-A7 A-det** | Codecs, merge and `publish` are deterministic for a fixed codec version. | 00 |
| **C-A8 Roots** | B2's ledger: a running job holds a root at its snapshot cut, and `end_producer` is a record in `H`. | B2 |
| **C-A9 Flush law** | `pieces(L0_b)` equals the events of the batches in block `b`, with their positions. | Live-index and flush boundary (not this draft) |
| **C-A10 Clamp** | A read at cut `c` uses a system-time window whose lower bound is `≤ t_c` (B3 L18: the cap filters within the cut). | Scan boundary. **Not verified** in `query/src/scan.rs` at the pin. S11's gate checks it. |

No law below uses A-clock. The erasure deadline `D` (G11.2) acts only through which manifest a view holds, as B3 OD-T1(a) argues.

### 1.3 Every publication route at the pin

COMPACT-1 must hold "through every publication route" (PRG W5). At `79843c049f` the routes are:

| # | Route | Where | Kernel verdict |
| --- | --- | --- | --- |
| R1 | Compactor to source `TriesAdded` to leader to replica `TriesAdded` to `partition.add_tries` on every node | `maintenance/src/publication.rs` `CompactionPublisher`; `node/src/database.rs` 894–896 `PublishCompaction`; `replication/src/driver.rs` 226–241, 2431–2443, 1859–1868 | **Kept** as the one route: `submit(Publication)`. Apply = `publish`. |
| R2 | Read-only database relays through the writer | `node/src/database.rs` 413–423 `CompactionRelay`, `RelayCompaction`, 595–597. `git grep` finds **no implementation** of the trait at the pin. | **Fold** into R1: the writer appends; CAS at apply makes the sender irrelevant. **[Codex: node]** |
| R3 | Owned FactStore census: the leader waits for a drained source, then reads the removed and added files and compares event evidence before admitting | `replication/src/fact_history.rs` `admit`, `compare`, `needs_census`; `driver.rs` 2432–2437, 2544 | **Delete** with 00 row 7 (owned surface). The census becomes a test-only translation validator (OD-C7). |
| R4 | Expiring transaction-metadata table: one job over every input at or below the earliest L0, and a catalog rule that supersedes every shard | `job.rs` line 28; `trie_catalog.rs` `apply` (`expiring_metadata` branch); `merge.rs` 966–969; CPA 184–186 | **Fold** into the general law: marker drop needs `CompleteBelow` (C4). |
| R5 | Compactor reset: re-keys recovered pairs into a new naming epoch and stages retirements in a journal | `trie_catalog.rs` `reset_from_primary`; `index/src/replayed_reset_epochs.rs`; `maintenance/src/retirement_intent.rs` (`RESET_PENDING`); `verification/redesign/R5-recovery-roots.md` | **Delete**: fresh names (C-A6) and recovery from a checkpoint plus suffix (C19) remove its reason to exist. |
| R6 | Checkpoint install and `TrieCatalog::load`, with `compaction_replay_cutoff` skipping replayed `TriesAdded` | `trie_catalog.rs` `load`; `replication/src/blocks.rs` 37, 386; `driver.rs` 1863, 2065 | **Fold**: replay starts after the checkpoint's cut. A duplicate record is `Stale` (C10). |
| R7 | Follower refresh rebuilds the catalog from block metadata | TCA `FollowerRefreshes` | **Fold** into R6 (C19). |
| R8 | Table retirement makes every trie garbage with no successor | `trie_catalog.rs` `with_retired_tables`; TCA `RetireTable`, `InsertTrie_Retired` | **Keep** as a history operation (G6.2). In the kernel it is `publish` with `outputs = []` and `reason = TableRetired`. |
| R9 | Block flush publishes L0 | `TableTries::apply` `(0, _)` arm | **Keep**: `publish` with `inputs = []`. |

---

## 2. The minimal kernel

### 2.1 State

```text
Pos      = (tx : TxId, ord : u32)                       -- total, mandatory (C-A1)
Ev       = { iid, pos, t, valid : Span, op : Put img | Delete | Erase }   -- B3 §2.2
Piece    = { ev : Ev, span : Span }                     -- span ⊆ ev.valid; span = ALL for an Erase
Key      = (iid ↑, pos ↓, span.lo ↑)                    -- strict total order on a disjoint representation
TrieMeta = { name : Name, table, level, part, recency_class : Current | Historical(date),
             tx_range : [lo, hi], sizes, summary : Summary }
Catalog  = per table: { live : Map Name TrieMeta,
                        life : Map Name (a : Pos, r : Option Pos),   -- B2 R6 interval
                        floor : TxId }                                -- retention floor F, monotone
Pub      = { table, inputs : Set Name, outputs : List TrieMeta, floor_used : TxId,
             producer : ProducerId, reason : Compaction | Flush | TableRetired }
```

The **representation** of a catalog is `repr K = ⋃ { pieces(x) | x ∈ K.live }` (through the file decoder `α_file`).
The trie layout (IID branches, recency cells, run-end IIDs, pages) is only an encoding of a bag of pieces.

**Deleted from state** (rows K1–K6 in §2.3):
- `TrieState::Nascent`;
- `l1h_recencies`;
- `max_block_index` as an admission rule;
- `naming_epoch`;
- `garbage_as_of` as a wall-clock timestamp (it becomes the position `r_x`);
- the `opt_in_221` setting.

### 2.2 Primitives (exact signatures)

```rust
// P-C1  rtdb_maintenance::compact::step   (pure, sans-IO, Verus)       G4, G6.2, G11, G13
pub struct MergeParams { pub floor: TxId, pub mode: RecencyMode, pub partition: RecencyPartition,
                         pub complete_below: bool /* inputs ⊇ every live trie with tx_range.lo < floor */ }
pub enum   Route { Current, Historical(CivilDate) }
pub enum   Emit  { Skip(DropReason), Out(Piece, Route, Ts /* recency */) }
pub enum   DropReason { Masked /* C3 */, Normalised /* C2 */, BelowFloor /* C4, C5 */ }
pub struct MergeState { last: Option<Key>, cohort: Cohort, ceiling: rtdb_temporal::Ceiling, erased_at: Option<Pos> }
pub fn merge_step(st: &mut MergeState, p: &MergeParams, piece: &Piece, out: &mut impl FnMut(Emit)) -> Result<(), MergeError>;
//   Requires nothing. Checks: key(piece) > st.last, else Err(Unsorted | DuplicateKey)          (C17)
//   (1) cohort:   pieces of one (iid, tx) are buffered and clipped by later-ordinal spans        (C2)
//   (2) erase:    after an applied Erase at e, every older piece of the iid is Skip(Masked)      (C3)
//   (3) floor:    if p.complete_below, a marker with e.tx <= p.floor is Skip(BelowFloor), and
//                 (only under OD-C5(a)) a piece with sysTo <= t(floor) is Skip(BelowFloor)       (C4, C5)
//   (4) recency:  r = max over emitted cells of min(cell.hi, sysTo); B3 `step` supplies the cells (C12)
//   (5) route:    Erase -> Current; r = Ts::MAX -> Current; else Historical(partition(r))        (C5', OD-C8)
//       Preserve mode keeps the input's class and recency.
pub fn merge_finish(st: &mut MergeState, out: &mut impl FnMut(Emit)) -> Result<(), MergeError>;   // flushes the last cohort

// P-C2  rtdb_index::trie_catalog::publish  (pure fold step of H, Verus)   G4, G6, G8, G13
pub enum Verdict { Applied, Stale(StaleReason) }
pub enum StaleReason { InputNotLive(Name), NameNotFresh(Name), ProducerEnded, FloorAhead }
pub fn publish(k: &TableCatalog, pubn: &Pub, at: Pos, ledger: &LedgerView) -> (TableCatalog, Verdict);
//   Applied iff  pubn.inputs ⊆ k.live
//            ∧  ∀ o ∈ outputs: o.name ∉ dom k.life ∧ ledger.allocated_live(o.name, pubn.producer)   (B2 alloc, ¬condemned)
//            ∧  pubn.floor_used ≤ k.floor
//   Applied: live' = live \ inputs ∪ outputs;  life[x].r := at for x ∈ inputs;  life[o] := (at, None)
//   Stale:   k unchanged. The record stays in H; every node computes the same verdict.

// P-C3  rtdb_trie::metadata::summarize  (pure, Verus)                      G4 (pruning soundness)
pub fn summarize(pieces: &[PieceHeader]) -> PageSummary;     // min_valid_from, max_valid_to, min/max system_from,
                                                             // recency = max piece recency, iid range
```

Job selection, `available_jobs(&TrieCatalog) -> Vec<CompactionJob>` (`job.rs`), remains, but as **policy**.
No safety law depends on it, because `publish` checks everything that matters.
Its only law is a liveness lemma (C16b): when the policy's thresholds are exceeded, it returns a job whose inputs are live.

### 2.3 What is deleted, merged, moved or kept

"Forced by" names the guarantee that needs the mechanism; a dash means none does.

| # | Mechanism today (path at `79843c049f`) | Forced by | Verdict | Destination |
| --- | --- | --- | --- | --- |
| K1 | Inferred supersession: `ShardValue::supersede(block, partial_limit)`, size-gated `supersede_partial`, `supersede_by_block_index`, `cover_l0`, per-level `match` in `TableTries::apply` (`trie_catalog.rs` 97–210; TCA `InsertTrie_*`) | — | **Replace** with `publish`, which supersedes exactly `pubn.inputs` (OD-C1) | `index/src/trie_catalog/publish.rs` |
| K2 | Nascent state, `l1h_recencies`, `promote`, `mark_part_group_live`, `completed_part_group`, `tiered_publication::can_publish` (`index/src/tiered_publication.rs`), TCA `InsertTrie_L1H`/`InsertTrie_General` | — (a group is one job) | **Delete**. One job, one record, all outputs, including the four IID siblings of a tiered job (OD-C2) | — |
| K3 | High-water staleness: skip a notice when `max_block_index >= block` (`trie_catalog.rs` 140; TCA `ApplyTrieNotification`) | — | **Replace** by `Stale(InputNotLive)`. `max_block_index` survives only as a policy hint in `available_jobs` (`job.rs` 79) | policy |
| K4 | Naming epochs: `TrieKey::with_epoch`, the `e01` key segment, `XtdbRefusesRtdbExtensionRecords`, replica admission "only in the current naming epoch" (TCA 131–140), epoch filter in `fact_history.rs` 43, `uploaded_naming_epoch` (`replication/src/blocks.rs` 195) | — under C-A6 | **Delete** (B2 OD-R3) | — |
| K5 | Compactor reset: `reset_from_primary`, `replayed_reset_epochs.rs`, `ResetRetirements`, `RESET_PENDING` in `retirement_intent.rs`, SR "Positional names" reset fence | — | **Delete**. Recovery = checkpointed manifest plus suffix (C19); B2 roots keep inputs alive | — |
| K6 | `compaction_replay_cutoff` (`replication/src/blocks.rs` 37, 386; `driver.rs` 1863, 2065) | G8 (as mechanism) | **Fold**: replay starts at `c₀ + 1`; a duplicate is `Stale` (C10) | `replication` (borders Codex: recovery) |
| K7 | Byte-identical output and its supports: CPA `OutputDeterministic`; TOUR line 112; CAT COMP06; README "Repeated publication accepts only identical bytes at an existing object key"; "a new database lifetime may retry the deterministic object keys" | — (DEC-20) | **Delete as a requirement.** Duplicate jobs produce different fresh names; the first `publish` wins and the rest are orphans for G7 (C15) | — |
| K8 | Tie policy: `MergePreservesInputScanPrecedence` "naming epoch selects the tie policy… legacy workers" (CPA 264–268); heap key components `source_precedence`, `page_ordinal`, `stream` (`planner.rs` `RowHeap::key`) | — under C-A1 | **Delete**. Key = `(iid, pos, span.lo)`. An equal key is a **disjointness violation** and fails closed (C17) | `compact/key.rs` |
| K9 | `resolve_same_time` keyed by `(iid, entity_key, system_from)`, with `needs_same_time_resolution` fast path (`merge.rs` 676–735) | G4 (L21 normalisation) | **Merge** into `merge_step` stage (1), keyed by `(iid, tx)`. The fast path becomes lemma C2b (a singleton cohort is unchanged) | `compact/step.rs` |
| K10 | `erase_times` and "splitting an erase from same-time events lets trie precedence override operation order" (`merge.rs` 917–943, 970–973; CPA 197) | — (ties only) | **Delete**. Markers route to Current (OD-C8); precedence is `pos` | — |
| K11 | Owned and positioned history in the merge: `positioned_history`, coordinate dedupe, "Owned erasure requires its ordered custody successor", `commit_position`, `Redacted` leg, keyed `entity_key`, `topology` (`merge.rs` 948–975, `OutputSchema` 140) | — (00 row 7; B3 OD-T4) | **Delete** | — **[Codex-bordering]** |
| K12 | FactStore census route R3 (`replication/src/fact_history.rs`, strict-source wait in `driver.rs`) | — (row 7) | **Delete** from the publication path (OD-C7). Keep `compare` as a qualification-only validator in tests | tests |
| K13 | Expiring-metadata special case (route R4): catalog "supersede every shard" branch and merge "omit erase events" | G10 (bounded receipts), G7 | **Fold** into C4 (`complete_below`, `floor`). The policy job stays in `job.rs` | `compact/step.rs` |
| K14 | `opt_in_221`, `within_file_recency_branching`, `_recency` carry rules (CPA 138–144, 299–313: `RecencyCarriedOnlyWhenEveryInputCarriesIt`, `NoRecencyWrittenWhenBranchingOff`, `FilesReadableWhateverTheSetting`) | — (OD-20) | **Delete the flag.** Use one layout: historical outputs always carry `_recency` and recency cells (OD-C6) | `format`, `maintenance` |
| K15 | Retained vs spill dual paths, "retry once with file-backed readers", multi-task retention (`merge.rs` 775–906; CPA 9–33, 158–216) | — (resources) | **Keep in the shell.** The kernel emits one logical piece sequence. Both sinks are proved equal by differential (§5.2) | shell |
| K16 | `rtdb_trie::EventMerge` (`trie/src/merge.rs`), a second heap used only by `trie/tests/contracts.rs` and `index/tests/live_index.rs` | — | **Delete**; one heap (`row_heap`, already Verus-checked) | — |
| K17 | Compaction "reads its captured catalog without registering with collection" (CPA line 7) plus a live-input pre-check only when `defers_trie_releases()` (`merge.rs` 751–757) | G6.1 | **Fold**: the job holds a B2 root at its snapshot cut; `publish` CAS replaces the pre-check | B2 |
| K18 | L0 retention for ordered-index replay and recovery (`cover_l0` comment; TCA line 9 and open question 607–609; `gc.rs` 520) | G8 via roots | **Move** to B2 `Recovery` and derived-index roots. Compaction only supersedes | B2, R5 |
| K19 | `published_files` provider versions retained on garbage tries (TCA 136–139) | — under C-A6 | **Fold** into fresh names (B2 row "provider-version check") | B2 |
| K20 | Entity-directory and search-run installs riding `TriesAdded` artefacts (`trie_catalog.rs` `with_tries` 377–405) | search/FTS lane | **Move** to their own records; `publish` carries artefact records as opaque payload | search boundary |
| K21 | `PartGroup`, pack and group-scoped artefacts (TCA 76–92, 535–559) | FTS (artefact sharing) | **Keep** as artefact-lane naming. No catalog completion rule depends on them after K2 | search boundary |
| K22 | `garbage_as_of: Instant` | B2 R6 | **Fold**: `life[x].r` is a position. R6 shows `t(r_x) ≤ t(lo)` is equivalent under C-A2 | — |
| K23 | `TrieState` (`trie_membership.rs`) with `select_live` Verus | G4 | **Keep** `select_live`, with two states (`Live`, `Retired { r }`) | `index` |

**Why this is minimal.** Each primitive has a distinct job:
- `merge_step` is the only function that changes pieces;
- `publish` is the only function that changes which tries are live;
- `summarize` is the only function that the scan trusts in order to skip bytes.

Removing any one breaks a guarantee: G4 without `merge_step`, G4 and G6 without `publish`, G4 (pruning) without `summarize`.
None of them can be derived from the others.
The heap (C1) and IID partition (C18) are not primitives. They are the order in which `merge_step` is fed, and are already verified.

---

## 3. Core laws (ready to become Lean theorems)

### 3.1 Reference definitions (`RTDB.Repr`)

```lean
-- imports RTDB.Core.History (Ev, Pos, Hist, evs), RTDB.Core.Temporal (Basis, Refusal, resolve: B3 §3.1, L19–L20)
structure Piece where
  ev   : Ev
  span : Span
  sub  : ev.op ≠ .erase → span ⊆ ev.valid
  all  : ev.op = .erase → span = Span.all

abbrev Repr := Multiset Piece
def key (p : Piece) : Iid ×ₗ (Pos)ᵒᵈ ×ₗ Int := (p.ev.iid, toDual p.ev.pos, p.span.lo)
def Disjoint (R : Repr) : Prop := R.Nodup ∧ ∀ p q ∈ R, key p = key q → p = q
                                      ∧ (p.ev = q.ev → p ≠ q → Span.disjoint p.span q.span)
def newestFirst (R : Repr) : List Piece := R.sort keyLE
def answers (R : Repr) (b : Basis) : Except Refusal Answer := Temporal.resolve (newestFirst R) b

-- Equivalence above a floor: every admissible read gives the same result, including refusals.
def Equiv (F : TxId) (R S : Repr) : Prop := ∀ b : Basis, F ≤ b.cut → answers R b = answers S b
notation R " ≈[" F "] " S => Equiv F R S

-- A cohort: every piece of one (iid, tx).
structure Cohort where (iid : Iid) (tx : TxId) (pieces : List Piece)
def Cohort.complete (B : Cohort) (C : Repr) : Prop := ∀ p ∈ C, ¬ (p.ev.iid = B.iid ∧ p.ev.pos.tx = B.tx)
def Cohort.normalise (B : Cohort) : List Piece      -- CompactionIntervals.normalize, lifted to pieces

-- Context completeness for an entity below a position.
def CompleteBelow (C : Repr) (k : Iid) (e : Pos) : Prop := ∀ p ∈ C, p.ev.iid = k → e ≤ p.ev.pos
```

`Catalog`, `Pub`, `publish` and `manifest` are the Lean twins of §2.1–2.2.
`manifest H c` is the fold of `publish` over the maintenance records of `H[..c]`.
`repr K` is `Σ x ∈ K.live, pieces x`.

### 3.2 Laws

**Merge order (C1, C17).** In `RTDB.Repr.Compaction.Heap`:
- **C1 `heap_is_sorted_perm`**: `Drain key pages out → ordered key pages → out ~ pages.flatten ∧ out.Sorted (· < ·) on key`. This exists as `CompactionMerge.drain_preserves_all_occurrences`, `drain_emits_sorted_keys` and `drain_agrees_with_flatten_and_sort`. It is restated with a strict order, which is possible once C-A1 makes `key` injective on a `Disjoint` repr.
- **C1b `total_key_unique_output`**: `Disjoint (pages.flatten) → Drain key pages out → out = newestFirst pages.flatten`. This is new. The existing `a_tie_allows_either_payload_order` becomes the negative witness: without C-A1 the output is not unique.
- **C17 `fail_closed`**: if the input to `merge` is not strictly increasing in `key`, then `merge = .error (Unsorted ∨ DuplicateKey)`, and no `Emit.Out` was produced for that `iid` after the offending piece. This is new. It extends B3 L22 to duplicate keys.

**Pieces (C2–C5).** In `RTDB.Repr.Compaction.{Normalise,Erase,Floor}`:
- **C2 `normalise_context_free`**: `B.complete C → C + B.pieces ≈[0] C + B.normalise`.
  This exists in part as `CompactionHistory.normalization_preserves_arbitrary_surrounding_history`, which proves it for `point` with `commit ≤ system` and order-preserving context.
  It must be restated for `answers` at every `Basis {cut, cap}`, with a multiset context.
  The proof shape is the same: pieces outside the cohort are passed through, and inside the cohort the winning command at each valid point is unchanged (`normalization_preserves_visible_winners`).
  C-A2 makes a cohort exactly one `tx`, so cut and cap treat it as a unit.
- **C2b `singleton_cohort_fixed`**: `B.pieces.length = 1 → B.normalise = B.pieces`. This justifies the "already resolved" fast path (CPA 177) as a lemma and not as a second code path.
- **C3 `masked_drop_exact`**: for a marker `m ∈ R` with `m.ev.op = .erase`, `R ≈[0] R.filter (fun p => ¬ (p.ev.iid = m.ev.iid ∧ p.ev.pos < m.ev.pos))`.
  - If `b.cut ≥ m.tx`, then `admit` applies `m` first in newest-first order, so B3 L13 masks every older piece in both representations.
  - If `b.cut < m.tx`, then the fold meets `m` before any older piece and refuses with `ErasedUnderView` in both (B3 L19, OD-T1(a)).
  - The context is unconstrained: older pieces in other tries are masked by the retained `m` in both.

  This law is **new**, and it holds **only** under B3 OD-T1(a). Under OD-T1(c), the status quo, it is false.
- **C4 `marker_drop_complete`**: `m.ev.pos.tx ≤ F → CompleteBelow C k m.ev.pos → C + R ≈[F] C + (R.erase m).filter (older-of-k-than m)`.
  Every read with `b.cut ≥ F ≥ m.tx` masked those pieces. `CompleteBelow` guarantees that no older piece of `k` survives elsewhere to be unmasked.
  This is new. It is B3 OD-T7(a) made precise, and it is the general form of route R4.
- **C4b `complete_below_stable`**: if `CompleteBelow (repr K \ inputs) k e` holds at the job's snapshot `K₀` and `publish Kₙ π at = Applied`, then it holds in `Kₙ`.
  Reason: new flushes carry only positions above the snapshot head, which is `≥ e`. Any publication that touched an input would have made `π` stale.
  This is new, and it is why `publish` needs no completeness check of its own.
- **C5 `floor_prune_complete`** (only under OD-C5(a)): if the readable bases at floor `F` satisfy `b.cut ≥ F ∧ b.cap.lower ≥ t(F)`, then dropping every piece whose computed `sysTo ≤ t(F)` preserves `≈[F]`, given `CompleteBelow` for each dropped entity.
  The computed `sysTo` over a subset of newer events is an upper bound on the true one (C12a). The completeness premise is necessary: dropping a superseded newer piece without its older ones resurrects the older ones (negative control N9).

**Routing and recency (C5', C12, C13).** In `RTDB.Repr.Compaction.Route` and `RTDB.Repr.Summary`:
- **C5' `route_is_partition`**: `⋃ routes(merge I) = merge I`, with pairwise disjoint routes. Routing is invisible to `answers`. This is new and trivial, and it is what lets the proof ignore L1C/L1H.
- **C12a `recency_upper_bound`**: for a piece `q` emitted with recency `r` by a job whose inputs include every event of `q.iid` newer than `q` that lies at or below the job head `h`, the following holds for every extension `H' ⊇ H[..h]` and every cut `c ≥ h`: `∀ cell of q, min(cell.hi, sysTo_{H'[..c]}(cell)) ≤ r`.
  Reason: more newer events only lower the ceiling.
  The first part exists in shape as `History.lean` `fullRecency`/`bounded_valid_ends_cannot_raise_recency`, multi `Recency.lean`, Verus `recency_step`. The universally quantified extension is new.
- **C12b `recency_prune_sound_at_cut`**: assume C-A2 and C-A10. Then for a cut `c < h`, a page with recency `r` and a query window `[VL, ·) × [SL, ·)` with `r ≤ min(VL, SL)` contributes nothing to `answers _ b`.
  - Any cell whose `sysTo` was lowered by an event above `c` has `sysTo > t_c ≥ SL`, so `min(hi, sysTo) ≤ r ≤ SL` forces `hi ≤ r ≤ VL`.
  - The cell therefore lies outside the valid window.

  This is new. It **fails** with tied system time (negative control N7).
- **C13 `summary_conservative`**: for every page and every piece `q` in it:
  - `summary.min_valid_from ≤ q.span.lo`, `q.span.hi ≤ summary.max_valid_to`, `min_system_from ≤ q.t ≤ max_system_from`;
  - `recency(q) ≤ summary.recency`;
  - `q.op = .erase → q.span = Span.all`, which is what `may_hold_erase` relies on (`trie/src/metadata.rs` 19).

  This is new. It is the precondition the scan boundary needs to prove `select_pages` sound.

**The merge as a whole (C6).** In `RTDB.Repr.Compaction.Merge`:
- **C6 `merge_refines_in_context`**: assume `merge I p = .ok out`, `Disjoint (C + ΣI)`, and the following:
  - every cohort in `ΣI` is complete with respect to `C` (C-A3);
  - if `p.complete_below`, then `CompleteBelow C k e` holds for every dropped marker or floor-pruned entity.

  Then `C + ΣI ≈[p.floor] C + Σout`, and `Disjoint (C + Σout)`.
  The proof composes C1b, C2, C3, C4, C5 and C5', and every `Skip` carries the reason that justifies it.
  This is new. It is **COMPACT-1 for one job**, and it is stated in any context, which is what makes catalog composition a one-line induction.

**Catalog (C7–C11, C19).** In `RTDB.Repr.Catalog`:
- **C7 `publish_spec`**: `(publish K π at).2 = .applied ↔ π.inputs ⊆ K.live ∧ Fresh π.outputs K ∧ π.floor_used ≤ K.floor ∧ ProducerLive π`. When it applies, `(publish K π at).1.live = K.live \ π.inputs ∪ names π.outputs`. When it does not, `(publish K π at).1 = K`. This is new.
- **C8 `compact1`**: assume every applied compaction publication in `H` was produced by a successful `merge` whose context premises held at its snapshot (C4b carries them forward). Then for all `p ≤ p'` and every `b` with `floor(H[..p']) ≤ b.cut`, `answers (repr (manifest H p')) b = answers (repr (manifest H p)) b` whenever `b.cut ≤ p`.
  - Flush records (C-A9) add only pieces with `tx > p`.
  - Those pieces are invisible at `b.cut ≤ p` by B3 L19.

  This is the **main theorem**. It is new, and it replaces FV COMPACT-1 and CAT COMP02, COMP03, COMP08–COMP10.
- **C8' `repr_is_ref`** (G4, with C-A9 and B3 L20): `answers (repr (manifest H c)) b = Ref (H[..b.cut]) b` or a justified refusal, for `floor ≤ b.cut ≤ c`.
- **C9 `exact_coverage_invariant`**: `Inv K := Disjoint (repr K) ∧ repr K ≈[K.floor] flushed H[..head]`, and `publish` preserves `Inv`. This is FV's "without hiding or duplicating rows" and TLA `CompactionGroup.ExactCoverage`, stated once over pieces.
- **C10 `replay_idempotent`**: `π.inputs ≠ ∅ → (publish (publish K π a).1 π a').2 = .stale`.
- **C10b `commute_if_disjoint`**: if `π₁.inputs ∩ π₂.inputs = ∅`, applying them in either order gives the same `live`.
- **C10c `stale_has_witness`**: `(publish K π at).2 = .stale (InputNotLive x) → ∃ earlier applied π', x ∈ π'.inputs` (or `x` was never live). This is what makes contention lock-free (C16).
- **C11 `token_over_newer_manifest`**: a corollary of C8. A logical token at `c` re-admitted on `manifest H p'` with `p' ≥ c` answers as on `manifest H c`. This is G5.4 under OD-6.
- **C19 `checkpoint_roundtrip`**: `load (checkpoint K) = K`, and `fold publish (load (checkpoint (manifest H c₀))) H[c₀+1..c] = manifest H c`. This is the catalog part of 00 P5. It replaces `compaction_replay_cutoff` and TCA's follower refresh.

**Interaction with reclamation (C14–C16).** These are in `RTDB.Reclaim.Compaction`, because `RTDB.Repr` may not import `RTDB.Reclaim` (00 §7 hierarchy):
- **C14 `life_interval`**: for an input `x` of a publication applied at `p`, `x ∈ manifest H c ↔ a_x ≤ c < p`. This is exactly B2 R6's premise. So with B2 R1, `x` is not condemned while any root with cut `< p` is live, and inputs "become unreachable only after the output is published".
- **C14b `no_dangling_manifest`**: `publish` applied implies that every output is in `alloc`, not in `condemned`, and its producer is live at `at`. With B2 R3 (condemned names are never re-referenced), no manifest ever names a condemned object. A zombie job whose `end_producer` record precedes its publication record is `Stale(ProducerEnded)`.
- **C15 `orphans_reclaimable`**: the outputs of a stale publication, or of a job whose producer ended before publishing, are not in `reach` after `end_producer`, so B2 L1 enables their `condemn`.
- **C16 `lock_free_progress`** (Lean safety half): every stale verdict has a witness publication that applied (C10c), so in any execution infinitely many stale verdicts imply infinitely many applied ones.
- **C16b `job_enabled`**: if `available_jobs K ≠ []`, the first job's inputs are `⊆ K.live`, so a `publish` built from it is enabled.
- TLC checks the liveness half on `RTDB.tla`: `□◇(policy threshold exceeded) ∧ WF(compactor) ∧ WF(collector) ⇒ ◇ published`.

**Physical layout (C18).** In `RTDB.Repr.Trie`, all ported:
- **C18 `layout_roundtrip`**: `α_file (encode layout pieces) = pieces` for each layout (IID branches, recency cells, run-end IIDs).
- Merge tasks partition input rows by IID path: `CompactionPlanner.read_task_preserves_matching_occurrences`, `read_part_preserves_matching_occurrences`; `Compaction.partitioned_point_refines_the_reference`; `MemoryTrie.rebuild_preserves_rows`, `lookup_rebuild`; `TrieSiblingOrder.iid_order_matches_base4_path_order`; `LeafRuns.merge_represents`.

### 3.3 Lean module structure

The modules sit inside 00 §7's single `RTDB` package, below B3's `RTDB.Core.Temporal`:

```
RTDB/Repr/Events.lean               Piece, key, Disjoint, newestFirst, answers, ≈[F]            defs
RTDB/Repr/Compaction/Heap.lean      Drain, strict key                          C1, C1b, C17      (port CompactionMerge.lean)
RTDB/Repr/Compaction/Normalise.lean Cohort, clip, normalise                    C2, C2b           (port CompactionIntervals.lean incl. CompactionHistory)
RTDB/Repr/Compaction/Erase.lean     masked drop                                C3                (new; uses B3 L13, L19)
RTDB/Repr/Compaction/Floor.lean     CompleteBelow, marker drop, floor prune    C4, C4b, C5       (new)
RTDB/Repr/Compaction/Route.lean     routing, recency                           C5', C12a, C12b   (imports RTDB/Repr/Temporal/Recency.lean from B3)
RTDB/Repr/Compaction/Merge.lean     mergeRef, mergeStep (spec twin of Rust)    C6, C17
RTDB/Repr/Summary.lean              summarize                                   C13
RTDB/Repr/Trie.lean                 layouts, planner, partition                 C18               (port Compaction.lean, CompactionPlanner.lean, MemoryTrie.lean, TrieSiblingOrder.lean, LeafRuns.lean)
RTDB/Repr/Catalog.lean              Catalog, Pub, publish, manifest, load       C7–C11, C19
RTDB/Reclaim/Compaction.lean        life intervals, fences, orphans, progress   C14–C16           (imports B2's RTDB/Reclaim/Interval.lean)
```

`#print axioms` on every theorem must show only `propext`, `Classical.choice` and `Quot.sound`, as the existing files do.

### 3.4 Existing models: keep, port or retire

| Model (path at the pin) | Verdict | Note |
| --- | --- | --- |
| `verification/lean/CompactionMerge.lean` | **Port** to `Heap.lean` | Strict key; keep `a_tie_allows_either_payload_order` as the negative witness for C1b |
| `verification/lean/CompactionIntervals.lean` (both namespaces) | **Port** to `Normalise.lean` | Generalise `scan system` (cut = system) to `answers` over `Basis {cut, cap}`, multiset context. B3 already assigns it to this boundary |
| `verification/lean/Compaction.lean`, `CompactionPlanner.lean`, `MemoryTrie.lean`, `TrieSiblingOrder.lean`, `LeafRuns.lean` | **Port** to `Trie.lean` | Already layout-preservation lemmas; re-base `point` on `answers` |
| `verification/lean/History.lean` `compaction_equivalence_composes` | **Retire** | It is transitivity of `≈[F]` |
| `verification/lean/History.lean` recency theorems; `verification/multi/lean/Recency.lean` | **Merge** into B3's `RTDB/Repr/Temporal/Recency.lean`, then retire the multi copy | Two copies of one lemma. The multi path is Codex-adjacent: coordinate |
| `verification/lean/GroupPublication.lean` | **Retire** (OD-C2) | No group binding remains |
| `verification/lean/JvmTriePendingLogs.lean` | **Discard** (00 row 25) | |
| `verification/lean/HostedTrieRelease.lean` | B2 / Codex | Not compaction |
| TLA `verification/tla/CompactionGroup.tla` | **Retire** (OD-C2). This **conflicts with 00 §7**, which keeps it for bounded exploration. | `ExactCoverage` becomes C9. `PublishedOutputReadable` moves into `RTDB.tla`. Its `early_child`/`early_parent` mutations have no counterpart once groups are one record. If OD-C2 is rejected, keep it and refine it to `RTDB.tla` |
| TLA `verification/tla/CompactionOverlap.tla` | **Retire** | Its "watermark" vs "complete" promotion modes are K2/K3, replaced by CAS (C7, C10) |
| TLA `TrieGcRetry`, `RetirementPublication`, `PublicationVersion`, `PublicationTagIdentity`, `ReferenceDisposalPublication` | B2 | Fresh names make the version and tag models obsolete (B2 OD-R3) |
| TLA `Kernel.tla` → `RTDB.tla` (DEC-15) | **Extend** | Add `StartJob(root)`, `Upload(name)`, `SubmitPublication`, `ApplyPublication` (CAS), `EndProducer`, `Crash`. Invariants: `PublishedOutputReadable`, `NoDanglingManifest` (C14b), `ExactCoverage` (C9, abstracted to key sets). Liveness: C16 under WF. Two compactors, one collector, one reader, crash and restart, bounded |
| Verus `compaction_heap` (`maintenance/src/merge/row_heap.rs`, 6 controls) | **Keep, re-key** to `(iid, pos, lo)` | Delete `reverse_source_precedence`. Keep `reverse_system_time` (now position), `choose_later_child`, `skip_page_order_validation`, `return_first_coordinate*`. Link: `RTDB.Repr.Compaction.Heap` |
| Verus `iid_partition`, `trie_leaf_merge`, `trie_leaf_load`, leaf sort and split (`trie/src/{partition_step,leaf_*}.rs`) | **Keep and re-link** to `RTDB.Repr.Trie` | |
| Verus `tiered_publication` (`index/src/tiered_publication.rs`, 6 controls) | **Retire** (OD-C2) | Its controls become negative controls on C7 (§5.3 N2) |
| Verus `ceiling`, `interval_intersection`, `recency_step` | B3, consumed here | `recency_step` is C12a's step |
| Verus `catalog_cut` | B2 / recovery | Not compaction |
| Kani `trie/tests/proofs.rs` (`bucket_reads_the_designated_iid_bits…`) | **Port** to Verus `iid_partition`, then retire Kani | Kani is a ninth tool that 00 §7 does not list |
| `rust/crates/conformance/src/simulation/compaction.rs` (JVM `REFERENCE_REVISION`) | **Keep** as a differential oracle for job selection only (OD-20) | Job selection is policy: a mismatch is a performance finding, not a safety one |
| CPA, TCA | **Keep as narrative**, marked non-normative (00 row 27) | Rewrite per S15 |

---

## 4. Rust shape

### 4.1 Verified kernel (pure, sans-IO)

| Function | File (new or existing) | Verus `ensures` | Lean twin |
| --- | --- | --- | --- |
| `Key`, `precedes` | `maintenance/src/compact/key.rs` (from `planner.rs` `RowHeap::key`) | `precedes(a,b) == spec_key_lt(a,b)`; strict total order | `Repr.Events.key`, `keyLT` |
| `from_pages`, `take_minimum`, `sift` | `maintenance/src/merge/row_heap.rs` (existing; moves to `compact/heap.rs`) | existing multiset and order laws, re-keyed | `Heap.Drain` |
| `merge_step`, `merge_finish` | `maintenance/src/compact/step.rs` (new, about 180 lines) | per-call: `Err` iff key regression or duplicate; emitted `Out` pieces equal `spec_merge_step(old(st), p, piece)`; `final(st) == spec_next(old(st), p, piece)` | `Compaction.Merge.mergeStep` |
| `normalise_cohort` | `compact/step.rs` (uses `temporal` `clip_cell`) | output spans are disjoint, inside the input span, and equal `spec_clip` | `Normalise.normalise` |
| `route`, `recency_partition` | `compact/route.rs` (`recency_partition` moves from `merge.rs` 737) | `Erase ⇒ Current`; `r = MAX ⇒ Current`; else `Historical(spec_partition(r))`; the partition ceiling is `≥ r` | `Route.route` |
| `publish` | `index/src/trie_catalog/publish.rs` (new, about 120 lines; replaces `TableTries::apply`) | `ensures` the C7 iff; the post-state's `live` and `life` exactly as in C7 | `Catalog.publish` |
| `select_live` | `index/src/trie_membership.rs` (existing) | existing | `Catalog.live` |
| `summarize`, `select_pages` | `trie/src/metadata.rs` (existing `select_pages`; new `summarize`) | C13 for `summarize`. For `select_pages`: a page is skipped only if `spec_page_irrelevant` holds (premise of the scan boundary's proof) | `Summary.summarize` |

`merge_step` calls B3's `rtdb_temporal::{admit, step}` with `Basis { cut: MAX, cap: MAX }` to obtain the cells and `sysTo` of each piece.
Under C3, that `Basis::MAX` is **correct** and not an approximation. The cut-sensitivity lives entirely in the retained markers and in `admit` at read time.

### 4.2 Shell (thin; not Verus)

- **`SegmentCompactor`** (`maintenance/src/merge.rs`) keeps I/O and resources: input opening, windows, spill, retention, memory budgets, temporary files, output encoding, uploads, and artefact builders.
  - Its decision logic, today `merge_tasks` lines 917–1000, shrinks to: `for piece in decode(page) { merge_step(&mut st, &params, &piece, &mut |e| sink.push(e))? }`.
  - Acceptance metric: no `EventOp`, `recency =` or `continue` on event content remains in `merge.rs` outside `compact/`.
  - It must upload every output, data first and metadata last (CPA 247–250), **before** it calls `submit`. That is `PublishedOutputReadable` in `RTDB.tla`, a shell obligation checked by TLC and by native replay R-C3.
- **`CompactionDriver`** (`maintenance/src/driver.rs`): unchanged except for retry.
  A failed job is retried by a new job incarnation (a new producer, so fresh names). The rule "failure recorded for the driver's lifetime" (README) becomes a back-off policy.
- **Publication:** one `CompactionPublisher::publish(Publication)`.
  - In default mode: source record, then the leader enqueues the replica record, then every node applies `publish`.
  - In Multi: the database writer appends to the incarnation's LK stream.
  - Leader-side checks are not needed, because the CAS runs at apply on every node. A `Stale` verdict is returned to the submitter as a definite outcome (G13).
- **Catalog apply** (`replication/src/driver.rs` `ReplicaBody::TriesAdded` arm): `partition.add_tries` becomes `partition.apply_publication`, which calls `publish`. The storage-version and epoch gate stays a codec check.

### 4.3 Verus laws

| Law id | Area | Statement |
| --- | --- | --- |
| COMPACT-KEY-TOTAL | `compaction_heap` | `precedes` is irreflexive, transitive and total on distinct keys |
| COMPACT-HEAP-DRAIN | `compaction_heap` | existing laws (`COMP-1-HEAP-*`), re-keyed |
| COMPACT-STEP-ORDER | `compaction_step` (new) | key regression → `Unsorted`; equal key → `DuplicateKey`; state unchanged on error |
| COMPACT-STEP-COHORT | `compaction_step` | the pieces a cohort emits equal `spec_clip` of each piece by the spans of later-ordinal pieces of the same cohort |
| COMPACT-STEP-MASK | `compaction_step` | after an emitted `Erase` at `e`, every piece of that `iid` with `pos < e` is `Skip(Masked)`; the marker itself is never `Skip(Masked)` |
| COMPACT-STEP-FLOOR | `compaction_step` | `Skip(BelowFloor)` only if `p.complete_below ∧` (marker with `e.tx ≤ floor`, or OD-C5(a) prune) |
| COMPACT-STEP-ROUTE | `compaction_step` | as in §4.1; `recency ≥ piece.t` for every emitted put or delete |
| COMPACT-STEP-CONSERVE | `compaction_step` | every input piece yields `Out` pieces with the same `ev` whose spans partition its clipped span, or a `Skip` with a reason; no `Out` has an `ev` absent from the input |
| CATALOG-PUBLISH-CAS | `catalog_publish` (new) | C7 |
| CATALOG-PUBLISH-STALE-NOOP | `catalog_publish` | `Stale ⇒ result == old` |
| CATALOG-PUBLISH-LIFE | `catalog_publish` | inputs get `r = at`; outputs get `(at, None)`; no other entry changes |
| SUMMARY-CONSERVATIVE | `page_summary` (new) | C13 |

### 4.4 Verus-to-Lean link equivalences

| Lean definition | Verus `spec fn` / type | Equivalence to check (generated) |
| --- | --- | --- |
| `Repr.Events.key : Piece → Iid × Posᵒᵈ × Int` | `Key = (u128, i64 tx, u32 ord, i64 lo)` | `spec_key_lt k₁ k₂ ↔ keyLT (decode k₁) (decode k₂)`, with `Iid ↔ u128` big-endian and `Int ↔ i64` under `InI64` |
| `Heap.Drain` | `row_heap` multiset invariant | existing proof obligations, renamed |
| `Normalise.clip` | `spec_clip` | list equality |
| `Merge.mergeStep : St → Params → Piece → St × List Emit` | `spec_merge_step`, `spec_next` | equality per case (cohort, mask, floor, route) |
| `Route.route`, `Route.partition` | `spec_route`, `spec_partition` | equality, `CivilDate ↔ Int` epoch days |
| `Catalog.publish` | `spec_publish` over `Seq<(Name, Meta)>` | equality of `(live, life, verdict)` |
| `Summary.summarize` | `spec_summarize` | equality of the five fields |

**Mechanism** (as 00 §7 and B3 §4.3):
- Each Verus `laws.rs` names its Lean counterpart (`// lean: RTDB.Repr.Catalog.publish`).
- A projection script, in the style of the existing `verification/lean/*.py`, emits a Lean `def` from each first-order `spec fn` body.
- Lean proves `emitted = canonical` by `rfl` or `simp`.
- A differential `#eval` of `Merge.mergeRef` and `Catalog.publish` against the Rust functions backs the structural link (§5.2).

---

## 5. Other evidence

### 5.1 Native replays (crate-scoped tests; `MemoryStore`; reference = B3 `visible` or Lean `#eval` traces)

- **R-C1 Same basis before, during and after** (FV COMPACT-1 acceptance).
  - Table: a history with corrections, deletes, an ERASE followed by reinsertion, and one IID on a partition boundary.
  - Run L0 → L1C/L1H → L2H → tiered L2C → L3C.
  - At every manifest, compare `answers` at every cut in `[F, head]` and at several caps against the reference.
- **R-C2 Duplicate jobs.** Two executors run the same job. The first publication applies and the second is `Stale(InputNotLive)`. After `end_producer`, the second job's objects are collected (C15).
- **R-C3 Crash windows.** Crash after the data upload and before the metadata upload; after both uploads and before submit; after submit and before apply. Restart. The catalog equals the fold, orphans are collected, and no manifest names a missing object.
- **R-C4 Replay.** Recover from a checkpoint at `c₀ < p` and at `c₀ > p`. The catalog is equal. Replaying the record twice gives `Stale` (C10, C19).
- **R-C5 Erase across compaction.** A token at `c < e` is re-admitted after the merge drops the masked pieces, and refuses `rtdb/erased-under-view` (C3 with B3 OD-T1). A read at `c ≥ e` gives absence of the pre-erase versions. After the floor passes `e` and the expiring-metadata-style job runs with `complete_below`, the marker is gone and answers at cuts `≥ F` are unchanged (C4).
- **R-C6 Recency at an exact cut.** A historical file from a job at head `h`. A token at `c < h` with system window starting at `t_c`. The row superseded after `c` is returned (C12b).
- **R-C7 Reader across publication** (with B2). A reader holds `manifest(c)` across a publication of its inputs and three collector cycles, and never sees a missing object (C14).
- **R-C8 Zombie.** A job's producer is ended, then its publication arrives. The verdict is `Stale(ProducerEnded)` (C14b).

### 5.2 Differential tests

- Lean `#eval mergeRef` against Rust `merge_step` over generated piece streams: a random cohort mix, erases, empty and full spans, IID depths up to 4. This follows PRG W4's 4,096-observation template.
- Lean `#eval publish` against Rust `publish` over random publication sequences, including stale, duplicate and interleaved ones.
- Retained sink against spill sink: the same logical piece sequence, and equal decoded pieces (`α_file`). This replaces today's byte-equality assertions (`merge.rs` tests at 1550 and 1644), which are a consequence, not a law.
- Old merge against new kernel on the same inputs, during migration only: `answers` equal at every cut. Bytes and piece boundaries may differ.
- The JVM compactor as an oracle for job selection only (OD-20).

### 5.3 Negative controls (each mutation must fail the named law)

| # | Mutation | Must fail | Where caught |
| --- | --- | --- | --- |
| N1 | `publish` supersedes by `block ≤ output.block` (today's K1 rule) when an extra live trie exists below the block | C7, C9 | Verus `catalog_publish`; R-C1 |
| N2 | `publish` accepts when one input is not live (the `accept_later_generation` / `accept_garbage_member` shape) | C7, C10 | Verus; R-C2 |
| N3 | `publish` skips the `ProducerLive` check | C14b | `RTDB.tla` `NoDanglingManifest`; R-C8 |
| N4 | Submit before metadata upload | `PublishedOutputReadable` | TLC; R-C3 |
| N5 | Drop the erase marker together with the masked pieces, without `complete_below` (today's R4 shape) | C4, C6 | Verus `COMPACT-STEP-FLOOR`; R-C5 |
| N6 | Keep the marker but apply B3's old `position_visible` (erase beyond cut applies) | C3 (re-admission answers absence) | R-C5 (with B3 N-controls) |
| N7 | Tied system times allowed (C-A2 off) with recency pruning at a cut | C12b | R-C6; Lean counterexample |
| N8 | Cohort keyed by `system_from` across two `tx` sharing a time | C2 | Lean (cohort completeness); R-C1 with ties |
| N9 | OD-C5 floor prune of a superseded newer piece while an older piece of the same IID lives in a non-input trie | C5 (resurrection) | Lean counterexample; R-C1 variant |
| N10 | Heap key without `pos` (`system_from` only) | C1b, C17 | Verus `compaction_heap` |
| N11 | Equal key accepted (duplicate event in two inputs) | C17, C9 | Verus `COMPACT-STEP-ORDER` |
| N12 | Route a marker to a historical output | C12b, `may_hold_erase` premise | Verus `COMPACT-STEP-ROUTE` |
| N13 | `recency` computed as `min` over cells | C12a | Verus (existing `recency_step` law) |
| N14 | `summarize` takes `min_valid_from` from the first row only | C13 | Verus `page_summary` |
| N15 | A cohort split across two L0 files (C-A3 broken by a block cut mid-batch) | C2 premise | S5 regression test on `block_needs_cut` |
| N16 | Replay without `Stale` (re-apply a record and supersede again) | C10, C19 | R-C4 |

---

## 6. Implementation steps

Rules:
- Use `cargo test --locked -p <crate> <filter>` only.
- No Gradle, no `--workspace`, no whole-suite runs (AGENTS.md lines 11–19).
- Format only the changed files (the user's standing rule).
- Lean gates run `lake build` on the named module of the single `RTDB` package (00 §7).
- Verus gates run one area. `verification/run.py` at the pin has no area filter (its `main` takes only tool paths and `--rust-boundary`/`--native-replay`), so S0 adds one.

"Codex" means the lane `codex/funded-recovery-hosted-integration` owns the files: `server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement.

| Step | What | Files | Gate (objective) | Codex? |
| --- | --- | --- | --- | --- |
| **S0** | Area filter for the runner | `verification/run.py` (`--only AREA[,AREA]`) | `run.py --only compaction_heap` reproduces the area's existing verified-function count (`min_verified_functions: 21`) and its six controls | No |
| **S1** | Lean defs and ported laws | `RTDB/Repr/Events.lean`, `Compaction/Heap.lean`, `Compaction/Normalise.lean`, `Trie.lean` (ports of the six files in §3.4) | `lake build RTDB.Repr.Compaction.Normalise RTDB.Repr.Trie`; C1, C1b, C2, C2b, C18 proved; axiom audit clean; every ported theorem name is listed in a mapping table in the module header | No |
| **S2** | Lean new laws | `Compaction/{Erase,Floor,Route,Merge}.lean`, `Summary.lean` | `lake build RTDB.Repr.Compaction.Merge`; C3–C6, C12, C13, C17 proved; N7 and N9 as Lean `example`s that a counterexample refutes | No |
| **S3** | Lean catalog and interaction | `RTDB/Repr/Catalog.lean`, `RTDB/Reclaim/Compaction.lean` | `lake build RTDB.Repr.Catalog RTDB.Reclaim.Compaction`; C7–C11, C14–C16, C19 proved. Depends on B2's `RTDB/Reclaim/Interval.lean` | No |
| **S4** | Total key (needs B3 OD-T3 positions in storage) | `maintenance/src/merge/row_heap.rs`, `merge/planner.rs` → `compact/{key,heap}.rs`; `verification/verus/compaction_heap/*` | `cargo test --locked -p rtdb-maintenance merge`; `run.py --only compaction_heap`: all functions verify, control N10 fails as expected, `reverse_source_precedence` removed | No |
| **S5** | Kernel `merge_step`; shell rewired; K9–K11 deleted; C-A3 regression test | `maintenance/src/compact/{step,route}.rs` (new), `maintenance/src/merge.rs`, `maintenance/tests/merge.rs`, `replication/src/driver.rs` (test only, `block_needs_cut`), new `verification/verus/compaction_step/` | `cargo test --locked -p rtdb-maintenance merge compact`; `-p rtdb-replication block_cut`; `run.py --only compaction_step` with controls N5, N11, N12 failing; differential §5.2 (first two bullets) passes; `git grep -n "EventOp" rust/crates/maintenance/src/merge.rs` returns nothing | No (the K11 deletion borders row 7's owned surface: coordinate) |
| **S6** | Publication names inputs; `publish` CAS; K1–K3 and K23 | `core/src/main/proto/xtdb/log/proto/log.proto` (`TriesAdded.inputs`, `producer`, `floor_used`, `reason`), `rust/crates/format` (regenerated), `index/src/trie_catalog.rs`, `index/src/trie_catalog/publish.rs` (new), `index/src/trie_membership.rs`, delete `index/src/tiered_publication.rs`, `index/tests/catalogs.rs`, new `verification/verus/catalog_publish/` | `cargo test --locked -p rtdb-index catalogs trie_catalog`; `run.py --only catalog_publish` with N1, N2, N16 failing; Verus `tiered_publication` removed from the runner | No |
| **S7** | One publication per job (OD-C2); jobs name their inputs in the record | `maintenance/src/job.rs`, `maintenance/src/merge.rs` (`execute_job`: tiered job writes 4 parts), `maintenance/src/publication.rs`, `maintenance/tests/jobs.rs` | `cargo test --locked -p rtdb-maintenance jobs merge`; R-C1 and R-C2 pass | No |
| **S8** | Default-mode publication route applies `publish`; K6, K12 | `replication/src/driver.rs` (TriesAdded source and replica arms; delete census wait), `replication/src/fact_history.rs` (delete; move `compare` to tests), `replication/src/blocks.rs` (`compaction_replay_cutoff`) | `cargo test --locked -p rtdb-replication tries_added replay`; R-C4 passes | **Borders Codex** (recovery: `blocks.rs` discovery). Coordinate before landing |
| **S9** | Fresh names; delete epochs and reset (K4, K5). Depends on B2 S2 | `format/src/keys.rs`, `index/src/trie_catalog.rs` (`reset_from_primary`, `naming_epoch`), delete `index/src/replayed_reset_epochs.rs`, `maintenance/src/retirement_intent.rs` (reset part), `replication/src/blocks.rs` (`uploaded_naming_epoch`) | `cargo test --locked -p rtdb-format keys`; `-p rtdb-index trie_catalog`; `-p rtdb-maintenance retirement`; R-C3 passes | **Borders Codex** (reset and recovery) |
| **S10** | Relay route folded; one `submit` | `node/src/database.rs` (`CompactionRelay`, `RelayCompaction`, `PublishCompaction`), `node/src/node.rs`, `node/src/lib.rs`; Multi compaction workers (`multi/src/process.rs` `local_compaction`) | `cargo test --locked -p rtdb-node compaction` | **Yes (Codex: `node`, `rust/crates/multi`)**. Hand over as a proposal |
| **S11** | Recency and pruning: `summarize`, `select_pages` premise; clamp check (C-A10) | `trie/src/metadata.rs`, new `verification/verus/page_summary/`; `query/src/scan.rs` (read-only audit plus one test) | `cargo test --locked -p rtdb-trie metadata`; `-p rtdb-query recency_at_cut` (R-C6); `run.py --only page_summary` with N13 and N14 failing | No |
| **S12** | One layout (OD-C6): delete `opt_in_221` and carry rules (K14) | `maintenance/src/merge.rs`, `merge/layout.rs`, `format/src/data.rs`, `node/src/config.rs` (setting removal) | `cargo test --locked -p rtdb-maintenance layout`; `-p rtdb-format data` | `node/src/config.rs` is **Codex** (one line): hand over |
| **S13** | Floor and marker drop (C4, C5 if OD-C5(a)); fold R4 | `maintenance/src/job.rs` (expiring job sets `complete_below`), `compact/step.rs`, `index/src/trie_catalog/publish.rs` (`floor_used`) | `cargo test --locked -p rtdb-maintenance expiring compact`; R-C5 passes | No |
| **S14** | `RTDB.tla` compaction fragment | `verification/tla/RTDB.tla` (from `Kernel.tla`), `.cfg` with mutations N3 and N4 | TLC: invariants hold at the bounded config; the N3 and N4 configs each produce a counterexample; the liveness config holds under WF | No |
| **S15** | Retire models and dead code | delete `lean/GroupPublication.lean`, `tla/CompactionGroup.*`, `tla/CompactionOverlap.*`, `verus/tiered_publication/`, `trie/src/merge.rs` (`EventMerge`, K16) and its two test users, Kani harness after S4's port; merge `multi/lean/Recency.lean` | `git grep` finds no references; `cargo test --locked -p rtdb-trie`; `-p rtdb-index live_index` | `verification/multi/lean/Recency.lean` sits in Multi's tree: **coordinate** with Codex |
| **S16** | Docs | CPA, TCA, FV COMPACT-1 and its evidence row, CAT COMP01–COMP12 (→ C-ids), PRG W5, `maintenance/README.adoc`, TOUR lines 110–112 | Documentation only: no build (AGENTS.md line 18) | No |

Order and dependencies:
- S0–S3 can start now.
- S4 waits for B3's OD-T3.
- S6 and S7 land together, because the record format and the one-record job are one change.
- S9 waits for B2 S2.
- S10 and the `node` line of S12 go to the Codex lane.
- S13 waits for OD-C4 and OD-C5.

---

## 7. Owner decisions

Each of these changes an existing product guarantee, owner decision or specified behaviour. The recommendation argues from the strongest guarantee, not from cost.

**OD-C1. A publication names its inputs, and the catalog supersedes exactly those, atomically, or records `Stale`.** This changes TCA `ApplyTrieNotification` and `InsertTrie_*`, the `TriesAdded` wire record, and CPA's "coordination-free" contract (lines 40–45).
- (a) Explicit inputs with CAS at apply (C7).
- (b) Keep inferred supersession, and prove the cross-rule invariants (one partial L1C, prefix inputs, ordered promotion).
- (c) Status quo.

**Recommend (a).**
- It turns COMPACT-1 into a one-job law (C6) plus a one-line induction (C8).
- It makes duplicate and stale work a definite, identical verdict on every node.
- It deletes K1–K5.

(b) is possible, but every new job policy would reopen the proof.

**OD-C2. One job, one record: tiered jobs write all four IID siblings and publish once. Nascent state is deleted.** This changes TCA `InsertTrie_General`, `completed_part_group` and the nascent lifecycle (TCA 151–166), CPA "Minimal re-work: jobs should be fine-grained" (line 46), and 00 §7's keep-list entry for `CompactionGroup.tla`.
- (a) One record per job. A tiered job runs its four parts in parallel internally.
- (b) Per-bucket records with an explicit group id and member count in the record.
- (c) Status quo.

**Recommend (a).**
- Group atomicity becomes record atomicity (G1), with no state, no Verus area and no TLA model.
- The cost is coarser work units at L2+ (4× larger jobs). This affects parallelism only, which the internal fan-out recovers.

(b) keeps a liveness hazard: a group that never completes holds its parent forever.

**OD-C3. Compaction drops events masked by a retained ERASE marker immediately.** This confirms CPA 185's first half for every table and makes it exact. It **depends on B3 OD-T1(a)** (re-admission at `c < e` refuses).
- (a) Drop at once (C3).
- (b) If OD-T1 is decided as (b) ("answer until `D`"), add a drop position `X` to `MergeParams`, chosen by the shell from `D` and recorded in the publication, so that pieces masked by an erase at `e > X` are kept.

**Recommend (a).** It is an exact equivalence with no parameter, and it keeps A-clock out of the merge. Choose (b) only together with B3 OD-T1(b).

**OD-C4. Erase markers are dropped only when the floor passes them *and* the inputs are complete below them (C4). The expiring-metadata route R4 becomes an instance.** This changes CPA 184–186 ("omits those erase events from the complete successor") and B3 OD-T7 by adding the completeness premise.
- (a) The C4 rule, with `complete_below` set by policy (for example, every live trie with `tx_range.lo < floor`).
- (b) Never drop markers.
- (c) Status quo.

**Recommend (a).** (c) silently unmasks older versions whenever a non-input trie holds them (N5). (b) is sound but grows markers without bound in the receipts table, against G7 and G10's bounded receipts.

**OD-C5. Meaning of the retention floor for system-time reads, and whether compaction realises it physically.** G6.2 says history leaves only through a floor advance that names its floor. G7 then says the unneeded bytes go. Today nothing physically removes below-floor history except whole-table retirement.
- (a) The floor `F` bounds both the cut and the system-time window (a read with a cap or lower bound below `t(F)` refuses `rtdb/basis-retired`). Compaction prunes pieces whose `sysTo ≤ t(F)` under `complete_below` (C5).
- (b) The floor bounds only cuts. Below-floor versions stay readable through `FOR SYSTEM_TIME AS OF` at any cut `≥ F`, so they are never "unneeded".
- (c) Defer: no floor pruning until a consumer asks.

**Recommend (a).**
- It is the only reading under which G7 has content for history.
- It gives auditors one coordinate ("history before `F` is gone, by record `n`").
- Its law is the same completeness law as C4.

This changes the observable behaviour of `FOR SYSTEM_TIME` below the floor, so it needs explicit sign-off. If (b) or (c), drop C5 and keep only C4.

**OD-C6. One output layout; delete `opt_in_221` and its compatibility rules.** This changes CPA 138–144 and 299–313 (`HistoricalRowsCarryComputedRecency`, `RecencyCarriedOnlyWhenEveryInputCarriesIt`, `NoRecencyWrittenWhenBranchingOff`, `FilesReadableWhateverTheSetting`).
- (a) Historical outputs always carry `_recency` and recency cells. Readers keep decoding legacy files, and compaction is the migration path (C18 across codec versions, as G4 requires).
- (b) Keep the flag for JVM interoperation.

**Recommend (a)**, under 00 OD-20 and SR "XTDB … storage compatibility is not a constraint". Confirm that no deployed RTDB store needs XTDB nodes to read its outputs.

**OD-C7. The FactStore census leaves the publication path.** This changes the route R3 behaviour (`fact_history.rs`: the leader reads and compares files before admitting).
- (a) Delete it with row 7. Keep `compare` as a qualification-only translation validator in tests.
- (b) Generalise it into a runtime check for every table (input-event digest = output digest + dropped digest).

**Recommend (a).** The proof (C6) replaces the check. (b) puts a full read of every input on the leader's ordered path, which G14 pays for.

**OD-C8. Erase markers always route to the current output.** This changes CPA 197 ("assigns infinite recency to an erase marker and surviving events that share its exact entity key and system time").
- (a) `Erase ⇒ Current` (COMPACT-STEP-ROUTE).
- (b) Route by computed recency.

**Recommend (a).**
- (b) appears sound, because a marker's masking is only observable where its own polygon is visible.
- But (b) needs an extra lemma, and the scan's `may_hold_erase` closure depends on it.
- Markers are few, so the footprint cost is negligible.

**OD-C9. Byte-identical, coordination-free duplicate output is no longer a property.** This confirms DEC-20 and changes TOUR line 112 ("they produce byte-identical files") and CAT COMP06.
- (a) Duplicate jobs produce distinct fresh names. The first publication wins and the rest are orphans for G7 (C15).
- (b) Keep deterministic positional names.

**Recommend (a).** (b) is what forces naming epochs, compactor reset and the "exact-generation catalog guard" (K4, K5). B2 OD-R3 needs fresh names regardless.

**Confirmations this boundary depends on** (decided elsewhere, not reopened here):
- 00 OD-4 (strict time): premise of C2, C12b and B2 R6.
- 00 OD-6 (logical tokens): C11.
- 00 OD-7 (release-based roots): C14.
- 00 OD-20 (JVM parity retired): OD-C6, the conformance oracle.
- B3 OD-T1(a) (erase beyond cut refuses): C3, OD-C3.
- B3 OD-T3 (mandatory positions): C-A1, S4.
- B3 OD-T7(a) (retain markers): C4.
- B2 OD-R3 (fresh names): C-A6, K4, K5, K7, S9.

---

## 8. Repository conflicts found (beyond 00 §9, B2 and B3)

1. **Publication and catalog disagree about inputs.**
   - `CompactionJob::inputs` (`job.rs`) never reaches the catalog. `TriesAdded` has no input field (`log.proto` 85–90).
   - Supersession is inferred by `ShardValue::supersede` (`trie_catalog.rs` 97–101) from block and size.
   - No code checks that the superseded set equals the job's inputs (OD-C1).
2. **Compaction drops pre-erase events at every level.**
   - `merge.rs` 963 discards events after an erase (`else { continue; }`), with a calculator built at `bounds = None`.
   - This is sound only under B3 OD-T1(a) **and** marker retention.
   - Route R4 drops markers without a completeness check (`merge.rs` 966–969; CPA 184–186).
3. **Recency pruning at exact cuts relies on strict time and on a window clamp that no law states** (`trie/src/metadata.rs` 93–94; SR Coordinates "may tie").
4. **CPA line 7 against G6.** "A compaction job reads its captured catalog without registering with collection" combines with `gc.rs` 22–23 ("Readers register nothing") and the 24 h window. A long job can lose its inputs. The failure is safe today (the job fails, or its outputs are stale-skipped), but it is wasteful and unproved.
5. **TOUR line 112 against the native README.** TOUR claims byte-identical duplicate output. `maintenance/README.adoc` says "Cross-JVM Arrow byte identity remains unverified", and naming epochs already make the claim moot.
6. **00 §7 keeps `CompactionGroup.tla`.** This draft retires it under OD-C2.
7. **`rtdb_trie::EventMerge` is a second merge heap with no production caller** (`trie/src/merge.rs`; users are only `trie/tests/contracts.rs` and `index/tests/live_index.rs`).
8. **Kani is a ninth verification tool** that 00 §7's tool census omits. `git grep kani::` finds harnesses in `trie/tests/proofs.rs`, `temporal/src/proofs.rs`, `temporal/tests/proofs.rs`, `columnar/tests/proofs.rs`, `types/src/position.rs` and `types/tests/proofs.rs`. Only the `trie` one is in this boundary.
9. **The heap key admits equal keys silently.** `RowHeap::key` breaks ties by `source_precedence`, `page_ordinal` and `stream`, so a duplicated event in two live tries (double coverage) is merged rather than refused.
10. **`CompactionRelay` has no implementation at the pin** (`git grep` finds only the trait and `None` defaults), yet PRG W5 lists it as a route to cover.
11. **TCA's open question** "What retains L0 recovery files after an L1C supersedes their serving entries?" (lines 607–609) is answered by B2 roots (K18), not by the catalog.

---

## 9. Traceability (old → new)

| Old | New |
| --- | --- |
| FV COMPACT-1; CAT COMP02, COMP03, COMP08, COMP09, COMP10 | C6, C8, C9 (G4) |
| CAT COMP01 (job selection determinism) | Policy; C16b only |
| CAT COMP04 (metadata fidelity) | C13, C18 |
| CAT COMP05 (recency agreement) | C12a, C12b, OD-C6 |
| CAT COMP06 (output determinism) | Deleted (OD-C9, DEC-20) |
| CAT COMP07 (catalog convergence) | C10, C10b, C19 |
| CAT COMP11 (retry and scheduling) | C10c, C14, C15, C16 |
| CAT COMP12 (recency writer bound) | Shell resource bound (K15); not a kernel law |
| PRG W5 open obligations 1–6 | 1 → C6 and COMPACT-STEP-CONSERVE; 2 → C8'; 3 → C10, C14b, R-C2/R-C3/R-C4; 4 → C1 (Verus, arbitrary pages); 5 → C2–C5 and C7; 6 → C14 and R-C7 |
| TCA `TriesAdded`, `ApplyTrieNotification`, `InsertTrie_*`, `supersede_*`, `completed_part_group`, `mark_*_live` | `publish` (C7) |
| TCA `RetireTable`, `InsertTrie_Retired` | `publish` with `reason = TableRetired` |
| TCA `FollowerRefreshes`; `compaction_replay_cutoff` | C19 |
| CPA `MergePreservesInputScanPrecedence`, `OutputDeterministic` | Deleted (K8, K7) |
| CPA `OutputSegmentLayout` layout invariants | C18 (layout roundtrip) |
| Lean `CompactionMerge`, `CompactionIntervals`, `Compaction`, `CompactionPlanner`, `MemoryTrie`, `TrieSiblingOrder`, `LeafRuns` | `RTDB.Repr.Compaction.*`, `RTDB.Repr.Trie` |
| Lean `GroupPublication`; TLA `CompactionGroup`, `CompactionOverlap`; Verus `tiered_publication` | Retired (OD-C2) |
| Verus `compaction_heap`, `iid_partition`, `trie_leaf_*` | Kept, re-linked |
