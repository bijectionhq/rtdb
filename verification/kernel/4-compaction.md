# Boundary 4: compaction refinement, converged

2026-12-02. RTDB snapshot `79843c049f`, read only through `git show`, `git ls-tree` and `git grep`.
Nothing was built or run.
`origin/main` is now `4c85434948`. `git diff --stat 79843c049f origin/main` touches none of the files this document cites (`maintenance`, `trie`, `temporal`, `format`, `index/src/{trie_catalog,tiered_publication}.rs`, `replication/src`, `node/src/database.rs`, `query/src/scan.rs`, `db/src/multi/sql_checkpoint.rs`, `verification/`, `log.proto`, `compaction.allium`, `trie-cat.allium`).

This document converges three drafts:

| Key | Draft | Lens |
| --- | --- | --- |
| **M** | `drafts/4-compaction-minimal.md` (D1–D6, M0–M6, R1–R8, Q1, C1; OD-C1–C7; K1–K8) | minimal kernel |
| **C** | `drafts/4-compaction-consumer.md` (C0–C15, LC1–LC3; OD-C1–C8; findings 1–10) | what each party observes |
| **P** | `drafts/4-compaction-proof.md` (C1–C19, C-A1–C-A10; OD-C1–C9; N1–N16) | proof first |

Draft IDs are written with their key, for example **M·R1**, **C·C12**, **P·OD-C5**.
Where all three agree, the text is adopted without comment. Every disagreement is decided in §0.2 (**DEC-Cn**).
New owner decisions are **OD-CKn** (§7), numbered so they do not collide with CG's OD-1…22, reclamation's OD-RK1…15 or logfold's OD-LF-n.
Laws are **CL-n**; native negative controls are **N-n**.

Inputs:
- **CG**: `00-guarantees.md` (G1–G22, DEC-n, OD-n, §6 rows, §7 hierarchy).
- **LF**: `1-logfold.md` (converged; DEC-LF-n, OD-LF-n). Used for: non-batch entries are handed to the representation fold at their position (LF §2.1, l.224); Lean package `verification/rtdb/` (DEC-LF-10); restore into new storage is a successor, which deletes the compaction replay cutoff (OD-LF-8).
- **RK**: `2-reclamation.md` (converged; RL-n, DEC-Rn, OD-RKn). Used for: fresh names `Obj (p : Inc) (seq)` (OD-RK4), allocation roots and `create`'s no-re-reference rule (RL-2), interval reach (RL-10), `cap_stable` request (OD-RK5), the ERASE `Hold` plus `clip` (OD-RK6), the writer tenure as collector (DEC-R13).
- **B3**: boundary 3 drafts (`drafts/3-temporal-{minimal,proof}.md`, not yet converged). Used for: OD-T1 (an ERASE beyond an exact cut refuses), OD-T3 (the persisted event coordinate).
- **LK**: Logkeeper `verification/kernel/00-guarantees.md`. In Multi a publication is an ordinary append to the incarnation's stream (LK G1–G2). `2-takeover.md` now exists; `grep -i compaction` finds nothing in it, and nothing here depends on it.

Source abbreviations (all at `79843c049f`): **CA** `dev/doc/compaction.allium`; **TCA** `dev/doc/trie-cat.allium`; **SR** `dev/doc/structural-redesign.adoc`; **FV** `dev/doc/rtdb-formal-verification-design.adoc`; **CAT** `dev/doc/rtdb-engine-proof-properties.md`; **PRG** `verification/PROGRAMME.md`; **TOUR** `dev/doc/high-level-tour.adoc`; **MREAD** `rust/crates/maintenance/README.adoc`; **MW** `dev/doc/rtdb-multi-writer-driven.md`. Crate paths drop `rust/crates/`.

---

## 0. Summary

### 0.1 The design in one paragraph

All three drafts confirm the hypothesis in substance ("merging tries preserves the history relation defined by the temporal resolver, across every publication route, retry and restart; superseded inputs become unreachable only after the output is published; the pure merge functions are the Verus targets") and correct it in the same four places:

1. **A publication does not name what it replaces.** `TriesAdded` (`core/src/main/proto/xtdb/log/proto/log.proto` l.85–90) carries `tries`, `storage_version`, `storage_epoch` and `source_msg_id`, and no inputs. Every node infers the superseded set from block index and file size (`index/src/trie_catalog.rs` l.97–210: `ShardValue::supersede`, the per-level `match` in `TableTries::apply`, `tiered_publication::can_publish`). FV COMPACT-1's "without hiding or duplicating rows" (FV l.252) therefore rests on cross-rule invariants that nothing states. The kernel replaces all of it with **one record, `Publish`, that names its inputs and outputs and atomically swaps them if every input is still live**. Otherwise it is a recorded, definite refusal.
2. **Precedence lives in file layout, not in the event.** The heap key is `(iid, system_from, order, source_precedence, page_ordinal, stream)` (`maintenance/src/merge/planner.rs` l.80). `merge.rs` l.970 says "Splitting an erase from same-time events lets trie precedence override operation order". With a total, persisted precedence per event, a set of files is a **set of events**, and every tie policy goes.
3. **The relation to preserve is observational, includes refusals, and is relative to the retention floor.** Dropping events masked by a retained ERASE is exact. Dropping the marker itself is exact only above the floor and only with completeness. The expiring-metadata job drops markers with neither premise checked (`merge.rs` l.967–969, CA l.185).
4. **"Unreachable only after publication" is necessary but not sufficient.** An input must also stay reachable while any root at a cut before the publication lives. Default mode violates this today (`maintenance/src/gc.rs` l.22: "Readers register nothing, so a read of a catalog older than the window may find its files gone"). Compaction's part is to record each file's life interval `[a, r)` in the catalog; reclamation (RL-10) does the rest.

The converged kernel has **three primitives**: a streaming `merge_step`, a catalog step `publish`, and `summarize`. The heap and IID partition already exist and are verified. Everything else in compaction is policy (job choice, sizes), shell (I/O, memory, spill, upload) or another boundary (search artefacts, collection, erasure rewrite, scan pruning).

### 0.2 Disagreements between the drafts, and the decisions

| DEC | Question | M | C | P | Decision and reasoning |
| --- | --- | --- | --- | --- | --- |
| **DEC-C1** | Primitive set | 4: whole-task `merge_task`, `apply`, `may_be_visible`, `deletable` | `replace`, `merge_step`/`merge_finish`, `kmerge`, `summarize`, `recency_label`, `life` | 3: `merge_step`, `publish`, `summarize` | **P's three, streaming as C and P.** A streaming step bounds memory by one entity's live polygon (C §4.1), the state `EntityStates` already keeps (`merge.rs` l.945). It is also what Verus can check per call. M's `mergeSpec` survives as the Lean composition `foldl mergeStep = mergeSpec`. M's `deletable` belongs to reclamation (RK `plan`/`grant` with RL-10), so compaction exports only `life`. `may_be_visible` belongs to the scan boundary; this boundary supplies its premises (CL-10, CL-11). `recency_label` is one stage of `merge_step`. |
| **DEC-C2** | How many record kinds change the serving set | `add` (flush CAS), `replace`, `close`, `forget` | every change is `replace`, including flush (`tail` pseudo-input) | `publish` with `inputs = []` for flush; `outputs = []` for retirement | **One `Publish` record for flush, compaction, erasure rewrite and the Multi checkpoint pack (C).** Flush names the absorbed tail segment, and its CAS is "the segment starts at `flushed + 1`", which is today's `FlushBlock.expected_block_idx` (`log.proto` l.81–83). One record means one fold transition, one Verus area and one refinement theorem. Table retirement is **not** a publication (DEC-C10). M's `close`/`forget` go (DEC-C3). |
| **DEC-C3** | Fencing crashed, stale and zombie producers | catalog `floor`, `close(q)`, `forget` records | fresh names from reclamation's `alloc`; outputs are `Inflight` until `replace` | `publish` reads `ledger.allocated_live` and refuses `ProducerEnded` | **Reclamation's allocation roots, checked on the writer before append (C, with P's goal).** P's check puts ledger state inside the fold. But sessions live in a CAS ledger object, not in `H` (DEC-R3), so the verdict would stop being a function of `H` (A-det; G1.1, G8.2). M's catalog floor duplicates what RK already has (`born`, `dropped`, `ended`, RL-2). Here the writer tenure, which is also the collector (DEC-R13), runs RK's `create` precondition ("children ⊆ reach ∪ inflight of the same owner", RK §2.2) on the outputs while it holds its publication lock, and only then appends. A zombie's record never enters `H`. A refused or orphaned job's names are collected by RK (RL-16). |
| **DEC-C4** | Outcome of a publication | `Accepted` / `Rejected` | `Applied`, `AlreadyApplied`, typed refusals | `Applied` / `Stale(reason)` | **C's three outcomes.** With fresh names, "every output already applied" identifies a lost-reply retry exactly. Returning `AlreadyApplied` gives the submitter a definite answer (G13.1) at no cost. A refused record stays in `H` as a no-op that every node computes alike. |
| **DEC-C5** | Precedence | `Prec = (system_time, ordinal)`, total | mandatory `position = (tx, ordinal)` on every event | mandatory `pos = (tx, ord)` | **Require a total, persisted precedence equal to `Ref`'s `(position, ordinal)` order. The encoding is boundary 3's (OD-T3).** Under G1.4 and atomic batches, `(system_from, ordinal)` and `(tx, ordinal)` order identically (B3 proof T-H2). The heap key is P's `(iid ↑, prec ↓, span.lo ↑)`: fragments of one event share `prec`, so `span.lo` makes the order strict on a disjoint representation. |
| **DEC-C6** | Same-batch normalization premise | none: dropping invisible parts is one law (M2) | A-block: every event of one transaction lies in one L0 (C4) | C-A3 cohort locality, "not proved" | **No locality premise (M).** A piece's winning region is antitone in added history (C's own `poly_antitone`). Clipping a piece to the region where it wins *within the job's inputs* is therefore safe in every context, wherever the rest of its batch lives. Same-batch normalization becomes an optimization covered by CL-5, and an unproved premise is removed. |
| **DEC-C7** | The relation compaction preserves | `norm ∘ den` equality, a join-semilattice homomorphism | `VH` equality in context (`≈ctx` with `Compat`) | `answers` equal at every basis above floor `F`, refusals included (`≈[F]`) | **P's observational `≈[F]` is the definition. M's homomorphism is the proof technique.** `≈[F]` is what clients observe (G4, G5.4). `den (A + B) = den A ⊔ den B` plus `answers = obs ∘ norm ∘ den` makes every per-job equality hold in every context with no `Compat` side conditions (C's `≈ctx` becomes a corollary). |
| **DEC-C8** | Dropping ERASE markers | general `elide` flag, apply checks `lowerSet` (M4: `norm ∘ den` equal) | `closes_below`, apply checks `IncompleteClosure` | `complete_below` trusted from the job; floor premise; C4b stability | **An explicit bound in the record, checked at apply against both the floor and completeness (M, C), with P's floor premise.** M4 as stated is false: dropping the marker changes the frontier, so `norm ∘ den` changes, and a re-admitted token below the marker would turn a refusal into "absent" (a G5.4 substitution). It is exact only for bases at or above the floor (CL-7). The fold checks completeness from file metadata rather than trusting a job's snapshot reasoning. P's C4b becomes a liveness lemma: an honest job never fails the check. |
| **DEC-C9** | Masked material written after an ERASE | silent | `ErasedSincePlan` refusal (C12) | silent; merge drops only pieces masked by markers among its inputs | **C's refusal, strengthened: the merge masks with every ERASE at or below the job's base, taken from `Fold`, wherever its marker lives. `publish` refuses if an ERASE on the table lies in `(base, at)`.** Sealing is per object at the store (`storage/src/object_store.rs` l.318–319; SR "A publication has a unique key slot"). An output written after `e` under a live key that still holds pre-`e` versions would re-materialize erased plaintext outside the erasure inventory, which breaks G12.1. C's check alone misses a job planned after `e` whose inputs do not contain the marker (it still sits in the tail or another file); the `Fold`-derived mask closes that gap. Dropping is exact by CL-6, because the marker stays represented. |
| **DEC-C10** | Table retirement | moves out; `live` filtered by table existence | out of scope (a history operation) | `publish` with `outputs = []` | **Its own catalog transition, driven by the logical record in `H`.** It must not be CAS-refusable (P's form could be refused), and its files must actually leave the catalog so that G7 reclaims them (M's filter leaves them "live" forever). The time-based trigger (`maintenance/src/publication.rs` l.33 `TableRetirements::due`, implemented in `node/src/table_retirement.rs` l.26) is already deleted by OD-RK15. |
| **DEC-C11** | Tiered groups | one job, one `Replace` | one job, four outputs | one record per job | **Agreed: one job, one record** (OD-CK2). |
| **DEC-C12** | Byte-identical output | delete | delete, including the lemma | "no longer a property", confirms DEC-20 | **Delete as property and as lemma (M, C).** With fresh names and CAS, a duplicate job's outputs are orphans (RK §2.6), so the lemma has no user. This goes beyond CG DEC-20 and row 22, so it is OD-CK3. Logical determinism (A-det) stays and is what differential tests use. |
| **DEC-C13** | Progress | read amplification is an SLO | new G14.4 with LC1–LC3 | lock-free safety half plus TLC | **P's lock-free lemma and TLC liveness, plus C's operator-visible backlog. The numeric bound is an OD-21 parameter (M).** The guarantee clause is new (OD-CK8). |
| **DEC-C14** | `CompactionGroup.tla`, `CompactionOverlap.tla` | retire | retire | retire | **Retire, against CG §7's keep-list.** CG decided from file names. Under OD-CK2 their subject, nascent sibling groups, does not exist. Their mutations become Lean controls. |
| **DEC-C15** | Physical pruning below the retention floor | — | — | OD-C5 | **Kept as an owner decision (OD-CK6).** It decides whether G6.2's floor has physical content for history. |
| **DEC-C16** | Marker routing | M6: markers always `Current` | — | OD-C8 | **Markers route to `Current`, with no owner decision.** It is today's behaviour ("Native compaction assigns infinite recency to an erase marker", CA l.197). Only the same-time cohort clause goes, with DEC-C5. |
| **DEC-C17** | FactStore census (`replication/src/fact_history.rs` `needs_census`) | delete with row 7 | delete with row 7 | OD-C7 | **Delete with CG row 7; no new owner decision.** Its `compare` may survive as a test-only translation validator. |
| **DEC-C18** | When masked-event dropping is exact | — | — | "only under OD-T1(a); false under the status quo (c)" | **Correction: exact under B3 OD-T1 (a) *and* (c).** Under (c), a later ERASE masks at an exact cut, so the read answers "absent" with or without the masked pieces. It fails only under B3 minimal's option (b), "answer from whatever bytes remain until `D`". That option is representation-dependent, and both B3 drafts reject it. |
| **DEC-C19** | Re-admission of an older cut on a newer catalog | M·C1 needs "no ERASE in between" | — | P·C8 has no ERASE premise | **M is right; P·C8 is false as stated.** A marker appended in `(c, p']` makes the read at `c` refuse (OD-T1(a)) or mask (status quo), while the catalog at `p` answers. The main theorem (CL-16) is therefore stated at the **same head**, and substitution (CL-17) carries M's premise. |
| **DEC-C20** | Where the kernel code lives | `merge/core.rs`, `index/src/catalog/kernel.rs` | `merge/kernel.rs`, `index/src/catalog_kernel.rs` | `maintenance/src/compact/`, `index/src/trie_catalog/publish.rs` | **Sans-IO modules in the existing crates: `maintenance/src/compact/` and `index/src/catalog/`.** The existing Verus areas already verify production modules in place (`compaction_heap` on `maintenance/src/merge/row_heap.rs`), and both kernels need their crate's types. Fold and reclamation needed new crates because they had no home without tokio; compaction does. |
| **DEC-C21** | Lean location | `verification/lean/RTDB/Repr` | same | same | **`verification/rtdb/RTDB/Repr/` (DEC-LF-10).** RK §3.1 and §6 still write `verification/lean/RTDB/…`; that conflicts with DEC-LF-10, which avoids a collision with `run.py`'s per-file compilation (§5.4 K10). |
| **DEC-C22** | Multi checkpoint pack (`db/src/multi/sql_checkpoint.rs`) | route 5 is `restore` | a `replace` instance | not listed | **A `Publish` instance (C).** It builds a `TrieCatalog` from `BranchIndex` plus a suffix (l.10, l.503, l.530; MW l.598 "publishes a compact authenticated catalog, a sealed pack of primary runs"). That is a representation step under G4, not a decode. **[Codex]** |

---

## 1. Guarantees delivered, and assumptions

### 1.1 Observers

| Observer | What they observe | What they rely on | Guarantee |
| --- | --- | --- | --- |
| SQL / pgwire / Flight client | rows at a cut, including `FOR SYSTEM_TIME` / `FOR VALID_TIME` history | the same answer before, during and after any compaction (FV COMPACT-1) | G4 |
| Client holding a cursor, portal or exact token | continued reads, or re-admission, at an old cut | no missing file; a definite refusal (`basis-retired`, `erased-under-view`) only for the reasons G5.4 lists | G5.1, G5.4, G6.1, G13 |
| Recovery operator | restart while a job was mid-flight | recovered catalog = the fold of `H`; no half-published group | G8.2, G8.4 |
| Operator, finance, hosted platform | object-store footprint, read amplification, compaction CPU | superseded inputs eventually deleted; backlog bounded and visible | G7, G20; progress is new (OD-CK8) |
| Hosted tenant | latency beside a neighbour's backlog | fair share of node job slots (`maintenance/src/driver.rs` `with_job_slots`) | G15, G20 (scheduler policy, hosted layer) |
| Data subject, DPO | erased material in no file after `D` plus bound | compaction never writes masked material into a file made after the ERASE | G11, G12 |
| Auditor | the same answers on every node and on re-running a token | representation independence | G4, G5.4 |

Nobody observes: output bytes, file names, job choice, which node compacted, nascent state, naming epochs or tie policies (§2.4).

### 1.2 Delivered (owner: engine kernel: `maintenance`, `index` catalog, `trie`; route in `replication` for default mode, the Multi writer for Multi)

| G | Clause delivered | Laws (§3) |
| --- | --- | --- |
| **G4** (representation half, CG P4) | At every applied position `p`, every basis at or above the floor gets the same answer from `repr(catalog_p) ⊎ tail_p` as from all events of `H[..p]`, refusals included. This holds whatever interleaving of flushes, publications (stale, duplicate, relayed), refusals, crashes and recoveries produced the catalog. | CL-16 (from CL-1–CL-15) |
| **G4** (pruning premises, exported) | File and page summaries over-approximate their contents, and recency labels stay sound at every later cut. | CL-10, CL-11 |
| **G5.4** (with B3) | A logical token at `c` re-admitted over a later catalog answers as at `c`, or refuses exactly as the reference does. This is the representation half of the `cap_stable` lemma that RK OD-RK5 asks of boundaries 3 and 4. | CL-17 |
| **G6.1** (compaction half) | Inputs stay in every catalog below their publication position; outputs enter at it. Outputs are never names that reclamation has granted. | CL-12, CL-18; RK RL-1, RL-2, RL-10 |
| **G6.2** | Compaction removes readable history only through operations recorded in `H`: ERASE (CL-6), floor advance (CL-7, OD-CK6) and table retirement (CL-20). | CL-6, CL-7, CL-20 |
| **G7** (compaction half) | Superseded inputs and the outputs of refused or abandoned jobs become unreachable. Contention is lock-free. | CL-18, CL-21 |
| **G8.2** (catalog half) | The catalog at `p` is a pure fold of `H[..p]`; checkpoint encode/decode round-trips it. | CL-19 |
| **G11.1, G12** (interface) | No file published at `p` holds a piece masked by an ERASE at or below `p`. The erasure inventory therefore needs only the files that existed when the ERASE committed. | CL-14 |
| **G13** | Every publication ends `Applied`, `AlreadyApplied` or a typed refusal, identically on every node. A refusal changes nothing. Unsorted or duplicated merge input is a definite error before any output for that entity. | CL-4, CL-12 |
| **G15** | Catalogs are per database incarnation and per table; a publication names one table. | by type |

**Not delivered here:** `Ref`, `admit`, cap-as-cut and OD-T1 (boundary 3); roots, `alloc`, `grant`, the collector (reclamation); `select_pages` soundness (scan boundary, which consumes CL-10 and CL-11); flush content (live-index boundary, assumption C-A6); the erasure rewrite's inventory and key destruction (erasure boundary); search artefacts, entity and term directories (search boundary).

### 1.3 Assumptions

| Id | Premise | Discharged by |
| --- | --- | --- |
| **C-A1 Precedence** | Every stored event carries a persisted precedence `prec`, total and unique per event, equal to `Ref`'s `(position, ordinal)` order. Fragments of one event share it. | B3 OD-T3 plus CG OD-4. Today `EventHeader.position` is `Option` (`format/src/data.rs` l.26, l.183), and the heap falls back to layout tie-breaks (`planner.rs` l.80). |
| **C-A2 Strict time** | `t_i` strictly increases with position (G1.4). | CG OD-4. Premise of CL-10(c) and RK RL-10. |
| **C-A3 A-obj** | Create-once puts, full reads, deletion of exact names only. | CG §1 |
| **C-A4 Order** | Publication, batch, floor and retirement records are totally ordered in `H_d`, and every fold steps at the same cut. | CG DEC-19; LF L2b |
| **C-A5 Fresh names** | Every object name is `(producer incarnation, seq)`, never reused; outputs are allocation roots of a live producer until published. | RK OD-RK4, RL-2 |
| **C-A6 Flush law** | The pieces of a flushed L0 are exactly the events of its absorbed segment (minus pieces the mask drops, CL-6). | Live-index boundary |
| **C-A7 A-det** | `merge_step`, `publish` and the codecs are deterministic for a fixed codec version. Bytes need not be. | CG §1 |
| **C-A8 Scan clamp** | A read at cut `c` uses a system-time window whose lower bound is `≤ t_c` (cap-as-cut, B3). | Scan boundary. **Not verified** in `query/src/scan.rs` at the pin; step S12's gate checks it (§5.4 K7). |
| **C-A9 OD-T1 ∈ {(a), (c)}** | A read at cut `c` that meets an ERASE beyond `c` refuses (a) or masks (c). It never answers from whatever bytes remain. | B3 (both drafts recommend (a)) |

No law uses A-clock. The erasure deadline `D` acts only through which roots reclamation keeps (RK DEC-R10).

### 1.4 Publication routes at the pin, and their kernel form

| # | Route | Code | Kernel form |
| --- | --- | --- | --- |
| R1 | Flush: live index → L0 | `replication/src/driver.rs` (`adopt_block`); `FlushBlock.expected_block_idx`; `TableTries::apply` `(0, _)` arm | `Publish { inputs: ∅, tail: (flushed, b] }` |
| R2 | L0 (+ partial L1C) → L1C + L1Hs; L1H (+ partial L2H) → L2H | `maintenance/src/job.rs`; `trie_catalog.rs` `(1, _)`, `(2, Some)` arms | `Publish` naming exactly the job's inputs |
| R3 | Tiered L*n* → four L*n+1* buckets, nascent until the group completes | `trie_catalog.rs` `_` arm; `index/src/tiered_publication.rs` | one `Publish` with four outputs (OD-CK2) |
| R4 | Expiring transaction metadata: one successor for everything at or below the oldest L0, markers dropped | `job.rs` l.28–31; `trie_catalog.rs` `expiring_metadata` branch; `merge.rs` l.967–969 | `Publish` with `drop_markers_below` (CL-7, OD-CK4) |
| R5 | Read-only database relays through the writer (`CompactionRelay`, `RelayCompaction`) | `node/src/database.rs` l.406–419, l.595. `git grep` finds **no implementation** of the trait at the pin; only `None` is wired (`node/src/node.rs` l.124). | the same `Publish`, checked at apply; the relay is transport. **[Codex: node]** |
| R6 | Compactor reset: relocation into a new naming epoch | `trie_catalog.rs` `reset_from_primary` (l.509); `index/src/replayed_reset_epochs.rs`; `maintenance/src/retirement_intent.rs` | **Deleted**: with fresh names there is nothing to relocate (C-A5). |
| R7 | Checkpoint load, follower refresh, replay cutoff | `TrieCatalog::load`; TCA `FollowerRefreshes`; `replication/src/blocks.rs` `compaction_replay_cutoff` | decode plus fold (CL-19); the cutoff goes with OD-LF-8 |
| R8 | Owned FactStore census before admission | `replication/src/fact_history.rs` (`needs_census`); `driver.rs` `publish_compaction` (l.226) | **Deleted** with CG row 7 (DEC-C17) |
| R9 | Default-mode erasure rewrite | `replication/src/driver.rs` l.1696 `adopt_rewritten_block` | `Publish { absorbs_erase: Some e }` (CL-14) |
| R10 | Multi checkpoint pack from `BranchIndex` | `db/src/multi/sql_checkpoint.rs` l.503–530; ranked serving filters `TrieState::Nascent` (`node/src/multi_serving/ranked.rs` l.494) | `Publish { inputs: previous pack, tail: suffix }` (DEC-C22). **[Codex]** |
| R11 | Table retirement | `trie_catalog.rs` `with_retired_tables` (l.286), `TableTries::retire`; TCA `RetireTable` | `RetireTable` transition, not a publication (DEC-C10) |

Retry and restart cases and their laws: a duplicate notification (today silently skipped by `max_block_index`, `trie_catalog.rs` l.140) → CL-15; two compactors on one job → CL-15; a crash between upload and publish → CL-18 with RK RL-16; a crash between append and apply → CL-19; cancellation → G13.3, CL-21; a job planned before an ERASE → CL-14.

### 1.5 Traceability (old → new)

| Old | New |
| --- | --- |
| FV COMPACT-1 (statement, acceptance "same basis before, during and after") | CL-16; replay E1 |
| FV mutation "Expose a nascent sibling as serving output" (FV l.1287) | Control `no_partial_publication` (unrepresentable) |
| CAT COMP01 job selection | policy (OD-CK7); CL-21 `job_enabled` only |
| CAT COMP02 merge equivalence, COMP03 identity and partitioning | CL-5, CL-6, CL-8, CL-9 |
| CAT COMP04 metadata fidelity | CL-8 (layout), CL-11 |
| CAT COMP05 recency agreement | CL-10 |
| CAT COMP06 output determinism | deleted (OD-CK3) |
| CAT COMP07 catalog convergence | CL-15, CL-19 |
| CAT COMP08 complete replacement, COMP09 safe adoption, COMP10 safe intermediate states | CL-12, CL-13, CL-16 |
| CAT COMP11 retry and scheduling | CL-15, CL-18, CL-21 |
| CAT COMP12 recency writer bound | shell resource lemma under G20, not a kernel law |
| PRG W5 obligations 1–6 | 1 → CL-9 + CL-12; 2 → CL-16; 3 → CL-15, CL-18, CL-19, E2–E4; 4 → CL-4 (Verus `compaction_heap`, re-keyed); 5 → CL-6, CL-7, CL-8, CL-12; 6 → CL-18, E7 |
| TCA `TriesAdded`, `ApplyTrieNotification`, `InsertTrie_*`, `supersede_*`, `completed_part_group`, `mark_*_live`, `TrieState` nascent/garbage, `garbage_as_of` | `publish` (CL-12), `life` (CL-18) |
| TCA `RetireTable`, `InsertTrie_Retired` | `RetireTable` (CL-20) |
| TCA `FollowerRefreshes`; `compaction_replay_cutoff` | CL-19; OD-LF-8 |
| CA `MergePreservesInputScanPrecedence` (l.264), `OutputDeterministic` (l.342), "Coordination-free" (l.40), "Minimal re-work" (l.46) | deleted (C-A1, OD-CK3, OD-CK7, OD-CK2) |
| CA `HistoricalPartitionCalendar`, `RecencyCellLayout`, `CellWidth` | CL-10, CL-8 (layout parameters) |
| Verus `COMPACT-1-EXACT-GROUP`, `-BLOCK`, `-LIVE`, `-PROMOTION` (`tiered_publication`) | retired; subsumed by CL-12 and the record shape |
| Verus `COMPACT-1-FINAL-IID-DIGIT`, `-BUCKET-COVERAGE`; `COMP-1-HEAP-*` | kept under CL-8 and CL-4 |
| CG row 22, DEC-20 | strengthened to deletion (OD-CK3) |

---

## 2. The minimal kernel

### 2.1 State

There is one catalog per database incarnation, per table. It is the **representation fold**: LF hands it the non-batch entries of `H` at their position, and it steps at the same cut as `Fold` (LF l.224).

```
Prec     := (sys : Time, ord : Nat)                 -- total (C-A1); encoding per B3 OD-T3
Ev       := { iid : Iid, prec : Prec, valid : Span, op : Put img | Delete | Erase }
Piece    := { ev : Ev, span : Span }                -- span ⊆ ev.valid; span = all for an Erase
Key      := (iid ↑, prec ↓, span.lo ↑)              -- strict total order on a disjoint representation
Name     := RK Obj (p : Inc) (seq : Nat)            -- fresh (C-A5)
FileMeta := { name, table, digest : Sha256,          -- data ‖ meta; readers verify (G13)
              part : IidPrefix,                       -- claim: every piece's iid extends it
              class : Current | Historical (ceiling : CivilDate),  -- claim: every piece's recency ≤ ceiling
              prec_range : (lo, hi),                  -- claim: every piece's prec lies inside
              summary : FileSummary,                  -- temporal bounds, counts, page summaries (CL-11)
              layout : LayoutKey,                     -- level, recency cell, block range: policy only, never read by publish
              artefacts : opaque }                    -- search boundary
TableCat := { live    : Name ⇀ FileMeta,             -- the only state a reader consults
              life    : Name ⇀ (a : Pos × r : Option Pos),   -- every name ever applied; r set when it leaves live
              flushed : Pos,                          -- tail boundary: events above it are in the live index
              erased  : List Pos,                     -- positions of ERASEs touching the table (monotone)
              floor   : Pos,                          -- the table's retention floor, from H (G6.2), monotone
              retired : Option Pos }
repr K := Σ { pieces n | n ∈ K.live }                -- through the file decoder α_file
```

**Not state** (deleted, §2.4): `TrieState::Nascent`, `Garbage { as_of }` (wall clock), `max_block_index` as admission, `l1h_recencies`, `naming_epoch`, part-group membership, the `opt_in_221` setting.

### 2.2 Records (the fold's transitions)

```
Record := Publish  Pub                 -- the only representation record (R1–R5, R9, R10)
        | RetireTable TableRef          -- effect of a logical history operation (R11)
        | NoteErase TableRef            -- effect of an ERASE batch touching the table
        | NoteFloor TableRef Pos        -- effect of a recorded floor advance (G6.2)

Pub := { table : TableRef,
         base : Pos,                    -- the catalog cut the job planned and read at (held, shell S1)
         inputs : Finset Name,
         tail : Option (Pos × Pos),     -- absorbed live-index segment (lo, hi]: flush and Multi pack
         outputs : List FileMeta,
         drop_markers_below : Option Pos,   -- marker elision bound (CL-7)
         absorbs_erase : Option Pos,        -- erasure rewrite only (CL-14)
         horizon : Option Time }            -- compaction horizon: versions whose recency is at or before it are dropped; at most the holder's and replay's folded horizon

Outcome := Applied | AlreadyApplied
         | Refused (InputNotLive Name | OutputNotFresh Name | TailMismatch | ErasedSincePlan Pos
                    | MarkerAboveFloor | IncompleteBelow Name | TableRetired | Empty)
```

`NoteErase` and `NoteFloor` are not new log records. They are the catalog fold's view of a batch, or of a floor record, at its position, so that `publish` stays a function of `(TableCat, Pub, at)`.

### 2.3 Primitives (exact signatures; pure, total, sans-IO)

```rust
// P-C1  rtdb_maintenance::compact::step        (Verus area compaction_step)        G4, G6.2, G11, G13
pub struct MergeParams {
    pub route: RouteMode,                       // Partition(RecencyPartition) | Preserve
    pub mask: ErasedKeys,                       // iid -> latest ERASE prec at or below the job's base, from Fold (DEC-C9)
    pub drop_markers_below: Option<Pos>,        // copied into the Pub; checked again at apply
}
pub enum Emit { Out { piece: Piece, class: Class, recency: Timestamp }, Skip(DropReason) }
pub enum DropReason { Invisible /* CL-5 */, Masked /* CL-6 */, MarkerBelow /* CL-7 */ }
pub enum MergeError { Unsorted, DuplicateKey, Overflow }
pub fn merge_step(st: &mut MergeState, p: &MergeParams, piece: &Piece, out: &mut impl FnMut(Emit))
    -> Result<(), MergeError>;
//   (0) key(piece) > st.last, else Err(Unsorted | DuplicateKey); state unchanged on error   (CL-4)
//   (1) masked:    piece.ev.iid ∈ mask with piece.prec < mask[iid], or an Erase of this iid was
//                  already emitted with greater prec                                     -> Skip(Masked)
//   (2) visible:   clip the piece to the region where it wins against the newer pieces of
//                  its iid seen so far (rtdb_temporal ceiling step); empty                -> Skip(Invisible)
//   (3) marker:    an Erase with prec.pos <= drop_markers_below                            -> Skip(MarkerBelow)
//   (4) recency:   r = max over emitted cells of min(cell.hi, sysTo)
//   (5) route:     Erase -> Current; r = MAX -> Current; else Historical(partition(r));
//                  Preserve keeps the input's class and recency                          (CL-10)
pub fn merge_finish(st: &mut MergeState, out: &mut impl FnMut(Emit));

// P-C2  rtdb_index::catalog::publish           (Verus area catalog_publish)        G4, G6, G8, G13
pub fn step(k: &TableCat, at: Pos, rec: &Record) -> (TableCat, Outcome);
pub fn publish(k: &TableCat, at: Pos, p: &Pub) -> (TableCat, Outcome);
//   Refused(TableRetired)        if k.retired.is_some()
//   AlreadyApplied               if p.outputs ≠ [] ∧ ∀ o ∈ outputs, o.name ∈ dom k.life ∧ ∀ i ∈ inputs, k.life[i].r ≠ None
//   Refused(Empty)               if inputs = ∅ ∧ tail = None
//   Refused(InputNotLive i)      if i ∈ inputs \ dom k.live
//   Refused(OutputNotFresh o)    if o.name ∈ dom k.life
//   Refused(TailMismatch)        if tail = Some (lo, hi) ∧ (lo ≠ k.flushed ∨ hi ≥ at)
//   Refused(ErasedSincePlan e)   if ∃ e ∈ k.erased, p.base < e < at, unless p.absorbs_erase = Some e'' ≥ e
//   Refused(MarkerAboveFloor)    if drop_markers_below = Some β ∧ (β > k.floor ∨ β > k.flushed)
//   Refused(IncompleteBelow f)   if drop_markers_below = Some β ∧ f ∈ live \ inputs ∧ f.prec_range.lo ≤ β
//   Applied: live' = live \ inputs ∪ outputs; life[i].r := at (i ∈ inputs); life[o] := (at, None);
//            flushed' = hi if tail = Some (_, hi). Nothing else changes.
pub fn life(k: &TableCat, n: &Name) -> Option<(Pos, Option<Pos>)>;          // exported to RK RL-10

// P-C3  rtdb_trie::metadata::summarize         (Verus area page_summary)           G4 (pruning premise)
pub fn summarize(pieces: &[PieceHeader]) -> PageSummary;
//   min/max valid_from, valid_to, system_from; recency = max piece recency; iid range; may_hold_erase
```

`RetireTable` sets `life[n].r := at` for every `n ∈ live`, empties `live`, and sets `retired := at`. `NoteErase` appends `at` to `erased`. `NoteFloor F` sets `floor := max(floor, F)`.

**Writer-side admission (shell, linearized with RK).** Before appending `Publish p`, the writer tenure runs RK's `create` precondition on every output name: it must be in `inflight` of a live producer and not granted (RL-2). It holds its publication lock while it does so; that lock is the one RK DEC-R13 uses. In Multi it then appends to the incarnation's LK stream. In default mode the leader enqueues the replica record. The writer may also evaluate `publish` against its head catalog and return a refusal without appending; that is an optimization, because the recorded verdict is the same on every node.

**Job selection** (`job.rs::available_jobs`) is **policy**. No safety law depends on it, because `publish` checks everything that matters. Its only law is CL-21's `job_enabled`.

**The shell** (`SegmentCompactor::execute`, `execute_job`, `CompactionDriver`, publishers) keeps I/O, memory budgets, retained and spilled pages, Arrow encode/decode, uploads and cancellation. It has four obligations, each enforced by construction and checked by trace validation and the crash matrix (§5):
- **S1** reads inputs only under a held root at `base` (today `HeldView::catalog_at`, `merge.rs` l.759; under RK, a `RootTable` local root);
- **S2** builds `outputs` only from completed create-once puts of data and then metadata (`PublishedOutputReadable` in TLA);
- **S3** derives `mask` from `Fold` at `base`, and `base` is the cut of the held root;
- **S4** feeds `merge_step` in heap order and drops nothing except through `Skip`.

### 2.4 Delete, merge, move, keep

"Forced by" names the guarantee that needs the mechanism; a dash means none does. **[Codex]** marks the lane `codex/funded-recovery-hosted-integration` (`server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement).

| # | Mechanism (path at `79843c049f`) | Forced by | Verdict | Destination |
| --- | --- | --- | --- | --- |
| K1 | Inferred supersession: `ShardValue::supersede(block, partial_limit)`, `cover_l0`, the per-level `match` in `TableTries::apply` (`trie_catalog.rs` l.97–210); TCA `InsertTrie_*`, `supersede_partial`, `supersede_by_block_index` | — | **Replace** with `publish` (OD-CK1) | `index/src/catalog/publish.rs` |
| K2 | Nascent state, `promote`, `l1h_recencies`, `completed_part_group`, `mark_part_group_live`, `tiered_publication::can_publish` (`index/src/tiered_publication.rs`) | — | **Delete**: one job, one record (OD-CK2) | — |
| K3 | High-water admission `max_block_index >= block → return Ok(())` (`trie_catalog.rs` l.140), which skips silently | — | **Replace** with `Refused(InputNotLive)`. `max_block_index` survives only as a policy hint in `available_jobs`. | policy |
| K4 | Naming epochs (`TrieKey::with_epoch`, `naming_epoch` in `TrieCatalog`, `job.rs` l.25), replica admission "only in the current naming epoch" (TCA) | — under C-A5 | **Delete** (OD-RK4) | — |
| K5 | Compactor reset (`reset_from_primary`, `replayed_reset_epochs.rs`, reset part of `retirement_intent.rs`; SR "Positional names" l.141) | — | **Delete**; recovery = checkpointed catalog plus suffix (CL-19) | — **[border: recovery]** |
| K6 | `compaction_replay_cutoff` (`replication/src/blocks.rs`) | — | **Delete** with OD-LF-8; a duplicate record is `AlreadyApplied` or `InputNotLive` (CL-15) | — **[border: recovery]** |
| K7 | Byte-identical output: TOUR l.17, l.112; CA `OutputDeterministic` (l.342); MREAD l.30 "Repeated publication accepts only identical bytes at an existing object key"; CAT COMP06 | — | **Delete** as property and lemma (OD-CK3) | — |
| K8 | Deterministic cross-node job selection as a requirement: CA "Coordination-free" (l.40); CAT COMP01 | — | **Delete** as a requirement (OD-CK7) | policy |
| K9 | Tie policies: heap components `source_precedence`, `page_ordinal`, `stream` (`planner.rs` l.80; `merge.rs` l.133, l.878); CA `MergePreservesInputScanPrecedence` (l.264) and its naming-epoch policy | — under C-A1 | **Delete**; key = `(iid, prec, span.lo)`; an equal key fails closed (CL-4) | `compact/key.rs` |
| K10 | `resolve_same_time` and `needs_same_time_resolution` as a correctness step (`merge.rs` l.693–735, l.923) | — (DEC-C6) | **Merge** into `merge_step` stage (2) as an optimization covered by CL-5 | `compact/step.rs` |
| K11 | `erase_times` and recency `MAX` for same-time erase cohorts (`merge.rs` l.917–943, l.970–972; CA l.197) | — (ties only) | **Delete**; markers route `Current` (DEC-C16) | — |
| K12 | Owned and positioned history in the merge: `positioned_history`, coordinate dedupe, "Owned erasure requires its ordered custody successor" (`merge.rs` l.911, l.951–959), `commit_position`/`Redacted` recency floor (l.973) | — (CG row 7) | **Delete** with row 7; coordinate with the `tx` owner | — |
| K13 | FactStore census route (`replication/src/fact_history.rs`, strict-source wait in `driver.rs`) | — (row 7) | **Delete** from the publication path (DEC-C17); `compare` may stay as a test-only validator | tests |
| K14 | Expiring-metadata special cases: catalog "supersede every shard" (`trie_catalog.rs` l.146–151), merge "omit erase events" (`merge.rs` l.967–969) | G10.5 (bounded receipts), G7 | **Fold** into `drop_markers_below` with floor and completeness (CL-7, OD-CK4); the job choice stays in `job.rs` | `compact/step.rs` |
| K15 | `opt_in_221`, `within_file_recency_branching`, `run_end_encoded_iids` coupling, `XTDB_COMPACTOR_221_OPT_IN` (`server/src/config/mod.rs` l.456–458); CA carry rules (`RecencyCarriedOnlyWhenEveryInputCarriesIt`, `NoRecencyWrittenWhenBranchingOff`, `FilesReadableWhateverTheSetting`) | — (CG OD-20) | **Delete the duality** (OD-CK5); cell widths, page size and partition granularity become layout parameters under CL-8 | `format`, `maintenance` |
| K16 | `rtdb_trie::EventMerge` (`trie/src/merge.rs`), a second heap whose only users are `trie/tests/contracts.rs` l.502 and `index/tests/live_index.rs` l.567 | — | **Delete**; one heap (`row_heap`, Verus-checked) | — |
| K17 | "A compaction job reads its captured catalog without registering with collection" (CA l.7); the live-input pre-check only under `defers_trie_releases` (`merge.rs` l.752) | G6.1 (the hold) | **Keep the hold** as a RK root (S1). The pre-check becomes an optional early abort; safety is `publish` | shell, RK |
| K18 | L0 exemption from collection: `garbage_tries` filters `level() != 0` (`trie_catalog.rs` l.276); `with_tries` skips L0 for ordinary tables (l.412); MREAD l.74 "L0 recovery files are excluded"; TCA open question l.607 | G8 (recovery roots) and ordered-index replay, as **roots** | **Move** to RK `Recovery` and derived-index roots. Compaction treats L0 as an ordinary input | RK |
| K19 | `garbage_as_of: Timestamp` and `TrieState::Garbage` | RK RL-10 | **Fold** into `life[n].r` (a position) | — |
| K20 | Retained versus spilled dual paths, "retry once with file-backed readers" (`merge.rs` l.775–906) | G20 (resources) | **Keep in the shell**. Both sinks consume one logical `Emit` stream; a differential test proves their decoded pieces equal | shell |
| K21 | Search intents, entity and term directory installs and artefact records riding `with_tries` (`trie_catalog.rs` l.377–505); group- and pack-scoped artefact rules (TCA `AddArtefact`) | G4 accelerators (FTS) | **Move** to the search boundary's own records. In `Pub` they are opaque `artefacts`; `publish` never reads them. An artefact names its source `Name`, so fresh names make a stale artefact unmatchable | search boundary |
| K22 | `TrieState`/`select_live` in `index/src/trie_membership.rs` (Verus-verified) | G4 | **Keep** `select_live` as the reader's view of `live` | `index` |
| K23 | The `trie_state` column of the inspection table (`query/src/system.rs`) | operator visibility | **Fold** to `live`/`retired at r`; an operator-visible change (OD-CK1) | `query` |
| K24 | Publishers: `CompactionPublisher`, `PublishCompaction`, `RelayCompaction`, `CompactionRelay` (`node/src/database.rs` l.406–423, l.595) | one record kind | **Fold** to one `submit(Pub) -> Outcome`; the relay is transport | **[Codex: node]** |
| K25 | Multi checkpoint pack building a `TrieCatalog` (`db/src/multi/sql_checkpoint.rs`); ranked serving's `Nascent` filter (`node/src/multi_serving/ranked.rs` l.494) | G4 (Multi serving) | **Fold** into `Publish` (DEC-C22); the filter disappears with K2 | **[Codex]** |

### 2.5 Why these three and no fewer

- `merge_step` is the only function that changes pieces. Without it G4 has no content law.
- `publish` is the only function that changes which files serve. Without it G4 has no atomicity law, and G6.1, G7 and G13 have no catalog half.
- `summarize` is the only function whose output the scan trusts in order to skip bytes. Without it G4 pruning has no premise.

None is derivable from the others. The heap (CL-4) and IID partition (CL-8) are the order in which `merge_step` is fed and already have Verus areas. `life` is a projection of `publish`'s state.

---

## 3. Core laws, Lean structure, and existing models

### 3.1 Reference definitions (`RTDB.Repr.Events`, `RTDB.Repr.Den`)

```lean
-- imports RTDB.Core.History (Pos, t, H, events), RTDB.Core.Temporal (Basis, Refusal, resolve)
structure Piece where
  ev : Ev; span : Span
  sub : ev.op ≠ .erase → span ⊆ ev.valid
  all : ev.op = .erase → span = Span.all
abbrev Repr := Multiset Piece
def key (p : Piece) : Iid ×ₗ Precᵒᵈ ×ₗ Int := (p.ev.iid, toDual p.ev.prec, p.span.lo)
def Disjoint (R : Repr) : Prop := ∀ p q ∈ R, key p = key q → p = q          -- plus span disjointness per ev
def answers (R : Repr) (b : Basis) : Except Refusal Answer := Temporal.resolve (R.sort keyLE) b
def Equiv (F : Pos) (R S : Repr) : Prop := ∀ b : Basis, F ≤ b.cut → answers R b = answers S b
notation R " ≈[" F "] " S => Equiv F R S

-- Denotation: per key, an erase frontier and a pointwise highest-precedence winner.
def frontier (S : Repr) (k : Iid) : WithBot Prec := (S.filter (·.ev.op = .erase ∧ ·.ev.iid = k)).sup (·.ev.prec)
def winner (S : Repr) (k : Iid) (v t : Int) : WithBot (Prec × Op) := …   -- sup over covering non-erase pieces
def den (S : Repr) : Den := fun k => (frontier S k, winner S k)
instance : SemilatticeSup Den                                                -- pointwise
def norm (d : Den) : Den := …                                                -- clip winners at or below the frontier
def obs (b : Basis) (d : Den) : Except Refusal Answer := …                   -- refuses per OD-T1 when frontier > t(b.cut) touches the read
def CompleteBelow (C : Repr) (β : Pos) : Prop := ∀ p ∈ C, β < p.ev.prec.pos
```

### 3.2 Laws (each is one Lean theorem; the name is the theorem name)

`p` is the publication position; `I`, `O` are a publication's input and output pieces; `C` is the rest of `repr ⊎ tail`.

**Denotation (CL-1 to CL-3).**
- **CL-1 `den_add`**: `den (A + B) = den A ⊔ den B`. This is the whole compositionality argument (M·D1). Order freedom (`den` depends on the multiset only) is immediate.
- **CL-2 `answers_factor`**: under C-A1 and C-A9, `answers R b = obs b (norm (den R))`, refusals included. This links the module to the one `Ref` (B3) and ports `History.scan_refines_point` (l.72) and `erase_masks_older_events` (l.92) with `Prec` in place of list order. Under B3 minimal's OD-T1(b) the theorem is false (control `answer_until_D_breaks_factor`; DEC-C18).
- **CL-3 `ctx_congr`**: `norm (den A) = norm (den B) → ∀ C, (C + A) ≈[0] (C + B)`. From CL-1, CL-2 and `norm_congr` (clipping commutes with join when frontiers are equal). Every per-job equality below holds in **every** context. This subsumes C's `≈ctx` and `Compat`.

**Merge order (CL-4).**
- **CL-4 `drain_sorted_unique`, `fail_closed`**: the heap drains a sorted permutation of its pages (port `CompactionMerge.drain_agrees_with_flatten_and_sort`, l.81). On a `Disjoint` input the strict key makes the output unique. If the input is not strictly increasing, `merge = .error (Unsorted ∨ DuplicateKey)` and no `Out` was emitted for that `iid` after the offending piece. `CompactionMerge.a_tie_allows_either_payload_order` (l.137) is kept as the negative witness for why `prec` must be total.

**Pieces (CL-5 to CL-7).**
- **CL-5 `drop_invisible`**: if a piece, or a sub-span of it, is never the clipped winner anywhere in `den S`, removing it leaves `norm (den S)` unchanged. With `poly_antitone` (a winning region only shrinks when history is added), this is safe in every context. It covers superseded events, fragmentation and same-batch normalization, with **no** locality premise (DEC-C6). It ports and generalizes `CompactionIntervals.normalization_preserves_visible_winners` (l.133) and `normalization_preserves_arbitrary_surrounding_history` (l.278) from `point` to `answers` and from single-commit cohorts to any set.
- **CL-6 `masked_drop`**: if an ERASE marker `m` for `k` is in `S`, then removing every piece of `k` with `prec < m.prec` leaves `norm (den S)` unchanged. The marker may be in another file or in the tail. So `S ≈[0] S'` by CL-3. Valid under C-A9 (DEC-C18).
- **CL-7 `marker_drop_above_floor`**: if `β ≤ F`, `CompleteBelow C β`, and every marker dropped from `I` has `pos ≤ β`, then `C + I ≈[F] C + O`. **Not** `norm` equality: the frontier changes, so a basis below `β` changes from refusal to absence. That is why the floor premise is required (DEC-C8). `marker_drop_complete_stable` (P·C4b) is the liveness lemma: if completeness held at `base` and `publish` applies, it holds at `at`.

**Routing, layout, recency, summaries (CL-8 to CL-11).**
- **CL-8 `route_partition`, `layout_roundtrip`**: routing to outputs is a partition of the emitted multiset, and every piece satisfies its file's `part`, `class`, `prec_range` claims. `α_file (encode layout pieces) = pieces` for every layout parameter (IID branches, recency cells, run-end IIDs, page size). Ports `Compaction.partitioned_point_refines_the_reference` (l.22), `CompactionPlanner` read-task lemmas, `MemoryTrie` rebuild lemmas, `TrieSiblingOrder`, `IidByteOrder`, `LeafRuns.merge_represents`, and `TrieWirePaths` if it covers the persisted encoding.
- **CL-10 recency**:
  - (a) `recency_upper_forever`: the recency computed over the job's inputs bounds the true recency at every later cut, because newer history only lowers ceilings (M·M5, C·C6, P·C12a).
  - (b) `erase_routes_current`: no historical output holds an ERASE, which `may_hold_erase` (`trie/src/metadata.rs` l.19) relies on.
  - (c) `recency_prune_sound_at_cut`: under C-A2 and C-A8, for any cut `c` (including `c` below the job's head) a page with recency `r ≤ min(VL, SL)` contributes nothing to `answers _ b`. This is the premise of `minimum_recency < recency` (`trie/src/metadata.rs` l.93–95). It fails with tied times (control `tied_time_prune_loses_row`).
- **CL-11 `summary_conservative`**: for every page and every piece in it, the summary's temporal bounds, IID range and recency over-approximate, and an ERASE has `span = all`. File summaries cover page summaries. This is exported to the scan boundary.

**One job (CL-9).**
- **CL-9 `merge_refines_in_context`** (COMPACT-1 for one job): `merge I params = .ok O` with `Disjoint (C + ΣI)`, `params.mask` contained in the markers present in `C + ΣI`, and, if `drop_markers_below = some β`, `β ≤ F ∧ CompleteBelow C β`. Then `C + ΣI ≈[F] C + ΣO` and `Disjoint (C + ΣO)`. Proof: compose CL-4, CL-5, CL-6, CL-7 and CL-8; each `Skip` carries the reason that justifies it. Also `merge_step_fold`: `foldl mergeStep = mergeSpec`, so Verus needs only the step law.

**Catalog (CL-12 to CL-15, CL-19, CL-20).**
- **CL-12 `publish_spec`**: `publish` returns `Applied` exactly under the conditions of §2.3. Then `live' = live \ inputs ∪ outputs`, `life` changes only at inputs (`r := at`) and outputs (`(at, none)`), and `flushed` advances only by `tail`. `Refused _` and `AlreadyApplied` return `k` unchanged. A partial publication is **unrepresentable**: no reachable catalog has some outputs of one record live and others not (control `no_partial_publication`).
- **CL-13 `inv_preserved`**: `Inv K tail H[..p] := Disjoint (repr K ⊎ tail) ∧ (repr K ⊎ tail) ≈[K.floor] events H[..p]`. Every record preserves `Inv`:
  - `Publish` by CL-9 (with C-A6 for `tail`);
  - batch append, because the tail grows by exactly the batch;
  - `NoteFloor`, because `≈[F']` with `F' ≥ F` is weaker;
  - `RetireTable` by CL-20.
  This is FV's "without hiding or duplicating rows" and TLA `CompactionGroup.ExactCoverage`, stated once over pieces.
- **CL-14 `erasure_fresh`**: if `Publish p` is applied at `at`, no output piece of `k` has `prec <` an ERASE of `k` at a position `≤ at`. Proof: the mask covers ERASEs `≤ base`; `ErasedSincePlan` refuses ERASEs in `(base, at)`; `absorbs_erase` rewrites satisfy it by construction. Corollary: the G12 inventory for an ERASE at `e` is the set of files live in some catalog `< e`. (C·C12, strengthened per DEC-C9.)
- **CL-15 `retry_idempotent`, `commute_if_disjoint`, `stale_has_witness`**:
  - re-applying an applied record returns `AlreadyApplied` with no change;
  - publications with disjoint inputs commute on `live`;
  - `Refused (InputNotLive x)` implies some earlier applied record had `x` among its inputs, or `x` was never live.
  Together these cover two compactors on one job, overlapping jobs, relay retries, lost replies, replay after restart and a job planned before a reset.
- **CL-19 `catalog_fold_det`, `checkpoint_roundtrip`**: `catalog_p = foldl step init (records H[..p])`; `restore (checkpoint K) = K`; and `foldl step (restore (checkpoint catalog_{c₀})) H[c₀+1..c] = catalog_c`. This is the catalog part of CG P5. It ports `verification/lean/CatalogRecovery.lean` and `CheckpointTableManifest.lean`, which LF §3.4 hands to this boundary.
- **CL-20 `retire_table`**: after `RetireTable t` at `p`, `live = ∅`, every former live name has `r = p`, and every later `Publish` on `t` is `Refused TableRetired`. Answers about `t` at cuts `≥ p` are `RTDB.Core`'s (the table is absent); compaction adds only that its files leave the catalog at `p`.

**Main theorems (CL-16, CL-17).**
- **CL-16 `compaction_refines_history`** (G4, representation half): for every trace of `step` over any interleaving of batch appends, flushes, publications with arbitrary stale or duplicate plans, refusals, retirements and recoveries, at every applied position `p` and every basis `b` with `floor_p ≤ b.cut`: `answers (repr catalog_p ⊎ tail_p) b = answers (events H[..p]) b`. Proof: induction on the trace with CL-13 and CL-19. With B3's lemma `answers (events H[..p]) b = Ref (H[..b.cut]) b` or its definite refusal, this is G4 for every route at once.
- **CL-17 `catalog_substitution`** (exported to RK OD-RK5 as the representation half of `cap_stable`): for `c ≤ p ≤ p'` with no ERASE touching the read and no floor advance above `c` in `(c, p']`, `answers (repr catalog_{p'} ⊎ tail_{p'}) b = answers (repr catalog_p ⊎ tail_p) b` at every basis with `b.cut = c`. From CL-16 and B3's `cap_stable` on events. P·C8 omitted the ERASE premise (DEC-C19). When the premise fails, the read refuses (OD-T1(a)) or uses RK's ERASE `Hold` catalog until `D` (OD-RK6). It never uses the current catalog to substitute.

**Reclamation bridge (CL-18, CL-21), in `RTDB.Reclaim.Compaction`** (because `RTDB.Repr` may not import `RTDB.Reclaim`, CG §7):
- **CL-18 `life_interval`, `no_granted_output`**: `n ∈ catalog_c.live ↔ a_n ≤ c < r_n`. This is exactly RL-10's premise. So with RL-1, an input is deleted only after `r_n` **and** after every root at a cut `< r_n` ends (the corrected hypothesis). Writer-side admission plus RL-2 give: no catalog ever names a granted name. A zombie whose producer ended is refused before append (control `zombie_publish`).
- **CL-21 liveness**:
  - `job_enabled`: if `available_jobs K ≠ []`, the first job's inputs are `⊆ K.live`;
  - `orphans_unreachable`: outputs of a refused or abandoned job are not in `reach` after the producer's `end` (RK RL-16 then reclaims them);
  - `lock_free`: infinitely many `InputNotLive` refusals imply infinitely many `Applied` records (from `stale_has_witness`).
  TLC checks `EventuallyCompacted`: `□◇(threshold exceeded) ∧ WF(compactor) ∧ WF(collector) ⇒ □◇ Applied`, and the backlog bound under bounded ingest (OD-CK8).

**Controls (`RTDB/Repr/Controls.lean`; each is `theorem … : ¬ …` with an explicit counterexample):** `no_partial_publication`, `block_range_supersession_hides_row` (today's K1 rule with an extra live trie below the block), `tie_breaks_answer` (no ordinal), `answer_until_D_breaks_factor`, `marker_drop_without_completeness_resurrects`, `marker_drop_above_floor_substitutes`, `stale_plan_after_erase_rematerializes`, `tied_time_prune_loses_row`.

### 3.3 Lean module structure (package `verification/rtdb`, namespace `RTDB`, toolchain `leanprover/lean4:v4.35.0`, DEC-LF-10)

| Module | Contents | Laws |
| --- | --- | --- |
| `RTDB/Repr/Events.lean` | `Prec`, `Ev`, `Piece`, `key`, `Disjoint`, `answers`, `≈[F]`, `CompleteBelow` | — |
| `RTDB/Repr/Den.lean` | `den`, `norm`, `obs`, semilattice instance | CL-1, CL-2, CL-3, CL-5, CL-6 |
| `RTDB/Repr/Heap.lean` | `Drain`, strict key | CL-4 (port `CompactionMerge`) |
| `RTDB/Repr/Floor.lean` | marker elision | CL-7 |
| `RTDB/Repr/Layout.lean` | pages, IID trie, recency cells, run-end IIDs, wire paths | CL-8 (port `Compaction`, `CompactionPlanner`, `MemoryTrie`, `TrieSiblingOrder`, `IidByteOrder`, `LeafRuns`, `TrieWirePaths`) |
| `RTDB/Repr/Recency.lean` | recency fold, partition calendar | CL-10 (port `Ceiling`; merge `History.lean` recency theorems and `multi/lean/{Recency,TemporalCeiling}.lean` with B3) |
| `RTDB/Repr/Summary.lean` | `summarize`, `γ` | CL-11 |
| `RTDB/Repr/Merge.lean` | `mergeStep`, `mergeSpec`, `merge_step_fold` | CL-9 |
| `RTDB/Repr/Catalog.lean` | `TableCat`, `Record`, `Pub`, `step`, `publish`, `checkpoint`, `restore` | CL-12–CL-15, CL-19, CL-20 |
| `RTDB/Repr/Refinement.lean` | trace induction | CL-16, CL-17 |
| `RTDB/Repr/Exec.lean` | decidable versions for `#eval` and the Verus projection | — |
| `RTDB/Repr/Controls.lean` | §3.2 controls | — |
| `RTDB/Reclaim/Compaction.lean` | life intervals, admission, orphans, progress | CL-18, CL-21 (imports RK's `RTDB/Reclaim/Interval.lean`) |

Each step function is an executable `def`, and each law is stated over the relation and the `def` (`publish_fn_sound`), so `#eval` drives the differential tests. Every module ends with `#print axioms`; only `propext`, `Classical.choice` and `Quot.sound` are allowed (LF §3.3).

### 3.4 Existing models: keep, port, retire (this boundary's share)

| Model (at the pin) | Verdict | Reason |
| --- | --- | --- |
| Lean `CompactionMerge.lean` | **Port** to `Heap` | CL-4; the tie theorem stays as a negative witness |
| Lean `CompactionIntervals.lean` (both namespaces) | **Port** to `Den` | CL-5, generalized from `point` to `answers` |
| Lean `Compaction.lean`, `CompactionPlanner.lean`, `MemoryTrie.lean`, `TrieSiblingOrder.lean`, `IidByteOrder.lean`, `LeafRuns.lean` | **Port** to `Layout` | CL-8 |
| Lean `TrieWirePaths.lean` | **Port** to `Layout` if it states the persisted encoding; otherwise retire. Not read in detail; step S1 decides | — |
| Lean `Ceiling.lean`; recency theorems of `History.lean`; `multi/lean/Recency.lean`, `TemporalCeiling.lean` | **Merge** into `Recency` with B3, then retire the copies | Two copies of one lemma. The multi files are in the Codex lane's tree: coordinate |
| Lean `History.lean` (`point`, `scan_refines_point`, `erase_masks_older_events`, `compaction_equivalence_composes`) | **Replace** by `RTDB.Core.Temporal` (B3) plus CL-2; `compaction_equivalence_composes` is transitivity of `≈[F]` | `History.lean` orders by list position, so it cannot state order freedom |
| Lean `ExactTemporalCut.lean` | **Hand to B3** (feeds CL-17) | — |
| Lean `CatalogRecovery.lean`, `CheckpointTableManifest.lean` | **Port** to `Catalog` (CL-19) | handed over by LF §3.4 |
| Lean `GroupPublication.lean` (`binds`, group records) | **Retire** (OD-CK2) | no group binding remains |
| Lean `JvmTriePendingLogs.lean` | **Discard** (CG row 25) | — |
| Lean `HostedTrieRelease.lean` | **Reclamation / Codex** | not compaction |
| TLA `CompactionGroup.tla`, `CompactionOverlap.tla` | **Retire** (DEC-C14). `ExactCoverage` becomes CL-13; `PublishedOutputReadable` moves into `RTDBCompaction.tla`; the `early_child`/`early_parent`/`watermark` mutations become `no_partial_publication` | conflicts with CG §7 |
| TLA `Kernel.tla` → `RTDB.tla` | **Extend** with fragment `RTDBCompaction.tla` (DEC-R15 pattern): `StartJob(root)`, `Upload`, `Submit`, `Admit` (writer check), `Apply` (CAS), `EndProducer`, `Crash`, `Erase`, `Collect`. Invariants: `PublishedOutputReadable`, `NoGrantedInCatalog`, `ExactCoverage` (abstracted to key sets), `ErasureFresh`. Liveness: CL-21 under WF | — |
| TLA `TrieGcRetry`, `HostedTrie*`, `CatalogCutPublication`, `CatalogAdmissionFloor` | **Reclamation** | — |
| Verus `compaction_heap` (6 controls) | **Keep, re-key** to `(iid, prec, span.lo)`. Delete control `reverse_source_precedence`; keep `reverse_system_time` (now precedence), `choose_later_child` and the page-order controls | CL-4 |
| Verus `iid_partition`, `trie_leaf_merge`, `trie_leaf_load` | **Keep and re-link** to `Layout` | CL-8 |
| Verus `ceiling`, `interval_intersection`, `temporal_admission` | **B3**; consumed by stage (2) of `merge_step` | — |
| Verus `tiered_publication` (6 controls) | **Retire** (OD-CK2); its controls become `catalog_publish` controls N2, N3 | — |
| Verus `catalog_reclamation`, `trie_retirement_intent`, `trie_removal_receipt`, `reset_retirement` | **Reclamation** (RK §3.2) | — |
| Verus `live_iid_contents` | **Live-index boundary** (flush) | — |
| Kani `trie/tests/proofs.rs` (IID bucket bits) | **Port** to Verus `iid_partition`, then delete the harness | Kani is a ninth tool that CG §7 does not list (§5.4 K9); the other Kani files belong to B3 and other boundaries |
| `conformance/src/simulation/compaction.rs` | **Keep** as a differential oracle for job choice only (OD-20); positional `EXPECTED` keys become logical coverage | job choice is policy: a mismatch is a performance finding |
| CA, TCA | **Keep as narrative**, marked non-normative (CG row 27) | — |

---

## 4. Rust shape, Verus laws, Verus-to-Lean link

### 4.1 Verified kernel versus shell

| Kernel function (pure; Verus) | File (new or changed) | Replaces | Lean twin |
| --- | --- | --- | --- |
| `Key`, `precedes` | `maintenance/src/compact/key.rs` (from `planner.rs` `RowHeap::key`) | five-part tie key | `Events.key` |
| `from_pages`, `take_minimum`, `sift` | `maintenance/src/merge/row_heap.rs` (exists) | — | `Heap.Drain` |
| `merge_step`, `merge_finish` | `maintenance/src/compact/step.rs` (new) | decision logic of `merge_tasks` (`merge.rs` l.909–1008) and `resolve_same_time` (l.693–735) | `Merge.mergeStep` |
| `route`, `recency_partition` | `maintenance/src/compact/route.rs` (`recency_partition` moves from `merge.rs`) | recency branch of `merge_tasks` | `Recency.route` |
| ceiling and polygon step | `temporal/src/{ceiling_step,event_step}.rs` (exist) | — | B3 |
| `base4_bucket`, `split_subtree` | `trie/src/{partition_step,leaf_split_step}.rs` (exist) | — | `Layout.bucket` |
| `step`, `publish`, `life` | `index/src/catalog/publish.rs` (new); `trie_catalog.rs` delegates | `TableTries::apply`, `ShardValue::{supersede,promote,retire}`, `tiered_publication.rs` | `Catalog.step`, `publish` |
| `select_live` | `index/src/trie_membership.rs` (exists) | — | `Catalog.live` |
| `summarize` | `trie/src/metadata.rs` (new function beside `select_pages`) | ad hoc summary building in writers | `Summary.summarize` |

After step S3, `merge_tasks` shrinks to `for piece in decoded pages in heap order { merge_step(&mut st, &params, &piece, &mut |e| sink.push(e))? }`. The grep gate is: no `EventOp`, `recency =` or `continue` on event content remains in `maintenance/src/merge.rs` outside `compact/`.

### 4.2 Verus areas and laws

| Area | Production functions | Laws (`laws.rs`) |
| --- | --- | --- |
| `compaction_step` (new) | `compact::{key,step,route}` | `COMPACT-KEY-TOTAL` (strict total order); `COMPACT-STEP-ORDER` (regression → `Unsorted`, equal key → `DuplicateKey`, state unchanged on error); `COMPACT-STEP-CONSERVE` (each input piece yields `Out` pieces with the same `ev` whose spans partition its clipped span, or a `Skip` with a reason; no `Out` has an `ev` absent from the input); `COMPACT-STEP-MASK` (a `Skip(Masked)` only below a mask entry or an emitted marker; a marker is never `Masked`); `COMPACT-STEP-MARKER` (`Skip(MarkerBelow)` only with `drop_markers_below` and `pos ≤ β`); `COMPACT-STEP-ROUTE` (`Erase ⇒ Current`; `r = MAX ⇒ Current`; otherwise the partition ceiling `≥ r`; recency `≥ piece.t`) |
| `catalog_publish` (new) | `catalog::{step,publish,life}` | `CATALOG-PUBLISH-SPEC` (CL-12 iff); `-FRAME` (refusal and `AlreadyApplied` leave the state equal); `-LIFE` (inputs `r = at`, outputs `(at, none)`, nothing else); `-RETIRE` (CL-20) |
| `page_summary` (new) | `metadata::summarize` | `SUMMARY-CONSERVATIVE` (CL-11) |
| `compaction_heap` (kept) | `row_heap.rs` | `COMP-1-HEAP-*`, re-keyed |
| `iid_partition`, `trie_leaf_*` (kept) | `partition_step.rs`, `leaf_*` | `COMPACT-1-FINAL-IID-DIGIT`, `COMPACT-1-BUCKET-COVERAGE` |

Each area's `area.json` declares its controls in today's format (`verification/verus/compaction_heap/area.json`), with `min_verified_functions`.

### 4.3 Verus-to-Lean link

The mechanism is LF §4.3's: port Logkeeper's `verification/link/` generator to `verification/rtdb/link/`. Each `laws.rs` names its Lean counterpart (`// lean: RTDB.Repr.Catalog.publish`). The generator emits a Lean `def` from each first-order `spec fn`, and Lean proves it equal to the canonical definition by `rfl` or `simp`. A differential `#eval` backs the structural link (PRG W4's 4,096-observation template).

| Verus `spec fn` / type | Lean definition | Representation map |
| --- | --- | --- |
| `spec_key_lt` | `Events.keyLT` | `(u128 iid, prec, i64 lo)` ↦ `(Iid, Precᵒᵈ, Int)`; `iid` big-endian; `Int ↔ i64` under `InI64` |
| `spec_merge_step`, `spec_next` | `Merge.mergeStep` | equality per stage (mask, visible, marker, route) |
| `spec_route`, `spec_partition` | `Recency.route`, `Recency.partition` | `CivilDate ↔ Int` epoch days |
| `spec_publish`, `spec_step` | `Catalog.publish`, `Catalog.step` | `OrdMap<Name, Meta>` ↦ `Name ⇀ FileMeta`; `Pos ↔ Nat`; equality of `(live, life, flushed, outcome)` |
| `spec_summarize` | `Summary.summarize` | equality of the summary fields |
| row-heap multiset invariant | `Heap.Drain` | existing proof obligations, renamed |

Lean proves the composition (`merge_step_fold`, CL-9); Verus proves only that the Rust step equals the step spec. Verus never reasons about `den`.

---

## 5. Evidence besides proofs

### 5.1 Native replays (crate-scoped `cargo test --locked -p <crate> <filter>`; `MemoryStore`; oracle = Lean `#eval` of `answers (events H[..p])`)

- **E1 Same basis across every route** (FV COMPACT-1 acceptance).
  - Workload: puts, deletes, valid-time corrections, several operations per entity per batch, an ERASE then reinsertion, IIDs on partition boundaries.
  - After each of: flush, L0 → L1C/L1H, L2H, tiered, expiring-metadata job, erasure rewrite, checkpoint load.
  - Compare `answers` at every cut in `[floor, head]` and several caps, including `FOR ALL SYSTEM_TIME` ranges with row identity.
- **E2 Random-subset refinement** (M). Repeatedly publish a merge of a **random subset** of live files, with a random marker bound that `publish` accepts. Run E1's comparison after every step. CL-9 says any subset is valid, so this is much stronger than replaying the job calculator.
- **E3 Duplicate jobs and relay.** Two executors run one job: the first is `Applied`, the second `Refused(InputNotLive)`, and a replayed record is `AlreadyApplied`. After `end`, the loser's objects are collected (RK). A stale follower plans on an old catalog and relays. **[Codex: node]** for the relay harness.
- **E4 Crash matrix.** Crash after the data put, after the metadata put, after submit and before apply, after apply and before reply. Restart, then check: the catalog equals the fold, no catalog names a missing object, and orphans are collected.
- **E5 Erasure.** A job planned at `c < e` is published after the ERASE at `e` → `ErasedSincePlan`. A job planned after `e` whose inputs lack the marker drops the masked pieces through `mask`. A token at `c < e` refuses (OD-T1(a)) or is served from RK's ERASE `Hold` catalog until `D`. After the floor passes `e`, the marker-dropping job leaves answers unchanged at cuts `≥ F`.
- **E6 Recency at an exact cut.** A historical file from a job at head `h`, and a token at `c < h` with system window starting at `t_c`: the row superseded after `c` is returned (CL-10(c)).
- **E7 Reader across publication** (shared with RK §5). A reader holds cut `c` across the publication of its inputs and three collector cycles, and never sees a missing object. Today this fails in default mode; the test inverts `index/src/partition.rs` l.727 `a_reader_of_a_superseded_catalog_never_protects_a_garbage_trie`.
- **E8 Zombie.** A producer ends, then its submit arrives: the writer refuses it before append, and nothing enters `H`.

### 5.2 Differential and trace tests

- Lean `#eval mergeSpec` against Rust `merge_step` over generated piece streams (at most 64 events, 4 entities, 6 batches, every op kind, IID depths up to 4).
- Lean `#eval step` against Rust `step` over random record sequences, including stale, duplicate, interleaved, retired and erase-crossing ones.
- Retained sink against spill sink: equal decoded pieces. This replaces today's byte-equality assertions in `merge.rs` tests.
- During migration only, old merge against new kernel on the same inputs: `answers` equal at every cut. Bytes and piece boundaries may differ.
- The JVM compactor as an oracle for job choice only (OD-20).
- Trace validation of `driver.rs` and the publishers against `RTDBCompaction.tla`.

### 5.3 Negative controls (each mutation must fail the named law)

| # | Mutation | Must fail | Caught by |
| --- | --- | --- | --- |
| N1 | `publish` supersedes by `block ≤ output.block` (today's K1) with an extra live trie below the block | CL-12, CL-13 | Verus `catalog_publish`; Lean `block_range_supersession_hides_row`; E2 |
| N2 | `publish` accepts when one input is not live | CL-12, CL-15 | Verus; E3 (duplicate rows) |
| N3 | `publish` applies a subset of outputs (3 of 4 tiered) | `no_partial_publication` | Verus `-SPEC`; unrepresentable in Lean |
| N4 | Writer skips the admission check | CL-18 | TLC `NoGrantedInCatalog`; E8 |
| N5 | Submit before the metadata put completes | `PublishedOutputReadable` | TLC; E4 |
| N6 | Drop markers without the completeness check (today's R4) | CL-7 | Verus `COMPACT-STEP-MARKER` with `-SPEC`; Lean `marker_drop_without_completeness_resurrects`; E5 |
| N7 | Accept a marker bound above the floor | CL-7 | Lean `marker_drop_above_floor_substitutes`; E5 (a token turns from refusal into absence) |
| N8 | Skip the `ErasedSincePlan` check, or derive `mask` only from markers among inputs | CL-14 | Verus `-SPEC`; Lean `stale_plan_after_erase_rematerializes`; E5 |
| N9 | Heap key without `prec` (system time only) | CL-4 | Verus `compaction_heap`; Lean `tie_breaks_answer` |
| N10 | Equal key accepted (one event in two live files) | CL-4, CL-13 | Verus `COMPACT-STEP-ORDER` |
| N11 | Drop a piece with a non-empty winning region (`>` changed to `>=`) | CL-5 | `COMPACT-STEP-CONSERVE`; E2 |
| N12 | Route a marker to a historical output | CL-10(b) | `COMPACT-STEP-ROUTE` |
| N13 | Recency as `min` over cells, or partition at `ceiling − 1` | CL-10(a) | Verus `ceiling`/`compaction_step`; E1 |
| N14 | Tied system times with recency pruning at a cut | CL-10(c) | Lean `tied_time_prune_loses_row`; E6 |
| N15 | `summarize` takes `min_valid_from` from the first row only | CL-11 | Verus `page_summary` |
| N16 | `base4_bucket` drops the last digit (existing control) | CL-8 | `iid_partition` |
| N17 | `restore ∘ checkpoint` loses `life.r` | CL-19 | Lean; E4 |
| N18 | `publish` sets `life[i].r := at + 1` | CL-18 (RL-10) | Verus `-LIFE`; E7 |
| N19 | Collector uses `r < now − 24 h` instead of roots | RK RL-1 via CL-18 | E7 |

### 5.4 Repository conflicts and findings (all at `79843c049f`)

- **K1. Inputs never reach the catalog.** `CompactionJob::inputs` (`job.rs`) is not in `TriesAdded` (`log.proto` l.85–90). Supersession is inferred (`trie_catalog.rs` l.97–210). PRG W5 obligation 1 is therefore a global invariant over `job.rs` and `trie_catalog.rs`.
- **K2. `supersede` touches only `Live` entries** (`trie_catalog.rs` l.97–101). A `Nascent` trie at or below the block survives and can later be promoted. No proof excludes it (C finding 2). It is an open obligation, not a demonstrated bug; OD-CK1 removes the question.
- **K3. Stale notices are skipped silently** (`trie_catalog.rs` l.140, `return Ok(())`), so the submitter cannot tell applied from discarded (G13.1).
- **K4. Masked dropping is exact only because markers are kept elsewhere.** `merge.rs` l.963 drops what `AdmittedPolygonCalculator::new(None, …).visit` returns `None` for. The expiring-metadata branch (l.967–969, CA l.185) then drops the markers too, with no completeness or floor check.
- **K5. Default mode lets reads lose files** (`gc.rs` l.22; `partition.rs` l.236; test l.727), and CA l.7 lets a compaction job read "without registering with collection". This is CG OD-7 and RK F1.
- **K6. L0 retention.** SR's Mechanisms table lists "Permanent L0 retention" as deleted (SR l.108), yet `garbage_tries` excludes level 0 (`trie_catalog.rs` l.276), `with_tries` skips L0 for ordinary tables (l.412), MREAD l.74 says "L0 recovery files are excluded", and TCA l.607 leaves "What retains L0 recovery files…" open. RK's recovery and derived-index roots answer it (K18).
- **K7. Recency pruning at exact cuts rests on unstated premises:** strict time (SR l.31 "nondecreasing and may tie", against CG OD-4) and a system-time clamp in the scan (C-A8) that no law states (`trie/src/metadata.rs` l.93–95). Under OD-6 logical tokens, a re-admitted token with the default current-time window could prune a row visible at its cut. **Unverified**; step S12 tests it.
- **K8. Byte identity is claimed and disclaimed.** TOUR l.17 and l.112 claim byte-identical duplicate output. MREAD l.91 says "Cross-JVM Arrow byte identity remains unverified", and naming epochs already make the claim moot.
- **K9. Kani is a ninth verification tool** that CG §7's census omits (`kani::` in `trie/tests/proofs.rs`, `temporal/{src,tests}/proofs.rs`, `columnar/tests/proofs.rs`, `types/src/position.rs`, `types/tests/proofs.rs`). Only the `trie` harness is this boundary's.
- **K10. Lean package path disagreement between converged documents.** LF DEC-LF-10 fixes `verification/rtdb/`; RK §3.1 and §6 write `verification/lean/RTDB/…`. This document follows DEC-LF-10, and RK's paths should be corrected.
- **K11. CG §7 keeps `CompactionGroup.tla`.** All three drafts retire it (DEC-C14).
- **K12. `CompactionRelay` has no implementation at the pin.** Only the trait, the field and `None` defaults exist (`node/src/database.rs` l.406–419; `node/src/node.rs` l.124), yet PRG W5 lists relay as a route to cover.
- **K13. `verification/run.py` has no area filter.** Its arguments are tool paths plus `--rust-boundary`, `--native-replay` and `--evidence` (l.4944–4957). Step S0 adds one.
- **K14. Erasure and per-object key slots.** SR "A publication has a unique key slot" and store-level sealing (`object_store.rs` l.318–319) mean a compaction output written after an ERASE is sealed under a live key. Nothing today stops a pre-ERASE plan from publishing masked material after `e` (DEC-C9).
- **K15. Two references disagree about re-admission below an ERASE.** RK DEC-R10 says the ERASE `Hold` gives "token re-admissions below `e` until `D`" their answers. Both B3 drafts recommend that such re-admissions refuse (OD-T1(a)). Compaction is correct under either (C-A9, CL-17). Boundary 3's convergence must pick one, and RK's wording must follow it.

---

## 6. Implementation steps

> **RTDB README revision 2 (2026-12-02).** This table is a **work list, not ownership**. `README.md` sections G.2, G.2b and G.2c, and section 0, override every file list, path, owner column, Codex-lane mark and toolchain below. G.2b maps each step here to its workstream and records any rewrite.

Rules (AGENTS.md "Fast iteration mode"):
- never run Gradle;
- only `cargo test --locked -p <crate> <filter>`; no `--workspace`, property or simulation runs unless the owner asks;
- regression tests land in the same commit;
- format changed files only;
- tidy (equivalence) commits are separate from behaviour commits;
- Allium specs are edited in the commit that changes behaviour;
- anything not run is reported as unverified.

`log.proto` edits are source edits consumed by the Rust build; no Gradle task is run.

Lean gates: the named theorems prove, `#print axioms` shows only the standard axioms, and every `Controls.lean` counterexample proves.
Verus gates: the area verifies at least its `min_verified_functions`, and every control fails at its declared function.

**[Codex]** steps are proposals handed to the lane `codex/funded-recovery-hosted-integration`, not edits for this one.

| Step | Work | Files | Gate | Codex lane? |
| --- | --- | --- | --- | --- |
| **S0** | Runner area filter (shared with other boundaries; land once) | `verification/run.py` (`--only AREA[,AREA]`) | `run.py --only compaction_heap` reproduces its 21 verified functions and 6 controls | No |
| **S1** | Lean defs and ports: `Events`, `Den`, `Heap`, `Layout`, `Recency` | `verification/rtdb/RTDB/Repr/*.lean` | `lake build RTDB.Repr.Den RTDB.Repr.Heap RTDB.Repr.Layout`; CL-1–CL-6, CL-8 proved; header table maps every ported theorem | No (the `multi/lean` recency merge needs the lane's agreement) |
| **S2** | Lean new laws: `Floor`, `Summary`, `Merge`, `Catalog`, `Refinement`, `Controls`, `Exec`; `RTDB/Reclaim/Compaction.lean` | same, plus `verification/rtdb/RTDB/Reclaim/Compaction.lean` | CL-7, CL-9–CL-21 proved; controls prove. Depends on B3's `RTDB.Core.Temporal` and RK's `Interval.lean` | No |
| **S3** | **Tidy:** extract `compact/{key,step,route}.rs` from `merge_tasks` and `resolve_same_time` with no behaviour change; delete `EventMerge` (K16) and repoint its two tests at `row_heap` | `maintenance/src/{merge.rs,compact/*}`, `trie/src/{lib,merge}.rs`, `trie/tests/contracts.rs`, `index/tests/live_index.rs` | `-p rtdb-maintenance merge`; `-p rtdb-trie`; `-p rtdb-index live_index`; decoded output pieces identical on `maintenance/tests/merge.rs` fixtures | No |
| **S4** | Verus `compaction_step`; re-link `compaction_heap`; port the `trie` Kani harness to `iid_partition`; link generator entries | `verification/verus/{compaction_step,compaction_heap,iid_partition}/**`, `verification/rtdb/link/specs.json`, `trie/tests/proofs.rs` (delete harness) | `run.py --only compaction_step,compaction_heap,iid_partition`; N9–N13 fail at their functions; link run green | No |
| **S5** | Total precedence (after B3 OD-T3 and CG OD-4): heap key `(iid, prec, span.lo)`; delete `source_precedence`, `page_ordinal`/`stream` tie-breaks, `erase_times`, same-time normalization as correctness (K9–K11) | `maintenance/src/{compact/*,merge.rs,merge/planner.rs,merge/row_heap.rs}`, `query/src/scan.rs` (heap key), `vector/src/shortlist.rs` (`scan_precedence` user) | `-p rtdb-maintenance merge`; `-p rtdb-query scan`; E2 at 1,000 seeds; `compaction_heap` re-verifies with `reverse_source_precedence` removed | No |
| **S6** | Catalog kernel and record: `catalog/publish.rs`; proto `Publication { table, base, inputs, tail, outputs, drop_markers_below, absorbs_erase }` replacing `TriesAdded` and `FlushBlock`; delete K1–K3, K19, K23 states; delete `tiered_publication.rs`; Verus `catalog_publish` | `index/src/{catalog/publish.rs,trie_catalog.rs,trie_membership.rs,tiered_publication.rs}`, `index/tests/catalogs.rs`, `log.proto`, `format/src/log*`, `query/src/system.rs`, `verification/verus/{catalog_publish,tiered_publication}/**` | `-p rtdb-index catalogs trie_catalog`; `run.py --only catalog_publish` with N1–N3, N18 failing; `tiered_publication` removed from the runner | No |
| **S7** | Jobs emit one `Pub` (one job per tiered group, OD-CK2); `execute_job` writes all outputs and returns `Pub`; `CompactionPublisher::publish(Pub) -> Outcome` | `maintenance/src/{job,merge,publication,driver}.rs`, `maintenance/tests/{jobs,merge}.rs` | `-p rtdb-maintenance jobs drivers failures merge`; E1, E3 (non-relay part). Lands with S6 | No |
| **S8** | Default-mode route: replica apply calls `catalog::step`; flush becomes `Publish` with `tail`; delete the census (K13) and `compaction_replay_cutoff` (K6, with OD-LF-8); writer-side admission through RK's `create` | `replication/src/{driver,blocks,table_replay,snapshot_replay,fact_history}.rs`, `index/src/partition.rs` (`add_tries` → `apply_record`) | `-p rtdb-replication tries flush replay`; E4 | **Border** (recovery: `blocks.rs` discovery). Coordinate before landing |
| **S9** | Publishers and relay folded to one `submit`; Multi pack as `Publish`; ranked serving drops the `Nascent` filter | `node/src/{database,node,lib}.rs`, `node/src/multi_serving/ranked.rs`, `db/src/multi/sql_checkpoint.rs`, `multi/src/process.rs` | `-p rtdb-node compaction`; Multi E1 | **Yes** (entirely) |
| **S10** | Fresh names (after RK S3): delete naming epochs, `reset_from_primary`, `replayed_reset_epochs.rs`, the reset part of `retirement_intent.rs` (K4, K5) | `format/src/keys.rs`, `index/src/{trie_catalog,replayed_reset_epochs}.rs`, `maintenance/src/retirement_intent.rs`, `replication/src/blocks.rs` (`uploaded_naming_epoch`) | `-p rtdb-format keys`; `-p rtdb-index trie_catalog`; `-p rtdb-maintenance retirement`; E4 | **Border** (reset and recovery); any `node` caller of `reset_from_primary` is **Codex** |
| **S11** | Erasure freshness (OD-CK5): `mask` from `Fold` at `base`; `ErasedSincePlan`; the default-mode rewrite as `Publish { absorbs_erase }` | `maintenance/src/{compact/step.rs,job.rs}`, `index/src/catalog/publish.rs`, `replication/src/driver.rs` (`adopt_rewritten_block` path) | `-p rtdb-maintenance erase`; `-p rtdb-replication erasure_rewrite`; E5; N8 | No (after the erasure boundary agrees on the rewrite inventory) |
| **S12** | Summaries and the pruning premise: `summarize`; Verus `page_summary`; the clamp test for C-A8 | `trie/src/metadata.rs`, `verification/verus/page_summary/**`, `query/src/scan.rs` (one test; a fix if it fails) | `-p rtdb-trie metadata`; `-p rtdb-query recency_at_cut` (E6); N14, N15 | No |
| **S13** | Marker elision (OD-CK4) and, if adopted, floor pruning (OD-CK6); the expiring-metadata job sets `drop_markers_below` | `maintenance/src/{job.rs,compact/step.rs}`, `index/src/catalog/publish.rs` | `-p rtdb-maintenance expiring compact`; E5; N6, N7 | No |
| **S14** | One layout (OD-CK5): delete `opt_in_221` and the carry rules (K15) | `maintenance/src/merge{,/layout}.rs`, `format/src/data.rs`, `server/src/config/{mod,node}.rs`, `server/tests/{config,edn}.rs`, `maintenance/tests/merge.rs`, `rust/conformance/reference.init.gradle` (text only, not run) | `-p rtdb-maintenance layout`; `-p rtdb-server config`; E1 per parameter value | No (`node/tests/search.rs` uses the settings: **Codex**, test only) |
| **S15** | Life intervals feed the collector; `garbage_as_of` removed; L0 is an ordinary input (K18, K19) | `index/src/{trie_catalog,partition}.rs`; `maintenance/src/gc.rs` is RK S7's file | `-p rtdb-index partition`; E7; N18, N19 | No (sequenced after RK S7) |
| **S16** | Table retirement transition (CL-20, DEC-C10) | `index/src/catalog/publish.rs`, `index/src/trie_catalog.rs` (`with_retired_tables`) | `-p rtdb-index retire` | No (the trigger's deletion is RK S11, **Codex**) |
| **S17** | Native suite E1–E8 and the differential suite | `maintenance/tests/refinement.rs`, `verification/rtdb/RTDB/Repr/Exec.lean` | `-p rtdb-maintenance refinement`; `lake env lean --run` differential equal on the recorded corpus | No (E3 relay part is **Codex**) |
| **S18** | `RTDBCompaction.tla` fragment with negative configs; retire models per §3.4; docs: CA, TCA (non-normative), FV COMPACT-1 row, CAT COMP01–COMP12 → CL-ids, PRG W5, MREAD, TOUR l.17 and l.112 | `verification/tla/{RTDB,RTDBCompaction}.tla` + cfgs, deletions under `verification/{lean,tla,verus}`, `dev/doc/{compaction,trie-cat,db}.allium`, docs | TLC: invariants hold; N4, N5 configs give counterexamples; `EventuallyCompacted` holds under WF; `git grep` finds no reference to a retired file. Doc-only parts need no build | **Partly**: `verification/multi/lean/Recency.lean`, `TemporalCeiling.lean` |

Order:
- S0–S4 can start now.
- S5 waits for B3 OD-T3 and CG OD-4.
- S6, S7 and S8 land together, because the record and the one-record job are one change.
- S10 waits for RK S3.
- S11 waits for the erasure boundary.
- S13 waits for OD-CK4 and OD-CK6.
- S15 follows RK S7.
- S9 is handed to the Codex lane once S6 lands.

---

## 7. Owner decisions

Each item changes an existing product guarantee, owner decision or recorded contract. Recommendations argue from the strongest guarantee and the ideal design, not from effort.

**OD-CK1. A publication names its inputs; the catalog swaps exactly those, atomically, or records a typed refusal.** This changes TCA `ApplyTrieNotification`, `InsertTrie_*`, `supersede_*`; the `TriesAdded` record; CAT COMP07–COMP09 as stated; the persisted `TrieState` and `garbage_as_of`; and the operator-visible `trie_state` values (K23).
- (a) Keep inferred supersession and prove the cross-rule invariants (one partial L1C, block-order prefix inputs, ordered promotion, K2).
- (b) Explicit inputs with an apply-time check (CL-12).

**Recommend (b).** Under (a), every change to job policy reopens a safety proof. Under (b), job policy is untrusted, the random-subset test E2 becomes possible, the relay route is safe against stale followers by construction, and the area where TLC already found a Rust regression (FV, Compaction row) disappears.

**OD-CK2. One job, one record: a tiered job writes all four IID buckets and publishes once; nascent state is deleted.** This changes CA "Minimal re-work: jobs should be fine-grained" (l.46), TCA `InsertTrie_General` and the nascent lifecycle, and CG §7's keep-list entry for `CompactionGroup.tla`.
- (a) One record per job, with within-job parallelism.
- (b) Per-bucket records plus an explicit group id and member count.
- (c) Status quo.

**Recommend (a).** Group atomicity becomes record atomicity (G1.2), with no state, no Verus area and no TLA model, and a partial group becomes unrepresentable. (b) keeps a liveness hazard: a group that never completes holds its parent forever. The cost is coarser work units at L2 and above; internal fan-out recovers the parallelism.

**OD-CK3. Byte-identical output is neither a property nor a lemma.** This changes TOUR l.17 and l.112, CA `OutputDeterministic`, MREAD l.30, CAT COMP06, and goes beyond CG DEC-20 and row 22 (which keep a lemma).
- (a) Keep the lemma for retry idempotence.
- (b) Delete it. Logical determinism (A-det) remains and is tested differentially.

**Recommend (b).** With fresh names and CAS a retry never collides: the loser is refused and its files are orphans that G7 removes (CL-15, CL-21). The lemma would bind correctness to codec reproducibility that no reader observes.

**OD-CK4. ERASE markers are dropped only below the retention floor and only when no other live file holds older material (CL-7). The expiring-metadata route becomes an instance.** This changes CA l.184–186 ("omits those erase events from the complete successor") and the catalog's "supersede every shard" branch.
- (a) The checked bound in the record.
- (b) Never drop markers.
- (c) Status quo.

**Recommend (a).** (c) silently unmasks older versions whenever a non-input file holds them (N6) and substitutes "absent" for a refusal below the marker (N7). (b) is sound, but markers then grow without bound in the receipts table, against G7 and G10's bounded receipts.

**OD-CK5. Erasure freshness: the merge masks every ERASE at or below its base, and a publication planned before an ERASE on its table is refused (CL-14).** This is a new refusal, and it narrows the G12 inventory to files live before the ERASE.
- (a) Mask plus refusal, with the erasure rewrite as a `Publish` route.
- (b) No refusal: outputs inherit the oldest input key generation and are rewritten under the old generation (needs CG row 18's key-slot decision).
- (c) Status quo.

**Recommend (a).** It makes "no file made after `e` holds what `e` erased" a theorem (CL-14). The cost is re-planning rare jobs. (b) needs a generation-inheritance rule that is harder to audit. (c) can re-seal erased plaintext under a live key (K14).

**OD-CK6. What the retention floor means for system-time reads, and whether compaction realizes it physically.** G6.2 says history leaves only through a recorded floor advance. Nothing physically removes below-floor *versions* today except whole-table retirement.
- (a) The floor bounds cuts and system-time windows alike: a basis whose cut or cap is below `t(F)` refuses `rtdb/basis-retired`, and compaction prunes pieces whose `sysTo ≤ t(F)` under the same completeness check as CL-7.
- (b) The floor bounds cuts only; below-floor versions stay readable through `FOR SYSTEM_TIME AS OF` at any cut `≥ F`, so they are never unneeded.
- (c) Defer: no physical pruning until a consumer asks.

**Recommend (a).** Under B3's cap-as-cut, a cap below `t(F)` *is* a cut below `F`. So (a) is the only reading in which the floor retires anything and G7 has content for history. It gives auditors one coordinate ("history before `F` is gone, by record `n`"), and its law is CL-7's. It changes observable `FOR SYSTEM_TIME` behaviour below the floor, so it needs explicit sign-off. If (b) or (c), the pruning stage of `merge_step` is omitted and only markers are elided.

**OD-CK7. Compaction scheduling is policy.** This retires CAT COMP01 and CA "Coordination-free … must choose the same jobs and produce identical output files" as requirements. Any node may run any job without risk to safety. The default scheduler is the writer; in Multi it is the cell's compactor threads (`multi/src/process.rs` `local_compaction`). Cross-database fairness of shared slots (`with_job_slots`) is a G15/G20 hosted policy.
**Recommend: adopt.** **[Codex]** for Multi worker assignment.

**OD-CK8. Add a progress clause for compaction to G14 (or G7).** Under A-sync and bounded ingest, every eligible job is eventually published or superseded (CL-21, TLC). The number of live files per table stays below a published bound, and the compaction backlog is an operator metric. The bound is an OD-21 parameter.
- (a) No guarantee; performance only.
- (b) Adopt the clause.

**Recommend (b).** TOUR says that without compaction "the performance would likely be terrible". Hosted billing (G20) and critical-infrastructure latency depend on it, and an operator needs to see a stuck compactor before readers do.

**OD-CK9. Default-mode storage cutover.** OD-CK1, OD-CK5, C-A1, fresh names and one layout change the stored format. This narrows G4's "any supported codec or format version".
- (a) Dual-read old and new formats indefinitely.
- (b) A one-shot verified rewrite at cutover: a `Publish` of every live file into the new format, checked by E1, after which only the new format is supported.

**Recommend (b).** The rewrite is itself a kernel route, so the cutover is proved by CL-16. It confirms CG OD-20 and the hard-cutover rule. Pre-cutover objects with no producer follow OD-RK13.

**This boundary depends on, but does not re-decide:**
- CG OD-4 (strict time; CL-10(c), RL-10), OD-6 (logical tokens; CL-17), OD-7 (holds, not windows; CL-18), OD-20 (JVM parity retired; OD-CK5, OD-CK9), OD-21 (bounds as parameters; OD-CK8);
- CG rows 7 (owned surface; K12, K13), 25 (JVM), 27 (Allium non-normative);
- RK OD-RK4 (fresh names; C-A5), OD-RK5 (cap-stability, which CL-17 supplies), OD-RK6 (ERASE `Hold` and `clip`), OD-RK15 (time-based table retirement deleted);
- LF OD-LF-8 (restore is a successor; K6);
- B3 OD-T1 (C-A9; (a) or (c), never (b)) and OD-T3 (C-A1).

### Codex-lane map

| Touches the Codex lane | Rows, steps, decisions |
| --- | --- |
| **Yes** | S9 (`node/src/{database,node,lib}.rs`, `node/src/multi_serving/ranked.rs`, `db/src/multi/sql_checkpoint.rs`, `multi/src/process.rs`); K24, K25; E3's relay harness; the `node` caller of `reset_from_primary` in S10; `node/tests/search.rs` in S14; OD-CK7 (Multi worker assignment) |
| **Border** (not in the lane's globs, but recovery or its callers) | S8 (`replication/src/blocks.rs` discovery, replay), S10 (reset and recovery), S18's `verification/multi/lean/{Recency,TemporalCeiling}.lean` |
| **No** | S0–S7, S11–S17 except as noted; OD-CK1–OD-CK6, OD-CK8, OD-CK9 |
