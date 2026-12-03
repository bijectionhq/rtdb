# Boundary 2 (minimal lens): the reclamation kernel, reachability-based GC

> **Historical names.** This document predates the EG-W3 cutover.
> `format/src/certified_checkpoint.rs`, `replay_order::admits_checkpoint` and `collect_recovery_file` no longer exist: the block catalog and its checkpoints went in d90bf7cfbc and 8075cc1083, and storage collection is now reachability through `DomainStorage::collect`.
> Passages that name them describe the design as it was planned, not current code; the Verus area `certified_checkpoint` survives over `replication/src/catalog_cut.rs`.

2026-12-02. Lens: **minimalist**.
RTDB snapshot: `79843c049f`, read only through `git show`, `git ls-tree` and `git grep`.
Nothing was built or run.
`origin/main` has since moved (to `4c85434948` when this was written) with Codex-lane Multi commits; of the files cited here, only `storage/src/object_store.rs` (`ObjectVersionHold::observe_held_current`) and `server/src/multi/portable_backup/held_objects*` changed, and neither changes a conclusion below.

Inputs: `/Users/sachaichbiah/code/rtdb-kernel-design/00-guarantees.md` (cited **CG**, with its G-ids, DEC-n, OD-n and section-6 rows), Logkeeper `verification/kernel/00-guarantees.md` and `2-takeover.md` (cited **LK**).
All RTDB paths are at `79843c049f` and relative to the repository root.

Abbreviations as in CG: **SR** `dev/doc/structural-redesign.adoc`, **PRG** `verification/PROGRAMME.md`, **MW** `dev/doc/rtdb-multi-writer-driven.md`, **R4** `verification/redesign/R4-residence-ledger.md`.

---

## 0. Verdict on the starting hypothesis

The hypothesis was: leases, holds, the residence ledger, grants, the garbage window, custody, reapers and provider deletion grants (GC-1, GC-2, LIVE-2, W1, W2) are all implementations of one reachability relation.

**Mostly confirmed, with three corrections.**

| Mechanism | Is it reachability? | Evidence | Fate |
| --- | --- | --- | --- |
| Holds (`Hold`/`Unhold`, `Pin`/`Unpin`, `StoreHold`, checkpoint pins, recovery holds) | **Yes**: each one names a root | MW §4.1 (`Hold { id, from, until }`; `Pin { id, manifest, until }` in `format/src/journal.rs:121`); MW §4.4 T2 | Fold into one `Root` |
| Residence ledger | **Yes**, as the linearization point, not as a concept | SR "No reference authority"; R4 "Approved design" | Becomes the kernel's `Ledger` (one CAS object per database) |
| Deletion grants (SR GC-2) | **Yes**: "establishes that the publication has no eligible dependencies, and permanently excludes new references" is exactly `x ∉ reach` plus closing `x` | SR GC-2; `store/src/gc.rs` `validate_publication` ("Publication would reintroduce unreachable object") | Becomes `grant` |
| Reapers, settlement, provider deletion (`reclaim_unreachable_object`, `settle_classic_trie`, `release_trie_files`, …) | **Yes**, as the physical half of a grant | `storage/src/object_store.rs:367-440`; `store/src/gc.rs` `GcPlan::execute` | Becomes `settle`; one shell loop |
| "Custody" in the retention sense ("keeps a publication in custody whenever a dependency lacks exact replacement evidence", SR GC-2; "Opaque holds keep those files in custody", SR inc. 4) | **Yes**: it is the conservative case "edges unknown ⇒ reachable" | SR GC-2, increment 4 | Folds into the `known` predicate; the word leaves the reclamation vocabulary |
| W1 (reader entitlement on every read and delete path), W2 (recovery root closure) | **Yes**: W1 = "every read holds a root, every delete passes `grant`"; W2 = "the recovery root's closure is complete" | PRG W1, W2 | Become laws L1 and L5 |
| **Garbage window** (`garbage_lifetime`, `blocks_to_keep`) | **No.** It is a timing-only rule, and RTDB already proved that no timing-only rule can be both safe and live | `verification/lean/ReaderReclamationMinimality.lean` `timing_only_cannot_guarantee_safety_and_progress`; `maintenance/src/gc.rs:20-24` "Readers register nothing" | **Delete** as a deletion rule (OD-R1) |
| **Read leases** (`storage/src/read_lease.rs`) | **No.** Its own doc says "Collection never waits for a lease: it bounds work that holds plaintext or a provider's grant, not file retention" | `read_lease.rs:11-13`; consumers `sealing/delivery.rs:549`, `query/src/context.rs:134`, `flight-sql/src/service.rs:1084` | **Split**: retention half deleted (root expiry replaces it); plaintext-deadline half **moves** to the erasure boundary (G11 deadline `D`) |
| **Key custody** (custody domains, key slots) | **No.** Destroying a reachable key is the *point* of erasure | CG G12, OD-13 | Out of this kernel; G12 uses this kernel's `end` and `reclaim` on key names (§2.6) |

So one relation, `reach`, covers every retention mechanism.
The two time-based mechanisms are not implementations of it; they are approximations of it that are unsafe without a clock bound.
The kernel deletes them from safety and keeps time only in liveness.

---

## 1. Guarantees delivered, and assumptions

### 1.1 Delivered

| G-id | What this boundary delivers | How |
| --- | --- | --- |
| **G6.1** (physical) | No log record, object or key reachable from a live root is deleted. A deleted identity is never recreated with different content. A reader past its lifetime fails with `rtdb/basis-retired`, never with missing data. | L1, L2, L3, L6 |
| **G6.3** | A journal trim never removes a position the recovery root needs. | Log positions are names; trim is `grant`/`settle` on positions (L5) |
| **G7** | Every name unreachable from every live root is reclaimed within `R` after its last root ends; a stuck root retains only its own closure. | L7, L8 (Lean enabledness) plus TLC fairness |
| **G6.2** (logical) | *Interface only.* The kernel never removes readable history: it reclaims bytes, never positions of `H` that a root reaches. A floor advance or ERASE is an `H` operation owned by `RTDB.Core`/G11, which this kernel observes as `end` of roots. | §2.6 |
| **G8.3** | *Interface only.* Recovery refuses an incomplete base: an `Unknown` closure is never grantable, and the recovery root's closure is complete by L5. | L5 |
| **G12** | *Interface only.* Physical disposal of ciphertext and key slots is `reclaim` of names whose roots erasure ended. Deadline `D` bounds `R` for those names. | §2.6, OD-R7 |
| **G16, G22.3** | *Interface only.* Forks and explicit (legal) holds are roots; the engine has no other legal-hold concept. | `Root` owners `Fork`, `Hold` |

Engine kernel guarantees, both modes.
Owner layer: engine (`storage`, `maintenance`, new `reclaim` crate), as CG G6/G7 assign.

### 1.2 Assumptions (from CG §3, narrowed)

- **A-obj**: create-once immutable puts; an object disappears only by an explicit delete of its exact name or a provider failure beyond its contract; listings may be stale or incomplete; one conditional-write primitive.
- **A-name** (derived from existing code, made explicit): names are never reallocated.
  Multi names carry `(database, kind, epoch, seq, digest)` (`format/src/journal.rs:31`); default-mode names carry the naming epoch, and "a compactor reset starts a new epoch" (SR "Positional names", increment 3, landed).
  With the digest in the name, "never recreated with different content" holds by construction.
- **A-log**: only for positions; trim of the ordering substrate is by the newest writer tenure only (LK "Who may append, trim or end now": "The newest Writer tenure"); the floor never decreases (LK G-list, "The floor never decreases").
- **A-sync**, **A-clock(ε)**: **liveness only** (G7, root expiry, session expiry).
  **No safety law below uses a clock.** This is stronger than R4, which still wanted "an enforced bound through the last possible provider access, including clock uncertainty" for abandoned holds (R4 "Approved design").

---

## 2. The minimal kernel

### 2.1 State

One kernel state per database incarnation `d`, linearized by one ledger (§4.3):

```
Name     := Obj ObjectId | Pos LogPosition | Key (Domain × Generation)
Owner    := Session (node, incarnation)        -- readers, in-flight writes; dies with its process
          | Hold    HoldId                     -- recorded in H: Hold/Pin/StoreHold, legal holds, exporters
          | Fork    Incarnation                -- a child database sharing bytes (G16)
          | Recovery                           -- the recovery root(s) G8 promises
Root     := { id : RootId, owner : Owner, target : Name }

State := {
  edges   : Name → Finset Name     -- immutable once set (immutable objects ⇒ immutable edges)
  known   : Set Name               -- names whose edge set is complete
  born    : Set Name               -- every name ever created (monotone)
  roots   : RootId ⇀ Root
  ended   : Set Owner              -- monotone
  dropped : Set Name               -- allocation roots released (monotone)
  granted : Set Name               -- closed to new references (monotone)
  dead    : Set Name               -- physically settled (monotone)
}
```

`alloc : Name → Owner` is not state: every name encodes its allocating session, so the owner of an unpublished upload is read off its name.
Multi names already do (`ObjectId.epoch`, `store/src/gc.rs` rejects current-epoch names from `plan_gc`).
Default-mode positional names carry only the naming epoch; they need a session component (or the shell keeps every current-naming-epoch name allocated by a non-leader as live, an L9 over-approximation), a format change S3 makes.

Log positions are names with the edge `Pos p → Pos (p+1)` up to the head, so `closure (Pos p)` is the suffix from `p`.
A checkpoint manifest has an edge to `Pos (c+1)`.
This single trick turns journal trim, replay holds and the trim rule into ordinary reachability (§2.4).

**Derived:**

```
live(S)       := { r ∈ S.roots | r.owner ∉ S.ended }
inflight(S)   := { x | x ∉ S.dropped ∧ alloc x ∉ S.ended }             -- implicit allocation root of every name
reach(S)      := closure S.edges ({ r.target | r ∈ live S } ∪ inflight S)
grantable S x := x ∈ S.born ∪ listed
               ∧ x ∉ S.granted ∧ x ∉ reach S
               ∧ ∀ y ∈ reach S, y ∈ S.known                           -- unknown edges keep everything ("custody")
```

`inflight` is what makes uploads safe without a ledger write per object: every name carries an implicit allocation root `Alloc x`, live until its allocating session releases it (`release (Alloc x)`, recorded where the session already records the fact: the catalog's supersession of a trie in default mode, a retirement receipt or abandonment in Multi) or the session ends.
So an upload by a compactor on another node is safe before any catalog names it, and a long-lived writer's own superseded names are still collectable.
It generalizes `store/src/gc.rs` `plan_gc`, which treats every current-epoch name as protected (`id.epoch < self.epoch`).

### 2.2 Primitives (exact signatures)

Pure, total functions over `State`; the shell (§4) performs I/O and persists the result.

```rust
fn create (s: &State, owner: Owner, x: Name, children: &[Name]) -> Result<State, Refusal>; // Refusal::{Reused, Retired, Ended}
fn retain (s: &State, owner: Owner, id: RootId, target: Name)  -> Result<State, Refusal>; // Refusal::{Retired, Ended, Unknown}
fn release(s: &State, id: RootId)                              -> State;                  // idempotent; RootId includes Alloc(x)
fn end    (s: &State, owner: Owner)                            -> State;                  // idempotent; ends all its roots and allocations
fn grant  (s: &State, xs: &[Name])                             -> (State, Vec<Name>);     // grants exactly the grantable subset
fn settle (s: &State, x: Name, outcome: Deleted | Absent)      -> Result<State, Refusal>; // Refusal::NotGranted
```

Plus two pure queries used by the shell and by readers:

```rust
fn plan    (s: &State, listed: &[Name]) -> Vec<Name>;               // = filter grantable; incomplete listing ⇒ fewer names, never more
fn classify(s: &State, root: RootId, missing: Name) -> ReadOutcome; // BasisRetired if root not live, else Loss (G9 path)
```

Preconditions, in words:

- `create`: `x ∉ born` (else `Reused`), `children ⊆ born \ granted` (else `Retired`), `owner ∉ ended` (else `Ended`). Sets `edges x := children`, `known x`, `born x`; requires `alloc x = owner`.
- `retain`: `owner ∉ ended`, and `closure {target} ∩ granted = ∅` (else `Retired`, surfaced as `rtdb/basis-retired`). An `Unknown` closure is refused only for `Recovery` roots (G8.3).
- `release` of the last live `Recovery` root is a no-op (L5's guard); recovery moves by `retain` new then `release` old.
- `grant`: no precondition beyond `grantable`; adds to `granted`.
- `settle`: `x ∈ granted`; adds to `dead`. Repeatable: a late put of a dead name (A-obj allows a delayed upload) is re-settled by the next sweep (L7).

**Why six and not four.**
The hypothesis had `retain`, `release`, `reclaim`.
`reclaim` must split into `grant` and `settle` because the provider delete is not atomic with the ledger: without a durable `grant` that closes new references *before* bytes go, a reference created between the reachability check and the delete dangles (SR GC-2 "in one ordered decision … permanently excludes new references").
`end` is needed because crashed sessions, expired holds, fencing and erasure revoke many roots at once without their owner's cooperation; modelling it as many `release`s would hide the one fact that matters for G6's error contract (L3).
`create` is needed because "a reclaimed name is never re-referenced" is a precondition on new edges, not on roots.

### 2.3 What `L` and leases become

- A reader's maximum lifetime `L` (CG OD-7) and a hold's `until` (MW §4.1) are **the time at which the shell calls `end`**, decided on the ledger's clock.
- Session liveness (a crashed or partitioned node) is the same: the ledger ends a session that failed to renew.
- No reader clock appears in safety.
  A reader that reads a name after its session was ended either gets the correct bytes (immutability, A-name) or `MissingObject`; `classify` then reads its root's status and reports `rtdb/basis-retired`.
  `MissingObject` under a **live** root is impossible by L1 unless A-obj failed, and that is G9's declared-loss path, never silent.
- This is exactly what `ReadLease::classify` does today (`read_lease.rs:73-82`: "a request that overruns its lease reports the expiry rather than the missing object"), re-anchored on the ledger's verdict instead of a local clock.

### 2.4 How each existing mechanism maps

| Existing mechanism (path) | Kernel form |
| --- | --- |
| Admitted read / query / fragment / compaction input catalog (`io_region.rs` `HeldView`, `IoRegion::retaining`) | `retain(Session n, r, catalog(c))`; in-memory refcount on the node; ledger write only per §4.2 |
| In-flight provider operation through drain (`IoRegion` `TaskTracker`) | Keeps its `RootId` alive until the task ends; `release` on drop |
| In-flight upload, staging upload (`search_staging_owner`, `PublicationJournal`, `store` epoch rule) | `inflight` via `alloc` |
| Checkpoint pins, `CheckpointTries` (`index/src/partition.rs:66-92`), table-block roots, recovery suffix holds | `Recovery` roots on the checkpoint manifest, whose edges include `Pos (c+1)` |
| MW trim rule T0–T3 | T0 = A-log (newest tenure trims); T1 = `Recovery` root exists (L5); T2 = `Hold` roots on `Pos from`; T3 = a Store-adapter `Hold` (CG row 12) |
| `Hold`/`Unhold`, `Pin`/`Unpin`, `StoreHold` (`db/src/multi/store_hold.rs`) | `retain(Hold h, …)` / `release`; `until` ⇒ `end(Hold h)` |
| Fork shared bytes (SR "Shared bytes…", PRG "Forks") | `retain(Fork child, …)` in the **source** ledger |
| Entity/term directory pages via `cow_tree::reachable` (`gc.rs:216-350`) | Edges of directory root pages; `cow_tree::reachable` becomes an edge enumerator |
| Pack membership ("A packed member holds the physical pack", SR GC-1) | Edge member → pack |
| `retirement_intent.rs`, installed receipts, `TrieDeletionPublisher` | The persisted `grant` |
| Classic/hosted settlement, `reclaim_unreachable_object`, `collect_recovery_file`, block-file sweeps | `settle` |
| Per-object provider read census (`storage/src/remote_read_drain.rs`, `read_drain_decision.rs`) | **Nothing**: under A-name a racing read of a granted name fails or returns correct bytes, and no live root reaches it (L1) |
| `close_classic_trie_admission` ("a retired name is never published again", `object_store.rs:372`) | The `Retired` refusal of `create`/`retain` |

### 2.5 Deleted, merged, moved

Rows tagged **[Codex]** touch the Codex lane (`server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement).

| # | Mechanism | Path(s) | Verdict | Destination |
| --- | --- | --- | --- | --- |
| D1 | XTDB garbage window as a deletion rule: `GarbageConfig::{garbage_lifetime, blocks_to_keep}`, `garbage_as_of_through`, `default_garbage_as_of`, `collect_as_of(as_of)`, `lifetime_micros` | `maintenance/src/gc.rs:19-46,128-153` | **Delete** (OD-R1) | `blocks_to_keep` survives only as a count of `Recovery` roots (OD-R9) |
| D2 | Time-filtered eligibility `TrieCollection::eligible*(as_of)`, `TrieState::Garbage{as_of}` as a deletion criterion | `index/src/partition.rs:235-300` | **Merge** into `plan` | `reclaim` crate |
| D3 | Nine per-artefact collectors (`collect_table`, `collect_search_seals`, `collect_pending_search`, `collect_search_runs`, `collect_entity_directory_pages`, `collect_term_directory_pages`, `prune_search_tombstones`, `BlockCollector::sweep`, offloaded payloads) | `maintenance/src/gc.rs` (736 lines) | **Merge** into one generic loop over `plan`; artefact kinds contribute only edge enumerators | `maintenance/src/collect.rs` shell |
| D4 | Read lease, retention half: `ReadLease`, `lease_admits`, `READ_LEASE` task-local, `IoRegion::leased`, `catalog_delivery_lease` | `storage/src/{read_lease,lease_decision}.rs`, `io_region.rs:8,121-135` | **Delete** | Root expiry (`end`) + `classify` |
| D5 | Read lease, plaintext half: `ReleasePermit`, `PlaintextDelivery.lease` | `storage/src/sealing/delivery.rs:532-552` | **Move** | Erasure boundary, renamed `ErasureDeadline` (G11 `D`; A-clock allowed there by CG) |
| D6 | Provider read census and its fence objects | `storage/src/remote_read_drain.rs`, `read_drain_decision.rs` | **Delete** (OD-R4) | — |
| D7 | ~20 retention verbs on `ObjectStore`: `admit_catalog`, `admit_writer_catalog`, `catalog_delivery_lease`, `defers_trie_releases`, `releases_receipt_l0`, `advance_catalog_floor`, `release_trie_files`, `close_classic_trie_admission`, `classic_trie_retirement_ready`, `settle_classic_trie`, `releases_exact_search_runs`, `permits_search_release`, `permits_search_tombstone_prune`, `release_search_run`, `supports_directory_page_release`, `release_entity_directory_page(s)`, `queues_offloaded_payload_reclamation`, `reclaim_unreachable_object`, `collect_recovery_file`, `IndexPageLifecycle`, `ObjectVersionHold` | `storage/src/object_store.rs:255-440` | **Delete**; `ObjectStore` keeps `put`/`get`/`list`/`delete(name, version?)` and one conditional write | Kernel + one `Ledger` trait |
| D8 | Retirement intents, installed receipts, Classic retirement grants | `maintenance/src/retirement_intent.rs`, `storage/src/classic_retirement.rs`, `storage/src/remote.rs` `ClassicVersionRetirement` | **Merge** into the persisted grant | `Ledger` adapter |
| D9 | Local and remote catalog ledgers with their own semantics ("Readers register nothing here") | `storage/src/local_catalog.rs:28-31`, `remote_catalog.rs:17-20` | **Keep as shells**, re-purposed to persist kernel state | `Ledger` adapters |
| D10 | Hold families (`Hold`/`Unhold`, `Pin`/`Unpin`, `StoreHold`, checkpoint pins, residence holds, recovery custody holds) | MW §4.1, `format/src/journal.rs:121-135`, `db/src/multi/store_hold.rs` | **Fold** into `Root` with owner `Hold` (CG row 12) **[Codex]** | Journal record kinds stay as the durable encoding of `retain`/`release` |
| D11 | Multi `Reachability` and `GcPlan` | `store/src/gc.rs` | **Promote**: becomes the first kernel instance, then a thin adapter | `reclaim` crate **[Codex]** (consumers `db`, `multi`, `node`, `replication`) |
| D12 | Multi reaper loops `reap_maintenance`, `reap_prepared_checkpoints`, `reap_source_drains` | `multi/src/application/maintenance.rs:23-160` | **Merge** reclamation parts into the one collector; recovery and move work stays with its owners | **[Codex]** |
| D13 | Hosted residence/region release, "A moved source enters disposal once the destination route commits" (SR inc. 4) | `multi/src/application/disposal.rs`, `server/src/multi/**` | **Move** placement to the hosted platform; the engine sees only `retain` at the destination then `release`/`end` at the source | Hosted layer **[Codex]** |
| D14 | Legal holds as an engine concept | — | **Move** policy to Bijection (CG OD-14); the engine sees an ordinary `Hold` root | Bijection |
| D15 | Hold/root count limits (`MAX_DATABASE_HOLDS`, `MAX_READER_HOLDS`, `MAX_HOLD_MICROS`, `store_hold.rs:16-18`) | `db/src/multi/store_hold.rs` | **Move** to budgets (G20); a full ledger is a definite refusal | Hosted/G20 **[Codex]** |
| D16 | Custody as a retention word (SR GC-2, increment 4) | docs | **Fold** into `known` | — |
| D17 | Kafka time retention left to the broker for non-erasure topics | `kafka/src/lib.rs:219-283` (config is checked only `if default_erasure`) | **Change**: require `retention.ms=-1`, `retention.bytes=-1` always; trim by `DeleteRecords` after `grant` on `Pos` names (OD-R5) | `kafka`, `replication` |
| D18 | `TrieCollection` doc and test asserting readers never protect (`a_reader_of_a_superseded_catalog_never_protects_a_garbage_trie`) | `index/src/partition.rs:235-237,727-736` | **Delete**; replaced by the inverse regression test (§5) | — |

What is **not** in this kernel, and where it lives: key supply and key domains (G12/G22, platform); erasure ordering (G11, `RTDB.Core`); the decision *which* floor to advance (G6.2, `RTDB.Core`); writer fencing (LK G2); budgets (G20).

### 2.6 Interfaces to neighbouring boundaries

- **Erasure (G11/G12).** An ERASE at position `e` is an `H` operation.
  Its physical half is: `end` every `Session` root whose target cut is below `e` at deadline `D`; `create` successors under a new key generation; the old `Key` name then leaves `reach`, and `grant`/`settle` destroy it.
  So P7 (`destroy(domain, key_generation)`, CG §4) is `reclaim` on `Key` names plus an inventory-completeness obligation, which is L4's `known` condition (OD-R7).
- **Read bases (G5.4).** Tokens are logical (CG OD-6).
  Re-admission evaluates at cut `c` on whatever representation is current (G4), so **no physical catalog is retained for tokens**; only admitted reads hold catalogs (OD-R6).
- **Recovery (G8).** `Recovery` roots are set by the checkpoint publisher; G8.2's law is theirs, L5 is ours.

---

## 3. Core laws (ready to become Lean theorems)

Let `S₀` be the empty state and `Step` the relation generated by the six primitives (each a partial function; a refusal is a stutter).
`Reachable S` means `S₀ →* S`.
Physical presence is a separate variable `present : Set Name` driven by A-obj: `settle x` may remove `x`; nothing else removes anything; a delayed put may add a name in `born ∪ dead` back.

**L1 (safety: live roots never reach granted names).**
`∀ S, Reachable S → reach S ∩ S.granted = ∅.`

**L2 (no resurrection).**
`∀ S S', Step S S' → S.granted ⊆ S'.granted ∧ S.dead ⊆ S'.dead ∧ S.born ⊆ S'.born ∧ S.dropped ⊆ S'.dropped ∧ S.ended ⊆ S'.ended`, and `create`/`retain` refuse any edge or target whose closure meets `granted`.
Corollary: a granted name is never re-referenced; with A-name, a deleted identity is never recreated with different content (G6.1, last sentence).

**L3 (bytes of live roots are present).**
Under A-obj, `∀ S, Reachable S → reach S ∩ S.known ⊆ present`.
Proof sketch: only `settle` deletes; `settle x` needs `x ∈ granted`; L1.

**L4 (unknown keeps).**
`grantable S x → ∀ y ∈ reach S, y ∈ S.known.`
Corollary: an incomplete listing or undecodable manifest can only delay reclamation (`plan S ℓ ⊆ plan S ℓ'` when `ℓ ⊆ ℓ'`), never cause it.

**L5 (recovery root and trim).**
If `S` has a live `Recovery` root on checkpoint `c`, then `∀ p > c, Pos p ∉ granted`, and every trim (a `grant` of `Pos q`) has `q ≤ c`.
The guard on `release` preserves "some `Recovery` root is live" across every step.
This is MW T1 and CG G6.3 as a theorem rather than a rule.

**L6 (read classification is exact and clock-free).**
`classify S r x = Loss → r ∈ live S ∧ x ∈ reach S`, and then by L3 the `MissingObject` contradicts A-obj.
`classify S r x = BasisRetired ↔ r ∉ live S`.
The theorem quantifies over every assignment of times to `end` events: **no `Clock` type occurs in `RTDB.Reclaim.Safety`**.

**L7 (enabledness, for G7).**
`x ∈ S.born ∧ x ∉ reach S ∧ (∀ y ∈ reach S, y ∈ known) ∧ x ∉ granted → grantable S x`, and `x ∈ granted \ dead → settle x` is enabled; a dead name observed present is re-settleable.
TLC adds fairness on `grant`, `settle`, `end` (A-sync) and checks `□(x ∉ reach ∧ known-closed) ⇒ ◇(x ∈ dead ∧ x ∉ present)`.

**L8 (locality, the last sentence of G7).**
`reach S = ⋃_{r ∈ live S} closure (r.target) ∪ closure (inflight S)`; hence releasing or ending `r₁` never makes a name reachable only from `r₂` unreachable, and a stuck root `r` retains exactly `closure r.target`.
This is the property `verification/lean/ResidenceReaderRetention.lean` `exact_can_collect_with_an_unrelated_earlier_hold` argues for.

**L9 (over-approximations are sound).**
For any `R ⊇ reach S` (a floor, a range root, an epoch rule), the policy "grant only names outside `R`" satisfies L1–L6.
Instances: the floor policy (`ResidenceReaderRetention.lean` `floor_preserves_dependencies`), session floors (§4.2), `store/src/gc.rs`'s `id.epoch < self.epoch`.
And `exact_allows_every_floor_deletion` becomes `plan_exact ⊇ plan_R`.

**L10 (timing alone is insufficient; kept as a negative theorem).**
Port `timing_only_cannot_guarantee_safety_and_progress` unchanged: any `grant` decided from time observations alone is either unsafe or never reclaims an abandoned root.
This is the formal reason D1 and D4 are deletions, not alternatives.

**L11 (positions as a chain).**
The interval encoding `{Pos p | from ≤ p ≤ head}` equals `closure (Pos from)` under the chain edges, so the Rust shell can store intervals (MW `Hold { from }`) without loss.

### 3.1 Lean module structure

Inside the single `RTDB` Lake package CG §7 defines:

```
RTDB.Reclaim.Graph       Name, edges, closure as an inductive Reach, closure_mono, closure_union (L8)
RTDB.Reclaim.State       State, Owner, Root, live, inflight, reach, grantable
RTDB.Reclaim.Step        the six primitives as total functions + Step relation; Reachable
RTDB.Reclaim.Safety      L1, L2, L3, L4, L6                       (G6.1)
RTDB.Reclaim.Log         Pos chain, L5, L11                         (G6.3)
RTDB.Reclaim.Policy      L9; floor and epoch policies as instances; L10 ported
RTDB.Reclaim.Liveness    L7, L8 (enabledness only; fairness lives in TLC)   (G7)
RTDB.Reclaim.Exec        decidable Finset versions of step/plan/classify for #eval and the Verus link
RTDB.Reclaim.Refines     the default catalog instance (tries, table blocks, directory pages, search runs, oversized payloads)
                         and the Multi instance (store::Reachability, journal Hold/Pin) as edge functions
```
It imports only `RTDB.Core.History` (for `Cut`, `LogPosition`).
`RTDB.Erase` (G12) imports `RTDB.Reclaim` for `end` and `Key` names.

### 3.2 Existing models: keep, port, retire

| Model | Verdict | Reason |
| --- | --- | --- |
| Lean `GenerationRetention.lean` | **Port** into `Step`/`Safety` | Already the kernel (`entitled` = roots, `authorize` = `grant`, `deleted` = `settle`). Its `stage` lets a deleted name re-enter `present` with no tombstone, so it does not state L2; the port adds `granted`/`dead` |
| Lean `ResidenceReaderRetention.lean` | **Port** into `Policy` (L8, L9) | Its three theorems are L9 and L8 |
| Lean `ReaderReclamationMinimality.lean` | **Port** unchanged as L10 | The formal case against D1/D4 |
| Lean `ReaderRetention.lean` | **Retire** the lease half (`leaseAdmits`, `lease_read_finishes_before_reclamation`); its `PinState` half is subsumed by `Safety` | D4 |
| Lean `ordered-index/Reachability.lean` | **Port** `retained_references_survive_sweep`, `stale_mark_preserves_current` into `Policy` as the generation-marking instance of L9 | Same law, page graph |
| Lean `HostedTrieRelease`, `CheckpointMetadataRetention`, `RepairAnchorRetention`, `ReplicaHoldClose`, `ReplicaTrimAdmission`, `RecoveryCustodyHandoff`, `RepairArchiveCustody` | **Retire** after `Refines` covers their instance; each is L1 or L5 for one artefact kind | One law, one proof |
| multi Lean `CheckpointTrim`, `RetainedJournal` | **Port** the consumer-side trim facts to `RTDB.Reclaim.Log`; discard what LK owns | CG §7 |
| Alloy `Reclamation.als` | **Port** to `Safety` (its `SurvivingReferences` is L1+L8; `FirstRemovalIsEnough` is the negative control "delete on first removal"), then retire Alloy | CG §7 |
| HyperLTL `CheckpointRecoveryReachable.hltl` | **Retire** | L5 is a set statement |
| TLA `LeaseAdmission`, `ReaderIO`, `CollectorTurnover`, `RenewedResidenceHold`, `WriterClockLease` (retention use) | **Retire** | Each compares a "pin" mode (the kernel) against clocked modes D1/D4 delete. `ReaderIO.InflightHasObject` is L3; `CollectorTurnover.WaitsForOwnObservation` ("never reuse a predecessor's observation") disappears because a `grant` is a ledger CAS at one version, not a timed observation |
| TLA `ResidenceReaderRetention` | **Retire** after the Lean port; keep its mutation names (`ignore_holds`, `ignore_drain`, `admit_stale`, `trust_late_release`) as Lean counterexample theorems | Duplicates Lean |
| TLA `ReclamationAuthority`, `ResidenceComposition`, `ResidenceRetirement`, `TrieGcRetry`, `OffloadedReplicaReclamation` | **Fold** into one bounded `Reclaim.tla` that refines `RTDB.tla` (CG DEC-15): the two-phase grant across ledger + log + provider, session expiry, late put, writer turnover. It is the only TLC model of this boundary and it carries the G7 fairness check | Shell interleavings, not kernel laws |
| TLA `HostedTrieReclamation`, `HostedTrieRelease`, `HostedPathRelease`, `RetainedReleaseReceipt`, `ReplicaHoldLifecycle`, `ReplicaTrimAdmission`, `ReplicaTrimArchive`, `CheckpointMetadataRetention`, `RepairAnchorRetention`, `FragmentResidence`, `OrderedReaderRelease`, `ArchiveCustodyTransitions`, `RepairArchiveCustody`, `RecoveryCustodyHandoff` | **Retire** with their mechanisms; their invariants (`HeldFilesSurvive`, `ActiveHoldCovered`, `PublishedCheckpointCovered`, …) are L1/L5 instances | One relation |
| multi TLA `RTDBCatalogReaderBatch*`, `RTDBServingPrefixRetirement*`, `RTDBRecoveryEarlyTrim`, `RTDBJournalReplacementUnpublishedTrim` | **Retire**; reuse their negative configs as `Reclaim.tla` mutations **[Codex]** | Same |
| SMT `residence-clock-margin.smt2` | **Delete** (CG §7 agrees) | No clock in safety |
| Verus `catalog_reclamation` | **Retire** `GC-2-LATEST` (a window rule); **keep** `GC-1-GROUP` as an edge-enumerator law (pack/group membership edges) | §4.4 |
| Verus `read_lease` | **Retire** (D4) | — |
| Verus `replay_closure` | **Keep and re-link**: it is the `Recovery` root's edge enumerator (`baseKeys`, `tailKeys`) | L5 |
| Verus `trie_removal_receipt`, `trie_retirement_intent`, `reset_retirement`, `replay_floor`, `s3_object_version` | **Merge** into `reclaim_kernel` (grant/settle) or the edge/settle adapters; `s3_object_version` stays as a `settle` precondition (exact version) | — |
| Verus `footprint_grant_order`, `hosted_replay_custody`, `replicated_terminal_disposal`, `root_store_tombstone`, `retained_*` | **Retire or move** with their mechanisms (CG §7) **[Codex]** for hosted/replay | — |

---

## 4. Rust shape

### 4.1 The verified kernel

A new crate **`rust/crates/reclaim`** (`rtdb-reclaim`): no I/O, no async, no clock, depends on `std` only.
Not inside `storage`, so its Verus scope is closed and it sits outside the Codex lane.

```rust
pub struct State { /* §2.1, BTreeMap/BTreeSet; Pos ranges as intervals (L11) */ }
pub enum Op { Create{owner, name, children}, Retain{owner, id, target}, Release{id}, End{owner}, Grant{names}, Settle{name, outcome} }
pub fn apply(s: State, op: Op) -> Result<State, Refusal>;  // the six primitives
pub fn reach(s: &State) -> BTreeSet<Name>;                 // worklist closure, decreases |unvisited|
pub fn plan(s: &State, listed: &[Name]) -> Vec<Name>;
pub fn classify(s: &State, root: RootId, missing: &Name) -> ReadOutcome;
pub trait Edges { fn edges(&self, x: &Name) -> Option<Vec<Name>>; } // None = Unknown
```

`Edges` implementations are pure decoders of immutable manifests: `trie_catalog` and table blocks (`index`), `cow_tree` pages (`format`), search manifests, `store::Manifest` (`recovery_base`, `sql.{state,runs}`, `files`), `replay_closure`'s `baseKeys`/`tailKeys`.

### 4.2 The shell (thin)

- **Ledger adapter** (one trait, `read() -> (Version, State)`, `cas(Version, State) -> Ok | Conflict`): the existing conditional-write object (`remote_catalog.rs`) and filesystem ledger (`local_catalog.rs`) re-purposed; in Multi the same object in the database's storage root (OD-R2).
  `H`-recorded roots (`Hold`, `Pin`, `Fork`, `Recovery`) are read from the folded log state at the collector's applied head; they are written only by the writer, which is also the collector (`store/src/gc.rs` "captured by the current writer or leader"; `gc.allium` "leader-only"), so they are serialized in-process.
- **Two-phase grant** (the only cross-component protocol): read ledger `v` and log head `h` → `plan` → `cas(v, granted += X)` → append the grant to the log (today's `TriesDeleted`/retirement receipt, so every node's catalog refuses `X` deterministically) → provider `delete` → `cas(settle)`.
  A concurrent `retain` loses the CAS race and re-checks against `X`.
- **Reader roots without a commit-path cost.**
  Each node keeps an in-memory refcount `RootTable: Cut → count` (bounded by admission budgets).
  The node's session publishes to the ledger only (a) a session floor `f_n` = its oldest held cut, when it changes, rate-limited, and (b) an exact `retain` for a reader that outlives a threshold or re-admits a cut below `f_n`.
  `f_n` is an L9 over-approximation; (b) restores L8 locality for stuck readers.
  The leader's own transaction resolution and queries never touch the ledger.
  This answers the reason the owner gave for removing reader registration in `4a60e15f8a` ("every commit publishes a new catalog cut, so each transaction's resolution registered its snapshot with the local ledger (exclusive flock plus a ticket file) serially on the leader").
- **Session expiry**: a session that fails to renew is `end`ed by the collector on the ledger's clock; liveness only (L6).
- **Collector loop**: one loop per database replacing D3/D12, triggered at block adoption and term entry as today (`gc.allium` "signal-driven"), plus a periodic orphan sweep over `list` for late puts.

### 4.3 Verus laws (area `verification/verus/reclaim_kernel`)

Mirroring Lean one-for-one (CG §7 link rule):

| Verus law (`laws.rs`) | Lean definition/theorem it refines |
| --- | --- |
| `spec fn reach_spec(s)` = least fixed point; `reach` `ensures out@ == reach_spec(s@)` | `RTDB.Reclaim.State.reach` |
| `apply` `ensures inv(s@) ==> inv(out@)` where `inv` = L1 ∧ L2 ∧ recovery-root-present | `Safety.step_preserves_inv`, `Log.recovery_root_persists` |
| `plan` `ensures ∀ x ∈ out, grantable_spec(s@, x)` and monotone in `listed` | `Safety.plan_sound`, L4 |
| `create`/`retain` `ensures` refusal iff closure meets `granted` | L2 |
| `classify` `ensures (out == Loss) ==> live_spec(s@, r)` | L6 |
| `settle` `requires granted` | L3 |
| Interval `Pos` encoding `ensures` equality with chain closure | L11 |
| Edge enumerators (kept/extended): `replay_closure` membership, `GC-1-GROUP` group edge | `Refines.edges_complete` |

**Link equivalences.** `RTDB.Reclaim.Exec` uses `Finset`/`List` definitions in the first-order subset; a projection script (the `verification/lean/*.py` pattern, run in the other direction, as CG §7 says) emits the Verus `spec fn`s and fails the build on drift.
A differential `#eval` of `Exec.apply` against Rust `apply` on generated op sequences backs it (PRG W4's 4,096-observation comparison is the template).

---

## 5. Other evidence

**Native replays** (crate-scoped `cargo test --locked -p <crate> <filter>`):
1. *Old reader survives three compactions and GC cycles* (default mode, local and memory stores): today this fails by design (`gc.rs:21-23`); after S6 it must read every file. This replaces `a_reader_of_a_superseded_catalog_never_protects_a_garbage_trie`.
2. *Partitioned follower*: its session is ended by the ledger; its next provider read gets `MissingObject`; the client sees `rtdb/basis-retired`, never `rtdb.storage/missing-object`.
3. *Historical re-admission after grant*: `retain` refused, `basis-retired`.
4. *Late put after settle*: the orphan reappears; the next sweep deletes it (G7).
5. *Writer turnover mid-grant*: two collectors race; exactly one `cas` wins; `settle` is idempotent; no reachable name is deleted.
6. *Trim behind recovery*: Multi `seeded_takeover_and_trim` (MW §4.14) re-run with trim decided by `plan` on `Pos` names **[Codex]**.
7. *Kafka retention*: a topic with `retention.ms=604800000` is refused at open (after OD-R5).

**Differential tests:**
- Lean `Exec` vs Rust `reclaim::apply` (S2).
- New `plan` vs the current collectors on recorded catalogs: the new set must contain only unreachable names; report names the window deleted while reachable (expected non-empty for default mode, which is the bug) and names the window kept that `plan` deletes (the G7 gain).
- `store::Reachability::plan_gc` vs `reclaim::plan` on Multi journals **[Codex]**: equal, or `reclaim` a superset only by exact same-epoch garbage.

**Negative controls** (Verus `area.json` mutation style, as `catalog_reclamation`/`read_lease` do today; each must fail the named law):

| Mutation | Must fail |
| --- | --- |
| `grant` skips the `reach` check | L1 (Verus `apply` postcondition; native replay 1) |
| `retain`/`create` skip the `granted` check | L2 (replay 3) |
| `settle` without `granted` | L3 |
| Closure ignores one edge kind (pack member → pack; `recovery_base`; directory page child; `Pos` chain) | L1 (the `ignore_last_bucket` analogue) |
| `Unknown` edges treated as empty | L4 |
| `classify` returns `BasisRetired` for a live root | L6 |
| Session floor uses `max` instead of `min` | L9 |
| `release` allowed on the last `Recovery` root | L5 (replay 6) |
| Re-introduce `garbage_lifetime` deletion | replay 1 |
| `end` forgets `inflight` names of the ended session | L7 (orphans never reclaimed; TLC liveness) |
| Grant CAS without version (blind write) | `Reclaim.tla` L1 under turnover (replay 5) |

---

## 6. Implementation steps

Ordered; each gate is objective.
Per RTDB `AGENTS.md` "Fast iteration mode": no Gradle (this overrides the older "touched … GC ⇒ `./gradlew property-test`" rule), crate-scoped `cargo test --locked -p <crate> <filter>` only, tests in the same commit, Allium specs updated in the commit that changes the behaviour, anything not run reported as unverified.

| Step | Files (ownership) | Gate | Codex lane? |
| --- | --- | --- | --- |
| **S0** Lean `RTDB.Reclaim.*` (§3.1), ports of `GenerationRetention`, `ResidenceReaderRetention`, `ReaderReclamationMinimality`, `ordered-index/Reachability`, Alloy `Reclamation` | `verification/lean/RTDB/Reclaim/*.lean` (new) | `lake build RTDB.Reclaim`; `#print axioms` shows no `sorryAx` for L1–L11 | No |
| **S1** Kernel crate | `rust/crates/reclaim/**` (new), `rust/Cargo.toml` members | `cargo test --locked -p rtdb-reclaim`; Verus area `reclaim_kernel` verifies; every control in §5 fails as expected | No |
| **S2** Link | `verification/lean/reclaim_projection.py` (new), `verification/verus/reclaim_kernel/laws.rs` | projection check clean; 4,096 differential sequences agree | No |
| **S3** Default-mode edge enumerators and the allocating-session component of names (§2.1) | `rust/crates/index/src/{trie_catalog,search_manifest}.rs`, `maintenance/src/edges.rs` (new), `format` `cow_tree` and `keys` | `cargo test --locked -p rtdb-maintenance edges`: enumerated closure equals today's `CheckpointTries::capture` + `held_*_directories` on fixtures | No |
| **S4** Ledger adapters persist kernel state | `storage/src/{local_catalog,remote_catalog}.rs` | `cargo test --locked -p rtdb-storage ledger`: CAS conflict, legacy-ledger read, crash between grant and settle | No |
| **S5** Reader roots | `storage/src/io_region.rs` (`HeldView` carries `RootId`), `index/src/partition.rs` (`RootTable`), `query/src/context.rs`, `flight-sql/src/{server,service}.rs`; **`node/src/{database,node}.rs`, `node/src/node/hosted_observation.rs`** | `cargo test --locked -p rtdb-index root_table`; `-p rtdb-query`; replay 2 | **Yes for `node`**: coordinate; split so non-`node` files land first |
| **S6** Collector rewrite and D1–D3, D18; `gc.allium`, `block-gc.allium` rewritten in the same commit | `maintenance/src/{gc,collect}.rs`, `maintenance/src/retention.rs`, `index/src/partition.rs`, `dev/doc/{gc,block-gc}.allium`, `maintenance/tests/gc.rs`, `conformance/src/simulation/compaction.rs`, `conformance/tests/{node_faults,reference_test_contracts}.rs` | `cargo test --locked -p rtdb-maintenance gc`: replays 1, 3, 4, 5 pass; garbage-window mutation fails replay 1 | No |
| **S7** `ObjectStore` slimming (D4, D6, D7, D8); D5 handed to erasure | `storage/src/{object_store,remote,classic_retirement,remote_read_drain,read_drain_decision,read_lease,lease_decision,cache}.rs`, `storage/src/disk_cache/store.rs`, `storage/src/sealing/{mod,delivery}.rs`; consumers found by `git grep` across `rust/crates` | `cargo test --locked -p rtdb-storage`; `cargo check --locked -p` for each consumer crate | **Yes** for consumers in `server/src/multi/**`, `multi/**`, `db/src/multi/**`, and `flight-sql/src/dst.rs` (Multi DST): land the trait change behind default methods first, Codex removes their call sites |
| **S8** Kafka retention fail-closed and `Pos` trim (after OD-R5) | `kafka/src/lib.rs`, `replication/**` trim path | `cargo test --locked -p rtdb-kafka topic_config` (no broker: config-check unit tests); replay 7 | No |
| **S9** Multi instance: `store::Reachability` → adapter over `reclaim`; journal `Hold`/`Pin`/`StoreHold` → roots; trim via `plan` on `Pos`; reaper merge (D10–D13, D15) | `store/src/gc.rs`, `db/src/multi/{store_hold,…}.rs`, `multi/src/application/{maintenance,disposal}.rs`, `server/src/multi/**` | `cargo test --locked -p rtdb-store gc`; `-p rtdb-db multi::tests::dst::seeded_takeover_and_trim`; Multi differential (§5) | **Yes** (entirely) |
| **S10** Retire models and areas (§3.2); `Reclaim.tla` folded model; update SR GC-1/GC-2/LIVE-2, PRG W1/W2 and "Reader lifetime", R4 | `verification/{tla,lean,alloy,hyperltl,smt,verus}/**`, `dev/doc/structural-redesign.adoc`, `verification/PROGRAMME.md` | TLC on `Reclaim.tla` (bounded, with the mutation configs failing); no dangling references (`git grep` for retired names) | Multi TLA files: coordinate |

S0–S4 and S6 can proceed now; S5's `node` part, S7's consumer removals and S9 wait for the Codex lane.

---

## 7. Owner decisions

**OD-R1. Reader retention: reachability roots in both modes, not the XTDB garbage window.**
*Conflict in the record.* PRG "Owner decisions" says "Readers are protected by renewable holds on the residence ledger (R4)"; SR "No reference authority" deletes `garbage_lifetime`; but commit `4a60e15f8a` says "The owner chose XTDB's retention model … a query older than that window may fail as an XTDB query would", and `gc.allium`, `gc.rs:20-23`, `remote_catalog.rs:17-20`, `local_catalog.rs:28-31` follow it.
Both claim owner authority.
(a) Keep the window (default mode violates G6; CG OD-7 rejects it).
(b) Roots everywhere, with the in-memory `RootTable` and lazy session floors of §4.2, so no ledger write occurs on the commit path or on ordinary reads.
(c) Roots in Multi only.
**Recommend (b).** It is the only option where no read fails for missing data, and it removes the cost that motivated `4a60e15f8a`. This also confirms CG OD-7.

**OD-R2. One ledger form for both modes: a conditional-write object in the database's storage root** (changes SR "the Multi directory record" as the Multi residence ledger).
(a) Directory record in Multi, object in default mode. (b) One object in both; the directory keeps no retention state. **Recommend (b)**: one adapter, one TLA model, and the directory leaves the safety path, consistent with CG OD-2. **[Codex]**

**OD-R3. Silent sessions and expired holds are ended by the ledger, and safety uses no clock** (changes R4 "An abandoned hold requires positive drain evidence or an enforced bound through the last possible provider access, including clock uncertainty", and MW §4.1's writer lower-clock-bound discipline for `Hold.until` as a safety rule).
(a) Clocked bound with skew margin (today's `ReaderIO`/`CollectorTurnover`/`residence-clock-margin.smt2` world). (b) Ledger-decided `end` plus post-hoc `classify` (L6). **Recommend (b).** A partitioned node may fail a read with `basis-retired` earlier than its local clock expected; it can never return wrong data or `missing-object`.

**OD-R4. Delete the per-object provider read census and drain-before-delete for reads.**
(a) Keep `remote_read_drain.rs`. (b) Delete; drain stays only for writes (late puts), handled by the orphan sweep. **Recommend (b)** (A-name + L1).

**OD-R5. Default-mode Kafka topics must have infinite time and size retention; RTDB trims them itself** (changes `kafka/src/lib.rs`, which checks retention only for erasure topics).
(a) Status quo: G6.3 depends on broker configuration RTDB never checks. (b) Refuse to open a topic without `retention.ms=-1`, `retention.bytes=-1`, and trim with `DeleteRecords` on `grant`ed `Pos` names. **Recommend (b)**; it is a startup refusal for misconfigured deployments.

**OD-R6. No physical retention for snapshot tokens.**
With logical tokens (CG OD-6) and G4, re-admission evaluates at cut `c` on the current representation; only admitted reads hold catalogs.
(a) Retain old catalogs for a token window. (b) None. **Recommend (b)**, conditional on the Read/Repr boundary proving that every representation answers `Ref(q, Fold(H[..c]))` for every retained `c` (including table retirement and receipt-window expiry, which must then be `H` operations per G6.2).

**OD-R7. Physical erasure (P7) is `reclaim` on `Key` names after erasure `end`s affected roots; key destruction joins this kernel's `grant`/`settle`.**
(a) Separate `destroy` primitive. (b) Merge, keeping the inventory-completeness obligation as L4 and the deadline `D` as a bound on `R`. **Recommend (b)**; needs the erasure boundary's agreement.

**OD-R8. "Custody" leaves the retention vocabulary** (SR GC-2, increment 4).
**Recommend:** unknown edges keep everything (L4); "custody" is used only for key domains (CG OD-13).

**OD-R9. `blocks_to_keep` becomes the number of `Recovery` roots retained** (changes `GarbageConfig` default 10 from a garbage horizon into recovery fallbacks).
(a) Drop it (one recovery root). (b) Keep `K` recovery roots, default 2 (latest plus one fallback for G8.3 refusals). **Recommend (b)**; `K` is a durability parameter, not a deletion rule.

---

## 8. Repository facts found (conflicts and gaps)

1. **Owner-record conflict on reader retention**: PRG "Reader lifetime" and SR "No reference authority" vs commit `4a60e15f8a` and the current `gc.allium`/code (OD-R1).
2. **Stale PRG W1/R4 references**: R4 "What R4 deletes" names `node/src/read_currency.rs` and `TrieCollector::leased_out`; neither exists at `79843c049f` (`git grep leased_out` is empty; no `read_currency` in `node/src`), while `read_lease.rs` still exists with hosted and plaintext uses.
3. **Mode asymmetry in G6**: `ObjectStore::admit_catalog` (`object_store.rs:340-350`) registers readers only for a hosted journal; every other store "keeps no reader state". Hosted Multi readers are protected; default-mode readers are not.
4. **Kafka retention unchecked** outside erasure topics (`kafka/src/lib.rs:259-283`; `ERASURE_TOPIC_CONFIG` enforced only `if default_erasure`): G6.3 in default mode rests on unverified broker configuration.
5. **`GenerationRetention.lean` lacks L2**: `stage` re-adds any non-pending object, so a deleted name can come back.
6. **Verus coverage is of helpers, not the relation**: `catalog_reclamation` proves `block_is_eligible` (a window rule) and a four-slot group check; `read_lease` proves `now < deadline`. No Verus area states "no live root reaches a deleted object".
7. **The nearest existing kernel is `store/src/gc.rs`** (`Reachability::from_roots`, `validate_publication`, `plan_gc`, "Incomplete inventory defers orphan cleanup"): it already implements L1, L2 (publication side), L4 and the `inflight` epoch rule for Multi.
8. **`gc.allium`'s header** lists over forty sentences of per-store, per-artefact retention variants (hosted, Classic local, Classic remote, Multi, search staging, directory pages, receipt L0): the sprawl one `reach` replaces.
9. **`ObjectVersionHold` grew on `origin/main` after the pin** (`observe_held_current`, Codex lane): new retention surface is still being added to `ObjectStore`, which D7 deletes; coordinate before S7.

---

## 9. Codex-lane map

| Step / row | Touches |
| --- | --- |
| S5 (`node` files only), S7 (consumers), S9 (all), S10 (multi TLA) | Yes |
| D10, D11, D12, D13, D15 | Yes |
| S0–S4, S6, S8; D1–D9, D14, D16–D18 | No |
