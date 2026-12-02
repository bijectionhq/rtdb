# Boundary 2: the reclamation kernel (reachability-based GC), consumer-first draft

2026-12-02. RTDB snapshot `79843c049f`, read only with `git show`, `git ls-tree` and `git grep`.
Nothing was built or run.
`origin/main` has since moved one commit, to `4a06298adb` ("drive closure scans from the Multi writer"). That commit touches only `tx/src/transact/address_close*` and `pipeline.rs`, so nothing below depends on it.
Inputs:
- `/Users/sachaichbiah/code/rtdb-kernel-design/00-guarantees.md`, cited as **G-n**, **DEC-n**, **OD-n**, and "row n" for its section 6 table.
- Logkeeper's `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/00-guarantees.md` (**LK G-n**) and `2-takeover.md` (**LK-T**). `2-takeover.md` now exists; I used it only for trim authority.

Paths are relative to the RTDB repository unless absolute.
New owner decisions in this draft are numbered **OD-RC1 … OD-RC9** so they do not collide with OD-1 … OD-22.

---

## 0. The answer in one page

**The consumer view.** No client, operator or auditor ever observes a file.
They observe four things:
1. An answer at a cut, or a definite refusal (G4, G5, G13).
2. Whether an old token can still be redeemed, and if not, why (G5.4, G5.6).
3. Whether a restart finds a recovery root (G8).
4. Whether storage, and erased material, eventually go away (G7, G12), plus who is keeping it (operators, billing: G20.4).

Everything in the reclamation machinery exists to make those four observations true.

**The hypothesis, tested.**
"Leases, holds, the residence ledger, grants, the garbage window, custody, reapers and provider deletion grants are all implementations of one reachability relation."

| Mechanism | Verdict | Evidence |
| --- | --- | --- |
| Holds: Multi `Hold`/`Unhold`, `Pin`/`Unpin`, `StoreHold`, checkpoint pins, Store read turns | **Confirmed: roots** | `db/src/multi/hold.rs`, `db/src/multi/store_hold.rs` (`StoreReads`), `store/src/gc.rs` (`include_pin`) |
| Multi `Reachability` | **Confirmed: the relation itself, already implemented** | `store/src/gc.rs`: `from_retained` computes the closure of retained journal records. `validate_publication` refuses "Publication would reintroduce unreachable object". `plan_gc` uses a listing only to find candidates. |
| Checkpoint protection in default mode | **Confirmed: a root** | `index/src/partition.rs` `CheckpointTries::requires`; `TrieCollection::protected` |
| Residence ledger (SR, R4) | **Confirmed: the ledger state.** Not implemented at `79843c049f` (see §9). | SR "No reference authority"; `verification/redesign/R4-residence-ledger.md` |
| Deletion grants (GC-2), `TrieDeletionGrant`, retirement intents and receipts, exact-version S3 grants, classic `close_publication` | **Confirmed: the `grant` step plus an idempotent settle** | `storage/src/classic_retirement.rs`, `maintenance/src/retirement_intent.rs`, `storage/src/local_catalog.rs` ("a retired name is never published again") |
| Custody: key custody for plaintext and erasure | **Confirmed, once key generations are named objects** with edges from the objects they encrypt | `db/src/multi/retirement.rs` (`rotation.retirement_armed`, `generation_destroyed`) |
| Custody: placement and release protocols | **Refuted: not reachability.** Bijection policy (row 8, OD-13). | |
| Read leases (`ReadLease`) | **Refuted as roots.** A lease is *release evidence*: an I/O admission gate that makes ending a root sound. The file says so itself: "Collection never waits for a lease: it bounds work that holds plaintext or a provider's grant, not file retention" (`storage/src/read_lease.rs`). | Lean `ReaderReclamationMinimality.lean` |
| XTDB garbage window (`garbage_lifetime`, `blocks_to_keep` as horizon) | **Refuted: an unsound time-based approximation.** It deletes reachable objects ("a read of a catalog older than the window may find its files gone", `maintenance/src/gc.rs`). **Delete** (OD-7). | |
| Reapers | **Mostly refuted.** `multi/src/application/maintenance.rs` `reap` schedules hosted moves, recoveries, warm checkpoints, retirements and maintenance passes, so it is a fairness driver for G7 and G14, not part of the relation. `StoreReads::reap` (dropping roots whose `Weak` owner is gone) is *release on drain*. | |

**So the kernel is one relation plus one more thing the hypothesis missed.**
1. **Reachability:** a ledger of named immutable objects with fixed edges, a set of roots, and four steps: `publish`, `retain`, `release` and `grant`. The hypothesis had no `publish`, but the law "a reclaimed name is never re-referenced" cannot even be stated without it.
2. **Release evidence:** when a root may soundly be released, either because its I/O has drained or because a bound has passed. The Lean theorem `timing_only_cannot_guarantee_safety_and_progress` (`verification/lean/ReaderReclamationMinimality.lean`) proves that no timer alone can be both safe and live. That is exactly why the garbage window is unsound and leases are not roots.

**A consumer-first finding that shrinks the root set: physical catalogs are a cache.**
System time is recorded and strictly increasing (G1.4).
So the state at an old cut `c` is the system-time-capped state of any later cut `c' ≥ c`, unless a history-removing operation (ERASE, a retention-floor advance) lies in `(c, c']`.
The node already caps snapshots this way: `snapshot.with_system_time_cap(cap)` with `upper = selected.system_time` (`node/src/node.rs` ~l.706–711).
A read whose files were reclaimed can therefore be **re-based** onto a newer catalog with cap `t_c`, and its answers are identical (G4).
With that:
- Ordinary reads need only cheap process-local roots, or none on other processes.
- One **removal hold** per history-removing operation protects every earlier view for its grace period.
- Tokens stay redeemable back to the *logical* retention floor, whatever GC has done.
This is **OD-RC1**; the kernel itself does not depend on how it is decided.

**Delivered:** G6 and G7 in full; the reclamation half of G12 (key generations are reclaimed like objects, with a deadline); and the reclamation clauses of G5.4/G5.6 (`rtdb/basis-retired`), G8.3 (a recovery root always exists), G11.2 (removal holds), G13, G15, G20.3–4 and G22.3.

---

## 1. Guarantees delivered, and assumptions

### 1.1 What each consumer relies on, and the G-ids

| Consumer | What they observe and rely on | G-id | Today (`79843c049f`) |
| --- | --- | --- | --- |
| SQL / pgwire / Flight client with a cursor, portal, Flight ticket or read transaction | Pages keep coming at the admission cut until release, or a definite `rtdb/basis-retired`. Never `missing-object`, never another cut. | G5.1, G6.1, G13 | **Violated in default mode.** `TrieCollection`: "Readers register nothing … a read of a catalog older than the window may find its files gone". `ReadLease::classify` relabels such a miss as `ReadLeaseExpired` once the clock passes. |
| Service redeeming an exact token later | Same answers at the logical cut, or a refusal that names its cause | G5.4, G5.6 | Tokens bind physical generation (TXA; OD-6). Redeemability depends on the GC window. |
| Follower or cold-reader client | Same as above on any node | G4, G6.1, G17 | No cross-process reader registration exists: `admit_catalog` returns `None` on every store (`storage/src/object_store.rs`; tests `storage/tests/remote.rs:50`, `storage/tests/local_catalog.rs:111`). |
| Recovery operator | A complete root and replay suffix always exist | G6.3, G8.2–3 | Default: checkpoint tries protected (`partition.rs`). Multi: trim gate T1/T2 (`db/src/multi/hold.rs`). |
| Operator / finance | Footprint shrinks within a bound after release; can see what pins it | G7, G20.4 | No bound. Multi `plan_gc` collects only names of **earlier epochs** (`store/src/gc.rs`: `eligible = id.epoch < self.epoch`), so a long-lived writer's superseded files wait for an epoch change (§9, F6). No "why is this retained" surface. |
| Data subject / DPO (via operator) | Erased material unreadable by `D` plus a bound, with a receipt | G11.2, G12 | Multi rotation and destruction (`db/src/multi/retirement.rs`). Default mode: OD-15. |
| Bijection legal and custody | The engine never deletes history on its own; holds are respected | G6.2, G22.3 | Owned-relation retirement is decided by maintenance on a timer (`node/src/table_retirement.rs`: `retirement.reclaimable_at() <= present`). Row 7 deletes it. |
| Hosted platform | Idle databases write nothing; collection cost is charged to the tenant | G20.3, G20.4 | R4's renewable residence holds would write periodically (PRG W1 item 6; `tla/RenewedResidenceHold.tla`). |
| Auditor | Disposal receipt covers a complete inventory | G12.3 | Inventories come from provider listings, which may be stale (A-obj). |

### 1.2 Needs nobody relies on (candidates to drop)

- **Readability of old *physical* catalogs.** Consumers need old *cuts* (logical), and OD-6 already makes tokens logical. The garbage window, `blocks_to_keep` used as a read horizon, and catalog-generation fields in tokens serve no consumer.
- **Renewable reader holds** (R4 "renewable holds"; `RenewedResidenceHold.tla`). Release on drain plus a hold's `until` covers every case, and renewal costs periodic writes against G20.3.
- **Provider cutoff as a separate lease kind** (`LeaseCutoff::Provider`, mapped to `rtdb.storage/closed`). It is a bounded release of a hosted root, not a second concept.
- **Same-epoch retention of superseded files until writer change** (Multi `plan_gc`). It is an artefact of the missing staging root (§2.4), not a need.

### 1.3 Needs that are under-specified today (added here)

1. **`rtdb/basis-retired` must name its cause.** It is one of `floor(p)` (a recorded floor advance at position `p`), `lifetime(L)` or `erased(e)`. Clients must tell "retry with a newer token" apart from "the data is gone". Lands in G5.4 and G13.
2. **Operators can name what retains any byte.** `why(x)` returns a root and a path, and the retained bytes are accounted per root. This makes G7's "a stuck obligation retains only what it reaches" checkable, and G20.4 billable (OD-RC9).
3. **Default-mode retention floor.** XTDB had none; history was time-travellable as long as the files existed. Here the floor is **genesis unless an explicit, recorded floor operation advances it** (G6.2; OD-RC6).
4. **Cross-process readers.** G6.1 promises protection on every node, but nothing at `79843c049f` registers a follower's read anywhere. OD-RC1 answers this without a per-read ledger round trip.
5. **A published reclamation bound `R`.** It is a parameter (OD-21), but it must exist for G7 and G12 to be stated.

### 1.4 Assumptions (from 00-guarantees §1, narrowed)

| Assumption | Used for | Where it enters |
| --- | --- | --- |
| **A-obj** | Immutable create-once objects; deletion only of an exact identity; listings may be stale | Listings give *positive* evidence only (a candidate), never negative evidence. `grant` decisions never read a listing. |
| **A-log** | One linearizable ledger per database | Multi: the database's Logkeeper stream (LK G1, G2). Only the newest Writer tenure trims (LK G6; LK-T l.144 "Who may append, trim or end now … The newest Writer tenure"). The custodian has "no append, trim or end" (LK-T l.236–237). Default mode: the term-fenced replica log (OD-RC2). |
| **A-node** | Crashes, pauses, zombies | Release evidence (§2.5) |
| **A-keys** | Key generations are destroyable | G12 |
| **A-clock(ε)** | **Only** for (i) a root's `until` (hold expiry, `L`, erasure deadline `D`), all of them liveness, and (ii) the *refusal code* given to an abandoned holder (OD-RC3). | No answer and no `grant` depends on it. |
| **A-sync** | G7 liveness | TLC fairness |
| **G1.4** (strictly increasing system time; OD-4(a)) | Re-basing (OD-RC1) | Under OD-4(b) (ties), re-basing would need a positional cap, which tries do not store. **OD-RC1 depends on OD-4(a).** |

---

## 2. The minimal kernel

### 2.1 State (one ledger per database incarnation `d`)

```
Name    — a physical name, unique forever: (space, naming epoch, seq, kind)
          spaces: object, journal position, key generation, page
Status  — unborn | live | gone          (unborn = absent; gone is terminal)
Edge    — (to : Name, identity : Digest) fixed at publish (OD-RC4)
Root    — { kind, targets : Finset Name, from : Option Pos, until : Option HTime,
            owner : Durable | Process(pid) }
          kind ∈ {Head, Checkpoint, Read, InFlight, Staging(epoch), Fork(child),
                  Hold, Removal(at)}
Ledger  — { status : Name → Status, edges : Name → Finset Edge,
            roots : RootId → Option Root, floor : Pos }
Reach L — least set ⊇ every target of every root, closed under edges;
          a root with from = some p also targets every position ≥ p.
```

Names are already unique forever in both modes:
- default mode: "A physical name is the positional key plus the catalog's naming epoch" (SR "Positional names", increment 3, landed);
- Multi: `ObjectId { database, epoch, seq, kind }` (`store/src/gc.rs`).

Journal positions are names too, so a trim is a prefix `grant`, and LK G6 ("the floor never decreases … only the current sealed epoch moves the floor") is its substrate law.

### 2.2 Primitives (exact signatures)

Pure functions over `Ledger`. There is no I/O, no clock read and no async code. `HTime` is history system time (G1.4).

```rust
// Core four
fn publish(l: &mut Ledger, x: Name, edges: Vec<Edge>) -> Result<(), Refusal>;
    // requires status(x) = unborn ∧ ∀e ∈ edges. status(e.to) = live
    // effect   status(x) := live, edges(x) := edges (immutable afterwards)
fn retain(l: &mut Ledger, r: RootId, root: Root) -> Result<(), Refusal>;
    // requires roots(r) = none ∧ closure(root) ⊆ live ∧ root.from ≥ floor
    // fast path: targets ⊆ Reach(l) implies closure ⊆ live (lemma RL-4)
fn release(l: &mut Ledger, r: RootId) -> Result<(), Refusal>;
    // requires the recovery invariant holds afterwards (RL-8)
fn grant(l: &mut Ledger, x: Name) -> Result<Grant, Refusal>;
    // requires status(x) = live ∧ x ∉ Reach_visible(l)
    // effect   status(x) := gone; returns a capability naming x and its identity

// Derived (definable from the four; kept as functions for Verus and speed)
fn trim_to(l: &mut Ledger, f: Pos) -> Result<(), Refusal>;       // grant every position < f, as one step
fn expire(l: &mut Ledger, lower: HTime) -> Vec<RootId>;           // release every root with until ≤ lower
fn cap_before(l: &mut Ledger, cut: Pos, until: HTime);            // until := min(until, ·) for roots below cut

// Queries
fn reach(l: &Ledger) -> BTreeSet<Name>;
fn why(l: &Ledger, x: &Name) -> Option<(RootId, Vec<Name>)>;     // operator surface (OD-RC9)

enum Refusal {
    Reused(Name), DanglingEdge(Name), GoneTarget(Name),
    BelowFloor { floor: Pos, cause: FloorCause },   // FloorCause: Recorded(p) | Lifetime | Erased(p)
    Reachable { by: RootId }, LastRecoveryRoot,
}
pub struct Grant { name: Name, identity: Digest }  // private constructor: only grant() makes one
```

The **shell** owns exactly three decisions.
1. When to call `release` or `expire`, on drain or bound evidence (§2.5).
2. Recording durable steps in `H`: `publish` of catalogs and manifests, durable roots, and grants (§2.6).
3. `settle(&Grant)`: an idempotent provider delete of the exact identity. Retries reuse the same grant, and the effect ends on removal or conclusive absence (SR GC-2, "remains valid through retry and owner replacement").

**`Reach_visible`.** A collector in process `P` checks `Durable` roots plus `Process(P)` roots.
Roots that readers hold in other processes are invisible to it. Those readers are covered either by re-basing (OD-RC1) or by escalating to a durable `Hold`.
This is the honest statement of what one linearization point can know. Today's code has the same structure implicitly: `StoreReads` is in-process, and journal `Hold`s are durable.

### 2.3 How each existing mechanism maps to the kernel

| Existing mechanism (path) | Kernel form | Verdict |
| --- | --- | --- |
| Current catalog / replica head | `Head` root, moved by `retain(new)` then `release(old)` | Fold |
| `CheckpointTries` (`index/src/partition.rs`); `blocks_to_keep` (`maintenance/src/gc.rs`, `retention.rs`, `block-gc.allium`) | `Checkpoint` roots with `from = c+1`. `blocks_to_keep` becomes the *number of checkpoint roots kept* (a policy). | Fold; **Param** |
| Multi T1/T2 trim gate (`hold.rs` `trim_refusal`, `Holds::blocks`) | `trim_to(f)` precondition: no root has `from < f` | Fold |
| Multi T3 Store watch history (`preserves_store_watch_history`) | A `Hold` owned by the Store adapter (row 12) | Fold; moves with row 16 |
| Multi `Pin`/`Unpin` (`store/src/gc.rs` `include_pin`) | `Fork` or `Hold` roots | Fold **[Codex]** |
| `StoreReads` with `Weak` owners (`store_hold.rs`) | `Read` roots owned by `Process(pid)`, released on drop (drain) | Fold **[Codex]**; the pattern is reused for every reader |
| `HeldView` / `IoRegion::retaining` / `reading` (`storage/src/io_region.rs`) | A `RootGuard` that registers a `Process` root and releases it when its `TaskTracker` drains | Merge |
| `ReadLease`, `lease_admits`, `READ_LEASE` task-local, `IoRegion::leased`, `ReadLease::classify`, `catalog_delivery_lease` (`storage/src/{read_lease,lease_decision,io_region}.rs`) | The `RootGuard` I/O gate closes at `until` (`L`, `D`, or the provider bound). That closing is the Timed evidence for `release`. | **Delete** the type and the clock pair. Keep "check at each provider admission" (R4: "Keep the per-request check in `IoRegion`, re-anchored on the hold"). |
| `garbage_lifetime`, `default_garbage_as_of`, `garbage_as_of_through`, every `as_of` filter in `TrieCollection::eligible*`, `superseded_at() <= as_of` for directory pages (`maintenance/src/gc.rs`, `index/src/partition.rs`) | none | **Delete** (OD-7) |
| `ObjectStore` reclamation verbs. I count ~20 of the trait's 171 `fn`s: `admit_catalog`, `admit_writer_catalog`, `defers_trie_releases`, `releases_receipt_l0`, `advance_catalog_floor`, `release_trie_files`, `close_classic_trie_admission`, `classic_trie_retirement_ready`, `settle_classic_trie`, `releases_exact_search_runs`, `permits_search_release`, `permits_search_tombstone_prune`, `release_search_run`, `supports_directory_page_release`, `release_entity_directory_page(s)`, `reclaim_unreachable_object`, `retirement_version`, `retirement_publication`, `hold_recovery_open` (`storage/src/object_store.rs`) | `settle(&Grant)` and `observe(name) -> Identity` | **Fold**: storage loses all policy, and deletion becomes a capability |
| `LocalCatalogLedger` and its filesystem lock (`storage/src/local_catalog.rs`); the classic conditional-write head (R4) | Default-mode ledger = the replica log (OD-RC2). `close_publication` = `status := gone`. | Fold |
| `TrieDeletionGrant` (`classic_retirement.rs`), `PendingRetirement` and intents (`retirement_intent.rs`), `InstalledRetirement` receipts | `grant` recorded in `H`, plus `settle` | Fold; intents remain only as the shell's retry cursor |
| `cow_tree::reachable`, `reachable_present`, `retirement_order` for entity and term directory pages (`maintenance/src/gc.rs`) | Pages are names with edges; `reach` covers them | Fold |
| Group and pack membership (`finished_groups`; Verus `all_held_members_scheduled`; hosted packs, SR increment 4) | Member → pack edges | Fold |
| Multi `Reachability::{from_retained, validate_publication, plan_gc, plan_store_history_gc}` (`store/src/gc.rs`) | The Multi instance of `reach`, `publish` and candidate selection | Keep as an adapter that *builds* the ledger from records **[border: `store` crate; its callers are Codex]** |
| Multi epoch rule `id.epoch < self.epoch` | An explicit `Staging(epoch)` root for the current writer's `uploaded` set (`db/src/multi.rs` `validate_files` uses `writer.uploaded`). Released when the epoch is fenced (LK G2). Same-epoch superseded files become collectable. | Replace **[Codex]** |
| Erasure custody, key rotation and destruction (`retirement.rs`; SR increments 6–7) | Key generations are names; objects have edges to their generation; ERASE does `cap_before(e, t_e + D)` and installs a `Removal(e)` root | Fold (G12 boundary owns the inventory) |
| Custody placement and release (`node/src/serving/custody_release/**`, `tx/src/transact/custody_release.rs`, `index/src/branches/custody_release.rs`) | none | **Move** to Bijection (row 8, OD-13) **[Codex where Multi]** |
| Forks sharing bytes ("Same-lineage fork publication advances a cell-local shared-reference revision", PRG W2) | A `Fork(child)` durable root in the *parent's* ledger, released when the child no longer reaches parent names | Fold **[Codex: lineage]** |
| Multi reaper `reap_*` (`multi/src/application/maintenance.rs`) | A scheduler that calls the collector; moves and recoveries are hosted operations (OD-19) | Keep as driver **[Codex]** |
| Owned-relation retirement on a timer (`node/src/table_retirement.rs`, `TableRetirements` in `maintenance/src/gc.rs`) | none. History removal is only ever issued by a client or operator (G6.2). | **Delete** with row 7 |
| `residence-clock-margin.smt2` | none | **Delete** (as 00-guarantees §7) |

### 2.4 The epoch rule, made explicit

Multi already gets "gone is terminal" without writing tombstones.
Names carry their writer epoch, only the current epoch publishes, and `validate_publication` refuses an older-epoch name that is not reachable.
So an older-epoch name that is unreachable can never become reachable again. That is lemma RL-11.

The cost is that the same rule hides the current writer's in-flight uploads, so `plan_gc` must skip *every* current-epoch name (finding F6).
Making `Staging(e)` a root over `writer.uploaded` keeps the implicit tombstone *and* lets the writer reclaim its own superseded files.

### 2.5 Release evidence (the second half of the kernel)

`release(r)` is unconditional in the ledger. The shell may call it only with one of these:

| Evidence | When | Proof shape |
| --- | --- | --- |
| **Drain** | Process-local root: its `TaskTracker` is closed and empty (`IoRegion::close_and_wait`), or its `Weak` owner is dead (`StoreReads::reap`) | `confirmed_drain_makes_reclamation_safe` |
| **Bound** | Durable root with `until`: hold expiry, `L`, erasure deadline `D`, provider cutoff. The holder's gate refuses new I/O at `until`, and in-flight I/O is bounded by `P`. | `a_valid_bound_makes_timed_reclamation_safe`. Needs A-clock(ε). OD-RC3 decides how it is used. |
| **Fence** | `Staging(e)` once epoch `e` is fenced (LK G2), so a fenced writer can no longer publish | LK G2 |
| **Owner** | Explicit `Unhold`, `Unpin` or session close | trivial |

What a zombie can do. A paused or partitioned holder whose root was released by Bound may still issue a GET.
It gets either the old bytes, which are immutable and checked against the edge identity (OD-RC4), or `missing`.
It can never get a wrong answer. Its gate re-checks `until` and reports `basis-retired` rather than `missing`.
Only that *classification* uses A-clock (OD-RC3).

### 2.6 Where the ledger lives (mode instances)

| | Multi | Default (Kafka/XTDB-style) |
| --- | --- | --- |
| Linearization | The database's Logkeeper stream; grants and trims only by the newest Writer tenure (LK G2, G6; LK-T) | The term-fenced replica log (OD-RC2) |
| Durable steps | `Checkpoint`, `Pin`/`Unpin`, `Hold`/`Unhold`, `Tx{objects}` are already records (`store/src/gc.rs` `from_retained`). Grants stay implicit (RL-11). | Trie adds and removals are already published to the replica log ("publishing those deletions to the replica log so followers drop them", `dev/doc/gc.allium` l.20). Add `Hold`/`Unhold` records; the trie-removal record *is* the grant. |
| Process roots | `StoreReads`, generalised to every read | The leader's `RootGuard`s; the collector runs on the leader (`gc.allium`: "Per-database, leader-only") |
| Other processes' readers | Re-base (OD-RC1) or a durable `Hold` | Same |

---

## 3. Core laws (ready for Lean) and the Lean structure

### 3.1 Definitions

```lean
namespace RTDB.Reclaim
inductive Reach (L : Ledger) : Name → Prop
  | root  {r ρ x} : L.roots r = some ρ → x ∈ ρ.targets → Reach L x
  | from  {r ρ p} : L.roots r = some ρ → ρ.from = some q → q ≤ p → Reach L (.pos p)
  | edge  {x e}   : Reach L x → e ∈ L.edges x → Reach L e.to
inductive Step : Ledger → Ledger → Prop   -- publish | retain | release | grant | trim_to | expire | cap_before
def Inv (L) : Prop := (∀ x, Reach L x → L.status x = .live)
                    ∧ (∀ x e, e ∈ L.edges x → L.status x ≠ .unborn → L.status e.to ≠ .unborn)
                    ∧ RecoveryRoot L
def RecoveryRoot (L) : Prop := ∃ r ρ c, L.roots r = some ρ ∧ ρ.kind = .checkpoint ∧ ρ.owner = .durable
                                 ∧ .manifest c ∈ ρ.targets ∧ ρ.from = some (c+1) ∧ L.floor ≤ c+1
```

### 3.2 Laws (each one theorem)

| ID | Statement | Discharges |
| --- | --- | --- |
| **RL-1 `inv_preserved`** | `Inv L → Step L L' → Inv L'` | G6.1 (GC-1, `ProtectedObject`) |
| **RL-2 `reachable_is_live`** | `Reachable init L → Reach L x → L.status x = .live` (from RL-1 by induction) | G6.1 |
| **RL-3 `grant_sound`** | `grant L x = ok (L', g) → ¬ Reach_visible L x ∧ L.status x = .live ∧ L'.status x = .gone ∧ g.name = x` | G6.1 (GC-2, `SafeReclaim`) |
| **RL-4 `held_targets_closure_live`** | `Inv L → (∀ t ∈ ρ.targets, Reach L t) → closure L ρ ⊆ live`. This is the O(1) admission fast path. | G5 admission |
| **RL-5 `gone_is_terminal`** | `L.status x = .gone → Step* L L' → L'.status x = .gone ∧ ¬ Reach L' x ∧ ∀ y, (L.status y = .unborn → ∀ e ∈ L'.edges y, e.to ≠ x)` | "a reclaimed name is never re-referenced"; G6.1 last sentence |
| **RL-6 `retain_refuses_gone`** | `retain L r ρ = error (GoneTarget x ∨ BelowFloor _)` iff some target closure is not live or `from < floor`. Never a silent success. | G13, G5.4 |
| **RL-7 `trim_is_prefix_grant`** | `trim_to L f = ok L' → L'.floor = f ≥ L.floor ∧ ∀ p < f, L'.status (.pos p) = .gone ∧ ∀ r ρ, L.roots r = some ρ → ρ.from ≥ f` | G6.3, LK G6, Multi T1/T2 |
| **RL-8 `recovery_root_kept`** | `Inv L → Step L L' → RecoveryRoot L'` (release and `trim_to` refuse otherwise) | G6.3, G8.3 |
| **RL-9 `io_never_misses`** (ported from `ReaderReclamationMinimality`) | Under `DrainSound ∨ Timed P ε` for every release, no admitted I/O ever reads a `gone` name. Also the negative theorem: a release decided from timing observations alone is not safe once I/O duration is unbounded. | G6.1 for in-flight work; why the garbage window is unsound |
| **RL-10 `exact_dominates_policies`** (ported from `ResidenceReaderRetention.lean`) | Any sound approximation (generation floor, `blocks_to_keep`, page-generation frontier) grants a subset of what exact reachability grants, and exact reachability can collect despite an unrelated earlier hold | G7 "retains only what it reaches" |
| **RL-11 `epoch_implicit_tombstone`** | In the epoch-qualified instance, `epoch x < e ∧ ¬ Reach L x` is stable under every step of epoch `≥ e`. Also: `Staging(e)` covers `uploaded e`, and once it is released at the fence, every unreachable current-epoch name is grantable. | Multi refinement; fixes F6 |
| **RL-12 `stale_mark_safe`** (ported from `ordered-index/Reachability.lean` `stale_mark_preserves_current`) | A collector that computed `Reach` at ledger version `v` and grants at `v' > v` is safe if every name published after `v` has a seq above the frontier of `v`, or the grant is re-checked at `v'` | Concurrent collection without stopping the writer |
| **RL-13 `erase_cap`** | After `cap_before(e, t_e + D)` and `expire(t ≥ t_e + D)`, no root whose cut is `< e` exists. So any name reachable only from pre-`e` cuts, including retired key generation `k`, is grantable. | G11.2 (until `D`), G12.1 (after `D`, plus `R`) |
| **RL-14 `rebase_equiv`** (uses `RTDB.Core.Temporal.cap_stable`) | `NoRemoval H c c' → Ref q (Fold H[..c]) ctx = Ref q (Cap (Fold H[..c']) (t c)) ctx` | OD-RC1: G4 for re-based reads |
| **RL-15 `removal_hold_covers_views`** | A history-removing operation at `e` installs `Removal(e)` targeting the pre-`e` head with `until = t_e + grace`. While it is held, every view at `c < e` stays live or re-basable. | G11.2, G6.2 |
| **RL-16 `grant_enabled`** (liveness, for TLC) | `Inv L ∧ L.status x = .live ∧ ¬ Reach_visible L x → ∃ L', grant L x = ok L'` | G7, with fairness in TLC |

Not a kernel law: listing completeness. A-obj says a listing may omit entries, so a listing only *proposes* candidates.
`grant` never reads a listing, and a missed orphan is a G7 liveness concern, not a safety one.
This matches `plan_gc`'s "Incomplete inventory defers orphan cleanup" (`store/src/gc.rs`).

### 3.3 Lean module structure (inside the `RTDB` package of 00-guarantees §7)

```
RTDB/Reclaim/Ledger.lean        Name, Status, Edge, Root, Ledger, Step, Reachable
RTDB/Reclaim/Reach.lean         Reach, decidable reachList on finite graphs, monotonicity, RL-4
RTDB/Reclaim/Safety.lean        RL-1, RL-2, RL-3, RL-5, RL-6
RTDB/Reclaim/Journal.lean       positions as names, RL-7, RL-8; LK G6 floor law imported as a hypothesis
                                from Logkeeper.Kernel (the RTDB.Log interface)
RTDB/Reclaim/Release.lean       RL-9 (port of ReaderReclamationMinimality + ReaderRetention pin half)
RTDB/Reclaim/Policy.lean        RL-10, RL-11, RL-12 (ports of ResidenceReaderRetention, CatalogAdmissionFloor,
                                RetirementCertificate, ordered-index Reachability)
RTDB/Reclaim/Rebase.lean        RL-14, RL-15 (imports RTDB.Core.Temporal, RTDB.Core.History)
RTDB/Reclaim/Liveness.lean      RL-16 and the enabledness lemmas TLC assumes
RTDB/Reclaim/Instances/Multi.lean    ledger := fold of journal records; refines Ledger
RTDB/Reclaim/Instances/Replica.lean  ledger := fold of replica-log records; refines Ledger
RTDB/Erase (other boundary)          imports RL-13 from Reclaim
```

### 3.4 Existing models: keep, port or retire

| Model | Verdict | Reason |
| --- | --- | --- |
| `alloy/Reclamation.als` | **Port**, then retire Alloy. `SurvivingReferences` becomes one step of RL-1; `FirstRemovalIsEnough` becomes a negative control (§5). | As 00-guarantees §7 |
| `lean/ReaderReclamationMinimality.lean` | **Port** to `Release` | Core of RL-9 |
| `lean/ResidenceReaderRetention.lean`, `lean/CatalogAdmissionFloor.lean`, `lean/RetirementCertificate.lean`, `lean/ExactRetirementRetry.lean`, `lean/RetirementIdentity.lean` | **Port** to `Policy` / `Safety` (settle idempotence) | Kernel laws in mechanism dress |
| `ordered-index/Reachability.lean` | **Port** (RL-12); then the ordered-index model moves with the Store adapter (row 16) | |
| `lean/ReaderRetention.lean` | Port the pin half; **retire** `leaseAdmits` | Leases deleted |
| `lean/{HostedTrieRelease,CheckpointMetadataRetention,GenerationRetention,RepairAnchorRetention,RepairArchiveCustody,RecoveryCustodyHandoff,ReplicaHoldClose}.lean` | **Retire** once each mechanism is an instance of the kernel. I read only file names here; step 1 confirms each. | Instances of RL-1/RL-3 |
| `tla/Kernel.tla` | **Keep**; its `Pin`/`Release`/`Collect` (mutation `collect_pinned`) become kernel actions in `RTDB.tla` | DEC-15 |
| `tla/ResidenceComposition.tla`, `ResidenceCompositionReplay.tla`, `verification/residence_trace.py`, `traces/residence-*.json` | **Keep** as the trace-validation target, rewritten against the kernel steps | RR R9 trace checking |
| `tla/ReaderIO.tla` | **Keep** for bounded exploration of Bound evidence with skew (`MaxSkew`, `IOBound`) | The one place A-clock matters |
| `tla/ReclamationAuthority.tla` | **Fold** into `RTDB.tla` | Same actions as the kernel |
| `tla/LeaseAdmission.tla` | **Retire** | Lease deleted |
| `tla/ResidenceReaderRetention.tla` | **Retire** after the Lean port | Lean twin exists |
| `tla/CollectorTurnover.tla` | **Retire.** **Conflicts with 00-guarantees §7, which keeps it.** Its state (`anchor`, `ioUntil`, `Lease`, `Margin`) models the lease window across terms. With grants recorded under the term fence, turnover is "the successor re-settles the same grant", which RL-3 plus `RTDB.tla` cover. | §9 C7 |
| `tla/{RenewedResidenceHold,ResidenceRetirement}.tla`, `smt/residence-clock-margin.smt2` | **Retire / delete** | Renewal deleted |
| `tla/{HostedTrieReclamation,HostedTrieRelease,HostedExactRetirement,HostedPackRetirement,HostedPathRelease,HostedReplayPackRetirement,LocalReplayPackRetirement,TerminalReplayPackRetirement,TerminalRetirementAdmission,UnversionedRetirement,ExactRetirementRetry,OffloadedReplicaReclamation,RetainedReleaseReceipt,RetirementPublication,SourceRetirementSettlement,ResetRetirement}.tla` | **Retire** as each provider route folds into `settle(&Grant)` (row 17) | Instances |
| `multi/tla/RTDBServingPrefixRetirement*.tla/.cfg` | **Port its mutation set** (`IgnoreDrain`, `IgnoreFence`, `IgnoreRetained`, `IgnoreTrim`) to `RTDB.tla` negative configs, then retire **[Codex]** | Good controls |
| `ordered-index/{CatalogRetirement,ScopeRetirement,ErasureRelease}.tla` | **Move** with the Store adapter (row 16); restate as kernel instances | |
| `hyperltl/CheckpointRecoveryReachable.hltl` | **Retire** (as 00-guarantees §7); RL-8 is a plain invariant | |
| Verus `read_lease` | **Retire** | Lease deleted |
| Verus `catalog_reclamation` (`GC-2-LATEST`, `GC-1-GROUP`) | **Re-link.** `block_is_eligible` becomes the checkpoint-root policy law; the group law is subsumed by member edges plus RL-3. | |
| Verus `trie_retirement_intent`, `reset_retirement`, `replay_floor` | **Keep and re-link** to RL-3, RL-7 | |
| Verus `footprint_grant_order`, `holder_handoff`, `hosted_replay_custody`, `retired_store_range` | **Retire or move** per rows 2, 5, 15, 16 **[Codex for hosted]** | |

---

## 4. Rust shape

### 4.1 The verified kernel

A new crate, **`rust/crates/reclaim`** (`rtdb-reclaim`): `#![no_std]`-compatible, no async, no I/O, no clock.
Both `store` (Multi) and `maintenance`/`storage` (default) depend on it.
It is a separate crate so the Verus area can include its source as `crate::production`, which is the pattern of `maintenance/src/retention.rs` and `verification/verus/catalog_reclamation/laws.rs`.

- `graph.rs`: a dense core over `u32` indices (`status: Vec<Status>`, `edges: Vec<Vec<u32>>`, `roots: Vec<RootSlot>`), so that Verus reasons over `Seq`.
  - `reach` is a worklist with `decreases (n - visited.len())`.
  - `publish`, `retain`, `release`, `grant`, `trim_to`, `expire` and `cap_before` are `&mut self` methods with `ensures` clauses.
- `ledger.rs`: a thin map from `Name` to index plus `Refusal` construction. It is not verified; its refinement is a differential test.
- `grant.rs`: `pub struct Grant` with private fields. Its only constructor is `Ledger::grant`.

### 4.2 The shell (how thin)

| Shell piece | Lines it keeps | Decision content |
| --- | --- | --- |
| `storage::RootGuard` (replaces `HeldView`, `ReadLease`, `READ_LEASE`) | register a root; gate provider admissions on `until`; release on `TaskTracker` drain | none: calls kernel `retain`/`release` |
| `ObjectStore::settle(&Grant)` (replaces ~20 verbs) | exact-identity delete; retry; conclusive absence | none |
| Collector loop (`maintenance/src/gc.rs`; Multi `MultiDatabase::collect`) | list (candidates), build ledger from records, `grant`, append the grant record, `settle` | none |
| Re-base on miss (`query/src/context.rs` `admit_snapshot`; `node/src/node.rs` admission) | on `missing` or `GoneTarget`: observe a fresh head, re-admit at head with cap `t_c` if `NoRemoval`, else refuse with the named cause | `NoRemoval` is a kernel query over recorded history ops |

### 4.3 Verus laws (area `verification/verus/reclaim_kernel/`)

```
LAW RECLAIM-REACH-CLOSED      reach ⊇ targets, closed under edges, every member has a root path
LAW RECLAIM-INV               inv(old) ⇒ inv(new) for each of the seven steps        (RL-1)
LAW RECLAIM-GRANT-UNREACHABLE grant Ok(g) ⇒ old.status[x]=Live ∧ ¬reach(old)[x] ∧ new.status[x]=Gone   (RL-3)
LAW RECLAIM-PUBLISH-FRESH     publish Ok ⇒ old.status[x]=Unborn ∧ ∀e. old.status[e]=Live
LAW RECLAIM-GONE-STABLE       old.status[x]=Gone ⇒ new.status[x]=Gone                 (RL-5)
LAW RECLAIM-RETAIN-CLOSURE    retain Ok ⇒ closure ⊆ Live ∧ from ≥ floor               (RL-4, RL-6)
LAW RECLAIM-TRIM-PREFIX       trim_to Ok(f) ⇒ f ≥ old.floor ∧ ∀root. from ≥ f         (RL-7)
LAW RECLAIM-RECOVERY          every Ok step preserves RecoveryRoot                     (RL-8)
LAW RECLAIM-EXPIRE            expire(lower) releases exactly the roots with until ≤ lower
LAW RECLAIM-CAP               cap_before(e,u) ⇒ ∀root with cut < e. until ≤ u          (RL-13)
```

### 4.4 Verus-to-Lean link

`verification/verus/reclaim_kernel/link.json` maps each `spec fn` to its Lean definition:

| Verus | Lean |
| --- | --- |
| `reach_spec` | `RTDB.Reclaim.Reach` |
| `inv_spec` | `Inv` |
| `step_grant_spec` | `Step.grant` |
| `recovery_root_spec` | `RecoveryRoot` |

A generated check compares the first-order `spec fn` bodies with the Lean source. It reuses the projection pattern 00-guarantees §7 names, `verification/lean/*.py` run in reverse.

**Equivalence obligations:**
1. Dense-index `reach` equals Lean `reachList` on every finite graph (structural, by the link).
2. Differential `#eval`: 4,096 random ledgers with random step sequences, comparing Lean `Step` against Rust results, including refusals. PRG W4's comparison is the template.
3. `Instances/Multi.lean` against `store::Reachability::from_retained`: the same records give the same reach set (a migration oracle while both exist).

---

## 5. Other evidence

### 5.1 Native replays (crate-scoped, deterministic)

| # | Scenario | Must observe | Crate / test |
| --- | --- | --- | --- |
| N1 | Default mode: open a cursor, compact and collect three times, page on | All pages, same rows. **On `79843c049f` this fails** with `missing-object` once the window passes, which is the regression proof. | `maintenance/tests/gc.rs` |
| N2 | A follower reads; the leader grants and deletes a file the follower's catalog names | The follower re-bases, gives identical answers, and reports no error | `query` + `replication` test harness |
| N3 | The collector crashes after the grant record, before settle; a successor takes over | The successor settles the same grant; the name is never published again (publish is refused) | `maintenance` |
| N4 | A zombie writer of a fenced epoch re-uploads a reclaimed name with other bytes | No catalog references it; a reader with a stale edge gets an identity mismatch (typed error), never the bytes | `storage` + `store` |
| N5 | ERASE at `e` with an open view at `c < e` | Same answers until `D`, then `rtdb/erased-under-view`; the key generation is destroyed by `D + R` | `tx` + `crypt` (default) / Multi **[Codex]** |
| N6 | Multi: a hold blocks the trim; checkpoint coverage; release; trim | `rtdb/journal-held` until release, then the trim succeeds and the floor moves | `db` multi tests **[Codex]** |
| N7 | Multi long-lived writer: compact repeatedly in one epoch | Superseded files are reclaimed without an epoch change (fixes F6) | `store`, `db` **[Codex]** |
| N8 | A fork holds parent bytes; collection runs on the parent | Shared names are retained until the child releases | lineage **[Codex]** |

### 5.2 Differential tests

- **Kernel vs Lean** (§4.4, item 2).
- **Kernel vs Multi `Reachability`** on recorded DST histories (§4.4, item 3).
- **Old vs new collector, default mode.** On simulated histories the new collector must never grant a name the reference `Reach` marks live. The old window collector is expected to fail this; the failing cases become N1-style fixtures. The new collector may also grant names the window kept, under an unrelated hold (RL-10).

### 5.3 Negative controls (each mutation must break a named law)

| Mutation | Breaks | Where |
| --- | --- | --- |
| `grant` skips the reach check | RL-3, RL-1 | Lean (counterexample theorem), Verus control, TLC config |
| `publish` accepts an edge to a `gone` name | RL-5 | Lean, Verus |
| `retain` accepts a gone or below-floor target | RL-6 | Lean, Verus |
| `reach` ignores pack/group member edges (Alloy `FirstRemovalIsEnough`) | RL-1 | Lean, Alloy port |
| `release` on a timer without drain or bound (the garbage window) | RL-9 | Lean (`timing_only_cannot…`), TLC `ReaderIO` |
| `trim_to` past a hold, or past the last checkpoint | RL-7, RL-8 | Lean, TLC (`IgnoreTrim`, `IgnoreRetained`) |
| `Staging(e)` released before the fence | RL-11 (orphan of a live writer collected) | Lean, TLC (`IgnoreFence`) |
| Collector uses a listing as negative evidence | RL-1 | TLC |
| Re-base across an ERASE inside `D` | G11.2 via RL-15 | Lean (`rebase_equiv` premise), N5 |
| `Removal(e)` hold omitted | RL-15 | Lean, N5 |
| Grant at a stale ledger version without re-check | RL-12 | TLC |
| Release on drop while a provider read is still in flight (`IgnoreDrain`) | RL-9 | TLC, native `io_region` test |

---

## 6. Implementation steps

Rules:
- AGENTS.md: `cargo test --locked -p <crate> <filter>` only; no `--workspace`; no Gradle; no simulation or property runs unless the owner asks.
- Format only changed files.
- Every step lands with its regression test in the same commit.
- **[Codex]** marks steps inside the `codex/funded-recovery-hosted-integration` lane (`server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement). These are proposals to that lane, not edits for this one.

| # | Step | Files (exclusive ownership) | Acceptance gate | Lane |
| --- | --- | --- | --- | --- |
| 1 | Lean `RTDB.Reclaim` core: `Ledger`, `Reach`, `Safety`, `Journal` (RL-1 … RL-8) | `verification/lean/RTDB/Reclaim/{Ledger,Reach,Safety,Journal}.lean` (new) | `lake build RTDB.Reclaim` with no `sorry` or `axiom` beyond the LK G6 hypothesis; one counterexample theorem per §5.3 row that applies | No |
| 2 | Ports: `Release`, `Policy`, `Liveness` (RL-9 … RL-12, RL-16); Alloy port | `verification/lean/RTDB/Reclaim/{Release,Policy,Liveness}.lean` | Same gate. The old files compile unchanged until step 12. | No |
| 3 | `Rebase` (RL-14, RL-15). **Depends on** `RTDB.Core.Temporal.cap_stable` from the history/temporal boundary and on OD-4(a) and OD-RC1. | `verification/lean/RTDB/Reclaim/Rebase.lean` | Builds; `cap_stable` lists every `Ref` input and proves each one cap-stable, or marks it non-re-basable | No |
| 4 | Rust kernel crate plus Verus area plus link | `rust/crates/reclaim/**` (new); workspace `Cargo.toml` member line; `verification/verus/reclaim_kernel/**` (new) | `cargo test --locked -p rtdb-reclaim`; the Verus area passes via `verification/run.py` for that area only; link check passes; differential `#eval` vs Rust (4,096 cases) | No |
| 5 | Grant capability: add `ObjectStore::settle(&Grant)` and route `maintenance` deletes through it | `storage/src/object_store.rs`, `storage/src/classic_retirement.rs`, `maintenance/src/{gc,retirement_intent}.rs` | `cargo test --locked -p rtdb-storage settle`; `-p rtdb-maintenance gc`; a `grep` gate: no `.delete(` call left in `maintenance/src` | No |
| 6 | Default mode: delete the garbage window; the collector uses kernel roots (head, checkpoint roots under the `blocks_to_keep` policy, leader `RootGuard`s, recorded holds) | `maintenance/src/{gc,retention}.rs`, `index/src/partition.rs` (`TrieCollection`), `storage/src/{io_region,read_lease,lease_decision}.rs` (the last two deleted), `storage/src/local_catalog.rs`, `dev/doc/{gc,block-gc}.allium` (narrative) | N1 fails on the parent commit and passes; `cargo test --locked -p rtdb-maintenance gc`, `-p rtdb-index partition`, `-p rtdb-storage io_region` | No |
| 7 | Default-mode durable roots in `H`: `Hold`/`Unhold` replica records; the trie-removal record becomes the grant | `format` (replica-log proto), `replication` (apply, term publication) | `cargo test --locked -p rtdb-replication hold`; N3 | No |
| 8 | Removal holds: ERASE (and a future floor op) installs `Removal(e)` and `cap_before` | `tx` (erase commit), `maintenance` | N5 (default mode); `-p rtdb-tx erase` | No (default); Multi erasure path **[Codex]** |
| 9 | Re-base on miss, and `basis-retired{cause}` | `query/src/context.rs`, `node/src/node.rs` (admission ~l.705–728), error codes in `types` | N2; `-p rtdb-query rebase` | **[Codex]** for `node` |
| 10 | Multi: build the ledger with the kernel; `Holds`, `StoreReads` and pins become roots; explicit `Staging(e)`; same-epoch collection | `store/src/gc.rs` (border), `db/src/multi/{hold,store_hold,pin,retirement,multi.rs collect}`, `db/src/multi/retirement/decision.rs` | N6, N7; differential vs the old `Reachability` on recorded histories; `-p rtdb-store gc`, `-p rtdb-db multi::hold` | **[Codex]** |
| 11 | Forks as parent `Fork` roots; disposal blocked by holds; hosted provider routes fold into `settle` | lineage, `multi/src/admin.rs`, hosted retirement code | N8 | **[Codex]** |
| 12 | Retire models; rewrite PRG W1/W2 and RR R4 against the kernel; `RTDB.tla` reclamation actions plus TLC liveness (RL-16, G7) and negative configs; retarget `residence_trace.py` | `verification/{tla,alloy,smt,lean}/…` (files listed in §3.4), `verification/PROGRAMME.md`, `verification/redesign/R4-residence-ledger.md` | TLC on the small `RTDB.tla` reclamation config: invariants hold, the liveness property holds under fairness, and every negative config yields a counterexample. `run.py` references no retired file. | Partly **[Codex]** (the `multi/tla` files) |

Order: 1 → 2 → 4 → 5 → 6 → 7 → 8.
Step 3 waits on the temporal boundary; step 9 waits on 3 and on OD-RC1; steps 10–11 go to the Codex lane after 4; step 12 comes last.

---

## 7. Owner decisions

**OD-RC1. Reads are protected logically (re-base) rather than by a per-read physical hold.** This changes the *mechanism* clause of G6.1, which lists "an admitted read" as a physical obligation, and amends DEC-5.
- (a) **Hard roots.** Every admitted read holds a root that every collector can see. Cross-process readers then need a ledger round trip per read, or a durable record.
- (b) **Soft roots with re-base.** Process-local roots for the collector's own process. Elsewhere, a miss re-bases to a newer catalog with cap `t_c` (RL-14), giving identical answers. One `Removal` hold per history-removing op covers earlier views (RL-15). A read escalates to a durable `Hold` on its second miss (for liveness) or when it is not cap-stable (search corpus statistics without fallback, unordered cursor continuation).
- (c) Hard roots in Multi, soft in default mode.

**Recommend (b).** The client observes the same thing (never a missing file, same answers). Stuck readers then retain nothing (a stronger G7). Readers cost no per-read writes (G20.3). Tokens stay redeemable back to the logical floor.
Risk: the breadth of `cap_stable`. Step 3's gate makes that explicit.
Requires OD-4(a).

**OD-RC2. The default-mode ledger is the replica log itself.** This changes SR "No reference authority" (R4's approved design: "a conditional-write object in classic deployments" or a filesystem ledger).
- (a) A conditional-write head object.
- (b) The term-fenced replica log: holds and grants are records, as in Multi.

**Recommend (b).** One ledger shape in both modes, linearized by the same fence that already orders the history. It needs no provider conditional-write capability (R4 handoff note 5), and trie removals are already published there (`gc.allium` l.20).

**OD-RC3. Where A-clock may enter G6.** This amends the proof rule of 00-guarantees §1 ("No safety theorem of G1–G9 … may use it").
- (a) Allowed only to *classify* the refusal of an abandoned holder: `basis-retired` instead of `missing`. Answers stay clock-free because of immutability, `gone_is_terminal` and edge identity.
- (b) No clock at all. Abandoned durable roots are kept until an operator releases them. This is safe, but G7 then fails for crashed holders.
- (c) A clock in the deletion decision itself, as the garbage window does today.

**Recommend (a).** `ReaderReclamationMinimality` proves that (b) cannot be live and (c) cannot be safe.

**OD-RC4. Edges bind content identity, and readers verify it** (a digest, or an immutable provider version). This strengthens A-obj's "a deleted identity is never recreated with different content" from an assumption into a checked fact. Needs a format change to edges or manifests.
**Recommend adopt.** A fenced zombie's late upload (N4) is otherwise undetectable, and SR GC-2 already demands exclusion of "a late publication".

**OD-RC5. Every history-removing operation installs one `Removal` hold, and only clients or operators issue such operations.** Grace is `D` for ERASE and `L` for a floor advance.
This deletes maintenance-initiated history removal: owned-relation retirement in `node/src/table_retirement.rs`, already row 7.
**Recommend adopt.** It is the mechanism behind G6.2 and G11.2.

**OD-RC6. The default retention floor is genesis; it moves only by a recorded floor operation that names its position.** Today XTDB-style readability is bounded by the GC window.
**Recommend adopt.** Under OD-RC1 it costs no storage beyond compacted history, which XTDB keeps anyway.

**OD-RC7. `basis-retired` carries its cause** (`floor(p)`, `lifetime`, `erased(e)`). This extends the G5.4 and G13 refusal contract.
**Recommend adopt.**

**OD-RC8. Multi collects the current writer's superseded files** (an explicit `Staging(e)` root instead of the `epoch < current` rule). It changes no product text, but it changes MW behaviour and Codex-lane code.
**Recommend adopt** (G7 bound). **[Codex]**

**OD-RC9. Operator retention surface: `why(x)` and retained bytes per root.** This adds an observable clause to G7 and feeds G20.4 charges.
**Recommend adopt.**

This draft depends on, but does not re-decide: OD-4 (strict time), OD-6 (logical tokens), OD-7 (holds, not windows), OD-13 (custody out), OD-14 (legal holds as policy), OD-15 (sealed default-mode frames for G12), OD-21 (`R`, `L`, `D` as parameters).

---

## 8. Traceability (old → this boundary)

| Old | New |
| --- | --- |
| SR/FV GC-1, `ProtectedObject`; CAT GC01, GC03, GC05, STORE03, STORE07, CELL13 | RL-1, RL-2, RL-9 |
| SR/FV GC-2, `SafeReclaim`; CAT GC02, GC04 | RL-3, RL-5, `settle` idempotence |
| SR/FV LIVE-2; CAT GC04 (convergence), COMP11 | RL-16 + TLC; RL-10 |
| REC S3; MW T0–T3; LK G6 interface | RL-7, RL-8 (T0 = the ledger's fence; T3 = an adapter hold) |
| PRG W1 | RL-9 + capability typing (`Grant`, `RootGuard`) + OD-RC1 |
| PRG W2 | RL-8, `Checkpoint` and `Fork` roots |
| PRG "Reader lifetime" | OD-7 + OD-RC1/RC3 |
| SR "No reference authority", R4 | Ledger + OD-RC2 |
| SR "Positional names" (R3) | `Name` uniqueness premise of RL-5 |
| CAT GC09, GC10, STORE12 (reclamation half) | RL-13; key generations as names |

---

## 9. Repository facts and conflicts found

- **F1 (G6 violation, default mode)**, confirmed in four places:
  - `maintenance/src/gc.rs` `GarbageConfig` (24 h; "Readers register nothing");
  - `index/src/partition.rs` `TrieCollection` (same words);
  - `storage/src/object_store.rs` `admit_catalog` doc ("a read of a catalog older than that window may find its files gone, as in XTDB");
  - `dev/doc/gc.allium` l.26–29.
- **F2 (dead admission hook).** No store overrides `admit_catalog` to return `Some`. Tests assert `None` (`storage/tests/remote.rs:50`, `storage/tests/local_catalog.rs:111`). So the anchored-catalog branch in `node/src/node.rs` would refuse with `applied_catalog_unretained`.
- **F3 (lease masks misses).** `ReadLease::classify` turns `MissingObject` into `ReadLeaseExpired` after the cutoff, while the same file says collection never waits for a lease. A G6 violation therefore surfaces as a lease expiry.
- **F4 (stale programme text).** PRG "Reader lifetime" says leases (1 h) protect readers. PRG W1 item 4 says leases were removed "when retention switched to XTDB's garbage window". SR increment 4 describes a residence ledger with reader admission that `storage/src/local_catalog.rs` contradicts ("Readers register nothing here … every candidate is released").
- **F5 (stale file references).** R4 and PRG W2 name files absent at `79843c049f`:
  - `multi/src/{store,reference,catalog_readers,recovery_holds,replica_retention,ordered_index_storage}.rs`;
  - `multi/src/archive/retirement.rs`;
  - `node/src/read_currency.rs`.
  R4's "reaper grace … `--grace` check" survives only as `--shutdown-grace` (`multi/src/main.rs:26,105,355`).
- **F6 (Multi G7 gap).** `store/src/gc.rs` `plan_gc` collects only `id.epoch < self.epoch`, so a writer's own superseded files wait for the next epoch. The exception is checkpoints superseded by a certified trim (`plan_store_history_gc`). OD-RC8 addresses this.
- **F7 (clock in Multi trim gate).** `Holds::blocks(through, lower)` judges hold expiry at the writer's lower clock bound (`db/src/multi/hold.rs`). It is conservative and allowed as liveness under OD-RC3.
- **F8 (history removal by maintenance).** `node/src/table_retirement.rs` decides owned-relation retirement from `reclaimable_at() <= present` inside the GC cycle (`TrieCollector::retire_due_tables`). This conflicts with G6.2; deleted with row 7 and OD-RC5.
- **C7 (with 00-guarantees §7).** That section keeps `CollectorTurnover.tla` for bounded exploration; this draft retires it (§3.4). It also keeps `ReclamationAuthority`/`ResidenceComposition`; this draft folds the former and keeps the latter for traces.
- **LK alignment.** LK G6 has no holds, and LK row 26 moves "holds versus grace" to RTDB. That matches this draft: holds are RTDB roots, and trim is a prefix `grant` by the Writer tenure only (LK-T l.144, l.236–237).
