# Boundary 2: the reclamation kernel (reachability-based GC), converged

> **Historical names.** This document predates the EG-W3 cutover.
> `format/src/certified_checkpoint.rs`, `replay_order::admits_checkpoint` and `collect_recovery_file` no longer exist: the block catalog and its checkpoints went in d90bf7cfbc and 8075cc1083, and storage collection is now reachability through `DomainStorage::collect`.
> Passages that name them describe the design as it was planned, not current code; the Verus area `certified_checkpoint` survives over `replication/src/catalog_cut.rs`.

2026-12-02. RTDB snapshot `79843c049f`, read only through `git show`, `git ls-tree`, `git grep` and `git log`.
Nothing was built or run.
`origin/main` is now `4c85434948`, seven commits ahead. Among the files cited here, only `storage/src/object_store.rs` (+4 lines, `ObjectVersionHold`), `dev/doc/ordered-bytes-store.adoc` and `dev/doc/rtdb-multi-writer-driven.md` changed. No conclusion below depends on those changes.

This document converges three drafts:

| Key | Draft | Lens |
| --- | --- | --- |
| **M** | `drafts/2-reclamation-minimal.md` (L1–L11, D1–D18, OD-R1–R9) | minimal kernel |
| **C** | `drafts/2-reclamation-consumer.md` (RL-1–RL-16, OD-RC1–RC9, F1–F8) | what each party observes |
| **P** | `drafts/2-reclamation-proof.md` (R0–R14, L1–L3, OD-R1–R9) | proof first |

Inputs:
- **CG**: `/Users/sachaichbiah/code/rtdb-kernel-design/00-guarantees.md` (G-n, DEC-n, OD-n, §6 rows).
- **LK**: Logkeeper `verification/kernel/00-guarantees.md`, plus `2-takeover.md` for trim authority only.

Abbreviations follow CG:
- **SR**: `dev/doc/structural-redesign.adoc`
- **PRG**: `verification/PROGRAMME.md`
- **MW**: `dev/doc/rtdb-multi-writer-driven.md`
- **R4**: `verification/redesign/R4-residence-ledger.md`

RTDB paths are relative to the repository root. Crate paths drop `rust/crates/`.
Convergence decisions are **DEC-Rn** (§2.0). New owner decisions are **OD-RKn** (§7), numbered so they do not collide with CG's OD-1 … OD-22.

**The answer in one paragraph.**
All three drafts confirm the hypothesis with the same corrections:
- Holds, pins, recovery and checkpoint protection, the residence ledger, deletion grants, provider settlement, pack and group "last member" rules, journal trim (MW T1/T2) and "custody" in the retention sense are all **one relation: reachability from live roots**, decided at one linearization point.
- Two mechanisms are **not** reachability. They are time-based guesses at it:
  - the XTDB garbage window, which is unsound (`maintenance/src/gc.rs:23`: "a read of a catalog older than the window may find its files gone");
  - read leases, which set root lifetime and do not retain anything (`storage/src/read_lease.rs:12`: "Collection never waits for a lease").
  Lean already proves that no timing-only rule is both safe and live (`verification/lean/ReaderReclamationMinimality.lean:17`, `timing_only_cannot_guarantee_safety_and_progress`). Both mechanisms are deleted from safety.
- The relation needs a third law the hypothesis lacked: **a reclaimed name is never referenced again.** This law fails today for content-addressed directory pages (§5.4, finding F3).

The converged kernel has:
- six steps: `create`, `retain`, `release`, `end`, `grant`, `settle`;
- one derived step for erasure: `clip`;
- five pure queries;
- a four-function per-process `RootTable` that protects every read on every node with **no ledger write on the commit or read path**. This answers the regression that motivated commit `4a60e15f8a`.

**No safety law uses a clock.**

---

## 1. Guarantees delivered, and assumptions

### 1.1 Delivered

Owner layer: **engine kernel**. The pure kernel goes in the new crate `reclaim`. The shell is spread over `storage` (ledger adapters, `IoRegion`, `ObjectStore`), `maintenance` (the collector), `replication`/`kafka` (default-mode trim) and the Multi adapter (`store`, `db/src/multi`, Codex lane).

| G | Clause delivered here | How (§3 laws) |
| --- | --- | --- |
| **G6.1** physical | No log position, object or key generation reachable from a live root is deleted or destroyed. A deletion removes exactly the name it grants. A granted name is never referenced again, and with fresh names (OD-RK4) never recreated. A read whose root was ended (`L`, session death, erasure deadline) fails with a **named cause** (`rtdb/basis-retired{cause}` or `rtdb/erased-under-view`), never with a missing object and never at another cut. | RL-1, RL-2, RL-3, RL-5, RL-12 |
| **G6.3** | A trim never removes a position that a recovery root needs. Some complete recovery root always exists. | RL-9 |
| **G7** | Every name unreachable from every live root is granted and settled within `R` after its last root ends. A stuck root retains exactly its own closure. | RL-6, RL-8, RL-16, plus TLC fairness |
| G6.2 (interface) | This kernel reclaims bytes only. It never moves the logical floor. A floor advance or ERASE is an `H` operation owned by `RTDB.Core`/G11, and this kernel only observes its effects on roots (`clip`). | §2.6 |
| G5.4, G5.6 (interface) | Tokens retain nothing physical. A re-admission evaluates at its logical cut on the current representation (OD-RK5). | §2.6 |
| G8.2–8.3 (interface) | Recovery roots keep a checkpoint closure and its suffix. A recovery root over an unknown closure is refused. | RL-9, RL-7 |
| G9, G13 (interface) | A missing object under a **live** root is classified as an engine fault and declared, never as a client refusal. Every reclamation refusal is definite. | RL-12 |
| G11.2, G12 (interface) | The pre-erase cut is held for `D`, then clipped. Key generations are names, so their destruction is `grant`/`settle` (OD-RK6). | RL-14 |
| G15, G19 | One ledger per database incarnation, so no root in `d` reaches a name of `d'`. | §2.5 |
| G16, G22.3 | Forks and explicit (legal) holds are ordinary roots. The engine has no legal-hold concept (CG OD-14). | §2.1 |
| G20.3, G20.4 | An idle database or process writes nothing for reclamation. Retained bytes are attributable per root (`why`, OD-RK12). | §2.4, §2.2 |

### 1.2 Assumptions (CG §1, narrowed)

| Id | Used for | Note |
| --- | --- | --- |
| **A-obj** | Create-once puts; deletion only of an exact name; stale or incomplete listings; one conditional write (the ledger CAS) | A listing only **proposes** candidates. It is never negative evidence: `plan` never grants a name because a listing omitted something (C, P; `store/src/gc.rs:174` "Incomplete inventory defers orphan cleanup"). |
| **A-node** | Crashes, pauses, zombies | A zombie can only read immutable bytes or see `missing` (RL-12). |
| **A-log(mode)** | Durable roots and the trim floor | LK G6: the floor never decreases, and only the current sealed epoch moves it. LK `2-takeover.md` l.144: only the newest Writer tenure may trim. Default mode: the term-fenced replica log. |
| **A-name** (now a law, not an assumption) | Names are never reallocated | Made true by construction by fresh `(producer incarnation, seq)` names (OD-RK4). Multi already has it: `ObjectId { database, kind, epoch, seq, digest }`, `format/src/journal.rs:31`. |
| **A-keys** | Destroying a key generation | G12 interface only |
| **A-clock(ε)** | **Liveness only**: session expiry, `L`, and the time ticks that let history-time `until` pass on an idle database | Stronger than R4, which wanted "an enforced bound … including clock uncertainty". Also stronger than C's OD-RC3(a), which allowed a clock for classification. |
| **A-sync** | G7 | TLC fairness |
| **G1.4** (strict system time, CG OD-4(a)) | RL-10, the exactness of the trie-catalog interval rule | Under ties (CG OD-4(b)), RL-10 holds only with a positional comparison. This is one more reason for OD-4(a). |

### 1.3 Traceability (old → this boundary)

| Old | New |
| --- | --- |
| SR/FV GC-1, `ProtectedObject`; CAT GC01, GC03, GC05, STORE03, STORE05–07, CELL13; Alloy `SurvivingReferences`; Lean `GenerationRetention`, `ReaderRetention` (pin half) | RL-1, RL-3, RL-8 |
| SR/FV GC-2, `SafeReclaim`; "exact provider version" grants; `close_classic_trie_admission`; retirement intents and receipts | `grant` + `settle` + RL-2 + RL-5 + the `Grant` capability type |
| SR/FV LIVE-2; CAT GC04, COMP11 | RL-6, RL-8, RL-16 + TLC `EventuallySettled` |
| SR "custody whenever … incomplete inventory" | RL-7 (unknown edges reach their declared scope) |
| SR "No reference authority", R4 residence ledger, `CatalogAdmissionFloor` | The ledger object (§2.5) + RL-11 |
| REC S3; MW T0–T3; LK G6 consumer side; PRG W2 | RL-9 (T0 = LK G2/term fence; T1 = recovery root; T2 = `Hold` roots on positions; T3 = a Store-adapter `Hold`, CG row 12) |
| PRG W1 exit gate ("every read path holds a lease, hold or registry entry") | A type check: every read holds a `LocalId` or `RootId`, and every delete takes a `Grant` |
| PRG "Reader lifetime"; `garbage_lifetime`; `ReadLease`; `RenewedResidenceHold`; `CollectorTurnover`; `LeaseAdmission` | Deleted; RL-15 records why |
| CAT GC09, GC10, STORE12 (reclamation half) | RL-14 + key generations as names |

---

## 2. The minimal kernel

### 2.0 Convergence decisions

| DEC | Question | M | C | P | Decision and reasoning |
| --- | --- | --- | --- | --- | --- |
| **DEC-R1** | Primitive set | 6: create, retain, release, end, grant, settle | 4 + derived (publish, retain, release, grant; trim_to, expire, cap_before); `grant` sets `gone` directly | 7 + `RootTable` (alloc, retain-from, publish, release, condemn at version, settle, end_producer) | **M's six, plus `clip`, plus P's `RootTable`.** `grant` and `settle` stay separate, as M and P have them. Settled names are what G12.3's disposal evidence and G7's progress measure count, and C's one-step `gone` hides the window between ledger decision and provider delete, which TLC must explore. `end` stays because crashed sessions, expired holds and erasure revoke many roots without their owner (M). P's version argument to `condemn` moves into the adapter: the kernel is a pure function of one state, and RL-13 states the CAS refinement. |
| **DEC-R2** | How readers on other processes are protected | Process floor `f_n` published lazily, plus exact `retain` for long readers | Soft roots: re-base onto a newer catalog on a miss; removal holds | Process `Range lo` root published once per collector cycle | **Process floors (M = P) with escalation to exact `Point` roots after age `τ` (M).** C's re-base is rejected as the read mechanism, for four reasons. (1) It turns `missing-object` into a normal event, so a real loss (G9) can no longer be told apart from GC. (2) It depends on every `Ref` input being cap-stable, and C itself lists exceptions (unordered cursor continuation, corpus statistics). (3) A re-base can be chased by further collection (a liveness hazard). (4) It changes a cursor's physical source mid-stream. Escalation is required for G7's last sentence: a bare `Range lo` keeps every trie created and superseded after `lo`, which is unrelated to the stuck reader (P's design alone breaks G7 locality). |
| **DEC-R3** | Where the ledger lives | One CAS object in the database's storage root, both modes | Default: the replica log; Multi: the Logkeeper stream | Default: CAS object or local flock; Multi: directory record | **Two durable homes, one linearization.** Sessions, grants and settlements live in **one CAS ledger object per database incarnation** in that database's storage root, in both modes (M). Durable roots (`Hold`, `Pin`, `Fork`, recovery checkpoints, the ERASE hold) live in **`H`**, as today. The replica log or Logkeeper stream cannot hold sessions, because followers and cold readers cannot append to it (only the writer tenure can: LK `2-takeover.md` l.144; term fence in default mode). P itself notes "Cold readers cannot append to `H_d`". The directory record (P) would put the directory back on a safety path that CG OD-2 removes, and would share one record across databases against G15. The two homes are linearized together because the collector is the writer tenure (§2.5, RL-13). |
| **DEC-R4** | Name uniqueness | Names encode allocating session; digest in Multi names | Naming epoch + edges bind content digest (OD-RC4) | Fresh `(producer incarnation, seq)`; delete content addressing | **Fresh names (P) whose edges carry the child's digest (C).** Every physical name is `(producer incarnation, seq)`. Every edge stores the child's content digest, and readers verify it (G13). This makes RL-2 true by construction, fixes the page race (F3), and deletes three mechanisms: dedup-on-conflict in `storage/src/cow_pages.rs:37`, `close_classic_trie_admission` (`object_store.rs:375`), and the naming-epoch reset fence. OD-RK4. |
| **DEC-R5** | Names with unknown edges | Global rule: any unknown reachable name blocks all grants | Listing proposes only | An unknown name reaches its whole declared scope | **P's scope rule.** It generalizes M's rule (scope = everything) and keeps locality, so one undecodable manifest blocks only its own scope (its table prefix or its producer's names), not the whole database. |
| **DEC-R6** | Classifying a miss | Ledger lookup | Holder's gate re-checks `until` on a local clock (OD-RC3(a)) | Ledger lookup with bounded `ended` tombstones | **Ledger lookup (M, P).** It is exact and clock-free. C's clocked classification can say `basis-retired` while the root is live, which hides a real loss. |
| **DEC-R7** | Hold expiry (`Hold.until`, `Pin.until`, `StoreHold.expires_at_micros`) | Ended by the ledger on its clock | Allowed as liveness at the writer's clock | A recorded `Unhold` judged at history time | **History time, judged lazily.** A hold with `until = u` ends at the first position whose system time `t ≥ u` (G1.4). That is a pure function of `H`, so every node and auditor computes it identically, with no write (unlike P) and no clock (unlike M and C). On an idle database the writer may append an empty tick for liveness (OD-RK3). |
| **DEC-R8** | Kernel location | New crate `reclaim` | New crate `reclaim` | Module `storage/src/reclaim` | **New crate.** It gives a closed Verus scope, no tokio or `object_store` dependency, and lets `store` and `maintenance` share it. `store` already depends on `storage` (`store/Cargo.toml`), so P's location would work, but the crate keeps the verified code out of a 230-`fn` file's crate. |
| **DEC-R9** | Key generations | `Key` names; `destroy` = grant/settle (OD-R7) | Key generations are named objects with edges from their ciphertext | Leaves keys to the G12 boundary | **Key generations are names (M, C).** G6.1 says no **key** reachable from a live obligation is destroyed. That holds only if keys are in the graph. CG's P7 then folds into P6 (OD-RK6). |
| **DEC-R10** | Erasure | `end` every root below `e` at `D` | `Removal(e)` root plus `cap_before` | Release roots below `e` at `e + D` | **One ordinary `Hold` written by the ERASE batch, plus `clip`.** The ERASE batch records `Hold { target: Point(e−1), until: t_e + D }`. That gives G11.2's pre-erase answers to views and to token re-admissions below `e` until `D`, without a special root kind. At `t_e + D` the collector applies `clip(e, Erased(e))`: every root's cut range is raised to `≥ e`, and `Point` roots below `e` end with cause `Erased(e)`. |
| **DEC-R11** | Tokens | No physical retention (OD-R6) | Logical, via re-base | Below `lo`, retain from a live root, else `basis-retired` | **No physical retention (M, C).** P's rule would let physical collection refuse a token above the logical floor. That violates G5.4, whose only floor refusal is the *retention floor*, and G6.2. Conditional on boundaries 3 and 4 proving cap-stability (OD-RK5). |
| **DEC-R12** | Recovery roots kept (`blocks_to_keep`) | `K`, default 2 | Policy | `K`, default 10 | **`K` recovery roots, owner chooses the default** (OD-RK8). The kernel law needs only `K ≥ 1`. |
| **DEC-R13** | Who collects | Writer (= leader) | Leader-only | Collector with a CAS | **The writer tenure collects**, as today (`dev/doc/gc.allium` "leader-only"; `store/src/gc.rs` "captured by the current writer"). A new tenure first CAS-installs its epoch into the ledger object. Every grant requires the installed epoch to be its own. This closes the turnover race that a bare CAS leaves open: an old writer granting `x` while the new writer appends a `Hold` on `x`. |
| **DEC-R14** | `CollectorTurnover.tla` | Retire | Retire (conflicts with CG §7) | Retire | **Retire**, against CG §7. Its state (`now`, `origins`, `anchor`, `ioUntil`, `Lease`, `Margin`, read at `verification/tla/CollectorTurnover.tla`) models clocked observations across terms. With DEC-R13, turnover is an epoch CAS, which the `RTDB.tla` reclaim fragment covers. CG §7 decided from the file name. |
| **DEC-R15** | TLC home | Separate `Reclaim.tla` refining `RTDB.tla` | Inside `RTDB.tla` | Inside `RTDB.tla` (from `Kernel.tla`) | **A fragment module `RTDBReclaim.tla` instantiated by `RTDB.tla`**, with its own bounded config. This keeps CG's "one composed model" (DEC-15) and still makes the fragment checkable alone. |
| **DEC-R16** | Read leases | Split: retention half deleted, plaintext half moved to erasure | The lease becomes a `RootGuard` I/O gate at `until` | Deleted from reclamation; provider cutoffs to G12 | **Split (M, P).** Retention half deleted. The plaintext-delivery bound (`ReleasePermit`, `PlaintextDelivery.lease`, `storage/src/sealing/delivery.rs`) moves to the erasure boundary as its `D` gate. No reclamation decision reads it. |
| **DEC-R17** | Provider read census (`storage/src/remote_read_drain.rs`) | Delete | — | — | **Delete** (OD-RK10). A racing read of a granted name gets correct immutable bytes or `missing`, and no live root reaches the name (RL-1, RL-12). |
| **DEC-R18** | Must `granted`/`dead` be kept forever? | Monotone sets | `gone` terminal | `condemned`, `gone` | **Kept until settled, then prunable.** `create` admits only children reachable from a live root or freshly allocated by the same producer (P's rule), so a pruned dead name can never be re-referenced. The Lean model keeps the sets monotone, and pruning is a refinement lemma. |

### 2.1 State

There is one kernel state per database incarnation `d`.

```
Inc      := opaque, never reused         -- process incarnation, writer epoch or Multi ObjectId epoch
Name     := Obj  (p : Inc) (seq : Nat)   -- every physical object (tries, blocks, pages, packs, manifests, payloads)
          | Pos  (n : Nat)               -- a journal / replica-log position
          | Cut  (c : Nat)               -- virtual: the catalog at cut c; edges = catalog(c), fixed by H (A-det)
          | Key  (dom : Nat) (gen : Nat) -- a key generation of a key domain
Owner    := Session  Inc                 -- a process: its readers, in-flight I/O and allocations
          | Hold     HoldId              -- from H: Hold/Pin/StoreHold, exporter, legal hold, the ERASE D-window
          | Fork     Incarnation         -- a child database sharing bytes (G16), recorded in the parent
          | Recovery CheckpointId        -- a recovery root G8 promises
          | Head                         -- the current catalog of H
Target   := { names : Finset Name, cuts : Option (lo : Nat × hi : Option Nat), from : Option Nat }
            -- cuts (lo, none) = every Cut c with lo ≤ c ≤ head (grows with head); from p = every Pos n ≥ p
Reason   := Released | Lifetime | SessionExpired | HoldExpired | Erased (e : Nat) | Disposed
RootId   := Explicit Nat | Alloc Name    -- Alloc x: x's implicit allocation root

State := {
  edges   : Name ⇀ Option (Finset (Name × Digest))  -- set once at create; none = unknown (undecodable)
  scope   : Name → Finset Name                      -- declared over-approximation for unknown edges (DEC-R5)
  born    : Finset Name                             -- monotone
  roots   : RootId ⇀ (Owner × Target)
  ended   : Owner ⇀ Reason                          -- monotone; also the classification tombstone
  dropped : Finset Name                             -- allocation roots released (monotone)
  granted : Finset Name                             -- closed to new references (monotone)
  dead    : Finset Name                             -- physically settled (monotone)
  head    : Nat                                     -- H's applied head as the ledger last saw it
  floor   : Nat                                     -- the journal floor (LK G6), monotone
  epoch   : Inc                                     -- installed writer tenure (DEC-R13)
}
```

Positions are chained: `edges (Pos n) = {Pos (n+1)}` up to the head (M's encoding).
A recovery checkpoint manifest `m_c` has an edge to `Pos (c+1)`.
This turns trim, replay holds and the MW trim rule into ordinary reachability (RL-9).

**Derived:**

```
owner(x)      := for Obj p _ : Session p          -- read off the name (fresh names, DEC-R4)
live S        := { r ∈ S.roots | owner r ∉ dom S.ended }
inflight S    := { x ∈ S.born | x ∉ S.dropped ∧ owner x ∉ dom S.ended }
seeds S       := ⋃ { expand S t | (_, t) ∈ live S } ∪ inflight S ∪ {Cut S.head}
reach S       := least R ⊇ seeds S, closed under
                   y ∈ R ∧ S.edges y = some es → children es ⊆ R
                   y ∈ R ∧ S.edges y = none    → S.scope y ⊆ R
grantable S x := x ∈ S.born ∧ x ∉ reach S ∧ x ∉ S.granted
```

`Cut S.head` is always a seed, because the current catalog is the `Head` root. A history-time `until` is folded into `ended` deterministically (DEC-R7).

### 2.2 Primitives (exact signatures)

These are pure, total functions over `State`. A refusal is a typed value, never a panic. The shell (§4.2) performs all I/O.

```rust
// Steps (each returns the new state or a definite refusal)
fn create (s: &State, owner: Inc, x: Name, children: &[(Name, Digest)]) -> Result<State, Refusal>;
    // owner live; x = Obj(owner, seq) ∉ born (else Reused);
    // children ⊆ reach(s) ∪ { y ∈ inflight(s) | owner(y) = owner } (else Retired)
fn retain (s: &State, owner: Owner, id: RootId, target: Target) -> Result<State, Refusal>;
    // owner ∉ ended (else Ended); id fresh; closure(expand target) ∩ granted = ∅ (else Retired{cause});
    // target.from ≥ floor (else BelowFloor); Recovery roots need a known closure (else Unknown, G8.3).
    // Fast path (RL-4): expand target ⊆ reach(s) needs no closure walk.
fn release(s: &State, id: RootId, why: Reason) -> Result<State, Refusal>;
    // idempotent; Alloc x = drop x; refuses only LastRecoveryRoot
fn end    (s: &State, owner: Owner, why: Reason) -> State;
    // idempotent; ends all roots and allocations of owner; records the reason
fn grant  (s: &State, xs: &[Name]) -> (State, Vec<Grant>);
    // grants exactly the grantable subset of xs (positions: only a prefix below trim_bound); floor := max
fn settle (s: &State, g: Grant, outcome: Settled) -> State;
    // Settled = Deleted | ConclusivelyAbsent; moves g.name to dead; repeatable (a late put is re-settled)

// Derived step (erasure, DEC-R10)
fn clip   (s: &State, e: Nat, why: Reason) -> State;
    // every live root: cuts.lo := max(lo, e); a root whose cut range becomes empty ends with `why`

// Queries
fn reach     (s: &State) -> BTreeSet<Name>;
fn plan      (s: &State, candidates: &[Name]) -> Vec<Name>;   // filter grantable; never invents names
fn trim_bound(s: &State) -> Nat;                              // max t with ∀ n ≤ t, Pos n ∉ reach s
fn classify  (s: &State, root: RootId, cut: Nat) -> ReadOutcome;
    // root live and covering cut ⇒ Fault (declared, G9/G13); otherwise Refusal(cause of ended/clip)
fn why       (s: &State, x: &Name) -> Option<(RootId, Vec<Name>)>; // operator surface (OD-RK12)

pub struct Grant { name: Name, digest: Option<Digest> }     // private constructor: only grant() makes one
```

**The per-process `RootTable`** comes from P, with M's escalation. It is in memory, never touches storage, and is verified.

```rust
pub struct RootTable { live: BTreeMap<LocalId, (Cut, Born)>, published_lo: Cut, pending_lo: Option<Cut>,
                       exact: BTreeSet<Cut> }
fn admit     (t: &RootTable, c: Cut, now: Age)   -> Result<(RootTable, LocalId), NeedsExact>; // c ≥ max(published_lo, pending_lo) or c ∈ exact
fn drop_local(t: &RootTable, id: LocalId)        -> RootTable;  // only on I/O drain (TaskTracker closed and empty)
fn propose   (t: &RootTable, head: Cut, τ: Age)  -> Proposal;   // lo' = min over young roots ∪ {head};
                                                                // roots older than τ become exact Point roots
fn adopt     (t: &RootTable, acked: Proposal)    -> RootTable;  // only after the ledger CAS acknowledged it
```

A process publishes one `Session` root with target `cuts (lo, none)` plus its escalated `Point` cuts.
- A fresh read is admitted at the head, which is always `≥ lo`, so it needs no ledger write. The leader's own transaction resolution is such a read. This removes the commit-path cost behind `4a60e15f8a`.
- `lo` moves at most once per collector cycle per process.
- A process that holds no local roots and no allocations publishes nothing and renews nothing (G20.3).

**Why these and no fewer.**
- `create`: "never re-referenced" is a precondition on new **edges**, not on roots.
- `grant`/`settle`: the provider delete is not atomic with the ledger, so new references must be closed durably **before** bytes go (SR GC-2: "in one ordered decision … permanently excludes new references").
- `end`: revokes many roots without the owner's cooperation, and records the cause that the error contract needs.
- `clip`: the only operation that shrinks a live root's range. It is needed by G11.2/G12 alone, so it is a derived step and not a new root kind.

### 2.3 What leases, `L`, sessions and expiry become

- `L` (CG OD-7) is when the shell calls `end`/`release` with `Lifetime` for one reader root, judged on the ledger's clock.
- Session death is `end(Session p, SessionExpired)`. The collector calls it when a session that holds roots fails to renew within its expiry (a parameter).
- Hold expiry is history time (DEC-R7).
- None of these clocks appears in a safety law.
- A process that reads after its session ended gets either the correct immutable bytes or `missing`. `classify` then returns the recorded cause (`rtdb/basis-retired{SessionExpired}`).
- `missing` under a live, covering root is impossible by RL-1 and RL-3 unless A-obj failed. That case is G9's declared loss, reported as `Fault`.
- This keeps `ReadLease::classify`'s useful behaviour (`read_lease.rs`: "a request that overruns its lease reports the expiry rather than the missing object") but re-anchors it on the ledger instead of a local clock.

### 2.4 How each existing mechanism maps

| Existing mechanism (path at `79843c049f`) | Kernel form | Verdict |
| --- | --- | --- |
| Current catalog, replica head | `Head` seed `Cut head` | Fold |
| `CheckpointTries::requires`, `TrieCollection::protected` (`index/src/partition.rs:296`); `blocks_to_keep`; `block_is_eligible` (`maintenance/src/retention.rs`) | `K` `Recovery` roots on checkpoint manifests, with an edge to `Pos (c+1)`. `block_is_eligible` stays as the Verus-verified *policy* choosing which checkpoints are roots. | Fold; **Param** `K` (OD-RK8) |
| `HeldView`, `IoRegion::retaining`/`reading`/`child_holding`, `TaskTracker` drain (`storage/src/io_region.rs`) | `RootTable` `LocalId`; `drop_local` on drain | Merge |
| `admit_catalog`/`admit_writer_catalog` (`storage/src/object_store.rs:346`): every implementation returns `None` or delegates (base, `sealing/mod.rs:586`, `disk_cache/store.rs:97`) | `RootTable::admit` | Delete the hook |
| `ReadLease`, `lease_admits`, `READ_LEASE`, `IoRegion::leased`, `catalog_delivery_lease` (retention half) | `end(Lifetime)` + `classify` | **Delete** (DEC-R16) |
| `ReleasePermit`, `PlaintextDelivery.lease` (`storage/src/sealing/delivery.rs`) | — | **Move** to the erasure boundary as its `D` gate |
| `garbage_lifetime`, `garbage_as_of_through`, `default_garbage_as_of`, `collect_as_of`, `lifetime_micros` (`maintenance/src/gc.rs:19-46,124-153`) | none. The horizon becomes `t(min lo)` over live `Range` roots (RL-10). | **Delete** (CG OD-7, OD-RK1) |
| `TrieCollection::eligible*`, `TrieState::Garbage{as_of}` (`partition.rs:245-280`) | The interval form of `plan` (RL-10). The same comparison stays, with `as_of = t(min lo)`, minus `Point`-covered intervals. | Merge into `plan` |
| Nine per-artefact collectors in `gc.rs`: `collect_table`, `collect_search_seals`, `collect_pending_search`, `collect_search_runs`, `collect_entity_directory_pages`, `collect_term_directory_pages`, `prune_search_tombstones`, block sweep, offloaded payloads | One loop over `plan`. Artefact kinds contribute only **edge decoders**. | Merge |
| `cow_tree::reachable`, `reachable_present`, `retirement_order` (`gc.rs:216-350`) | Edge decoder for directory pages | Fold |
| Group and pack membership (`finished_groups`; Verus `all_held_members_scheduled`) | Member → pack edges | Fold (lemma of RL-1) |
| ~20 `ObjectStore` retention verbs (`admit_catalog`, `admit_writer_catalog`, `catalog_delivery_lease`, `defers_trie_releases`, `releases_receipt_l0`, `advance_catalog_floor`, `release_trie_files`, `close_classic_trie_admission`, `classic_trie_retirement_ready`, `settle_classic_trie`, `releases_exact_search_runs`, `permits_search_release`, `permits_search_tombstone_prune`, `release_search_run`, `supports_directory_page_release`, `release_entity_directory_page(s)`, `queues_offloaded_payload_reclamation`, `reclaim_unreachable_object`, `collect_recovery_file`, `IndexPageLifecycle`, `ObjectVersionHold`) | `ObjectStore` keeps `put`/`get`/`list`, `delete(&Grant)` and one `cas` | **Delete** (a capability replaces policy) |
| `TrieDeletionGrant`, `classic_retirement.rs`, `retirement_intent.rs`, installed receipts, `ClassicVersionRetirement` | The persisted grant; an intent survives only as the shell's retry cursor | Fold |
| `LocalCatalogLedger` (`storage/src/local_catalog.rs`, flock), `CatalogLedger` (`remote_catalog.rs`) | Ledger adapters storing kernel state (the flock or the provider conditional write is the CAS) | Keep as shells |
| `hold_recovery_open`, `IoRegion::reading_recovery` | Startup takes a `Session` root on the recovery checkpoint before opening storage | Merge |
| Multi `Hold{id,from,until}`, `Holds::blocks(through, lower)`, `trim_refusal` (`db/src/multi/hold.rs:59,102`); `Pin` (`format/src/journal.rs`); `StoreHold`, `StoreReads` (`db/src/multi/store_hold.rs`) | `Hold` roots with `from`/`names` targets; `until` in history time; `trim_bound` replaces `blocks` + `trim_refusal`. `StoreReads` become `RootTable` roots. | Fold **[Codex]** |
| Multi `Reachability::{from_retained, validate_publication, plan_gc, plan_store_history_gc}` (`store/src/gc.rs`) | The first instance of `reach`/`create`/`plan`, then a thin adapter building kernel state from journal records | Promote **[border: `store`; callers Codex]** |
| Multi epoch rule `id.epoch < self.epoch` (`store/src/gc.rs:176`) | An RL-7 over-approximation of `inflight`. Replaced by exact allocation roots, so the current writer's superseded files become collectable. | Replace **[Codex]** (OD-RK14) |
| Fork shared bytes (PRG "Forks") | `Fork child` root in the **parent's** ledger | Fold **[Codex: lineage]** |
| Reapers `reap*` (`multi/src/application/maintenance.rs:23-160`); `StoreReads::reap` (`store_hold.rs:107`) | Reclamation parts become the one collector loop. Moves and recoveries stay hosted/Multi operations. `StoreReads::reap` is `drop_local`. | Merge reclamation part **[Codex]** |
| Disposal: "a moved source enters disposal once the destination route commits" (SR increment 4; `multi/src/application/disposal.rs`) | `retain` at the destination, then `end(…, Disposed)` at the source; G7 and key destruction do the rest | Move placement to hosted **[Codex]** |
| Provider read census (`storage/src/remote_read_drain.rs`, `read_drain_decision.rs`) | — | **Delete** (DEC-R17) |
| Hold limits `MAX_DATABASE_HOLDS`, `MAX_READER_HOLDS`, `MAX_HOLD_MICROS` (`store_hold.rs:16-18`) | A full ledger is a definite refusal; limits are G20 budgets | Move **[Codex]** |
| "Custody" as a retention word (SR GC-2, increment 4) | RL-7 (unknown edges reach their scope) | Fold; the word stays only for key domains (CG OD-13) |
| Kafka retention left to the broker for non-erasure topics (`kafka/src/lib.rs:219-283`: the config is checked only `if default_erasure`) | `Pos` names; trim by `DeleteRecords` at `trim_bound` | Change (OD-RK9) |
| Default erasure grant equal to `garbage_lifetime` (`node/src/database.rs:686-691`) | ERASE `Hold` until `t_e + D`, then `clip` | Change **[Codex: node]** (OD-RK6) |
| Owned-relation retirement on a history-time threshold inside the GC cycle (`node/src/table_retirement.rs:38`, `TrieCollector::retire_due_tables`) | none: history leaves only through a client- or operator-issued `H` operation (G6.2) | **Delete** with CG row 7 **[Codex: node]** (OD-RK15) |
| The test `a_reader_of_a_superseded_catalog_never_protects_a_garbage_trie` (`partition.rs:727`) and the "Readers register nothing" doc text (`partition.rs:236`, `gc.rs:23`, `local_catalog.rs:29`, `remote_catalog.rs:18`, `object_store.rs:343`) | — | **Delete**; replaced by the inverse replay (§5) |

### 2.5 Linearization and mode instances

| | Default (Kafka/XTDB-style) | Multi |
| --- | --- | --- |
| Durable roots | Replica-log records: checkpoints; new `Hold`/`Unhold`; the ERASE hold | Journal records `Checkpoint`, `Hold`/`Unhold`, `Pin`/`Unpin`, `Tx{objects}` (`store/src/gc.rs` `from_retained`) |
| Sessions, grants, settlements | Ledger object: `local_catalog.rs` (flock) or `remote_catalog.rs` (conditional write) | Ledger object in the database's storage root (OD-RK2) |
| Collector | Leader (writer tenure) | Writer tenure |
| Grant mirror in `H` | `ArtefactsRemoved`/`TriesDeleted`, so follower catalogs drop the names deterministically, as today (`gc.allium` l.20) | Implicit (fresh epoch names) or an explicit record |
| Trim | `DeleteRecords` at `trim_bound` (OD-RK9) | LK `trim` by the newest tenure, at `trim_bound` |

**The grant protocol** is the only cross-component protocol:
1. **Takeover.** A new tenure CAS-installs `epoch := own` in the ledger object before its first append or grant.
2. **Read.** The collector reads the ledger at version `v` (sessions, epoch) and folds `H` at its own head `h` (durable roots). It holds the writer's publication lock, so no durable root can be appended between the read and the CAS (writer = collector).
3. **Decide.** `plan` → `grant`. The collector commits `cas(v → v+1)` with the new grants and `epoch = own`. A concurrent session CAS (a raised `lo` or an escalation) makes the CAS conflict, and the cycle restarts.
4. **Mirror.** The grant is appended to `H` as a removal record (idempotent; the intent is the retry cursor).
5. **Delete.** The shell calls `ObjectStore::delete(&Grant)` with the exact name and the exact provider version when available.
   The version-ID precondition is checked in `reclaim_kernel`.
6. **Settle.** `cas(settle)`. A crash anywhere repeats from the persisted grant, and a successor re-settles the same grant. These are SR GC-2's "remains valid through retry and owner replacement".

### 2.6 Interfaces to neighbouring boundaries

- **Temporal/representation (boundaries 3, 4).** Token re-admission at cut `c` evaluates on the current catalog with system-time cap `t_c`. This kernel retains nothing for tokens (DEC-R11). That boundary must prove `cap_stable`: `NoRemoval(c, c') → Ref q (Fold H[..c]) = Ref q (cap (t c) (Fold H[..c']))`, using G1.4. Boundary 4 consumes RL-10 for trie lifetimes. Two-compactor duplicate outputs become unreachable orphans that G7 removes, so byte-identical compaction stays a lemma (CG DEC-20).
- **Erasure (G11/G12).** This boundary supplies the ERASE `Hold`, `clip(e, Erased(e))` at `t_e + D`, and `Key` names reclaimed by `grant`/`settle`. The erasure boundary owns:
  - the rewrite that leaves no manifest `≥ e` with an edge to the retired generation;
  - inventory completeness, which is RL-7's `known` premise over its domain;
  - the receipt (G12.3), built from `settle` outcomes.
- **Recovery (G8).** The checkpoint publisher creates `Recovery` roots. G8.2's equality is `RTDB.Recovery`'s. RL-9 is ours.
- **Logkeeper.** LK G6 (floor monotone, newest sealed epoch only) is imported as a hypothesis of RL-9. LK row 26 ("Holds are RTDB records … the journal has no grace") matches: holds are RTDB roots.
- **Not in this kernel:** key supply and key domains (platform, CG OD-13); the choice of *which* logical floor to advance (G6.2, `RTDB.Core`); writer fencing (LK G2, term fence); budgets (G20); legal-hold policy (Bijection, CG OD-14).

---

## 3. Core laws (ready to become Lean theorems)

`Step` is the relation generated by the six steps and `clip`, where a refusal is a stutter. `Reachable S` means `S₀ →* S`.
Physical presence `present : Set Name` is a separate variable driven by A-obj:
- only `delete(&Grant)` removes a name;
- a delayed put may re-add a name of `born`.

| Id | Statement | Theorem name | Sources |
| --- | --- | --- | --- |
| **RL-1** Safety | `Reachable S → reach S ∩ (S.granted ∪ S.dead) = ∅` | `reach_disjoint_granted` | M L1, C RL-1/2, P R1 |
| **RL-2** No resurrection | `Step S S' →` `born`, `ended`, `dropped`, `granted`, `dead` and `floor` are monotone, and `S.edges x = e → S'.edges x = e`. Also: `x ∈ S.granted → Step* S S' → x ∉ reach S' ∧ ∀ y ∈ S'.born \ S.born, x ∉ children (S'.edges y)` | `granted_never_rereferenced` | M L2, C RL-5, P R3 |
| **RL-3** Presence | Under A-obj, `Reachable S → reach S ∩ S.born ⊆ present ∪ {x | edges x = none ∧ x never put}` | `live_roots_present` | M L3, P R1 corollary |
| **RL-4** Admission fast path | `Inv S → expand S t ⊆ reach S → retain … = ok` (no closure walk) | `held_targets_admit` | C RL-4 |
| **RL-5** Exactness | `settle` changes only `g.name ∈ dead`. `grant` changes only `granted` and `floor`. `settle` is idempotent. | `settle_exact`, `grant_frame` | P R4; Lean `ExactRetirementRetry`, `RetirementIdentity` |
| **RL-6** Maximality | `grantable S x ↔ x ∈ born ∧ x ∉ reach S ∧ x ∉ granted`, and any rule granting some `x ∈ reach S` breaks RL-1. So reachability is the weakest safe rule. | `grant_iff_unreachable` | P R5, M L7 (safety half); generalizes `exact_allows_every_floor_deletion` |
| **RL-7** Over-approximation | If `E'` over-approximates the true edges (`E x ⊆ E' x`, and an unknown entry gives `scope x`), then `reach_E ⊆ reach_E'`. Every policy that grants only outside some `R ⊇ reach` is safe, and `plan_exact ⊇ plan_R`. Instances: floor policy, session `Range lo`, the Multi epoch rule, unknown scopes, incomplete listings (`plan S ℓ ⊆ plan S ℓ'` for `ℓ ⊆ ℓ'`). | `overapprox_safe`, `plan_monotone` | M L4/L9, P R10, C RL-10 |
| **RL-8** Locality | `reach S = ⋃_{r ∈ live S} reachFrom S r ∪ closure (inflight S)`. `release r` removes exactly `reachFrom r \ ⋃_{r' ≠ r} reachFrom r'`. A stuck root retains exactly its closure, and after escalation (DEC-R2) a stuck reader's closure is that of its own cut. | `reach_union`, `release_frees_exactly` | M L8, P R11; `exact_can_collect_with_an_unrelated_earlier_hold` |
| **RL-9** Positions and recovery | (a) `closure (Pos p) = {Pos n | p ≤ n ≤ head}`, so interval holds are lossless (M L11). (b) `trim_bound S = t → ∀ n ≤ t, Pos n ∉ reach S`, and `t` is maximal. (c) `RecoveryRoot S := ∃ live Recovery root on m_c with a known closure` is preserved by every step: `release` refuses the last one, and recovery moves by retaining the new root, then releasing the old. (d) Hence `∀ n > c, Pos n ∉ granted` for a live recovery `c`. | `chain_closure`, `trim_bound_safe`, `trim_bound_max`, `recovery_root_kept` | M L5/L11, C RL-7/8, P R7/R8 |
| **RL-10** Interval reach | Let every trie `x` have catalog life `[a_x, r_x)` in cuts, with `x ∈ edges (Cut c) ↔ a_x ≤ c < r_x`. Then `x ∈ reach` via cuts `↔ ∃ live Range lo, r_x > lo ∨ ∃ live Point c, a_x ≤ c < r_x`. With strict system time (G1.4), `r_x ≤ lo ↔ t(r_x) ≤ t(lo)`. So the existing `TrieState::Garbage{as_of} ∧ as_of ≤ t(min lo) ∧ ¬protected ∧ ¬Point-covered` is exactly unreachability. | `interval_reach_iff`, `garbage_as_of_exact` | P R6 |
| **RL-11** Process cover | If every local root `c` of process `p` satisfies `c ≥ published_lo p ∨ c ∈ exact p`, then adding the local roots to the ledger leaves `reach` unchanged. `admit` keeps the premise. `propose` returns `lo' ≤` every young live root. `adopt` raises `lo` only to an acknowledged proposal. | `process_cover`, `admit_sound`, `propose_sound` | P R12; restates Lean `CatalogAdmissionFloor` |
| **RL-12** Exact clock-free classification | In the refinement with `present`: `missing x ∧ x ∈ expand(root) ∧ root live ∧ covers c → A-obj violated` (`classify = Fault`). Otherwise `classify S r c = Refusal (cause)` where `cause = S.ended (owner r)` or the `clip` reason. **No `Clock` type occurs in `RTDB.Reclaim.Safety` or `Classify`.** | `missing_implies_ended`, `classify_exact` | M L6, P R9 |
| **RL-13** Linearization | (a) A grant computed on ledger version `v` and head `h`, committed by CAS only at `v`, with `epoch = own` and no durable root appended after `h` (writer lock), equals a grant on the commit state. (b) After a tenure installs its epoch, no CAS of an older tenure succeeds. | `cas_snapshot_valid`, `epoch_fences_grants` | P R13, C RL-12, DEC-R13 |
| **RL-14** Erasure clip | After `clip S e why`, no live root reaches `Cut c` for `c < e`. Any name reachable only through such cuts, including a retired `Key` generation whose successors have no edge to it, becomes grantable. Every later `classify` for a cut `< e` returns `why`. | `clip_unreaches_below`, `clip_classifies` | C RL-13, M §2.6 |
| **RL-15** Timing is insufficient | Port unchanged: with unbounded I/O durations, no clock-only rule is both safe and eventually reclaiming. This is the formal reason the garbage window and the lease-as-retention are deletions, not alternatives. | `timing_only_cannot_guarantee_safety_and_progress` | M L10, P R14, C RL-9 |
| **RL-16** Enabledness and variant (G7) | (a) `grantable S x → ∃ S', grant S [x] = (S', [g])`. (b) `x ∈ granted \ dead → settle` is enabled once the provider succeeds or reports conclusive absence. (c) The measure `|unreachable ∩ born \ dead|` strictly decreases on `settle`. (d) `end`/`release` of the last root that reaches `x` makes `x` grantable. TLC adds weak fairness on `grant`, `settle`, session expiry and hold expiry, and checks `EventuallySettled`: `□(x ∉ reach) ⇒ ◇(x ∈ dead ∧ x ∉ present)`. | `grant_enabled`, `settle_enabled`, `variant_decreases` | M L7, C RL-16, P L1–L3 |
| RL-17 Multi refinement | Multi `Reachability::from_retained` over journal records equals `reach` of the kernel state folded from the same records. The epoch rule is an RL-7 over-approximation of `inflight`. Exact allocation roots collect a strict superset of it (C's `Staging(e)` is the special case where the producer is the writer epoch). | `multi_refines`, `epoch_rule_overapprox` | C RL-11, M D11 |

Dropped: C's RL-14 `rebase_equiv` and RL-15 `removal_hold_covers_views`. Re-basing is not the read mechanism (DEC-R2). Cap-stability is boundary 3's lemma. The ERASE window is an ordinary `Hold`, covered by RL-1.

### 3.1 Lean module structure (inside CG §7's single `RTDB` Lake package)

```
RTDB/Reclaim/Name.lean        Inc, Name (Obj/Pos/Cut/Key), owner-of-name, freshness injectivity
RTDB/Reclaim/Graph.lean       edges with unknown+scope, Reach as an inductive closure, reachFrom,
                              closure_mono, reach_union (RL-8), overapprox_safe (RL-7), chain_closure (RL-9a)
RTDB/Reclaim/State.lean       State, Owner, Target, expand, live, inflight, seeds, reach, grantable, Inv
RTDB/Reclaim/Step.lean        create/retain/release/end/grant/settle/clip as total `def`s returning
                              `Except Refusal State`; the Step relation; step_fn_sound (each def refines Step)
RTDB/Reclaim/Safety.lean      RL-1, RL-2, RL-3, RL-4, RL-5, RL-6
RTDB/Reclaim/Log.lean         RL-9; imports RTDB.Log (LK G6 as a structure field)
RTDB/Reclaim/Interval.lean    RL-10; imports RTDB.Core.History (strict time, G1.4)
RTDB/Reclaim/Process.lean     RootTable, admit/propose/adopt, RL-11
RTDB/Reclaim/Classify.lean    present-refinement, RL-12, RL-14; exports reasons to RTDB.Core.Temporal (G11.2)
RTDB/Reclaim/Concurrency.lean RL-13 (two-state CAS refinement, epoch fence)
RTDB/Reclaim/Policy.lean      floor, range, epoch and generation-mark instances of RL-7
RTDB/Reclaim/Minimality.lean  RL-15 (port of ReaderReclamationMinimality)
RTDB/Reclaim/Liveness.lean    RL-16 (enabledness and variant; fairness lives in TLC)
RTDB/Reclaim/Refines/Default.lean  catalog edges (tries, table blocks, pages, search runs, oversized payloads, packs)
RTDB/Reclaim/Refines/Multi.lean    RL-17 against store::Reachability's record fold
RTDB/Reclaim/Exec.lean        decidable Finset versions of every def, for #eval and the Verus projection
RTDB/Reclaim/Controls.lean    one `theorem … : ¬ …` counterexample per §5.3 mutation
```

Imports: only `RTDB.Core.History` (cut, position, system time) and the `RTDB.Log` interface.
`RTDB.Recovery` imports RL-9. `RTDB.Erase` imports RL-14 and `Key` names.
Each theorem is stated over the relation and, through `step_fn_sound`, over the executable `def`s (P), so Verus and `#eval` have one concrete target.

### 3.2 Existing models: keep, port, retire

| Model (at `79843c049f`) | Verdict | Reason |
| --- | --- | --- |
| Lean `GenerationRetention.lean` | **Port** to `Step`/`Safety`, then retire the file | It is already the kernel (`entitled`, `authorize`, `step_preserves_entitlement`), but its `stage` lets a deleted object return (l.45, l.102), so it lacks RL-2. |
| Lean `ResidenceReaderRetention.lean` | **Port** to `Policy` | `floor_preserves_dependencies` (l.21) and `exact_allows_every_floor_deletion` (l.39) are RL-7. `exact_can_collect_with_an_unrelated_earlier_hold` (l.46) is RL-8. |
| Lean `ReaderReclamationMinimality.lean` | **Port** unchanged to `Minimality` (RL-15) | — |
| Lean `ReaderRetention.lean` | **Split**: pin half into `Safety`; **retire** `leaseAdmits` | Leases deleted |
| Lean `CatalogAdmissionFloor.lean` | **Restate** as RL-11, then retire | The floor is derived |
| Lean `RetirementCertificate`, `ExactRetirementRetry`, `RetirementIdentity` | **Restate** as RL-5/RL-13, then retire | Settle idempotence and exact identity |
| Lean `CheckpointMetadataRetention`, `RepairAnchorRetention`, `ReplicaTrimAdmission`, `ReplicaHoldClose` | **Restate** as RL-9 instances in `Refines`, then retire | One law per artefact kind today |
| Lean `HostedTrieRelease`, `RecoveryCustodyHandoff`, `RepairArchiveCustody` | **Retire** with their mechanisms (CG rows 4, 17) | **[Codex]** for hosted and archive |
| Lean `ReadCurrencyAnchor.lean` | **Retire** (PRG calls it historical; CG §7) | — |
| `ordered-index/Reachability.lean` | **Port** `retained_references_survive_sweep` and `stale_mark_preserves_current` into `Policy` (the generation-mark instance of RL-7) | Same law, page graph |
| multi Lean `CheckpointTrim`, `RetainedJournal` | **Port** consumer-side trim facts to `Log`; discard what LK owns (CG §7) | **[Codex]** files |
| Alloy `Reclamation.als` | **Port** to `Graph`/`Safety` (`SurvivingReferences` = RL-1 + RL-8; `FirstRemovalIsEnough` becomes control `first_removal`), then retire Alloy | CG §7 |
| HyperLTL `CheckpointRecoveryReachable.hltl` | **Retire** | RL-9 is a set statement |
| SMT `residence-clock-margin.smt2` | **Delete** | No clock in safety (CG §7 agrees) |
| TLA `Kernel.tla` | **Keep**, as the seed of `RTDB.tla` (CG DEC-15). Its `Pin`/`Release`/`Collect` actions and its `collect_pinned` mutation (l.117–139) become the reclaim fragment's base. | All three drafts and CG |
| TLA `ReclamationAuthority`, `ResidenceComposition`, `ResidenceCompositionReplay`, `ResidenceRetirement`, `TrieGcRetry`, `RecoveryCollection`, `OrderedReaderRelease` | **Fold** into `RTDBReclaim.tla` (DEC-R15). `TrieGcRetry`'s successor retry becomes the epoch-fenced CAS retry. | Shell interleavings |
| `verification/residence_trace.py`, `traces/residence-*.json` | **Keep**; retarget to `RTDB.tla` trace validation (CG §7 rule for shells) | — |
| TLA `ReaderIO` | **Port** modes `pin`, `release_during_io` and `forget_pin_on_failover` as `RTDBReclaim` negative configs; **retire** the deadline/skew modes and the file | Only the drain discipline survives |
| TLA `ResidenceReaderRetention` | **Retire** after the Lean port; its mutations `ignore_holds`, `ignore_drain`, `admit_stale` and `trust_late_release` become Lean controls | Lean twin exists |
| TLA `CollectorTurnover`, `LeaseAdmission`, `RenewedResidenceHold`, `WriterClockLease` (retention use) | **Retire**; keep their mutation names as controls | DEC-R14 |
| TLA `HostedTrieReclamation`, `HostedTrieRelease`, `HostedExactRetirement`, `HostedPackRetirement`, `HostedPathRelease`, `HostedReplayPackRetirement`, `LocalReplayPackRetirement`, `TerminalReplayPackRetirement`, `TerminalRetirementAdmission`, `UnversionedRetirement`, `ExactRetirementRetry`, `OffloadedReplicaReclamation`, `RetainedReleaseReceipt`, `RetirementPublication`, `SourceRetirementSettlement`, `ResetRetirement`, `FragmentResidence`, `ReplicaHoldLifecycle`, `ReplicaTrimAdmission`, `ReplicaTrimArchive`, `ArchiveCustodyTransitions`, `RepairArchiveCustody` | **Retire** as each provider route folds into `settle(&Grant)` (CG row 17). Invariants such as `HeldFilesSurvive` or `ActiveHoldCovered` are RL-1/RL-9 instances. | **[Codex]** for hosted and archive |
| TLA `ErasureCustody`, `S3KeyCustody`, `RecoveryCustodyHandoff` | **Move** to `RTDB.Erase` (CG §7) | G12 boundary |
| multi TLA `RTDBServingPrefixRetirement*` | **Port** the mutation set (`IgnoreDrain`, `IgnoreFence`, `IgnoreRetained`, `IgnoreTrim`, `SharedPrefix`) as `RTDBReclaim` negative configs, then retire | **[Codex]** |
| multi TLA `RTDBCatalogReaderBatch*`, `RTDBRecoveryEarlyTrim`, `RTDBJournalReplacementUnpublishedTrim` | **Retire** after reusing their negative configs | **[Codex]** |
| `ordered-index/{CatalogRetirement,ScopeRetirement,ErasureRelease}.tla` | **Move** with the Store adapter (CG row 16), restated as kernel instances | — |
| Verus `catalog_reclamation` | **Keep and re-link.** `block_is_eligible` and controls `collect_latest*` express the recovery-root policy (`K ≥ 1`, the latest stays). `ignore_last_bucket` is the member-edge instance of RL-1. | — |
| Verus `read_lease` | **Retire** | DEC-R16 |
| Verus `replay_closure` | **Keep and re-link** to RL-9: it is the recovery root's edge decoder (`baseKeys`, `tailKeys`) | — |
| Verus `s3_object_version` | **Merged** into `reclaim_kernel` with the exact-version precondition and all four controls | `provider_version`, `provider_laws` |
| Verus `trie_removal_receipt`, `trie_retirement_intent`, `reset_retirement`, `replay_floor` | **Re-link** to RL-5/RL-9 while their code survives as the shell retry cursor; **merge** into `reclaim_kernel` when it is deleted | — |
| Verus `footprint_grant_order`, `holder_handoff`, `hosted_replay_custody`, `replicated_terminal_disposal`, `root_store_tombstone`, `retired_store_range`, `retained_*` | **Retire or move** with their mechanisms (CG §7) | **[Codex]** for hosted, replay, Store |

---

## 4. Rust shape

### 4.1 The verified kernel: new crate `rust/crates/reclaim` (`rtdb-reclaim`)

It has no I/O, no async and no clock, and depends on `std` only. It is outside the Codex lane.

```
src/name.rs      Inc, Name, Owner, RootId, Target, Reason, Refusal, Digest
src/state.rs     State (BTreeMap/BTreeSet; Pos ranges stored as intervals, RL-9a); fn apply(State, Op) -> Result<State, Refusal>
src/closure.rs   fn close(&State, &EdgeMap) -> Closure   // worklist, decreases |unvisited|; missing entry ⇒ scope
                 fn interval_live(life: (Cut, Cut), ranges: &[Cut], points: &[Cut]) -> bool   // RL-10
src/plan.rs      plan, trim_bound, classify, why
src/roots.rs     RootTable: admit, drop_local, propose, adopt
src/grant.rs     pub struct Grant (private fields; only grant() constructs it); TrimGrant
pub enum Op { Create{..}, Retain{..}, Release{..}, End{..}, Grant{..}, Settle{..}, Clip{..} }
pub trait Edges { fn edges(&self, x: &Name) -> Option<Vec<(Name, Digest)>>; fn scope(&self, x: &Name) -> Vec<Name>; }
```

`Edges` implementations are pure decoders of immutable bytes and records:
- `index` trie catalog and table blocks (the `Cut c` edges);
- `format::cow_tree` pages;
- search manifests;
- `store::Manifest` (`recovery_base`, `sql.{state,runs}`, `files`);
- `replay_closure`'s `baseKeys`/`tailKeys`;
- pack membership;
- object → key generation.

A failed decode returns `None`, which is conservative by RL-7.

### 4.2 The shell (thin, async, unverified, trace-validated)

| Shell piece | Replaces | Decision content |
| --- | --- | --- |
| `storage` ledger adapters: `Ledger::read() -> (Version, State)`, `cas(Version, State) -> Ok \| Conflict` over the provider conditional write (`remote_catalog.rs`), the flock (`local_catalog.rs`) or memory | `CatalogLedger`, `LocalCatalogLedger` semantics | none |
| `storage::IoRegion`: `HeldView` carries a `LocalId`; `drop_local` runs when the `TaskTracker` is closed and empty | `HeldView` + `ReadLease` + `READ_LEASE` | none |
| `ObjectStore`: `put`, `get`, `list`, `delete(&Grant)`, `cas` | ~20 retention verbs | none |
| `maintenance` collector: one loop per database, run by the writer tenure; signal-driven as today (block adoption, term entry; `gc.allium`) plus a periodic orphan sweep over `list` | Nine collectors, `GarbageConfig` horizon | none: it calls `plan`, `grant`, the `H` mirror, `delete`, `settle` |
| Session lifecycle (`node`): register the session; `propose`/`adopt` once per collector cycle; renew only while holding roots; `end(SessionExpired)` for silent sessions; `L` timer | `hold_catalog*` (deleted in `4a60e15f8a`), membership-coupled custody | none **[Codex: `node`]** |
| Multi adapter (`store/src/gc.rs` → `reclaim`): build kernel state from journal records; holds and pins as roots; LK `trim` with a `TrimGrant` | `Reachability`, `Holds::blocks`, `trim_refusal` | none **[Codex]** |

Shell obligations, each checked by trace validation against `RTDB.tla` (CG §7):
1. Every ledger CAS emits one event.
2. `delete` is called only with a `Grant` from a committed CAS.
3. An `EdgeMap` entry is decoded from the object's own immutable bytes.
4. A grant is computed under the writer lock at the head it names.
5. `drop_local` is called only after drain.

### 4.3 Verus laws (`verification/verus/reclaim_kernel/`)

`area.json` includes `rust/crates/reclaim/src` as `crate::production`, the pattern of `catalog_reclamation`. Each `laws.rs` function header names its Lean theorem (`// LEAN RTDB.Reclaim.Safety.reach_disjoint_granted`).

| Law | Function | `ensures` | Lean |
| --- | --- | --- | --- |
| RECLAIM-CLOSE | `close` | `result@ ⊇ reach_spec(s@, edges@)`; `decreases` unvisited | `Graph.Reach`, RL-7 |
| RECLAIM-INV | `apply` | `inv(s@) ⇒ inv(out@)`, where `inv` = RL-1 ∧ RL-2 frame ∧ `RecoveryRoot` | `Safety.step_preserves_inv`, `Log.recovery_root_kept` |
| RECLAIM-CREATE | `apply(Create)` | `ok ⇒ x ∉ old.born ∧ children ⊆ reach ∪ own_inflight` | RL-2 |
| RECLAIM-RETAIN | `apply(Retain)` | `ok ⇒ closure ∩ granted = ∅ ∧ from ≥ floor`; owner ended ⇒ `Err(Ended)` | RL-2, RL-4 |
| RECLAIM-GRANT | `apply(Grant)` | every granted name was `grantable_spec(old)`; exactly that subset | RL-1, RL-6 |
| RECLAIM-SETTLE | `apply(Settle)` | requires a `Grant`; only `g.name` moves to `dead` | RL-5 |
| RECLAIM-CLIP | `apply(Clip)` | no live root covers a cut `< e` afterwards | RL-14 |
| RECLAIM-TRIM | `trim_bound` | `∀ n ≤ out, ¬reach(Pos n)` and maximal | RL-9 |
| RECLAIM-INTERVAL | `interval_live` | `== ∃ root covering life` | RL-10 |
| RECLAIM-LO | `admit`, `propose`, `adopt` | `admit ok ⇒ c ≥ max(published, pending) ∨ c ∈ exact`; `propose.lo ≤` every young live root; `adopt` only to an acknowledged proposal | RL-11 |
| RECLAIM-CLASSIFY | `classify` | live and covering ⇒ `Fault`; otherwise `== cause(s@)` | RL-12 |
| GC-1-GROUP, latest-block laws | existing `catalog_reclamation` | unchanged | RL-1 member-edge instance; recovery policy |
| `replay_closure` | existing | unchanged | RL-9 edges |

### 4.4 Verus-to-Lean link

1. **Structural.** `verification/lean/reclaim_projection.py` (new) reads `RTDB/Reclaim/Exec.lean` and emits `verification/verus/reclaim_kernel/spec_gen.rs`, and CI fails on drift. This is the `verification/lean/*.py` projection pattern run in the other direction (CG §7).
2. **Mapping.**

   | Lean | Verus `spec fn` |
   | --- | --- |
   | `State` (Finmap) | `StateSpec` (`Map`/`Set`) |
   | `Reach` | `reach_spec` (bounded by `born` size) |
   | `grantable` | `grantable_spec` |
   | `Step.*` | `step_*_spec` |
   | `RecoveryRoot` | `recovery_root_spec` |
   | `RootTable.admit` | `admit_spec` |
   | `intervalLive` | `interval_live_spec` |
   | `trimBound` | `trim_bound_spec` |

3. **Differential.** Lean `#eval` of `Exec` against Rust `reclaim::apply` on 4,096 seeded op sequences. The states must be equal after every step, including refusals (PRG W4's template).
4. **Migration oracle.** `Refines/Multi.lean` against `store::Reachability::from_retained` on recorded Multi DST histories.

---

## 5. Other evidence

### 5.1 Native replays

All replays are crate-scoped (`cargo test --locked -p <crate> <filter>`).

| # | Scenario | Must observe | Crate | Lane |
| --- | --- | --- | --- | --- |
| N1 | Default mode, local and memory stores: open a cursor at `c`; run 10,000 commits, three compactions and three collector cycles; keep paging; then release | Every page, same rows. After release, the next cycle deletes the tries. **Fails on `79843c049f`** by design (`gc.rs:23`). It replaces `partition.rs:727`. | `maintenance` | No |
| N2 | A follower reads at its applied cut while the leader collects | The follower's `Range lo` keeps its files; no error | `maintenance` + `replication` | No |
| N3 | A paused process passes its session expiry; `end(SessionExpired)` commits; the process reads again | `rtdb/basis-retired{SessionExpired}`, never `rtdb.storage/missing-object` | `storage` | No |
| N4 | A reader stuck past `τ` | Escalates to `Point c`. Tries created and superseded after `c` are collected (RL-8). | `maintenance` | No |
| N5 | A build writes a page whose digest equals a page of a retired directory root while the collector runs | **Expected to fail on `79843c049f`** (F3, found by reading, not reproduced). Under fresh names the page has its own name. | `storage` + `maintenance` | No |
| N6 | The collector crashes between the grant CAS and settle; a successor takes over | The successor installs its epoch, the old CAS is refused, and the same grant is settled. Publish refuses the granted name. | `maintenance` | No |
| N7 | A late put of a settled name | The orphan sweep re-settles it (G7) | `maintenance` | No |
| N8 | Exact token below `lo`, re-admitted | Same answers on the current catalog with cap `t_c` (needs boundary 3's `cap_stable`) | `query` | No |
| N9 | ERASE at `e` with an open view at `c < e` | Same answers until `D`; then `rtdb/erased-under-view`; key generation settled by `D + R` | `tx` + `crypt` (default) | Multi path **[Codex]** |
| N10 | Kafka replica topic with `retention.ms=604800000` | Refused at open (OD-RK9) | `kafka` (config unit test, no broker) | No |
| N11 | Multi: a hold blocks trim; release; trim at `trim_bound` (the existing `random_holds_and_trims_never_remove_a_held_position`, `hold.rs:225`, retargeted) | `rtdb/journal-held`, then the floor moves | `db` | **[Codex]** |
| N12 | Multi: a long-lived writer compacts repeatedly in one epoch | Superseded same-epoch files are reclaimed without an epoch change (OD-RK14) | `store`, `db` | **[Codex]** |
| N13 | A fork holds parent bytes | Shared names survive until the child releases | lineage | **[Codex]** |

### 5.2 Differential tests

- Lean `Exec` against Rust `reclaim` (§4.4.3).
- `close` against a naive fixpoint. `interval_live` against a brute-force manifest walk over generated trie catalogs (RL-10).
- **New `plan` against the current collectors** on recorded default-mode catalogs. Two reports are expected:
  - names the window deleted while reachable: non-empty, which is the G6 bug;
  - names the window kept that `plan` grants: the G7 gain.
- `store::Reachability::plan_gc` against `reclaim::plan` on Multi journals **[Codex]**. They must be equal, or `reclaim` may be a superset only by exact same-epoch garbage.

### 5.3 Negative controls

Each control is a Verus `area.json` mutation, a Lean `Controls.lean` counterexample, or a TLC `RTDBReclaim` config, and must fail the named law.

| Control | Mutation | Must fail |
| --- | --- | --- |
| `garbage_window` | horizon `:= latest − lifetime` instead of `t(min lo)` | RL-1 (TLC, N1) |
| `grant_skips_reach` | `grant` ignores `reach` | RECLAIM-GRANT, RL-1 |
| `create_reuses` / `dedup_put` | `create` accepts an existing name or a granted child | RECLAIM-CREATE, RL-2 (N5) |
| `retain_granted` | `retain` skips the closure check | RECLAIM-RETAIN |
| `settle_without_grant` | `delete` callable with a bare key | compile-fail test |
| `ignore_edge_kind` (×4) | the closure drops pack members, `recovery_base`, page children, or the `Pos` chain (`ignore_last_bucket` analogue) | RL-1 |
| `unknown_as_empty` | unknown edges treated as `∅` | RL-7 |
| `first_removal` | Alloy `FirstRemovalIsEnough` | RL-1 (shared member) |
| `admit_stale` | `admit` accepts `c < published_lo` | RECLAIM-LO, RL-11 |
| `raise_lo_past_live` | `propose` returns `head` | RECLAIM-LO |
| `release_during_io` / `ignore_drain` | `drop_local` at handle close while I/O is admitted | RL-11 (TLC) |
| `forget_pin_on_failover` | the successor ignores a predecessor's session roots | RL-1 |
| `ignore_holds` | `Hold` roots omitted from seeds | RL-1, RL-9 |
| `trust_late_release` | grant a name whose release postdates the snapshot | RL-13 |
| `stale_snapshot` / blind CAS | grant CAS without version | RL-13 (N6) |
| `no_epoch_fence` | the successor does not install its epoch | RL-13 under turnover |
| `orphan_live_producer` | listed names of a live producer become candidates | RL-1 |
| `listing_as_negative` | a name absent from a listing is treated as reachable-free | RL-7 |
| `trim_past_checkpoint` / `IgnoreTrim` / `IgnoreRetained` | `trim_bound` ignores recovery or hold roots | RECLAIM-TRIM, RL-9 |
| `release_last_recovery` | `release` allowed on the last recovery root | RL-9 |
| `tie_time` | equal system times allowed in RL-10's comparison | `garbage_as_of_exact` |
| `classify_by_clock` | `classify` returns `basis-retired` for a live root | RECLAIM-CLASSIFY |
| `end_forgets_inflight` | `end` keeps the ended session's allocations live | RL-16 (orphans never reclaimed; TLC liveness) |
| `clip_skips_points` | `clip` leaves `Point` roots below `e` | RL-14 |
| existing `collect_latest*`, `ignore_last_bucket*` | as in `catalog_reclamation/area.json` | unchanged |

### 5.4 Repository findings (all at `79843c049f`)

- **F1. Default mode violates G6.1 by design.**
  - Code: `maintenance/src/gc.rs:23` and the comment at the collection site (l.193–195); `index/src/partition.rs:236`; `storage/src/local_catalog.rs:29`; `storage/src/remote_catalog.rs:18`; `storage/src/object_store.rs:343-345`. A test asserts the violation: `partition.rs:727`.
  - The record conflicts in three ways:
    - Commit `4a60e15f8a` (2026-11-26): "The owner chose XTDB's retention model … a query older than that window may fail as an XTDB query would".
    - SR "No reference authority" lists `garbage_lifetime` as **Deleted**.
    - PRG l.31: "Readers are protected by renewable holds on the residence ledger (R4). Until R4 lands, bounded monotonic leases (default 1 h …)".
  - CG OD-7 recommends deleting the window, and OD-RK1 confirms it.
- **F2. No store registers readers.** Every `admit_catalog` at the pin returns `None` or delegates (`object_store.rs:346`, `sealing/mod.rs:586`, `disk_cache/store.rs:97`; `cache.rs:331`: "Nothing is registered for a store that grants none"). The doc's "hosted journal's protected snapshot" has no implementation.
- **F3. Page resurrection race.**
  - `storage/src/cow_pages.rs:37` treats `ConflictingObject` with equal bytes as a successful put.
  - `collect_entity_directory_pages` (`gc.rs:216-282`) computes `reachable` only from held, checkpoint and not-yet-eligible retired roots.
  - So a page that an unpublished build has just "written" by dedup can be released with an eligible retired root. Found by reading (P); confirmed against the code; not reproduced (N5).
- **F4. The Multi trim gate uses a clock.** `Holds::blocks(through, lower)` judges `until` "at the writer's lower clock bound" (`db/src/multi/hold.rs:57-63`). DEC-R7 moves this to history time.
- **F5. Multi G7 gap.** `plan_gc` collects only `id.epoch < self.epoch` (`store/src/gc.rs:176`), so a long-lived writer's own superseded files wait for an epoch change.
- **F6. Kafka retention is unchecked** outside erasure topics. `ERASURE_TOPIC_CONFIG` (`kafka/src/lib.rs:219-223`) is enforced only `if default_erasure` (l.238, l.262-274). So G6.3 in default mode rests on unverified broker configuration.
- **F7. The erasure window is tied to `garbage_lifetime`.** `node/src/database.rs:686-691` ("Default erasure keeps the prior generation readable for the garbage window") conflicts with CG G11's single `D` (OD-16).
- **F8. Maintenance-initiated history removal.** `node/src/table_retirement.rs:38` retires owned relations when `reclaimable_at() <= present`, inside the GC cycle. This conflicts with G6.2. It sits on the owned surface that CG row 7 deletes.
- **F9. Stale references.** R4 "What R4 deletes" names `node/src/read_currency.rs`, which is absent at the pin. PRG W1 still gates on leases, which `read_lease.rs` itself says do not retain.
- **F10. CG §7 keeps `CollectorTurnover.tla`.** Its content is clocked lease observation (DEC-R14). CG §7 also keeps `ReclamationAuthority`/`ResidenceComposition` for bounded exploration; this boundary folds them into `RTDBReclaim.tla` (DEC-R15).
- **F11. `GenerationRetention.lean` lacks no-resurrection.** Its `stage` re-admits a deleted object (l.45, l.102).
- **F12. No Verus area states the relation.** `catalog_reclamation` proves a block policy and a four-slot group rule. `read_lease` proves `now < deadline`. No area states "no live root reaches a deleted name".
- **F13. Drift.** `ObjectVersionHold` grew on `origin/main` after the pin (Codex lane). New retention surface is still being added to the `ObjectStore` trait that step S8 slims, so coordinate before S8.

---

## 6. Implementation steps

> **RTDB README revision 2 (2026-12-02).** This table is a **work list, not ownership**. `README.md` sections G.2, G.2b and G.2c, and section 0, override every file list, path, owner column, Codex-lane mark and toolchain below. G.2b maps each step here to its workstream and records any rewrite.

The rules come from `AGENTS.md` "Fast iteration mode" (l.9-17):
- never run Gradle;
- only `cargo test --locked -p <crate> <filter>`; no `--workspace`, property or simulation runs;
- regression tests land in the same commit;
- Allium specs are edited with `allium:tend` in the commit that changes behaviour;
- format only changed files;
- anything not run is reported as unverified.

Lean gates: the named theorems prove, `#print axioms` shows only standard axioms (plus the LK G6 hypothesis), and every `Controls.lean` counterexample proves.
Verus gates: the area verifies its minimum function count, and every control is rejected at its declared function.

**[Codex]** marks steps in the `codex/funded-recovery-hosted-integration` lane (`server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement). Those steps are proposals handed to that lane, not edits for this one.

| Step | Work | Files (exclusive ownership) | Gate | Codex lane? |
| --- | --- | --- | --- | --- |
| **S0** | Lean core: `Name`, `Graph`, `State`, `Step`, `Safety`, `Log`, `Controls` (RL-1–RL-9) | `verification/lean/RTDB/Reclaim/{Name,Graph,State,Step,Safety,Log,Controls}.lean` (new) | `lake build RTDB.Reclaim`; gates above | No |
| **S1** | Lean: `Interval`, `Process`, `Classify`, `Concurrency`, `Policy`, `Minimality`, `Liveness`, `Exec`, `Refines/Default`; ports of `GenerationRetention`, `ResidenceReaderRetention`, `ReaderReclamationMinimality`, `CatalogAdmissionFloor`, `ordered-index/Reachability`, Alloy `Reclamation` | `verification/lean/RTDB/Reclaim/*.lean` | Same; old files still compile until S14 | No |
| **S2** | Kernel crate + Verus area + link | `rust/crates/reclaim/**` (new); workspace `Cargo.toml` member line; `verification/verus/reclaim_kernel/**` (new); `verification/lean/reclaim_projection.py` (new) | `cargo test --locked -p rtdb-reclaim`; Verus area via `verification/run.py` for this area only; projection clean; 4,096-sequence differential equal | No |
| **S3** | Fresh names and digest-bearing edges (OD-RK4); delete the dedup-on-conflict success and `close_classic_trie_admission` | `format/src/{keys,cow_tree}.rs`, `storage/src/cow_pages.rs`, `maintenance/src/{publication,artefact,merge}.rs` (allocation sites), `index/src/trie_catalog.rs` (physical name in the record) | `-p rtdb-format keys`, `-p rtdb-storage cow_pages`; N5 passes (fails on the parent) | No |
| **S4** | Ledger adapters persist kernel state, with the epoch fence | `storage/src/{local_catalog,remote_catalog}.rs` | `-p rtdb-storage ledger`: CAS conflict, epoch fence, legacy-ledger decode, crash between grant and settle | No |
| **S5** | `RootTable` in `IoRegion`; delete the lease retention half (`lease_decision.rs`, `ReadLease` clocked path) | `storage/src/{io_region,read_lease,lease_decision}.rs` | `-p rtdb-storage io_region`; controls `release_during_io`, `admit_stale` | No |
| **S6** | Edge decoders for default-mode artefacts | `maintenance/src/edges.rs` (new), `index/src/{trie_catalog,search_manifest}.rs` | `-p rtdb-maintenance edges`: the decoded closure equals today's `CheckpointTries` + `held_*_directories` on fixtures | No |
| **S7** | Collector rewrite: horizon `t(min lo)`, `Point` exclusion, one loop, `K` recovery roots; delete `garbage_lifetime`, `garbage_as_of_through`, the nine collectors; invert `partition.rs:727`; rewrite `gc.allium` and `block-gc.allium` | `maintenance/src/{gc,collect,retention,retirement_intent}.rs`, `index/src/partition.rs`, `maintenance/tests/gc.rs`, `dev/doc/{gc,block-gc}.allium`, `conformance/src/simulation/compaction.rs` (test fixture only) | `-p rtdb-maintenance gc`, `-p rtdb-index partition`; N1, N2, N4, N6, N7; control `garbage_window` | No |
| **S8** | `ObjectStore` slimming and `delete(&Grant)`; delete the read census | `storage/src/{object_store,remote,classic_retirement,remote_read_drain,read_drain_decision,cache}.rs`, `storage/src/disk_cache/store.rs`, `storage/src/sealing/mod.rs` | `-p rtdb-storage`; `cargo check --locked -p` for each consumer crate found by `git grep`; the grep gate finds no bare `.delete(` in `maintenance/src` | **Partly**: call sites in `server/src/multi/**`, `multi/**`, `db/src/multi/**`. Land the trait change behind default methods first, and Codex removes its call sites. |
| **S9** | Kafka retention fail-closed and `Pos` trim (OD-RK9) | `kafka/src/lib.rs`; `replication/src/{replay_floor,checkpoint_discovery}.rs` (trim path) | `-p rtdb-kafka topic_config` (unit, no broker); `-p rtdb-replication trim`; N10; control `trim_past_checkpoint` | No |
| **S10** | The server rejects the retired block and garbage-window keys. Multi bounds each database's history window at creation and in the fold. | `rust/crates/server/tests/config.rs`, `rust/crates/cell/src/lifecycle/create.rs`, `rust/crates/index/src/fold_meta/retention.rs` | `cargo test --locked -p rtdb-server --test config removed_block_and_garbage_window_keys_are_rejected` | Server and Multi |
| **S11** | Session lifecycle in `node`: registration, `propose`/`adopt` cadence, `L`, `end(SessionExpired)`; erasure `Hold` + `clip` at `t_e + D` instead of `garbage_lifetime` (`database.rs:686-691`); delete `table_retirement.rs` with CG row 7 | `node/src/{database,node}.rs`, `node/src/node/hosted_observation.rs`, `node/src/table_retirement.rs` | `-p rtdb-node reclaim`; N3, N8, N9 | **Yes** (`node`). Until it lands, S7 runs with the conservative horizon `lo = min(recovery roots, every registered process's registration cut)`, which is safe by RL-7. |
| **S12** | Multi instance: `store::Reachability` → adapter; `Hold`/`Pin`/`StoreHold`/`StoreReads` → roots; history-time `until`; `trim_bound` replaces `blocks`/`trim_refusal`; exact allocation roots (OD-RK14); reaper merge; hold limits → budgets; ledger object in the storage root (OD-RK2) | `store/src/gc.rs` (border), `db/src/multi/{hold,store_hold,retirement,…}.rs`, `db/src/multi/replay_protection/decision.rs`, `multi/src/application/{maintenance,disposal}.rs`, `server/src/multi/**` | `-p rtdb-store gc`; `-p rtdb-db multi::hold`; N11, N12; Multi differential (§5.2) | **Yes** (entirely) |
| **S13** | Forks as parent `Fork` roots; disposal as `end(Disposed)`; hosted provider routes fold into `settle` | lineage, `multi/src/admin.rs`, hosted retirement code | N13 | **Yes** |
| **S14** | `RTDBReclaim.tla` (from `Kernel.tla`) with fairness and negative configs; trace validation retargeted; retire models per §3.2; update SR GC-1/GC-2/LIVE-2/"No reference authority", PRG "Reader lifetime"/W1/W2, R4, `verification/README.adoc` | `verification/tla/{RTDB,RTDBReclaim}.tla` + cfgs, `verification/residence_trace.py`, retired files under `verification/{lean,tla,alloy,hyperltl,smt,verus}`, `dev/doc/structural-redesign.adoc`, `verification/PROGRAMME.md`, `verification/redesign/R4-residence-ledger.md` | TLC: invariants hold, `EventuallySettled` holds under fairness, every negative config yields a counterexample; `git grep` finds no reference to a retired file | **Partly**: `verification/multi/**` files and hosted models |

Order:
- S0 → S1 → S2 → (S3 ∥ S4 ∥ S6) → S5 → S7 → S8 → S9 → S10.
- S11–S13 are handed to the Codex lane once S2 lands, because they consume the kernel API.
- S14 closes.
- N8 waits on boundary 3's `cap_stable`. N9 waits on the erasure boundary's agreement to OD-RK6.

---

## 7. Owner decisions

Each item changes an existing product guarantee, an owner decision or a recorded contract. Recommendations argue from the strongest guarantee and the ideal design.

**OD-RK1. Reader retention by reachability roots in both modes, with process floors.** This confirms CG OD-7 and reverses the owner choice recorded in commit `4a60e15f8a` (and `gc.allium`, the "Readers register nothing" docs, PRG "Reader lifetime").
- (a) Keep the XTDB window. Default mode then violates G6.1: a read "may find its files gone".
- (b) Roots everywhere: per-process `Range lo` published at most once per collector cycle, escalation to `Point` after `τ`, and no ledger write on the commit or read path.
- (c) Roots in Multi only.

**Recommend (b).** It is the only option where no read fails for missing data. It also removes the commit-path regression that motivated `4a60e15f8a`, because the leader's reads are covered by its `Range lo`. RL-15 proves that (a) cannot be both safe and live.

**OD-RK2. One CAS ledger object per database incarnation, in that database's storage root, in both modes; durable roots stay in `H`.** This changes SR "No reference authority" ("the Multi directory record") for Multi. **[Codex]**
- (a) The directory record in Multi and an object in default mode.
- (b) The replica log or Logkeeper stream as the ledger (C).
- (c) One object in both modes, plus `H` for durable roots.

**Recommend (c).** One adapter and one TLA fragment. The directory leaves the safety path (consistent with CG OD-2). Each database is isolated (G15). Followers and cold readers can publish their roots, which (b) cannot allow.

**OD-RK3. Safety uses no clock; sessions end on the ledger's clock; hold `until` is history time.** This changes:
- R4's "enforced bound … including clock uncertainty";
- MW §4.1 and `db/src/multi/hold.rs:57-63` (expiry "at the writer's lower clock bound");
- `Pin.until` and `StoreHold.expires_at_micros` semantics.

Options:
- (a) Clocked bounds with skew margins (today's `ReaderIO`/`CollectorTurnover`/`residence-clock-margin.smt2` world).
- (b) Ledger-decided `end`, history-time `until` judged at the first position with `t ≥ until`, an optional writer tick on idle databases, and exact classification (RL-12).

**Recommend (b).** A partitioned node may get a definite `basis-retired` earlier than its local clock expected. It never gets wrong data or `missing-object`.

**OD-RK4. Fresh physical names `(producer incarnation, seq)` for every object, and edges carrying the child's digest, verified on read.** This changes SR "Positional names", drops cross-build content dedup of CoW pages, and needs a format change: the catalog records the physical name. The XTDB storage compatibility it breaks is not a constraint.
- (a) Fresh names plus digests.
- (b) Keep content addressing and order every dedup through the ledger (`retain`, and wait out a pending grant).
- (c) The status quo, which has the F3 race.

**Recommend (a).** RL-2 then holds by construction. Three mechanisms go (§2.0 DEC-R4). Two compactors that pick the same task produce one published output and one orphan that G7 removes.

**OD-RK5. Tokens retain nothing physical; re-admission evaluates the logical cut on the current representation.** This confirms CG G5.6 and OD-6. It rejects C's re-base-on-miss for admitted reads and P's "refuse below `lo`".
- (a) Retain old catalogs for a token window.
- (b) None. A token refuses only for the reasons G5.4 lists.

**Recommend (b)**, conditional on boundaries 3 and 4 proving `cap_stable`. Any `Ref` input that is not cap-stable must be named there, and must then refuse definitely rather than be served from retained files.

**OD-RK6. Erasure as reachability.**
- The ERASE batch records a `Hold` on the pre-erase cut until `t_e + D`.
- At `t_e + D` the collector applies `clip(e, Erased(e))`.
- Key generations are names, and their destruction is `grant`/`settle`.

This folds CG's preview primitive P7 into P6, and replaces `node/src/database.rs:686-691` (the erasure window equal to `garbage_lifetime`). **[Codex: node]**
- (a) A separate `destroy(domain, generation)` primitive.
- (b) The merge, keeping inventory completeness as RL-7's `known` premise and `D` as the bound on the clip.

**Recommend (b).** It is the only way G6.1's "no key reachable from a live obligation is destroyed" becomes a theorem. Needs the erasure boundary's agreement.

A consequence to accept: after `D`, a view below `e` loses its *protection*, not its answers. A read that touches only bytes still reachable from newer cuts continues. A read that touches reclaimed bytes is refused with `rtdb/erased-under-view`. Bytes reachable only from pre-`e` cuts can be reclaimed even when they hold no erased data, so a read touching them is refused too. That over-refusal is definite, never wrong, and confined to views older than an ERASE plus `D`.

**OD-RK7. Default read lifetime `L`.**
- (a) No default: reads live until release or session death.
- (b) Default 24 h (P).
- (c) Mandatory per session.

**Recommend (a) in the engine, with (b) as the hosted default set through G20 budgets.** With session expiry for crashed holders and escalation (RL-8), a stuck reader retains only its own cut, which `why` (OD-RK12) shows. (a) is the strongest client guarantee and still bounds unrelated retention. Hosted tenants get a bound by policy.

**OD-RK8. `blocks_to_keep` becomes `K`, the number of checkpoint recovery roots.** It no longer protects readers.
- (a) `K = 10`, as today (P).
- (b) `K = 2`: the latest checkpoint plus one fallback for G8.3 refusals (M).

**Recommend (b)**, configurable. `K` is a durability parameter, and each extra root retains its own closure.

**OD-RK9. Default-mode replica topics must have infinite time and size retention; RTDB trims them itself.** This changes `kafka/src/lib.rs`, which checks retention only for erasure topics (F6).
- (a) The status quo: G6.3 depends on broker configuration that is never checked.
- (b) Refuse to open a replica topic without `retention.ms=-1` and `retention.bytes=-1`, and trim with `DeleteRecords` at `trim_bound`.

**Recommend (b).** It is a startup refusal for misconfigured deployments.

**OD-RK10. Delete the provider read census and drain-before-delete for reads** (`storage/src/remote_read_drain.rs`, `read_drain_decision.rs`).
- (a) Keep it.
- (b) Delete it. Late *writes* are handled by the orphan sweep.

**Recommend (b)**, by RL-1 and RL-12 under fresh names.

**OD-RK11. Reclamation refusals carry their cause, and a miss under a live root is an engine fault.** This extends G5.4 and G13.
- `rtdb/basis-retired{cause}` has cause `lifetime`, `session-expired` or `hold-expired`.
- An erasure miss is `rtdb/erased-under-view`.
- A miss under a live covering root is declared as a G9 storage loss, never shown to the client as `basis-retired`.

**Recommend adopt.** Clients can then tell "re-admit at a newer cut" apart from "the data is gone".

**OD-RK12. Operator retention surface: `why(x)`, plus retained bytes per root and per owner.** This adds an observable clause to G7 and feeds G20.4 charges.
**Recommend adopt.**

**OD-RK13. Names with no known producer** (pre-cutover objects, foreign files under the root).
- (a) Keep them, and report them as a metric.
- (b) A one-shot, authorized operator sweep at cutover.
- (c) Delete by listing.

**Recommend (a) + (b).** (c) is exactly the listing hazard that RL-7 forbids.

**OD-RK14. Multi collects the current writer's superseded files** through exact allocation roots instead of the `epoch < current` rule (`store/src/gc.rs:176`, F5). This changes MW behaviour, not product text. **[Codex]**
**Recommend adopt** (the G7 bound).

**OD-RK15. Delete maintenance-initiated owned-relation retirement** (`node/src/table_retirement.rs`, `TrieCollector::retire_due_tables`; F8). This applies G6.2 and CG row 7. **[Codex: node]**
- (a) Keep it until the owned surface is gone.
- (b) Delete it now. Any surviving need becomes a client- or operator-issued `H` operation.

**Recommend (b).**

This boundary depends on, but does not re-decide: CG OD-4(a) (strict time; RL-10), OD-6 (logical tokens), OD-7 (holds, not windows), OD-13 (custody becomes key domains), OD-14 (legal holds are policy), OD-15 (sealed default-mode frames for G12), OD-16 (one `D`) and OD-21 (`R`, `L`, `τ`, `K`, session expiry as parameters).

### Codex-lane map

| Touches the Codex lane | Rows and steps |
| --- | --- |
| **Yes** | S11 (`node`), S12, S13; S8 call sites in `server/src/multi/**`, `multi/**`, `db/src/multi/**`; S14 for the `verification/multi/**` and hosted models; §2.4 rows marked [Codex]; OD-RK2, OD-RK6 (node part), OD-RK14, OD-RK15 |
| **Border** (not in the lane, but its callers are) | `store/src/gc.rs` (S12 adapter) |
| **No** | S0–S7, S9, S10; OD-RK1, OD-RK3 (default mode), OD-RK4, OD-RK5, OD-RK7–OD-RK13 |
