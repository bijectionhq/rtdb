# Boundary 6: erasure as a layer over reclamation and the temporal resolver (proof-first draft)

2026-12-02. Lens: **proof-first**. The kernel is shaped so that its laws are short Lean theorems over definitions that boundaries 2 and 3 already own, and so that its Rust is a handful of pure step functions with Verus contracts linked to those definitions.

RTDB snapshot: `79843c049f`, the pin used by `00-guarantees.md`. It was read only with `git show`, `git ls-tree`, `git grep` and `git log`. Nothing was built or run.

**Drift.** `origin/main` is now `4c85434948`, seven commits ahead (37 files).
Only one cited file changed: `rust/crates/s3/src/versions.rs` gains `observe_held_current`, which reads an S3 Object Lock legal hold on the *current* version as a custody pin.
That strengthens finding C11 (§9) and changes nothing else below.

Inputs:
- `/Users/sachaichbiah/code/rtdb-kernel-design/00-guarantees.md`, cited as **G-n**, **OD-n**, **DEC-n** and "row n" of its §6 table.
- Boundary 2, `drafts/2-reclamation-proof.md`, cited as **R0–R14**, **L1–L3** and **OD-R-n**. This boundary extends its `Ledger`, `reach`, `condemn`, `settle` and `Condemned`.
- Boundary 3, `drafts/3-temporal-proof.md`, cited as **T-…** and **OD-T-n**. This boundary uses its `Ref`, cap-as-cut (T-R6), erase-as-if-never (T-R9), no resurrection (T-R10) and disclosure laws (T-D1–T-D3).
- Logkeeper's `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/00-guarantees.md`, cited as **LK G-n**. LK `2-takeover.md` now exists. It concerns tenure and fencing and is not needed here.

Abbreviations follow step 0. In addition:

| Short | Path at `79843c049f` |
| --- | --- |
| **CRY** | `rust/crates/crypt/src/{lib,file,file/replicas,local,custody,custody_provider,receiver_clock,store_watch_drain,tokens,aad,aead,source}.rs` |
| **EP** | `rust/crates/store/src/erasure.rs` (`ErasurePlan`, `PreparedErasure`, `Retirement`) |
| **ROT** | `rust/crates/db/src/multi/rotation.rs` (Multi erasure driver) |
| **DSP** | `rust/crates/multi/src/application/disposal.rs` and `disposal/decision.rs` |
| **DEI** | `dev/doc/rtdb-default-erasure-inventory.md` and `rust/crates/replication/src/default_erasure{,/inventory,/local_read,/terminal}.rs` |
| **R6**, **R7** | `verification/redesign/R6-sealing.md`, `R7-eraser.md` |
| **MB** | `dev/doc/rtdb-multi-bijection.md` |

---

## 0. The answer in one page

**Hypothesis 1: "after the erasure deadline no read returns erased data".**
**Holds, with two refinements.**
- (a) After the deadline a view keeps answering everything that does not *need* erased material. Only reads that need it get `rtdb/erased-under-view`. This is what G11.2 says, and boundary 3's disclosure laws T-D1–T-D3 already prove it once the view is *rebased* onto a clean representation (law X5).
- (b) The deadline is enforceable only if it starts **after** the erase is known to every serving process and is **longer than the serving staleness bound** `Λ` plus clock error. The law is `D > Λ + 2ε` (X6).
  The Multi code already uses this shape: `ErasurePlan.grant_micros = lease_micros + drift_micros` (EP).
  The default mode instead uses `garbage_lifetime`, 24 h by default (`node/src/database.rs:687-691`).
  So today there are two deadlines, and neither is the configured `D` of G11 (§9, C1).

**Hypothesis 2: "keys are destroyed only when no reachable object needs them, reusing the reclamation reachability relation".**
**Holds, and it is the whole physical kernel.**
- A key slot becomes one more kind of ledger name, with an edge `n → keyOf(n)` from every name to its slot.
- Then "destroy a key" is `condemn` plus `settle` on a slot, and its safety is boundary 2's R1 with no new proof (X7).
- Two additions are needed:
  - a **sealing invariant**: every stored copy of `n`, in every storage class, is ciphertext under `keyOf(n)` (X8, X9);
  - a sound **taint summary** per name, telling which erasures a name may contain (X11).
- With both, physical erasure no longer depends on deleting anything. That makes S3 versions, noncurrent versions, held versions, Kafka segment retention, replica caches and provider listings **irrelevant to G12** (X0, X10). They stay G7/G20 cost concerns of the reclamation shell.

**Hypothesis 3: "erasure reaches forks within one custody domain".**
**Holds, with a mechanism the repository does not have yet.**
- A same-domain fork shares names and therefore slots.
- The source's erasure cannot complete while a fork's roots reach dirty names.
- The fork receives an **inherited, bounded ERASE** whose bound is `min(β, s + 1)`, where `s` is the fork cut. It erases exactly the inherited material, never the fork's own later writes (X14).
- The fork's inherited root is then rebased onto the source's clean representation, capped at `s`. That is boundary 3's cap-as-cut (T-R6), so the fork keeps sharing bytes and stays constant-time (MB "sharing the parent's objects").
- Today's Multi forks are independent copies (`db/src/multi/pin.rs` `transfer_fork`), so this law has no current instance in Multi. It becomes live with the Bijection branch model.

**Hypothesis 4: "custody, FileKms, legal holds and provider ordering are mechanisms; decide their owner".**

| Mechanism | Owner | Why |
| --- | --- | --- |
| Custody **domain** (key domain), domain membership, slot lifecycle, taint, eraser, disposal | **Engine kernel** | Only the engine knows its names and copies (DEC-7) |
| Key **store** implementations (`FileKms`, `LocalKms`, AWS KMS, DynamoDB key authority) and their durability and irreversibility | **Platform** (key supply), behind one engine port `KeyStore` | G12 owner split (step-0 G12, row 18) |
| Clock deadlines, recovery holds and custody state inside the key store (`FileKms` `Custody`, `RecoveryKeyHold`, `retire(unreadable_by)`) | **Delete** | Retention is reachability in the ledger. A second, clock-based reachability inside the key store is a duplicate authority |
| Legal holds (G22) and the R7 "covering hold suspends the physical clock" | **Bijection policy** | OD-14, DEC-12 |
| S3 Object Lock "legal holds" used as engine retention pins (`server/src/multi/portable_backup/held_objects/**`) | **Delete** from the engine; ledger roots are the engine's retention (G6). A platform may keep them as defence in depth | Name collision with G22, and an engine-placed lock can block disposal (C5) |
| Provider ordering (S3 versioning, delete markers, noncurrent versions, multipart uploads) | **Reclamation shell** (G7, G20) for data. **Key-store provider** for slot storage, which must keep no recoverable history (A-keys(slot)) | Irrelevant to G12 once keys are the only physical step |
| Custody placement and release, carrier reads, assertion envelopes and families, Option-2 assertion deadlines, signed worker joins, broker domains | **Bijection** or **Delete** | Row 8, OD-13. The kernel needs only domains and slots |

**What this deletes.** The R6/R7 apparatus exists because deletion-based or generation-wide erasure needed a complete census of copies. Under per-name slots it reduces to one ledger relation and goes:
- the per-frame Kafka slot census and reference evidence;
- vault namespace shards and their census;
- pack last-slot censuses;
- versioned alias checks before slot withdrawal;
- the broker's signed domain drains;
- the survivor inventory digest;
- the enrolled "sealed profile" that disables compaction and exports (DEI);
- `Erasure::Pending` write stalls (`rtdb/erasure-pending`).

The list with destinations is in §2.4.

**Proof split.**
- Lean proves X0–X19 over boundary 2's `Ledger` and boundary 3's `Ref`, plus a timed lemma for X6.
- Verus proves the five new pure step functions (`dirty`, `arm`, `may_publish`, `view_disposition`, `completion`), the summary builder and the receipt redaction.
- TLC checks `Armed(x) ~> Complete(x)` on the composed `RTDB.tla`.

---

## 1. Guarantees delivered and assumptions

### 1.1 Delivered

| G | Clause | How (laws in §3) |
| --- | --- | --- |
| **G11.1** | Fresh views behave as if `E` never existed; no resurrection | Imported from boundary 3: T-R9 (generalized to a bound, X1) and T-R10 (X2). This boundary adds only the bounded form |
| **G11.2** | Earlier views keep answers until `D`; afterwards only reads that need erased material refuse, never substitute | X4 (before `δ`), X5 (after `δ`, via rebase and T-D1–T-D3), X6 (no process serves erased material after `δ + ε`) |
| **G11.3** | Receipts and transaction metadata lose the erased payload | X3 (receipt redaction is part of `Apply`) |
| **G12.1** | By `δ + P`, no storage class in the domain can yield erased material | X8–X11, X0 (deletion is irrelevant), with liveness X19 for the bound `P` |
| **G12.2** | Disposal destroys all material of the database in its domain | X15 |
| **G12.3** | A receipt names domain, inventory and key slots; in Multi it is checkable against `H_d` | X16; completion record in `H_d` (§2.2) |
| **G12.4** | The only physical step is key destruction over a complete inventory | X7 (safety of the step), X10 (completeness), X0 (minimality: deletion alone cannot meet G12 under A-obj) |
| **G12.5** | Scope per mode | Default mode is covered once its logs use segment slots (OD-15, OD-X1) |
| Contributions | **G6.2**: erasure is an operation in `H_d` (in forks too: X14). **G5.4**: exact tokens below `e` answer or refuse, never substitute (X5). **G8**: recovery moves to a clean checkpoint before dirty recovery roots are released (X19 precondition). **G10**: the core "one effect" property survives redaction (X3). **G13**: every erasure refusal is typed. **G15/G19**: domains never cross databases except same-domain forks (X13). **G18**: proofs survive erasure because leaves digest ciphertext (X18). **G22**: the engine has no hold concept; Bijection withholds the command (OD-14) | Interfaces |

Owning layer: **engine kernel** (`crypt` port, `storage::reclaim`, `format`, `tx`, `maintenance`).
Fork propagation and disposal drivers sit in Multi (**Codex lane**).
Key-store implementations belong to the platform.
Legal holds and custody placement belong to Bijection.

### 1.2 Assumptions (step-0 ids, plus two made precise here)

- **A-keys(slot)**, a sharpening of step-0 A-keys.
  - `destroy(slot)` is irreversible.
  - No copy of the slot's key material, wrapped or not, survives in any versioned store, backup, replica or log of the key store.
  - A destroyed slot is never re-created.
  - This is what `S3KeyCustody.tla` checks for the S3 vault (`NoProviderKeyAfterWithdrawal`, `WithdrawalIsTerminal`).
  - It is a **platform** obligation. The engine requires a declared capability `irreversible_destroy()` before it claims G12 for a domain (OD-X11).
- **A-crypto.** The AEAD is IND-CCA2 with random per-envelope keys and salt (`crypt/src/aead.rs`: random 32-byte salt, HKDF one-time key; `crypt::seal` generates a random data key per envelope). Ciphertext and its digest reveal nothing about the plaintext without the key.
- **A-obj.** Used only by G7 and for completeness of reads before `δ`. G12 does not assume deletions succeed.
- **A-node.** Processes follow the protocol: they renew their serving lease within `Λ` and stop serving when it lapses (as boundary 2's OD-R6 already requires for G7).
- **A-clock(ε).** Used only by:
  - the deadline `δ` and its enforcement (X4, X6);
  - lease expiry;
  - the liveness bound `P`.

  No other law takes a clock. In particular, key destruction depends only on reachability, unlike today's `FileKms::destroy` check (`now >= deadline`) and `ROT`'s `(self.clock)().0 >= unreadable_by`.
- **A-sync.** Only for X19 (the bound `P`, fork propagation, clean rewrite progress).
- **G1.4** (strict time) is a premise of cap-as-cut (T-R6), used by X5 and X14.

---

## 2. The minimal kernel

### 2.1 State (extends boundary 2's `Ledger`; one ledger per incarnation, one domain record per custody domain)

```
Domain    = opaque 128-bit, never reused                       -- the custody (key) domain
Slot      = Seg { domain, gen : Nat }                          -- one slot per journal segment
          | Obj Name                                           -- one slot per object name
          | Root Domain                                        -- the domain root key
Scope     = Rows { table : TableId, iids : Finset Iid } | Table { table : TableId }
Erase     = { at : Pos, scope : Scope, bound : Pos }            -- direct ERASE: bound = at
Summary   = Known { table : TableId, iids : IidPrefixSet, lo hi : Pos } | Opaque
Obligation= { x : Erase, deadline : Micros, armedAt : Version, done : Option ReceiptDigest }

Ledger (boundary 2) gains four immutable-per-name maps and one table:
  keyOf     : Name → Slot           -- recorded by alloc; Seg for journal records and their
                                       detached payloads, Obj n for every other object
  summary   : Name → Summary        -- recorded by alloc; Opaque if the producer cannot bound it
  domainOf  : Slot → Domain
  slotState : Slot ⇀ Live | Condemned | Destroyed   -- slots are names for condemn/settle
  erasures  : Pos ⇀ Obligation      -- armed obligations of this incarnation
Domain record (Multi directory; a field of the ledger object in default mode):
  members   : Finset Incarnation    -- same-domain lineage (source and dependent forks)
  pending   : Incarnation → List Erase   -- inherited erasures not yet committed by a member
```

Edges added to boundary 2's `reach`:
- `n → keyOf(n)` for every name;
- `keyOf(n) → Root(domainOf(keyOf n))`.

A slot is reachable iff some reachable name uses it.

`dirty(x, n) := summary(n) = Opaque ∨ (summary(n).table ∈ tables(x.scope) ∧ summary(n).iids meets x.scope ∧ summary(n).lo < x.bound)`.
`dirtySet(x) := { n ∈ dom alloc | dirty(x, n) }` and `dirtySlots(x) := keyOf '' dirtySet(x)`.

The logical side needs no new state. `ERASE{scope, bound}` is an operation in `H_d`. `Fold` applies it to the temporal state (boundary 3) and to the receipt index (X3).

### 2.2 Primitives (pure, total, sans-IO; exact signatures)

```rust
// rust/crates/storage/src/reclaim/erase.rs (new). No async, no clock reads, no I/O.

/// The taint predicate. Opaque summaries are dirty for every erasure (conservative).
pub fn dirty(s: &Ledger, x: &Erase, n: Name) -> bool;

/// Arms an obligation for an erase already committed in H_d.
/// `committed` proves position and digest (from the journal readback). `observed` is a clock
/// sample taken by the caller *after* observing the commit. `d` is the domain's configured D.
/// Refuses if d <= lambda + 2*eps (X6 premise) or if the position is not an ERASE.
pub fn arm(s: &Ledger, x: Erase, committed: CommitProof, observed: Micros, d: Micros,
           bounds: StalenessBounds) -> Result<Ledger, Refusal>;

/// Publication guard (X12): every name newly reachable through the manifest is clean
/// for every armed obligation.
pub fn may_publish(s: &Ledger, new_names: &[Name]) -> Result<(), DirtyPublication>;

/// What the shell must do with a root at local time `now` (X4, X5).
pub enum Disposition { Keep, Rebase { onto: Cut }, Release(ReleaseReason) }
pub fn view_disposition(s: &Ledger, root: RootId, now: Micros) -> Disposition;
    // Keep before deadline - eps margin; after the deadline, a root reaching a dirty name
    // must Rebase onto the newest clean published cut if one exists, else Release(ErasedUnderView).

/// Key destruction is boundary 2's condemn/settle over slot names, with one extra precondition:
/// Root(D) is condemnable only when D has no member incarnation left (X15).
pub fn condemn_slots(s: &Ledger, at: Version, slots: &[Slot], closure: &Closure)
    -> Result<(Ledger, Vec<Condemned<Slot>>), Refusal>;
pub fn settle_slot(s: &Ledger, grant: Condemned<Slot>, outcome: KeyDestroyed) -> Ledger;

/// Some(receipt) iff every slot of dirtySet(x) is Destroyed (X16). The digest binds
/// (domain, x, sorted dirty slots, the ledger version of each settle).
pub fn completion(s: &Ledger, x: Pos) -> Option<ErasureReceipt>;

/// The bounded erase a same-domain fork at source cut `s` must commit (X14).
/// None if the fork does not inherit any material (s < first position of x.scope).
pub fn inherited(x: &Erase, fork_at: Pos) -> Option<Erase>;

/// Fork append guard (X14): a fork with pending inherited erasures appends them first.
pub fn admit_append(pending: &[Erase], batch: &BatchHead) -> Result<(), PendingInherited>;

/// Disposal: releases every root of `d`, removes `d` from its domain's members. Slot
/// destruction then proceeds by reachability; Root(D) becomes condemnable when members = ∅.
pub fn dispose(s: &Ledger, dom: &DomainRecord, d: Incarnation) -> (Ledger, DomainRecord);
```

Logical and representation functions (owned by other crates, specified here):

```rust
// rust/crates/format/src/summary.rs (new): sound by construction (X11).
pub fn summarize(table: TableId, events: impl Iterator<Item = (Iid, Pos)>) -> Summary;

// rust/crates/tx/src/transact.rs (receipt index; pure Apply): X3.
fn apply_erase_to_receipts(index: &mut ReceiptIndex, x: &Erase);

// rust/crates/maintenance/src/merge.rs: compaction with armed erasures as input.
// Output is α-equivalent to the input minus material(x) and keeps every ERASE marker
// while any cut below x.at is admissible (boundary 3's T-A4 retention lemma).
fn erase_rewrite(inputs: &[TrieInput], erasures: &[Erase]) -> MergeOutput;
```

The key-store port (`rust/crates/crypt`), replacing `Kms`:

```rust
#[async_trait]
pub trait KeyStore: Send + Sync {
    fn irreversible_destroy(&self) -> bool;                      // A-keys(slot) capability
    async fn create(&self, slot: Slot) -> Result<()>;            // idempotent; refuses a destroyed slot
    async fn wrap(&self, slot: Slot, key: &DataKey, aad: &[u8]) -> Result<Vec<u8>>;
    async fn unwrap(&self, slot: Slot, wrapped: &[u8], aad: &[u8]) -> Result<DataKey>;
    async fn destroy(&self, grant: Condemned<Slot>) -> Result<()>;   // idempotent
    async fn destroyed(&self, slot: Slot) -> Result<bool>;
}
```

No deadline, no clock, no recovery hold and no census live in the key store.
`Condemned<Slot>` has a private constructor in `storage::reclaim`, so `destroy` cannot be called on a reachable slot. This is the type-level form of X7 (AGENTS.md, "making illegal states unrepresentable").

**The shell** (thin, async, unverified, trace-validated against `RTDB.tla`) does five things:
1. After observing an ERASE commit, it samples the clock and calls `arm` (writer, or any successor writer; it is idempotent on `x.at`).
2. The writer rotates to a new `Seg` slot at the next record after arming, so no later record lands in a dirty segment.
3. The eraser, a mode of the compactor, rewrites every reachable dirty name, publishes a clean manifest through `may_publish`, and publishes a clean checkpoint as a Recovery root.
4. Each process applies `view_disposition` to its roots at each operation boundary and on lease renewal. It renews within `Λ` by reading the ledger, which carries `erasures`.
5. The collector condemns and settles dirty slots once unreachable, calls `KeyStore::destroy`, and, when `completion` returns a receipt, appends `ErasureComplete { at, receipt }` to `H_d` (Multi) or the replica log (default).

### 2.3 Why per-name slots, and not per-generation or per-row keys

The decision affects every law, so it is made here (step-0 row 18 left it to step 1; OD-X1 records it).

| Model | Physical step for one erasure | Completeness argument | Cost per erasure |
| --- | --- | --- | --- |
| **(a) Per-name slots for objects, per-segment slots for logs, under a domain root** (this draft) | Rewrite dirty names, release their roots, destroy their slots | Ledger `alloc` is the inventory: X8 + X11 | `O(levels × file size)` per erased entity, because tries are IID-partitioned, plus one segment rotation |
| (b) Per-database generation, rotated per erasure (today: ROT, EP, DEI) | Rewrite **every** survivor into generation `g + 1`, destroy `g` | Trivially complete: everything under `g` dies | `O(database)` per erasure period. Multi refuses outright when files need a rewrite (`rtdb/erasure-files`, ROT) |
| (c) Per-row or per-assertion payload keys (MB "Each payload needs its own wrapped data key") | Destroy the payload key | Needs every derived copy (statistics, search runs, bloom filters, sort keys, compaction outputs) to be under the same key | Per-row crypto, lost compression; derived artefacts leak unless encrypted per row |

(a) is the only model whose completeness proof is the reclamation relation plus one sealing invariant, and whose cost does not scale with database size.
(b) is (a) with a single slot, so (a) degenerates to it (one slot, every name dirty) and the laws cover both.
(c) is expressible in (a) as a name per payload. Bijection's assertion envelopes can use that without a kernel change (OD-X1(c)).

### 2.4 What existing mechanisms become

| Existing mechanism (path) | Becomes | Destination |
| --- | --- | --- |
| `Kms::retire(generation, unreadable_by)`, `check_readable`, clocked `readable(now)`, the `Custody::{Unrestricted,Retiring,Recovery}` state machine, `RecoveryKeyHold` and `retain/require/release_recovery_key`, `provisioned_generations`, `require_generation_retirement`, `generation_destroyed` (CRY `lib.rs`, `file.rs`, `local.rs`) | **Delete.** Deadlines become `arm` + `view_disposition`; recovery holds become Recovery roots with edges to their slots; the census becomes `dirtySlots`; `generation_destroyed` becomes `KeyStore::destroyed` | `storage::reclaim::erase`; `crypt::KeyStore` |
| `FileKms` slot files, recovery-vault identity, three-domain replicated vault (`file/replicas.rs`) | **Move** out of the engine crate into a platform adapter implementing `KeyStore`, with `irreversible_destroy() = true` only for a never-backed-up vault | new `rust/crates/keystore-file` (OD-X11) |
| `LocalKms` with its clock | **Keep**, without the clock (tests and in-memory databases) | `crypt` |
| `crypt::seal`/`open`, `aead.rs`, `aad.rs` (Verus-annotated AAD prefix) | **Keep.** `Context` gains `Object { name }` and `Segment { gen, lsn }`; `Generation` becomes `Slot` | `crypt` |
| `CustodyVault` (`custody.rs`, per-group domains derived by SHA-256) | **Move** to Bijection (custody groups are row 8). Where groups are needed, a group is a Domain | Bijection adapter |
| `custody_provider.rs` (Original-family placement, private replay, provider signatures), `receiver_clock.rs`, `store_watch_drain.rs` | **Move**, rows 5, 8, 10 and 16 | Bijection / Store adapter **[Codex]** where in Multi |
| `tokens.rs` `DeploymentErasureEvidence`, `CustodyReadProof`, original-family claims, receiver observations | **Move** to hosted/Bijection. G12.3 evidence is `ErasureReceipt` in `H_d` | hosted gateway / Bijection |
| `ErasurePlan` (EP): `grant_micros = lease + drift`, `trim_through = cut − 1`, rotation at `cut + 1`, `PreparedErasure::execute`, `Retirement::{arm,destroy}` | **Restate.** The deadline becomes `arm` with configured `D ≥ Λ + 2ε`. Trimming is boundary 2's `trim_bound`. Rotation is a shell step. Clean images are the eraser's output | `reclaim::erase` + shell |
| Multi `rotation.rs`: `check_erase_storage` (refuses with pins or file rewrite), `rotate_clean_checkpoint`, `finish_key_rotation`, `require_armed_rotation` (blocks writes), `KeyRotate`/`KeyRetirement` records | **Restate** as the shell over the kernel. **Delete** the write block and the `rtdb/erasure-files` refusal | **[Codex]** `db/src/multi/rotation.rs` |
| `tx` `Erasure::{Pending, Armed}`, `pending_erasure`, `arm_erasure`, `rtdb/erasure-pending` in `tx/src/transact.rs`, `replication/src/serving.rs`, `db/src/multi.rs`, `flight-sql/src/v1/error.rs` | **Delete** (OD-X3). The ERASE receipt is a normal G3 acknowledgement. Physical progress is the separate `ErasureComplete` record and status | `tx`, `replication`, `flight-sql`; **[Codex]** for `db/src/multi.rs` |
| Default erasure: survivor rewrite, sealed inventory digest, `local_read` fence, `terminal.rs`, `driver/default_erasure_runtime.rs` (DEI) | **Delete.** Default mode uses the same eraser and collector | `replication` |
| Sealed Local/Kafka erasure profiles: `storage/src/local_erasure.rs`, `storage/src/log/local/erasure.rs`, `storage/src/sealing/classic/{local_erasure,kafka_retirement,kafka_references}.rs`, `kafka/src/erasure.rs`; the profile's bans on compaction, exports, artefacts and shared caches (DEI) | **Delete.** Logs use per-segment slots (OD-15). The per-offset reference census goes: detached payloads take their segment's slot. Kafka trims with the broker's record deletion, and leftover ciphertext is harmless | `storage`, `kafka` |
| Per-publication slot censuses, namespace shards, pack last-slot census, versioned alias checks before withdrawal, interrupted-registration sweeps (SR increment 6, R6) | **Fold** into `alloc` (slot created with the name, before the put) and `condemn_slots`. Fresh names (OD-R3) remove aliasing | `reclaim` |
| Erase markers kept by compaction (`maintenance/src/merge.rs` `resolve_same_time`, `erased` flag) | **Keep** as `erase_rewrite`'s retention rule; marker residue per OD-X5 | `maintenance` |
| `garbage_lifetime` as the default-mode erasure grant (`node/src/database.rs:687-691`), `PLAINTEXT_DELIVERY_WINDOW = 30 s` floor (`storage/src/sealing/delivery.rs`), `drain_unit_delivery` (sleep 60 s) | **Delete.** One `D` per domain (OD-16). Plaintext residency follows roots (X9), not a fixed window | **[Codex: node]**; `storage` |
| Multi disposal: `purge_application` lists and deletes prefixes, then `retire(generation, 0)`, `destroy`, `generation_destroyed`, journal delete (DSP) | **Restate** as `dispose` plus the collector, keys first. Prefix purge only after `Root(D)` is destroyed (X15, OD-X9). Verus `confirms_terminal` stays (LK G8 `End` check); `reader_holds_clear` becomes an R1 instance | **[Codex]** `multi/src/application/disposal.rs`, `db/src/multi/retirement.rs` |
| S3 Object Lock legal holds as retention pins (`s3/src/versions.rs` `acquire_legal_hold`/`release_legal_hold`/`require_held`, and since the drift `observe_held_current`; callers in `server/src/multi/portable_backup/held_objects/**`) | **Delete** from the engine; G6 roots in the ledger replace them (OD-X10) | **[Codex]** for callers; `s3` |
| R7 "Option 2" assertion deadline (30-day physical clock, a covering hold that "suspends only the physical clock"), capture revocation broker, scheduled capture expiry, signed worker joins and domain drains (SR increment 7) | **Delete** or **move** to Bijection. A hold that suspends erasure is G22 policy (OD-14), not an engine clock. The code (`multi/src/keys/**`) was already deleted in `68aec27a3f` | Bijection |
| Spill files sealed under a per-query in-memory key (`query/src/spill.rs`) | **Keep.** An instance of X9 (plaintext residency ends with the query) | `query` |
| Portable backups sealed under the database generation (`Context::PortableBackup`) | **Keep in-domain.** They are names under domain slots, so they die with them. An *independent* export must re-encrypt under a new domain (ForkCustody) | `crypt` / Multi |

Nothing in this table moves a platform concept *into* the engine.
The engine gains one concept, `Domain`, which step-0 G12 already names ("key domains as G12's unit").

---

## 3. Core laws (ready to become Lean theorems), Lean structure, existing models

Notation:
- `x` is an armed erasure with scope `S`, position `e = x.at`, bound `β` (`β = e` for a direct ERASE) and recorded deadline `δ`.
- `material(x)` is the set of events with iid in `S` and position `< β`, plus the payloads of receipts and metadata of batches at positions `< β` that wrote `S`.
- `content(n)` is the set of events and payloads stored in name `n`.
- `stored(c, n)` holds when storage class `c` holds bytes of `n`. The classes are object versions, disk caches, replicas, journal keepers, Kafka segments and in-domain backups.
- `unrecoverable(n) := slotState(keyOf n) = Destroyed ∨ slotState(Root (domainOf (keyOf n))) = Destroyed`.
- `s ⟶ s'` is a kernel step from boundary 2 or from §2.2.

| # | Statement | Lean name |
| --- | --- | --- |
| **X0** | **Minimality: deletion alone cannot meet G12.** In the A-obj physical model (stale listings, provider-retained versions, holds that refuse delete), there is a run of a deletion-only eraser that reports completion while some `stored(c, n)` with `content n ∩ material x ≠ ∅` remains readable. With sealing (X8), destroying `keyOf n` makes every such copy unreadable regardless of provider behaviour. This justifies G12.4 and deleting provider ordering from the erasure proof | `deletion_only_incomplete`, `key_destruction_sufficient` |
| X1 | **Fresh as-if-never, bounded** (G11.1). For `b.cut ≥ e`: `resolve (view H b) = resolve (view (H \ material x) b)`. This generalizes T-R9 from `bound = position` to any `bound ≤ position`; T-R9 is the case `β = e` | `erase_as_if_never_bounded` (in `RTDB.Core.Temporal.Laws`, requested from boundary 3) |
| X2 | **No resurrection** (TIME08) = T-R10, unchanged | imported |
| **X3** | **Receipt redaction** (G11.3). For `c ≥ e` and receipt `r ∈ (Fold H[..c]).receipts` with `r.pos < β ∧ r.writes ∩ S ≠ ∅`: `r.digest = none ∧ r.meta = none ∧ r.writes ∩ S = ∅`, while `r.key`, `r.pos` and `r.outcome` are unchanged. Corollary: a keyed retry still has exactly one effect (G10.2 "no second effect"); only its conflict check becomes unavailable (OD-X8) | `apply_erase_redacts_receipts`, `redaction_preserves_outcome` |
| **X4** | **Earlier views keep answers before the deadline** (G11.2, first half). If root `r` is live with `cut r = c < e`, and `view_disposition` has returned `Keep` at every operation boundary so far (local clock `< δ`, hence true time `< δ + ε`), then `observe (R_r) b = rows (Ref (Fold H[..c]) b)`. Proof: R1 (nothing reachable is condemned, so `R_r` is complete) + boundary 3's T-D3 | `held_view_exact_before_deadline` |
| **X5** | **Earlier views after the deadline: exact or refuse, only if needed** (G11.2, second half; G5.4). After `Rebase { onto = c' }` with `c' ≥ e`, the view keeps logical cut `c` and is served from the clean representation `R'` capped at `c` (T-R6). Then `observe R' b ∈ { rows (Ref (Fold H[..c]) b), refused erasedUnderView }`, and it refuses only if `b` touches an iid in `S` (T-D1, T-D2). It never substitutes a cut or an older winner. A fresh view (`c ≥ e`) is never refused (T-D3) | `rebased_view_exact_or_needed_refusal` |
| **X6** | **No late disclosure** (G11.2 deadline, timed safety). Hypotheses: (i) every serving process serves only while its last renewal is within `Λ` of its local clock; (ii) renewal is a linearizable read of the ledger; (iii) `arm` runs after the commit is observed, with `δ = observed + D`; (iv) clocks are within `ε`; (v) `D > Λ + 2ε`. Then no process returns material of `x` at true time `T ≥ δ + ε`. Sketch: serving at `T` implies a renewal at `τ ≥ T − Λ − ε ≥ observed + D − Λ > arm time`, so the process saw `x` and enforces `δ` itself | `no_late_disclosure` (Lean, over a timed trace model) |
| **X7** | **Key destruction safety** (G6.1 for keys). `Inv s → reach s ∩ { k \| slotState k ∈ {Condemned, Destroyed} } = ∅`, preserved by every step. This is R1 instantiated with the edges `n → keyOf n → Root`. No new proof beyond adding the edges to R1's closure | `slot_condemned_unreachable` (instance of `reach_disjoint_condemned`) |
| **X8** | **Sealing invariant.** `stored(c, n) → bytes(c, n) = seal(keyOf n, aad n, plaintext n)` for every storage class. In the kernel this holds by construction: the only `put` takes `Sealed<n>`, produced only by `crypt::seal` with `keyOf n` | `sealed_everywhere` (a structure field of the physical model; discharged by the type in Rust) |
| **X9** | **Plaintext residency.** A process holds plaintext of `n` (decoded pages, plaintext caches, result buffers, live index) only while it holds a live root `r` with `n ∈ reachFrom r`, through drain. Spill files use per-query keys (`query/src/spill.rs`) and so fall under this law | `plaintext_needs_root` (shell obligation, trace-validated) |
| **X10** | **Completeness** (G12.1, G12.4). `completion s x = some _ ∧ X8 ∧ X9 ∧ X11 ∧ A-keys(slot) → ∀ n c, content n ∩ material x ≠ ∅ → stored(c, n) → unrecoverable n`, and no process holds plaintext of such `n` | `erasure_complete_unrecoverable` |
| **X11** | **Summary soundness.** `ev ∈ content n → covers (summary n) ev`. With `Opaque` covering everything, so `content n ∩ material x ≠ ∅ → dirty x n` | `summarize_sound`, `material_implies_dirty` |
| **X12** | **No new dirty names after arming.** `armed x s → may_publish s m = ok → publish s m c = ok s' → reach s' ∩ dirtySet x ⊆ reach s ∩ dirtySet x`. A compactor that started before `e` cannot reintroduce erased material into a published root (the ErasureRelease `Superseded` scenario) | `publish_clean_after_arm` |
| X13 | **Frame and domain locality** (independent exports, G15). Every erasure and disposal step changes only slots with `domainOf = domain x`, and among those only `dirtySlots x` (or, for disposal, slots unreachable after release). An independent export, re-encrypted into domain `D' ≠ D`, stays readable (ErasureCustody `IndependentExportReadable`) | `erase_frame`, `independent_export_survives` |
| **X14** | **Forks in the same domain** (SR owner decision 4; G6.2 in the fork). For fork `f` created from `src` at `s` in domain `D`: (a) `inherited x s = some x'` with `x'.bound = min(β, s + 1)` in fork coordinates, and `Ref (Fold (H_f ++ [x'])) b = Ref (Fold ((H_src[..s] \ material x) ++ own_f)) b`, so the fork's own later writes to `S` are untouched; (b) `admit_append pending batch = ok → pending = [] ∨ batch = head pending`; (c) the fork's inherited root rebased onto `src`'s clean cut `c'`, capped at `s`, equals the inherited state minus `material x` (T-R6). Hence after (a)–(c) no fork root reaches `dirtySet x` | `inherited_erase_exact`, `fork_append_waits`, `fork_rebase_cap` |
| **X15** | **Disposal** (G12.2). `dispose s dom d` releases every root of `d` and removes `d` from `members`. `Root D` is condemnable iff `members D = ∅ ∧ Root D ∉ reach`, and then `unrecoverable n` for every `n` with `domainOf (keyOf n) = D`. A listing-based delete under `D`'s prefix is allowed iff `Root D` is destroyed. With a live same-domain fork, disposal destroys only slots that became unreachable (R11 locality) | `dispose_last_member_unrecoverable`, `prefix_purge_needs_root`, `dispose_preserves_fork` |
| **X16** | **Evidence exactness** (G12.3). `completion s x = some r → r.slots = dirtySlots x ∧ ∀ k ∈ r.slots, slotState k = Destroyed`, and `r.digest` is a function of `(domain, x, r.slots, settle versions)` only, so every retry gives the same receipt | `receipt_exact`, `receipt_deterministic` |
| X17 | **Obligations persist.** An armed obligation is removed only by `completion`; recovery reloads it from the ledger (ordered-index `ErasureCleanup` `NoLostCleanup`) | `obligation_persists` |
| X18 | **Verifiable history survives erasure** (G18 with G12). Journal leaves digest sealed record bytes (`db/src/journal.rs` seals with `Context::Journal { lsn }` before append), so LK G6 ("links and leaves are never discarded") retains only digests of ciphertext. Under A-crypto these reveal nothing after the slot is destroyed. Corollary (a correction to G18): "which transaction they encode" is verifiable only while the segment slot is live (C12) | `leaf_digest_of_ciphertext` (definitional, plus A-crypto as a hypothesis) |
| X19 | **Progress** (G12 bound `P`; Lean enabledness, TLC liveness). **L-X1:** after `δ`, every root reaching `dirtySet x` gets `Rebase` or `Release`. **L-X2:** if a clean checkpoint is published as a Recovery root, every dirty Recovery root may be released without breaking G8. **L-X3:** once unreachable, every dirty slot has `condemn_slots` enabled (R5). **L-X4:** `|dirtySlots x \ Destroyed|` strictly decreases on `settle_slot`. **L-X5:** each member with pending `x'` commits it at its next append (X14b). TLC: `Armed(x) ∧ WF(eraser, collector, writers) ⇒ ◇ Complete(x)` | `enabled_*`, `dirty_variant_decreases` |

**What is *not* claimed.**
- No law covers plaintext already delivered to clients, operational logs or traces, or independently keyed exports. Exports carry their own authority (SR owner decision 5).
- `P` is a deployment parameter measured in qualification (step-0 OD-21), not a theorem. When it is exceeded, the obligation is visibly overdue in status and the receipt is not issued (OD-X12).

### 3.1 Lean module structure (in the single package `RTDB`, `verification/rtdb/`, pinned to the PRG toolchain)

```
RTDB/Erase/Scope.lean      Scope, Erase{at,scope,bound}, material; requests X1 from Core.Temporal.Laws
RTDB/Erase/Keys.lean       Slot, keyOf, Domain, slotState, unrecoverable; A-keys(slot) as a structure
RTDB/Erase/Taint.lean      Summary, covers, summarize (executable), X11
RTDB/Erase/Ledger.lean     extends RTDB.Reclaim.Ledger with keyOf/summary/slots/erasures;
                           arm, may_publish, view_disposition, condemn_slots, settle_slot,
                           completion, dispose as total `Except` defs; X7, X12, X13, X16, X17
RTDB/Erase/Receipts.lean   apply_erase_to_receipts over RTDB.Core.Resolve's receipt index; X3
RTDB/Erase/Views.lean      X4, X5 (imports RTDB.Core.Temporal.Disclose and RTDB.Reclaim.Safety)
RTDB/Erase/Timed.lean      timed trace model (clocks within ε, leases, renewals); X6
RTDB/Erase/Physical.lean   storage classes, Sealed, plaintext residency; X0, X8, X9, X10
RTDB/Erase/Forks.lean      inherited, admit_append, fork rebase; X14 (imports Temporal.Laws T-R6)
RTDB/Erase/Dispose.lean    X15
RTDB/Erase/Live.lean       L-X1..L-X5 (consumed by TLC)
RTDB/Erase/Controls.lean   each negative control of §5 as `theorem … : ¬ …` with a counterexample
RTDB/Link/Erase.lean       equalities with the generated Verus spec fns (§4.4)
```

Import order: `RTDB.Core.Temporal` and `RTDB.Reclaim` come first, then `Scope ← Keys ← Taint ← Ledger ← {Receipts, Views, Timed, Physical} ← Forks ← Dispose ← Live`.
`RTDB.Erase` imports no `RTDB.Multi` module. Forks are stated over two incarnations sharing a `Domain`; `RTDB.Multi` instantiates them with lineage (G16).

Hygiene is as in boundaries 2 and 3:
- no `sorry`;
- `#print axioms` limited to `propext`, `Classical.choice` and `Quot.sound`;
- every step `def` has a `step_fn_sound` theorem relating it to the relation, so the Verus link targets executable definitions.

### 3.2 Existing models: keep, port, retire

These verdicts come from file contents where noted as "read"; the rest come from names and headers. Step X-S0 confirms each one.

| Model | Verdict |
| --- | --- |
| TLA `ErasureCustody` (read) | **Port** to Lean, then **retire**. Mapping: `FreshRootKeepsSurvivors` → X19 L-X2 precondition; `NoLateSourceAccess` → X10; `IndependentExportReadable` → X13; `NoUnresolvedKeyInstall` → X8 (an unresolved copy is a name whose `alloc` has not committed; it cannot be sealed); `HeldViewReadableUntilDeadline` → X4; `ExpiryProgress` → TLC liveness in `RTDB.tla`. Its mutations (`share_export_key`, `skip_successor`, `accept_unknown_copy`, `keep_copied_key`, `no_expiry`) become controls |
| TLA `S3KeyCustody` (read) | **Keep**, relabelled as the **key-store provider qualification model** for A-keys(slot) on the S3 vault. It is platform-owned and not part of the engine proof |
| TLA `KeyLineageEnrollment` (read headers) | **Port** one fact, "a domain id is never reused and a destroyed slot is never re-created", into `Keys.lean`; then **retire**. Storage-anchor enrollment goes with the sealed profiles (§2.4) |
| TLA `CaptureKeyRevocation`, `CaptureScheduledExpiry` (read headers) | **Retire** with the archive broker (row 4). `NoPostClosureUse` is X9; `NoCryptoResultAtOrAfterExpiry` is X6. Mutation names become controls |
| ordered-index TLA `ErasureCleanup`, `ErasureRelease` (read headers and README) | **Retire.** `NoLostCleanup` → X17. `NoResurrectedObject` → X12 + R3. `NoRetainedReplica` becomes **vacuous**: a replica copy is ciphertext under a destroyed slot (X10). The `ForgetOnAdvance`, `Superseded` and `Replica` failure configurations become controls |
| ordered-index TLA `ScopeRetirement` | Provider admission and replica-permit protocol: **retire** with the ordered-index storage reaper once it uses `Condemned`; confirm in X-S0 |
| Lean `multi/compose/ForkCustody.lean` (read) | **Port** to `Forks.lean`. `publishDestination` (dependent → source domain; export → independent only after re-encryption) becomes the domain assignment of X13/X14; `step_preserves_custody` becomes an `Inv` conjunct. Then **retire** the file |
| Lean `History.lean` `erase_masks_older_events`, `erase_does_not_mask_other_keys`, `erased_history_cannot_change_fresh_answer` (names read) | Already ported by boundary 3 (T-R9). This boundary needs only the bound generalization (X1) |
| Lean `RetirementIdentity` | Boundary 2 (R4). Not erasure |
| Lean `RecoveryCustodyHandoff`, `RepairArchiveCustody`, `ReferenceReadDisposal`, `ReferenceDisposalPublication` | **Restate** as instances of X15 and R1, or retire with rows 4 and 8. **[Codex]** where hosted |
| TLA `RecoveryCustodyHandoff`, `ReferenceReadDisposal`, `ReferenceDisposalPublication`, `ArchiveCustodyTransitions`, `RepairArchiveCustody`, `OwnedRetirementAuthorization`, multi `RTDBCellTransferAttempts*` (disposal configurations), `RTDBReplayPermit` (`ErasedMarker` configuration) | **Retire** with their mechanisms (rows 4, 7, 8). Surviving properties are R1/X15 instances |
| TLA `ExactTemporalCut` with `ExactTemporalCutErasureReach.cfg` | Boundary 3 retires it. Its erasure reachability case becomes trace rows `expect-refuse` (T-D1) and this boundary's native replay 1 |
| Verus `temporal_admission` law `exact_cut_excludes_a_later_position_and_applies_erasure` (read) | **Delete** per OD-T1; X5 relies on the refusal replacing it |
| Verus `replicated_terminal_disposal` (read) | **Keep** `confirms_terminal` (LK G8 `End` check in the disposal shell); **fold** `reader_holds_clear` into R1. **[Codex]** |
| Verus `s3_object_version`, `trie_removal_receipt`, `root_store_tombstone` | Boundary 2 (reclamation shell) or the Store adapter. Not erasure |
| Verus annotations in `crypt/src/aad.rs` (read) | **Keep and extend** to `Context::{Object, Segment}`. The AAD binds the slot to the name, which X8 needs (a sealed `n` cannot be presented as `m`) |
| SMT, HyperLTL, mCRL2, Alloy, Maude | No erasure model. OPT-3's hyperproperty (FV) is X5 + X10 stated as function equalities, so no HyperLTL is needed (step-0 §7) |
| `verification/README.adoc` entries for `verus/fork_custody`, `verus/journal_custody`, `lean/JournalCustody.lean` | The files do not exist at the pin (C9). Remove the entries |

---

## 4. Rust shape and the Verus-to-Lean link

### 4.1 The verified kernel

New module `rust/crates/storage/src/reclaim/erase.rs`, beside boundary 2's `reclaim/{mod,ledger,closure,roots}.rs`, and with the same discipline:
- no `async`, no `tokio`, no `object_store`, no clock;
- every public function is `fn(&State, input) -> Result<(State, Out), Refusal>` or a pure predicate.

`Ledger` gains the four maps of §2.1, serialized in the same conditional-write object (default mode) or directory record (Multi).

| Function | Verified? | Notes |
| --- | --- | --- |
| `dirty`, `may_publish` | Verus | First-order over `Summary` |
| `arm` | Verus | Checks `d > lambda + 2*eps` and the `CommitProof` shape. The clock sample is an argument |
| `view_disposition` | Verus | Total case split on (deadline passed, root reaches dirty, clean cut exists) |
| `condemn_slots`, `settle_slot` | Verus | Thin wrappers over boundary 2's `condemn`/`settle` with slot names; the `Root` precondition is the only addition |
| `completion` | Verus | Returns the receipt; digest computed by a pure `sha256` over a canonical encoding (the hash is trusted, A-crypto) |
| `inherited`, `admit_append` | Verus | Arithmetic on positions |
| `dispose` | Verus | Set operations |
| `format::summary::summarize` | Verus | Fold over `(iid, pos)` computing a prefix set and bounds |
| `tx` `apply_erase_to_receipts` | Verus | A pure map over the receipt index |
| `maintenance` `erase_rewrite` | **Not Verus.** Covered by boundary 3's trace replay (each output equals `Ref` minus material) and differential tests (§5) | The merge heap is already Verus `compaction_heap` |

### 4.2 The shell (thin, async, unverified, trace-validated)

```
replication / db::multi (writer)   observe ERASE commit → sample clock → reclaim::erase::arm (ledger CAS)
                                   → rotate journal segment slot at next record
maintenance/src/eraser.rs (new)    for armed x: list reachable dirty names (ledger + summaries)
                                   → erase_rewrite → publish via may_publish → publish clean checkpoint
                                   (Recovery root) → at δ: drive view_disposition for ledger roots
node (process)                     on each operation boundary and renewal: view_disposition for local roots
                                   (RootTable); rebase or release; renew ≤ Λ or stop serving
maintenance/src/gc.rs (collector)  condemn_slots for unreachable dirty slots → KeyStore::destroy(Condemned)
                                   → settle_slot → completion → append ErasureComplete{at, receipt}
db::multi lineage (fork writer)    on activation and renewal: read domain pending → commit inherited x'
                                   before any other batch (admit_append)
multi disposal                     LK End → dispose → collector → Root(D) destroy if last member
                                   → only then optional prefix purge of ciphertext
```

Each shell obligation is checked by trace validation against `RTDB.tla`, as boundary 2 does:
- (a) each ledger CAS emits one event;
- (b) `KeyStore::destroy` is called only with a `Condemned<Slot>` from a committed CAS;
- (c) `arm` is called only after the ERASE commit was read back;
- (d) no operation serves a root after `view_disposition` returned `Release`;
- (e) `put` receives only `Sealed<n>` (type-level, plus a trace check that every stored object has an allocated slot).

### 4.3 Verus laws (area `verification/verus/erase/`)

| Law id | Function | `ensures` (mirrors Lean) |
| --- | --- | --- |
| ERASE-DIRTY | `dirty` | `== dirty_spec(s@, x@, n)`; `Opaque ⇒ true` |
| ERASE-ARM | `arm` | `ok ⇒ s'@.erasures[x.at] == Obligation{x, observed + d, s@.ver}`; `d <= lambda + 2*eps ⇒ Err(DeadlineTooShort)`; an existing obligation at `x.at` with a different `x` ⇒ `Err` (idempotent only on the same erase) |
| ERASE-PUBLISH | `may_publish` | `ok ⇔ ∀ n ∈ new, ∀ x armed, ¬dirty_spec(s@, x, n)` |
| ERASE-VIEW | `view_disposition` | `now < δ − margin ⇒ Keep`; `now ≥ δ ∧ reaches_dirty ∧ clean_cut.is_some() ⇒ Rebase{clean_cut}`; `now ≥ δ ∧ reaches_dirty ∧ none ⇒ Release(ErasedUnderView)`; `¬reaches_dirty ⇒ Keep` |
| ERASE-SLOT-SAFE | `condemn_slots` | as RECLAIM-SAFE for slots, plus `Root(D) ∈ out ⇒ members(D) == ∅` |
| ERASE-COMPLETE | `completion` | `is_some ⇔ ∀ k ∈ dirty_slots_spec(s@, x), s@.slot_state[k] == Destroyed`; `slots == dirty_slots_spec` |
| ERASE-INHERIT | `inherited`, `admit_append` | `bound == min(x.bound, s + 1)`; `admit_append ok ⇒ pending.len() == 0 ∨ batch == pending[0]` |
| ERASE-DISPOSE | `dispose` | every root of `d` released; `members' == members \ {d}` |
| SUMMARY-SOUND | `summarize` | `∀ (iid, pos) ∈ input, covers(out, iid, pos)` |
| RECEIPT-REDACT | `apply_erase_to_receipts` | for every receipt meeting `x`, digest and metadata `None`; `key`, `pos`, `outcome` unchanged; others unchanged |
| AAD-BIND (extends `aad.rs`) | `Context::aad` | `Object{name}` and `Segment{gen,lsn}` prefixes are injective in `(slot, purpose)` |

### 4.4 The Verus-to-Lean link

The link uses the same three mechanisms as boundaries 2 and 3:
1. **Structural.** A generator reads `RTDB/Erase/{Ledger,Taint,Receipts}.lean` and emits `verification/verus/erase/spec_gen.rs`. CI compares it with the checked-in file. It reuses the projection pattern of `verification/lean/*.py` in reverse, and Logkeeper's `verification/link` bridge as boundary 3 does.
2. **Named.** Each `laws.rs` item names its theorem, for example `// LEAN RTDB.Erase.Ledger.publish_clean_after_arm`.
3. **Differential.** Lean `#eval` runs seeded random traces through the executable defs. A Rust test runs the same seeds through `reclaim::erase::*` and compares ledger encodings after every step (4,096 seeds, PRG W4's template).

| Lean def | Verus `spec fn` | Representation map |
| --- | --- | --- |
| `Summary`, `covers` | `SummarySpec`, `covers_spec` | `IidPrefixSet` ↦ sorted `Seq<(u128, u8)>` |
| `dirty`, `dirtySet`, `dirtySlots` | `dirty_spec`, `dirty_set_spec`, `dirty_slots_spec` | `Finset` ↦ `Set` |
| `arm`, `Obligation` | `arm_spec`, `ObligationSpec` | `Micros` ↦ `i64` with an explicit no-overflow precondition |
| `viewDisposition` | `view_disposition_spec` | `margin` is a parameter, `ε` in Lean |
| `completion`, `receiptDigestInput` | `completion_spec`, `receipt_input_spec` | the digest is compared on its canonical input, not on SHA-256 output |
| `inherited`, `admitAppend` | `inherited_spec`, `admit_append_spec` | `Pos` ↦ `u64` |
| `applyEraseToReceipts` | `redact_spec` | receipt index ↦ `Map<Key, ReceiptSpec>` |

---

## 5. Other evidence

### 5.1 Native replays (crate-scoped, `--native-replay` in `verification/run.py`)

1. **Old view across an erase** (default mode).
   - A cursor at `c < e` reads entity `k ∈ S` and entity `j ∉ S` before `δ`: exact answers.
   - After `δ`, the next page that needs `k` gets `rtdb/erased-under-view`.
   - Pages over `j` continue with identical rows (rebase).
   - An exact token at `c` re-admitted after completion behaves the same way.
2. **Fresh view.** Reads at `c ≥ e` never refuse. `k` is absent at every system time, and a reinsertion is visible only for its own write (T-R10).
3. **Stale process.**
   - A follower is paused before `e` commits and resumed after `δ + ε`.
   - It must stop serving at its lease expiry, renew, learn `x`, and then refuse or rebase.
   - Control: disable lease expiry, and the replay must show disclosure (X6 fails).
4. **Late compactor.** A merge job admitted before `e` finishes after `arm`. Its publication is refused by `may_publish`; the eraser rewrites (X12).
5. **Kafka default mode.** Erase, clean checkpoint, trim, slot destroyed.
   - The broker's old segment files still hold the frames.
   - Opening them fails with the slot destroyed.
   - Completion is reported without any broker deletion (X0).
6. **Provider hold.**
   - S3 Object Lock is set on a dirty object version.
   - Completion still succeeds, because the key is destroyed; the version is condemned for G7.
   - `DeleteObject` keeps failing and is reported as a G7 metric, not a G12 failure.
7. **Fork in the same domain** (Multi, **[Codex]**).
   - The fork shares the source's names. The source erases `k`.
   - The fork commits `x'` before its next batch.
   - Its fresh reads lack `k`'s inherited versions but keep the fork's own later writes of `k`.
   - Its inherited root is rebased, slots are destroyed, and an independent export of the source made before the erase is still readable.
8. **Disposal with a live fork** (Multi, **[Codex]**). Disposing the source destroys only slots unreachable from the fork. `Root(D)` stays. The fork's reads are unaffected.
9. **Retry of an erased batch.** A keyed batch writes `k` and its reply is lost. `ERASE k` commits, then the client retries with the same key. The retry gets the original outcome and position, with no second effect and no conflict check (X3).
10. **Crash during erasure.** The writer crashes after `arm` and before rotation; then the collector crashes mid-settle. The successors finish, and the receipt digest is byte-identical across retries (X16).

### 5.2 Differential tests

- Lean `#eval` against `reclaim::erase::*` (§4.4).
- `erase_rewrite` output against boundary 3's Lean-generated temporal trace with erase rows. Every output, capped at every cut, equals `Ref (H \ material x)` for cuts `≥ e`, or refuses (T-D2) for cuts `< e`.
- `summarize` against a brute-force scan of each file's events (soundness), plus a precision metric: the fraction of names marked dirty that truly contain `material`, reported and not gated.
- `inherited` + fork replay against "fork re-created from `H_src[..s] \ material x`" on random histories.

### 5.3 Negative controls (each mutation must fail the named law)

| Control | Mutation | Must fail |
| --- | --- | --- |
| `destroy_reachable` | `condemn_slots` skips the reach check | ERASE-SLOT-SAFE, X7 |
| `forget_key_edge` | `reach` omits `n → keyOf n` | X7 (a live name's slot destroyed) |
| `arm_before_commit` | `arm` accepts a clock sample taken before readback | X6 (TLA/Lean timed counterexample) |
| `short_deadline` | `arm` accepts `d ≤ Λ + 2ε` | ERASE-ARM, X6 |
| `deadline_from_system_time` | `δ = t_e + D` with a client-led `t_e` | X6 / native 3 (deadline never reached) |
| `release_fresh_views` | `view_disposition` releases roots with `cut ≥ e` | X5 (T-D3 fresh never refuses) |
| `refuse_all_old_views` | old views refuse even when the query does not touch `S` | X5 "only if needed" (T-D2) |
| `substitute_on_rebase` | rebase serves the clean cut uncapped | X5, T-R6 |
| `drop_marker` | `erase_rewrite` drops ERASE markers while cuts `< e` are admissible | X5 (substitution), boundary 3's T-D1 |
| `unsound_summary` | `summarize` omits the last event's iid | SUMMARY-SOUND, X10 |
| `publish_dirty_after_arm` | `may_publish` returns `ok` unconditionally | ERASE-PUBLISH, X12 |
| `unbounded_inherited` | `inherited` uses `bound = ∞` | X14(a) (fork's own writes erased) |
| `skip_fork_propagation` | `admit_append` ignores pending | X14(b), X19 (completion never reached) |
| `share_export_key` (ErasureCustody) | an export keeps the source domain | X13 |
| `accept_unknown_copy` (ErasureCustody) | a copy is stored before its slot is allocated | X8 |
| `purge_before_root` | disposal deletes the prefix with a live same-domain fork | X15, R1 |
| `keep_digest` | receipt digests survive the erase | RECEIPT-REDACT, X3 |
| `kms_versioned` | key store keeps historical slot versions | `S3KeyCustody` `NoProviderKeyAfterWithdrawal` (provider model) |
| `plaintext_cache_outlives_root` | plaintext page cache not evicted on release | X9 trace validation (native 1 after `δ`) |
| `deletion_only_eraser` | completion = "all dirty objects deleted" | X0 counterexample; native 6 |
| `forget_cleanup_on_advance` (ErasureCleanup) | obligation dropped when the head advances | X17 |

---

## 6. Implementation steps (ordered; exact file ownership; objective gates)

Rust gates are crate-scoped (`cargo test --locked -p <crate> <filter>`), with no Gradle and no `--workspace` (AGENTS.md "Fast iteration mode").
Lean gates:
- the named theorems prove;
- `#print axioms` shows only standard axioms;
- every control in `Controls.lean` proves its negation.

Verus gates:
- the area verifies at least the listed functions;
- every `area.json` control is rejected at its declared function.

Docs follow AGENTS.md (`allium:tend` for `.allium`), formatted per changed file only.

| # | Step | Files (exact ownership) | Gate | Codex lane? |
| --- | --- | --- | --- | --- |
| X-S0 | Lean `RTDB.Erase` (§3.1). Request X1 (bound) from boundary 3's `Temporal.Laws`. Port ErasureCustody, ForkCustody, ErasureCleanup and ErasureRelease properties; confirm each §3.2 verdict | `verification/rtdb/RTDB/Erase/*.lean` (new), `verification/rtdb/RTDB/Link/Erase.lean` (new); one theorem added in `RTDB/Core/Temporal/Laws.lean` (boundary 3's file, coordinate) | X0–X19 and L-X1–L-X5 proved; 21 controls refuted | No |
| X-S1 | Pure kernel and Verus area. Depends on boundary 2's S1 (`reclaim` module) | `rust/crates/storage/src/reclaim/erase.rs` (new), `storage/src/reclaim/mod.rs` (one `pub mod` and `Slot`), `verification/verus/erase/{area.json,laws.rs,proof.rs,spec_gen.rs}` (new), `verification/lean/erase_spec.py` (new) | `cargo test --locked -p rtdb-storage reclaim::erase`; Verus ERASE-* verified, controls rejected; differential 4,096 seeds equal | No |
| X-S2 | Key-store port. Add `KeyStore` and `Slot`; extend AAD `Context`; strip the clock from `LocalKms`. **Keep `Kms` as a deprecated shim** until X-S8, because `db/src/multi` and `store/src/erasure.rs` call it | `rust/crates/crypt/src/{lib.rs,aad.rs,local.rs,tests.rs}` | `cargo test --locked -p rtdb-crypt`; Verus AAD-BIND (`aad.rs` area extension) | No |
| X-S3 | Summaries at allocation. Every producer records `summary` and `keyOf` with `alloc` | `rust/crates/format/src/summary.rs` (new), `format/src/{lib.rs,metadata.rs,catalog.rs}`, `maintenance/src/{merge.rs,publication.rs}`, `replication/src/blocks.rs` | `cargo test --locked -p rtdb-format summary`, `-p rtdb-maintenance merge`; Verus SUMMARY-SOUND; control `unsound_summary` | No |
| X-S4 | Logical side: `ERASE{scope,bound}`, receipt redaction in `Apply`; delete `Erasure::{Pending,Armed}`, `pending_erasure`, `arm_erasure` and `rtdb/erasure-pending` outside Multi | `rust/crates/tx/src/transact.rs`, `tx/src/transact/tests.rs`, `replication/src/serving.rs` (`require_armed_erase_receipt`, `check_source_admission`), `flight-sql/src/v1/error.rs` | `cargo test --locked -p rtdb-tx transact::erase`, `-p rtdb-replication serving`; Verus RECEIPT-REDACT; native replay 9 | No (the `db/src/multi.rs` code path is in X-S8) |
| X-S5 | Default-mode segment slots (OD-15, OD-X1). Seal Kafka and local log frames and their detached payloads under `Seg` slots; delete the per-frame reference census and the Kafka prefix retirement | `rust/crates/kafka/src/{lib.rs,erasure.rs}`, `storage/src/sealing/classic/{kafka_references,kafka_retirement,local_erasure}.rs`, `storage/src/log/local/erasure.rs`, `storage/src/sealing/{mod,classic,cipher}.rs` | `cargo test --locked -p rtdb-kafka`, `-p rtdb-storage sealing`; native replay 5 | No |
| X-S6 | Eraser and collector wiring in default mode; delete the default-erasure survivor path and sealed profiles | `rust/crates/maintenance/src/{eraser.rs (new),gc.rs}`, `replication/src/{default_erasure.rs,default_erasure/**,driver/default_erasure_runtime.rs}` (delete), `storage/src/{local_erasure.rs,classic_retirement.rs}`, `storage/src/sealing/delivery.rs` (delete the fixed window) | `cargo test --locked -p rtdb-maintenance eraser`, `-p rtdb-replication driver`; native replays 1, 2, 4, 6, 10; controls `drop_marker`, `publish_dirty_after_arm`, `deletion_only_eraser` | No |
| X-S7 | Process side: serving lease `Λ`, renewal reads `erasures`, `view_disposition` at operation boundaries, rebase through `RootTable`. Delete the erasure grant tied to `garbage_lifetime` | `rust/crates/node/src/{database.rs,node.rs}` (`database.rs:687-691`), `storage/src/{io_region.rs,cache.rs}` (plaintext eviction on release) | `cargo test --locked -p rtdb-node erase`, `-p rtdb-storage io_region`; native replays 1, 3; control `plaintext_cache_outlives_root` | **Yes**: `node` is Codex territory. The `storage` part is not |
| X-S8 | Multi: `rotation.rs` becomes the shell over the kernel; delete the write block and `rtdb/erasure-files`; migrate from `Kms` to `KeyStore`; fork propagation (`admit_append`, pending inherited); disposal as `dispose` with keys first | `rust/crates/db/src/multi/{rotation.rs,retirement.rs,retirement/decision.rs,journal.rs,pin.rs,multi.rs}`, `rust/crates/store/src/erasure.rs` (reduce to shell), `rust/crates/multi/src/application/{disposal.rs,disposal/decision.rs}`, lineage domain record in `server/src/multi/root_stream/**` | `cargo test --locked -p rtdb-db multi::rotation`, `-p rtdb-multi disposal`, `-p rtdb-store erasure`; native replays 7, 8; controls `skip_fork_propagation`, `purge_before_root` | **Yes**, entirely |
| X-S9 | Move-outs and removals: `custody.rs`, `custody_provider.rs`, `receiver_clock.rs`, `store_watch_drain.rs`, `tokens.rs` erasure/custody tokens; `FileKms` into a platform adapter crate; drop S3 Object Lock pins from portable backup | `rust/crates/crypt/src/{custody,custody_provider,receiver_clock,store_watch_drain,tokens,file,file/replicas}.rs`, `rust/crates/keystore-file/**` (new), `rust/crates/s3/src/versions.rs`, `server/src/custody_provider.rs`, `server/src/multi/portable_backup/held_objects/**`, `server/src/multi/dependent_custody/**` | `cargo test --locked -p rtdb-crypt`, `-p rtdb-keystore-file`, `-p rtdb-s3 versions` | **Yes** for `server/src/multi/**`; no for `crypt`, `s3`, `server/src/custody_provider.rs` |
| X-S10 | Delete the `Kms` shim. Add the `RTDB.tla` erasure fragment (arm, deadline, rebase, fork pending, slot destroy) with fairness; trace validation; retire the models listed in §3.2. Update the docs: SR owner decisions and increments 6–7; R6, R7 (and their dead links); PRG rows "Erasure versus admitted views", "Forks", "Physical erasure"; FV OPT-2/OPT-3 → X-laws; CAT TIME07/08, GC09/10, STORE12 → traceability; `rtdb-default-erasure-inventory.md` (replace); MB "Erasure"; `verification/README.adoc` dead entries | `rust/crates/crypt/src/lib.rs`, `verification/tla/RTDB.tla`, retired `verification/tla/*`, `verification/ordered-index/Erasure*`, `verification/multi/compose/ForkCustody.lean`, `dev/doc/{structural-redesign.adoc,rtdb-formal-verification-design.adoc,rtdb-engine-proof-properties.md,rtdb-default-erasure-inventory.md,rtdb-multi-bijection.md}`, `verification/{PROGRAMME.md,README.adoc,redesign/R6-sealing.md,redesign/R7-eraser.md}` | TLC `SlotSafe`, `NoLateDisclosure`, `EventuallyComplete` under WF; trace replay of natives 1–10 accepted; each retired model's property named in §10 | Retiring `verification/multi/**`: **Yes**. Docs: No |

**Order.**
- X-S0 → X-S1 (after boundary 2's S1) → X-S2 and X-S3 in parallel → X-S4 → X-S5 → X-S6 → X-S10's TLA part.
- X-S7, X-S8 and X-S9's Multi parts are Codex-lane handoffs after X-S1 and X-S2 land, since they consume the kernel API and the `KeyStore` port.
- X-S10's shim deletion waits for X-S8.

Until X-S7 lands, default mode runs X-S6 with the conservative disposition "release every root below `e` at `δ`", with no rebase. This is safe by X7 but refuses more than X5 allows. The temporary gap is recorded in the PRG status row.

---

## 7. Owner decisions

**OD-X1. Key granularity: per-name object slots and per-segment log slots under a domain root** (step-0 row 18).
This changes:
- SR "Shared bytes…" ("A publication has a unique key slot", kept);
- the per-database generation of ROT and EP;
- DEI's whole-database survivor rewrite;
- R6's per-frame Kafka slots.

Options:
- (a) Per-name and per-segment slots (§2.3).
- (b) Per-database generation with full survivor rewrite per erasure period.
- (c) Per-payload keys everywhere.

**Recommend (a).** It is the only option whose completeness proof is reachability plus sealing, and whose cost is independent of database size. (b) is its one-slot special case. Bijection's assertion envelopes (MB) are names under (a), so (c) remains available per payload where Bijection needs it, with no kernel change. **[Codex]** for the Multi migration.

**OD-X2. The deadline is configured, armed after commit, and bounded below by staleness** (changes EP's `lease + drift`, `node/src/database.rs`'s `garbage_lifetime` grant, SR Coordinates "Erasure starts at publication of the erasing generation and uses the custody authority's bounded grant clock", and SR increment 7's two deadlines; completes step-0 OD-16).

Options:
- (a) One `D` per domain, default 120 s; `arm` records `δ = observed-after-commit + D` in the ledger; `arm` refuses `D ≤ Λ + 2ε`.
- (b) Derive `D` from the lease, as Multi does now.
- (c) Measure from system time `t_e`.

**Recommend (a).** (c) is unsafe: a client-led system time can push `t_e` arbitrarily far ahead (SR owner decision 2 lets supplied time lead, and later automatic times are smoothed past it), which would postpone every later deadline. That same hazard applies to G10's window measured in system time (C13). Default `Λ` must then be at most about 100 s.

**OD-X3. ERASE acknowledges like any batch; physical completion is a separate receipt** (changes the `Erasure::Pending`/`Armed` client contract and `rtdb/erasure-pending`, today returned by `tx_status` and writes until key retirement is armed).

Options:
- (a) The ack means "committed and armed-to-be" (the obligation is derived from `H_d` and is durable by G3). Writes continue. `ErasureComplete` is a later record with a status lookup.
- (b) Keep blocking writes until arming.

**Recommend (a).** Blocking adds nothing to G11 (logical erasure holds at commit) or G12 (arming is idempotent and a successor resumes it), and it costs G14 availability. **[Codex]** for the Multi path.

**OD-X4. What happens to an old view at the deadline** (refines G11.2's wording).

Options:
- (a) Rebase onto the clean representation at operation boundaries; refuse only reads that need erased material. An operation still in flight on a dirty root at `δ` fails with `rtdb/erased-under-view`, and a retry re-admits at the same logical cut.
- (b) Refuse every old view at `δ`.
- (c) Let in-flight operations finish past `δ`.

**Recommend (a).** It is exactly G11.2 ("a read that needs erased material fails"). (c) breaks G12's bound. The in-flight clause is a definite outcome under G13.

**OD-X5. Erase-marker residue.**
The marker must outlive the material while any cut below `e` is admissible, or exact tokens would silently substitute absence (G5.4, T-D1). Today it carries the IID, which for non-UUID keys is a hash of the user's key and therefore dictionary-testable.

Options:
- (a) Keep the IID as declared residue.
- (b) Store a domain-keyed digest `HMAC(Root(D), iid)` and compare under the domain key.
- (c) Drop markers at completion and refuse every cut below `e` with `rtdb/basis-retired`.

**Recommend (b).** Without the domain key the residue is useless, and disposal destroys it (X15). (c) is a valid fallback if the owner prefers no residue at the cost of all pre-erase tokens.

**OD-X6. Fork reach** (implements SR owner decision 4 and PRG "Forks").

Options:
- (a) Inherited **bounded** ERASE (`bound = min(β, s+1)`), with a fork append guard; a fork that cannot append by `δ` has its old views refused and its writes blocked until it commits `x'`; keys are destroyed on schedule.
- (b) Full entity ERASE in each fork (also erases the fork's own later writes).
- (c) No sharing: forks are always independent copies (today's Multi `transfer_fork`), so erasure never reaches them.

**Recommend (a).** It erases exactly the shared material and keeps constant-time forks (MB). (c) contradicts SR owner decision 4 for any sharing fork. **[Codex]** (lineage, fork writer).

**OD-X7. The key store holds keys only: no deadlines, no recovery holds, no custody states, no census** (changes the `Kms` contract "Implementations enforce deadlines on each unwrap", `FileKms` `Custody`, `RecoveryKeyHold`).

Options:
- (a) `KeyStore` as in §2.2. Retention and deadlines live in the ledger.
- (b) Keep store-side deadlines as defence in depth.

**Recommend (a).** Store-side deadlines bound only new unwraps, not plaintext already held (X9), so they add no guarantee. They also create a second, clock-based reachability authority, and `destroy` would then depend on a clock. **[Codex]** for Multi recovery holds.

**OD-X8. Retries of erased batches** (G10.2 versus G11.3).

Options:
- (a) Return the original outcome and position; skip the body-conflict check (the digest is gone).
- (b) Refuse the retry definitely (`rtdb/retry-erased`).

**Recommend (a).** It keeps "exactly one effect", which is G10's core, and loses only the misuse diagnostic, for erased batches only.

**OD-X9. Disposal is keys first; ciphertext purge is cleanup** (changes DSP's order: purge prefixes, then retire and destroy, then delete the journal; and `DisposalReceipt` fields).

**Recommend:** `LK End` → `dispose` → collector destroys unreachable slots, and `Root(D)` if `d` was the last member → `DisposalReceipt` → optional prefix purge (allowed only after the root is destroyed). A purge before key destruction is unsafe once forks share objects (X15), and a provider lock can block it (C5). **[Codex]**.

**OD-X10. No provider legal holds in the engine** (changes `server/src/multi/portable_backup/held_objects/**` and the drift's `observe_held_current`; confirms step-0 OD-14 and removes R7 Option 2's covering hold).

Options:
- (a) Engine retention is ledger roots only; S3 Object Lock is a platform choice outside G6 and G12.
- (b) Keep Object Lock pins in backup preparation.

**Recommend (a).** It avoids the name collision with G22. It also ensures no engine-placed lock can block disposal or need a release protocol of its own. **[Codex]**.

**OD-X11. `FileKms` leaves the engine crate.**
**Recommend:** a platform adapter crate `keystore-file` implementing `KeyStore`. Its three-domain replication is a key-store durability property. G12 is claimed for a domain only when `irreversible_destroy()` is true, which excludes vaults inside recoverable backups (R6 already requires "outside payload and disk-cache backup roots").

**OD-X12. G12's physical bound `P` is an SLO** (consistent with step-0 OD-21).
**Recommend:** G12 reads "by `δ + P` under A-sync with writable members". An overdue obligation is visible in status, and the receipt is issued only at true completion. Fork writability enters only liveness.

**OD-X13. Amend G18's transaction clause** (step-0 G18).
**Recommend:** "…and, while the record's segment slot is live, which transaction they encode". After erasure, position, digest and prefix consistency remain verifiable (X18).

**OD-X14. Default-mode G12** (step-0 OD-15) under this kernel.
**Recommend OD-15(a)**: every default-mode log uses segment slots. With X-S5 and X-S6 there is no special "sealed profile" and none of DEI's bans on compaction, exports or caches. Public ERASE then needs no enrollment gate (`rtdb/erasure-required`, `replication/src/serving.rs`).

---

## 8. Proof obligations exported and imported

**Exports:**
- X5 and X6 → G11.2 and G5.4 (client-visible deadline and refusal);
- X10, X15 and X16 → G12;
- X3 → `RTDB.Core.Resolve` (G10, G11.3);
- X14 → `RTDB.Multi` (G16 forks);
- X18 → `RTDB.Multi` (G18 wording);
- X12 → `RTDB.Repr` (compaction must call `may_publish`);
- L-X1–L-X5 → TLC.

**Imports:**
- boundary 2: R1, R3, R5, R11, R12, `trim_bound`, `RootTable`, `Condemned`, fresh names (OD-R3), membership expiry (OD-R6);
- boundary 3: T-R6, T-R9 (generalized to X1), T-R10, T-D1–T-D3, T-A4 marker retention, OD-T1 refusal;
- G1.4 strict time;
- LK G6 (trim discards records only), G8 (`End`), G10 (leaf digests);
- A-keys(slot), A-crypto, A-clock(ε).

---

## 9. Repository conflicts found (all at `79843c049f` unless noted)

- **C1. Three erasure deadlines, none of them G11's `D`.**
  - Multi: `ErasurePlan.grant_micros = lease_micros + drift_micros` (EP).
  - Default mode: `garbage_lifetime` (24 h by default), floored at `PLAINTEXT_DELIVERY_WINDOW` (30 s) for the sealed Local profile (`node/src/database.rs:687-691`, `storage/src/sealing/delivery.rs`).
  - Docs: PRG "≤ 120 s"; SR increment 7 "120-second operational target" plus a signed fixed commitment; R7 Option 2 "120 s logical, 30 days physical, engineering target 24 h".
- **C2. Multi physical erasure refuses file-backed data.** `check_erase_storage` returns `rtdb/erasure-files` ("Erasure needs a rewrite of the referenced files") and refuses while pins exist (ROT). G12 in Multi therefore holds only when the fold fits the checkpoint payload.
- **C3. Erasure blocks writes.** While an erasure is pending, `require_armed_rotation` refuses writes ("Recover the key rotation before admitting writes"), and `tx_status`, Store holds and fresh reads return `rtdb/erasure-pending` (`db/src/multi/{rotation,store_hold,deferred,ranked}.rs`, `replication/src/serving.rs:1178`, `tx/src/transact.rs:2480`). This is a G14 cost with no guarantee behind it (OD-X3).
- **C4. Key destruction depends on a wall clock.** `FileKms::destroy` refuses before `now >= deadline`; `LocalKms` and `FileKms::unwrap` check the clock; ROT destroys only when `(self.clock)().0 >= unreadable_by`. Step-0's proof rule allows clocks only for deadlines and liveness, and the deadline here should gate *views*, not the destroy decision (OD-X7).
- **C5. Disposal deletes by prefix listing before keys** (DSP `purge_application`: `store.list(prefix)` then `delete`, or the versioned `inventory.purge(prefix)`; `retire(generation, 0)` and `destroy` come after).
  - Under the Bijection branch model (MB: forks "sharing the parent's objects"), this deletes bytes a same-domain fork still reaches, violating R1.
  - *Inference, not reproduced:* S3 refuses to delete a version under an Object Lock legal hold, so a hold left by a failed portable-backup release (`held_objects/prepared_inputs.rs` releases on cleanup) would block `purge`, and with it disposal and key destruction.
- **C6. Two key models coexist.** Classic storage uses per-publication slots (`storage/src/sealing/publication.rs`, R6). `crypt` and Multi use per-database generations whose wrapped data key travels *inside* each envelope (`crypt::seal`). Step-0 row 18 left the choice open; OD-X1 decides it.
- **C7. The default-mode erasure profile cripples the engine.** DEI states that the enrolled profile "stops background compaction, derived artefact publication and automatic collection", forbids exports, plaintext spills and shared caches, and that public Erase stays gated off for hosted storage, pg-source, shared Kafka attachments and copied histories. Native requests refuse ERASE without that profile (`rtdb/erasure-required`, `replication/src/serving.rs:379`).
- **C8. Docs cite deleted code.** R6 links `rust/crates/multi/src/keys.rs` and `multi/src/reference.rs`; R7 links `multi/src/keys/assertion_deadline.rs`, `keys/assertion.rs` and `keys/s3/assertion_deadline.rs`; MB links R7's Option 2. These were removed by `68aec27a3f` ("retire the Classic hosted runtime", 2026-11-30, about 109k lines deleted).
- **C9. `verification/README.adoc` lists missing models.** It names `verus/fork_custody`, `verus/journal_custody` and `lean/JournalCustody.lean`, none of which exist at the pin.
- **C10. An engine hold concept in R7 contradicts step-0 OD-14.** R7 Option 2 says "A covering hold suspends only the physical clock". Legal holds are Bijection policy.
- **C11. "Legal hold" means two things.** The engine uses S3 Object Lock legal holds as technical retention pins for portable-backup inputs and restores (`s3/src/versions.rs` `acquire_legal_hold`, `require_held`; callers in `server/src/multi/portable_backup/held_objects/**`; MW lines 352 and 1374 "acquires the remaining legal holds"). After the drift, `observe_held_current` extends this to current versions. G22's legal holds are a different, compliance concept.
- **C12. G18 versus G12.** Step-0 G18 promises a third party can verify "which transaction they encode". After slot destruction only the digest of the ciphertext remains (X18), so the clause needs OD-X13's qualification.
- **C13. Deadlines in system time are unsafe under leading client time.** This is not an erasure bug today, because Multi samples a wall-clock observation after commit (ROT `KeyRetirement { observed_at }`). It is recorded because step-0 G10.4 measures the retry window in system time, where a client-led `t_i` can expire every receipt early. The same hazard would hit any erasure deadline defined on `t_e`.
- **C14. A replay check permits equal system times.** `tx/src/transact.rs:2341` rejects only `receipt.system_time < head.system_time`, so equal times pass, against G1.4's strict rule. This is for boundaries 1 and 3; it is noted because X5 and X14 rely on strict time through T-R6.
- **C15. `crypt` holds platform and Bijection code.** `receiver_clock.rs`, `store_watch_drain.rs`, `custody_provider.rs` (Original-family placement, private replay) and the custody and erasure tokens in `tokens.rs` sit in the engine's cryptography crate (§2.4).

---

## 10. Traceability (old → new)

| Old | New |
| --- | --- |
| CAT TIME07; FV TIME-2 (ERASE half); Lean `History.erase_*` | X1 (with T-R9) |
| CAT TIME08 | X2 (T-R10) |
| SR owner decision 4 (views until deadline); PRG "Erasure versus admitted views"; SNAP-1/DUR-1 amendments; `crypt::erased_under_view` | X4, X5, X6 |
| SR owner decision 5 (forks; independent exports); PRG "Forks"; Lean `ForkCustody`; TLA `ErasureCustody` `IndependentExportReadable` | X13, X14 |
| SR owner decision 6; R8 "exact record erase co-orders erasure of transaction metadata" | X3 |
| FV OPT-2; CAT GC09, STORE12; SR increments 6–7 (as statements); R6 contract; R7 steps 1–6 | X7–X11, X0 |
| CAT GC10; SR increment 7 "signed completion"; `DisposalReceipt`; `DeploymentErasureEvidence` | X16 (`ErasureReceipt`, `ErasureComplete` record) |
| MW §4.12 disposal; DSP; Verus `replicated_terminal_disposal` | X15, `dispose` |
| FV OPT-3 (rows and scores of fresh views) | X5 + X10 (function equalities); boundary 3's T-D3 |
| TLA `ErasureCustody` (all invariants), `CaptureKeyRevocation`, `CaptureScheduledExpiry`, ordered-index `ErasureCleanup`, `ErasureRelease` | X4, X6, X9, X10, X12, X13, X17; TLC `EventuallyComplete` |
| TLA `S3KeyCustody`, `KeyLineageEnrollment` | A-keys(slot) provider model; `Keys.lean` non-reuse |
| `Kms` deadlines, `RecoveryKeyHold`, `FileKms` `Custody`, `ErasurePlan`, `Retirement` | `arm`, `view_disposition`, Recovery roots, `KeyStore` |
| `Erasure::{Pending, Armed}`, `rtdb/erasure-pending` | deleted (OD-X3) |
| DEI survivor rewrite, inventory digest, sealed profiles, Kafka per-frame census | `erase_rewrite`, `dirtySet`, segment slots |
| R7 Option 2, capture broker, worker joins, covering hold | deleted or moved to Bijection (OD-X10, OD-14) |
| S3 Object Lock retention pins | deleted from the engine (OD-X10); G6 roots |
| `CustodyVault`, `custody_provider.rs`, custody tokens | Bijection (row 8, OD-13) |
