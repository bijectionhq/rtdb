# Boundary 6: erasure as a layer over reclamation and the temporal resolver (consumer lens)

2026-12-02. Draft **C** (consumer-first) for step 1, boundary 6.
RTDB was read only through `git show`, `git ls-tree` and `git grep` at `79843c049f`, the commit `00-guarantees.md` was converged on.
Nothing was built or run, and the repository was not modified.

**Pin drift.** `origin/main` has since moved to `4c85434948`, which is 7 commits and 37 files ahead.
The new commits touch files inside this boundary: `db/src/multi/backup/custody.rs`, `s3/src/versions.rs`, `server/src/multi/portable_backup/held_objects/**` and `db/src/multi.rs`.
I did not read those diffs.
Step 1 must re-check §1.6 findings F3–F6 against the new head before acting on them.

Inputs: `00-guarantees.md` (cited as **00**, with G-ids, OD-n, DEC-n and row-n); the boundary drafts `2-reclamation-{consumer,minimal,proof}.md` (**RC**, **RM**, **RP**) and `3-temporal-{minimal,proof}.md` (**TM**, **TP**); Logkeeper's `verification/kernel/00-guarantees.md` and `4-durability.md` (**LK**, **LK-D**).
The RTDB source abbreviations (SR, FV, CAT, PRG, MW, RR) follow 00 §0.
In addition this draft uses **R7** for `verification/redesign/R7-eraser.md` and **DEI** for `dev/doc/rtdb-default-erasure-inventory.md`.

---

## 0. The answer in one paragraph

What clients, operators and auditors rely on when data is erased comes down to five observations.
(1) No answer contains the erased data after one deadline.
(2) An answer that would have needed it is refused, and never replaced by a different answer.
(3) Everything else keeps working.
(4) After a second, declared bound, no copy the engine controls can be decrypted.
(5) A receipt says exactly what was destroyed.
None of these needs a custody broker, signed rosters, whole-database key rotation, provider version ordering or a legal-hold concept in the engine.
The kernel is **reclamation (RP/RM) with one more name space (keys) and one more reason to end a root (erasure)**, plus the temporal **disclosure gate** (TP T-D1..D3) given a deadline:
- `taint` computes which stored names can contain the erased material.
- `revoke` ends or re-bases every root below the erasure at `a_e + D − Γ`.
- A forced **survivor compaction** replaces the tainted names.
- **A key is destroyed exactly when it is unreachable.** This confirms the brief's hypothesis, with one change: erasure is what makes old keys unreachable, by ending roots on a deadline.
Provider ordering (S3 versions, tombstones, held versions) turns out to matter for erasure **only where keys are stored**. For data objects it is a reclamation (G7) concern.
Custody placement, legal holds, signed attestations, fixed 30-day commitments and key supply belong to the hosted and Bijection layers.

The current code is far from this.
Multi refuses physical erasure whenever any data file is reachable (§1.6 F1).
The code has three different erasure deadlines (F3).
Readers block erasure instead of erasure ending readers (F2).
Default-mode erasure is a gated profile that switches off compaction (F4).

---

## 1. Consumers, delivered guarantees, assumptions

### 1.1 Who observes what

| Observer | What they do | What they rely on | Today (`79843c049f`) |
| --- | --- | --- | --- |
| Data subject, DPO and regulator (through the operator) | Issue `ERASE`; later ask "is it gone?" | After the ERASE ack, a known deadline after which nothing reveals the data. A second bound after which it is unrecoverable. Proof of completion. | Multi refuses erasure whenever files exist (F1). Deadlines differ by mode (F3). The receipt is the `Erasure::Armed { unreadable_by }` status (`tx/src/transact.rs:578`). |
| SQL client with a long view (pgwire cursor, Flight ticket, exact token) | Keeps reading an earlier snapshot | Its answers do not change. If erasure intervenes it gets a **definite** refusal, and only when its query actually needs erased material. | Whole-generation rotation retires every old-generation file, so every read of the old view fails, not only the reads that touch erased data (F5). |
| Client re-admitting an old token after an erasure | Re-runs a report | Same answer or a definite refusal (G5.4) | TP shows the exact-cut path *masks* a later ERASE instead of refusing (TP T3, OD-T1) |
| Recovery operator | Restarts, restores, or declares loss (G9) | Erasure never leaves the database unrecoverable, and they can tell which backups erasure has made unusable | The Lean `RecoveryCustodyHandoff` proves a clean replacement root exists. Backups are not covered by any stated rule (U5). |
| Hosted tenant deleting a database | Disposal | Everything is gone within a bound, with a receipt, even while readers are connected | Retirement refuses while journal or Store reader holds exist: `rtdb/deployment-held` (`db/src/multi/retirement.rs`, `decision::reader_holds_clear`) |
| Fork owner within the same custody domain | Reads an inherited cut | Their own events are unaffected; inherited erased data goes away as it does in the parent | R7 broker cohort with signed selectors (SR increment 7) |
| Auditor or Bijection settlement verifier | Verifies history (G18) | Proofs survive erasure. Verification needs no erased plaintext. | LK keeps leaves and links forever (LK "Links and leaves are never discarded") and leaves erasure to RTDB's keys (LK-D OD-D3 (b)) |
| Bijection compliance | Applies legal holds; routine data reclaim | The engine never erases on its own (G6.2), and can be told not to (G19) | R7: "Bijection's routine reclaim currently issues SQL `ERASE` batches" |

### 1.2 Guarantees this boundary delivers

| G-id | Part delivered | Notes |
| --- | --- | --- |
| **G11.2** | The deadline clause in full: earlier views keep their answers until `a_e + D`. After that, a read that touches erased scope refuses with `rtdb/erased-under-view`. A new admission below an applied ERASE that touches the scope refuses immediately. | The refusal and no-substitution logic is TP's (T-D1..D3). This boundary adds time, the admission position and the precision clause (E5–E8). |
| **G11.3** | Retry receipts and transaction metadata of the erased unit lose their payload | E15 |
| **G11.1, G11.4** | **Consumed, not delivered.** Fresh-view masking is TP T-R9 and T-R10. This boundary contributes the metadata half of noninterference: schema, statistics, receipts and digests (E15, OD-E13). | |
| **G12.1–G12.5** | Full: physical erasure, disposal, receipt, key destruction over a complete inventory, scope in each mode | E1–E4, E10–E14, E18 |
| G6.1 | Precedence: erasure ends obligations below `e`, and holds included. This is SR GC-1's "subject to ordered erasure", made explicit. | E11, OD-E6 |
| G7 | Key names are reclaimed like objects; `R` bounds key destruction | E1, L2 |
| G8, G9 | No key is destroyed before a clean recovery root exists. Backups below `e` are re-based or declared unusable. | E12, OD-E8 |
| G10.5 | Receipts keep `(key, position, outcome)` only | E15, OD-E11 |
| G13 | Every erasure-related refusal is typed | §2.3 |
| G15, G19 | Key domains never span authorities; ERASE needs a capability | OD-E7 |
| G18 | Retained proof material carries no value derived from erased plaintext | E15 |
| G22.3 | The engine half: G6.2, explicit holds as roots that erasure ends, key domains, grants | §2.4 |

### 1.3 The brief's starting hypotheses

| Hypothesis | Verdict |
| --- | --- |
| "After the erasure deadline no read returns erased data" | **Confirmed, and sharpened.** (a) The deadline anchors at the ERASE's recorded append observation `a_e`. It does not anchor at system time `t_e`, which a client may push ahead (G1.4), and it does not anchor at "publication of the erasing generation" (SR Coordinates). See OD-E1. (b) Refusal happens only for queries that **touch** the erased scope (E8). (c) A new admission after apply refuses at once (E6). |
| "Keys destroyed only when no reachable object needs them (reuse the reachability relation)" | **Confirmed.** Keys become names in the reclamation ledger, with an edge from every name to its key (E1). The missing piece was who ends the roots that keep old keys reachable: `revoke`, at the deadline (E11). |
| "Erasure reaches forks within one custody domain" | **Confirmed, with an amendment.** The reach is to every *sharer*, meaning every incarnation whose roots reach a tainted name. It is computed from the ledger, not from a broker roster (E13). The projected ERASE is an ordinary entity-wide ERASE in the sharer (OD-E7). |
| "Custody, FileKms, legal holds and provider ordering are mechanisms" | **Confirmed.** §2.4 gives the split. Provider ordering is not an erasure mechanism for data at all (§2.4, row 7). |

### 1.4 Needs that are under-specified today

- **U1. The deadline anchor.** SR Coordinates says "Erasure starts at publication of the erasing generation". SR owner decision 4 says views keep answers "until the erasure deadline". PRG says "(≤ 120 s)". R7 says "preparation and provider reconciliation may take longer than 120 seconds". A data subject cannot compute when their data stops being visible. See OD-E1.
- **U2. Admission after the erasure.** No document says whether a *new* admission at a cut below an applied ERASE may read erased material before the deadline. See OD-E3.
- **U3. Refusal precision.** Neither G11.2's "a read that needs erased material" nor TP T-D2's "refuses only if needed" holds under whole-generation rotation. Once the old generation is destroyed, the old view cannot read *any* file. See OD-E4 and OD-E5.
- **U4. Metadata leakage.** R7 notes that the survivor schema is "inferred from the surviving row events". No guarantee says that `information_schema`, statistics or `EXPLAIN` estimates of fresh views forget erased rows. The same gap covers retry-receipt body digests (G10.1 binds a body digest) and Multi's Zstandard-before-encryption length signal (MW §4: "uses a Zstandard frame when it reduces the encoded size"). See OD-E13 and OD-E11.
  Logkeeper's per-record masking class bit (CONTRACT §5a) leaks too: its threat analysis is in Logkeeper's `docs/endgame/5-security-tenancy-and-elastic-cells.md` §1.2, "Leakage to the cell operator: the masking bit".
  From it the cell operator can infer, per database, the rate of erasures, notice applications, custody revocations, transfers and destructions, and key-generation destructions, but not which rows, tables or groups they touch.
- **U5. Backups.** G9 relies on "the newest survivor certificate or backup". After key destruction, a backup sealed under destroyed keys cannot be restored. Nothing tells the operator that erasure resets backup coverage. See OD-E8.
- **U6. Client-held copies.** Rows already delivered are outside any engine guarantee. The product contract must say so (G12.1 inventory).
- **U7. Routine retention through ERASE.** R7 says Bijection's routine reclaim issues SQL `ERASE`. A floor advance (G6.2) is the right operation: it has no deadline and no rewrite. See OD-E12.
- **U8. Erasure status.** A DPO needs `erasure_status(d, e)` with a definite terminal receipt. Overdue status must be visible, as G9 makes loss visible. Today only `Erasure::Pending | Armed` exists.
- **U9. Disposal with live readers.** No document says what a connected reader observes when its database is deleted. See OD-E14.

### 1.5 Guarantees nobody relies on

| Promise (where) | Why no consumer needs it | Verdict |
| --- | --- | --- |
| A signed "fixed physical-destruction deadline" with 30-day and 90-second caps, deadline reservations and signed rosters (R7 "Option 2 assertion deadline"; SR increment 7 "signed fixed commitment") | R7: "No such profile is installed today". Its links point to `rust/crates/multi/src/keys/assertion_deadline.rs`, which does not exist at the pin (`git ls-tree` of `multi/src` has no `keys` directory). The commitment to a regulator is a policy statement over the engine's receipt. | **Move** to the Bijection compliance layer (OD-E9) |
| Physical *object* removal (S3 noncurrent versions, upload purges) as part of erasure (`multi/src/application/disposal.rs` `purge_application`: `inventory.require_versioned()`, `inventory.purge(prefix)`) | Under A-keys, ciphertext whose key is destroyed is unreadable. Removing it is G7 (cost), not G12. | **Move** to the reclamation provider adapter |
| Per-step wall-clock stamps in receipts (`ProviderDisposal { journals_retired_at_ms, key_withdrawn_at_ms, serving_prefix_observed_empty_at_ms }`) | An auditor needs the inventory and its dispositions plus the anchor and deadline. Timestamps from unsynchronised clocks prove nothing. | **Fold** into the receipt (E14) |
| "Erasure files" gating, pin gating and serialised erasures (`db/src/multi/rotation.rs`) | Nobody wants erasure to be *unavailable* | **Delete** (§2.5) |

### 1.6 Repository findings this design rests on

- **F1. Multi physical erasure is unavailable whenever a file is reachable.**
  `MultiDatabase::check_erase_storage` returns `Anomaly::unsupported("rtdb/erasure-files", "Erasure needs a rewrite of the referenced files")` when `reachable.requires_file_rewrite()` (`db/src/multi/rotation.rs`).
  `store/src/gc.rs` sets `rewrite_files` for any reachable `ObjectKind::File` or non-empty manifest file list.
  `finish_pending_erasure` calls `rotate_clean_checkpoint(&[])`, which passes no clean files.
  So Multi G12 holds today only for databases whose whole state is in the checkpoint payload.
- **F2. Readers block erasure and disposal.**
  `check_erase_storage` and `rotate_clean_checkpoint` refuse with "Release drained pins before erasing rows" or "before rotating keys".
  `inspect_retirement_cut` refuses with `rtdb/deployment-held` unless `reader_holds_clear(..)`, and the Verus area `replicated_terminal_disposal` certifies that refusal.
  `require_destroyed_generation` serialises erasures: the next one waits for the previous generation's destruction.
  `require_armed_rotation` blocks writes: "Recover the key rotation before admitting writes".
- **F3. Three erasure deadlines.**
  - Multi: `ErasurePlan::new(old, cut, lease_micros, drift_micros)` sets `grant_micros = lease + drift`, measured from the KeyRotate observation (`store/src/erasure.rs`; `rotation.rs` samples `observed_at = self.upper()` "only after seeing KeyRotate commit"). That is about 3.25 s with MW's 3 s grant and 250 ms drift.
  - Default mode: `node/src/database.rs` (around line 687) sets the default erasure grant to `garbage_lifetime` (24 h, `maintenance/src/gc.rs`), or to at least `PLAINTEXT_DELIVERY_WINDOW` = 30 s (`storage/src/sealing/delivery.rs` `GRANT_WINDOW`).
  - Documents: 120 s (PRG, SR increment 7, R7).
  - RP OD-R4 found the default-mode case too.
- **F4. Default-mode erasure is an opt-in profile that switches off maintenance.**
  DEI: `defaultLocalErasure` and `defaultKafkaErasure`. The profile "stops background compaction, derived artefact publication and automatic collection on that residence so the inventory has one publication owner".
  It also excludes "independent exports, plaintext spills, shared decrypted caches".
  "Public physical Erase remains gated on shared Kafka attachments, hosted object storage, external pg-source, copied histories…".
- **F5. Erasure is whole-generation rotation.**
  `Generation { database, number }` (`crypt/src/lib.rs`). `seal` wraps a random data key under the generation and stores the wrapped key *inside the envelope*.
  So destroying any single object's key is impossible, and every erasure rewrites the whole live state under `number + 1` (`ErasurePlan::prepare`).
  SR increment 6 separately introduced "per-publication slots" in vaults, so the code carries two key granularities.
- **F6. FileKms embeds recovery custody.**
  `FileKms` slot states are `Custody::{Unrestricted, Retiring(deadline), Recovery(Held | Released | Abandoned)}` (`crypt/src/file.rs`), and the `Kms` trait has `retain_/require_/release_recovery_key`.
  These are G6 roots stored inside the key service.
- **F7. The key service already enforces deadlines on unwrap.**
  `State::readable(now)` refuses at or after the deadline, `writable()` refuses once retiring (`file.rs`), and `LocalKms` has the same `Active | Retiring { unreadable_by } | Destroyed` (`local.rs`).
  This is the right defence-in-depth primitive, and E16 keeps it.
- **F8. Logkeeper leaves erasure to RTDB.**
  LK-D OD-D3 (b): "Physical reclamation becomes a bounded background duty … RTDB keeps cryptographic erasure."
  LK keeps leaves (digests) and links forever.
  MW §4: application records are sealed under `Context::Journal { lsn }`, while "The control stream stays plaintext JSON."
- **F9. Two erasure error codes.** TP T6: `rtdb.temporal/erased-assertion` alongside `rtdb/erased-under-view` (`crypt/src/lib.rs` `erased_under_view`).
- **F10. Query spills are already erasure-safe.** DEI: "each spill file is encrypted under a key made for that file and held only in the query's memory" (`query/src/spill.rs`).

### 1.7 Assumptions (00 §1 ids)

- **A-keys** (00), sharpened into a refinement obligation on every `KeyService`.
  `destroy(k)` is irreversible across the provider's replicas, snapshots, backups and object versions.
  `S3KeyCustody.tla` models exactly the failure where a versioned vault keeps the historical key object, and `FileKms::open_replicated` spans three domains.
  This is the **only** place where provider versioning matters for G12.
- **A-crypto.** AEAD ciphertext under a random key and nonce is indistinguishable from random. So leaf digests over ciphertext (LK) reveal nothing once the key is destroyed.
- **A-clock(ε)**, used only for the deadline `a_e + D`, the grant period `Γ` and the physical bound `P`. No safety law except E5, E16 and the key service's deadline takes a time argument.
- **A-obj, A-node, A-log** as used by the reclamation drafts. Revocation and the domain's erasure index are ledger state, linearised by the ledger CAS.
- **A-sync**, for liveness L1–L3 only.
- **Premises from other boundaries:**
  - TP T-A4: a representation that drops an event keeps an ERASE that masks it.
  - TP T-D1..D3, the disclosure laws.
  - P4: compaction is `α`-preserving.
  - RP R1: `condemn` only unreachable names.
  - G1.4: the append observation is recorded in the batch.

---

## 2. The minimal kernel

### 2.1 Idea

One sentence: **erasure is reclamation with a deadline.**
1. ERASE commits in `H_d` at position `e` (G6.2). From that position `Fold` masks the scope (TP).
2. `taint(e)` names every stored name that can contain pre-`e` material of the scope.
3. A forced survivor compaction writes clean replacements for the tainted names (an `α`-preserving step under fresh names and fresh keys).
4. At `a_e + D − Γ`, `revoke(e)` re-bases onto survivors, or ends, every root whose cut is below `e` and which reaches a tainted name. Read, Process, Hold, Recovery, Fork and backup roots are all included.
5. Tainted names and their keys are then unreachable. The ordinary collector condemns them, and settling a `Key` name calls `KeyService::destroy`.
6. A receipt is issued when every key in the inventory is observed destroyed.

The disclosure gate turns the deadline into client-observable behaviour, and `Γ`-bounded key grants make it hold on paused or stale nodes.

### 2.2 State

This extends RP §2.1's `Ledger`. The reclamation draft keeps one ledger per incarnation. I need one per **custody domain**, because shared names are reachable from several incarnations. That is a coordination point (§8 C3).

```
Domain     = opaque 128-bit; incarnations ⊆ Domain is a partition (G15: one domain never spans authorities)
Name       = Obj{producer, seq} | Pos{inc, p} | Key{domain, slot}         -- Key added to RP's Name
keyOf      : Name(Obj|Pos) → Name(Key)        -- immutable, recorded at alloc; Pos keys are per journal segment
Anchor     = { inc : Inc, pos : Pos, obs : Time }   -- obs = recorded append observation of the ERASE batch
Erasure    = { anchor : Anchor, scope : Finset Iid, origin : Option Anchor }  -- origin set iff projected
mayHold    : Name → Iid → Bool               -- over-approximation decoded from manifests (trie IID paths, block IID sets, segment ranges)
derived    : Name → Finset Name               -- artefacts computed from a name (search runs, statistics, serving images)
KeyState   = Live | Retiring{until : Time} | Destroyed     -- per Key name; mirrored by the KeyService

DomainLedger = RP.Ledger with
  erasures  : Finset Erasure                  -- append-only; the domain's erasure index
  survivors : Erasure ⇀ Cut                   -- per incarnation: the cut at which clean survivors are published
  keys      : Name(Key) ⇀ KeyState
  receipts  : Erasure ⇀ Receipt
Root (RP) gains  admitted : Pos  (applied head of the admitting node at admission)
ReleaseReason (RP) gains  Erased(Anchor)
```

This is the entire added state.
Everything else, including custody rosters, brokers, signed joins, rotation records and recovery-key custody, is deleted or moved (§2.5).

### 2.3 Primitives (exact signatures)

Every primitive below is pure and total. The shell does the I/O.

```rust
// rust/crates/storage/src/reclaim/erase.rs   (pure; extends RP's reclaim::decide)
pub fn taint(s: &DomainLedger, e: &Erasure, idx: &ContentIndex) -> Taint;
    // Taint { names: BTreeSet<Name>, keys: BTreeSet<KeyName>, sharers: BTreeSet<Inc> }.
    // names = least set ⊇ { n ∈ alloc | n created by an incarnation sharing e's material,
    //                        ∃ i ∈ e.scope. idx.may_hold(n, i) ∨ idx.unknown(n) }
    //       ∪ { Pos{inc,p} | p < e.anchor.pos, inc ∈ sharers }      -- every earlier journal position
    //   closed under  m ∈ names ∧ m ∈ derived(n)⁻¹ ⇒ n ∈ names.     -- an artefact computed from a tainted name is tainted
    // keys = keyOf[names]; sharers = { f | ∃ live root of f whose seeds reach names }.
pub fn record(s: &DomainLedger, e: Erasure) -> Result<DomainLedger, Refusal>;
    // CAS append to `erasures`; also used for projected erasures (origin = Some).
pub fn publish_survivors(s: &DomainLedger, e: &Anchor, inc: Inc, cut: Cut, clean: &Closure) -> Result<DomainLedger, Refusal>;
    // clean.names ∩ taint(e).names = ∅ and cut ≥ e.pos (in inc's history); records survivors[e][inc] = cut.
pub fn revoke(s: &DomainLedger, e: &Anchor, now: Time, d: Dur, gamma: Dur) -> Result<DomainLedger, NotDue>;
    // Requires now ≥ e.obs + d − gamma. For every live root r with cut(r) < e.pos (in r's incarnation's order)
    // whose seeds reach taint(e).names:
    //   r.kind ∈ {Read, Process, Hold, Point, Backup} and survivors published for r's incarnation
    //        → rebase: seeds := survivors closure restricted to cut(r);
    //   r.kind = Recovery → replaced only by publish_survivors' clean recovery root (E12);
    //   r.kind = Fork for a sharer that has applied its projected erasure → rebase as above;
    //   otherwise → release(r, Erased(e)).
    // Hold roots are revoked like any other root (OD-E6).
pub fn may_destroy(s: &DomainLedger, at: Version, k: KeyName, closure: &Closure) -> Result<Condemned, Refusal>;
    // = RP::condemn restricted to Key names, plus: if k ∈ taint(e).keys for some e then
    //   ∃ Recovery root R with closure(R) ∩ taint(e).names = ∅ and cut(R) ≥ ack_frontier (E12).
pub fn receipt(s: &DomainLedger, e: &Anchor, observed_destroyed: &BTreeSet<KeyName>) -> Option<Receipt>;
    // Some iff taint(e).keys ⊆ observed_destroyed. Receipt { domain, anchor, deadline, scope_digest,
    //   inventory_digest, keys: Vec<(KeyName, Disposition)>, sharers, survivors }.
pub fn erasure_status(s: &DomainLedger, e: &Anchor, now: Time, p: Dur) -> Status;
    // Pending{phase} | Overdue{blocker} (now > obs + D + P without receipt) | Complete(Receipt).

// rust/crates/temporal/src/disclose.rs   (pure; TP's `disclose`, given time and admission)
pub fn erase_gate(view: ViewBasis, touched: &IidSet, erasures: &[Erasure], now: Time, d: Dur) -> Gate;
    // ViewBasis { inc, cut, admitted }.  Gate::Open | Gate::Refuse(ErasedUnderView)
    // Refuse iff ∃ E ∈ erasures in the view's domain with view.cut < E.pos(view.inc)
    //   ∧ touched ∩ E.scope ≠ ∅ ∧ (view.admitted ≥ E.pos(view.inc) ∨ now ≥ E.anchor.obs + d).

// rust/crates/crypt/src/key_state.rs   (pure; shared by FileKms, LocalKms and every KeyService adapter)
pub enum KeyState { Live, Retiring { until: i64 }, Destroyed }
pub fn readable(s: KeyState, now: i64) -> bool;          // Live ∨ (Retiring{u} ∧ now < u)
pub fn writable(s: KeyState) -> bool;                    // Live
pub fn retire(s: KeyState, until: i64) -> Result<KeyState, Conflict>;  // idempotent for the same `until`; never extends
pub fn destroy(s: KeyState) -> KeyState;                 // → Destroyed; terminal

// rust/crates/crypt/src/grant.rs   (pure)
pub struct KeyGrant { key: KeyName, root: RootId, until: i64 }
pub fn issue(root_live_at: Version, now: i64, gamma: i64) -> KeyGrant;   // until = now + gamma
pub fn admits(g: &KeyGrant, now: i64) -> bool;                            // now < g.until (Verus read_lease law)
```

**Port (the platform supplies the implementation).**
```rust
#[async_trait] pub trait KeyService {           // replaces `Kms` (crypt/src/lib.rs)
    async fn create(&self, k: KeyName) -> Result<DataKey>;               // fresh random key, stored only in the vault
    async fn open(&self, k: KeyName, now: i64) -> Result<DataKey>;      // refuses unless readable(state, now)
    async fn retire(&self, k: KeyName, until: i64) -> Result<()>;
    async fn destroy(&self, k: KeyName) -> Result<()>;
    async fn destroyed(&self, k: KeyName) -> Result<bool>;
    fn attests_non_retention(&self) -> bool;     // A-keys: no snapshot, version or backup keeps destroyed keys
}
```
The envelope header names the `KeyName`. The key never travels inside the envelope (§2.5 row 1).

**Error contract (G13).**
- `rtdb/erased-under-view` is the only code for withheld history. It merges TP's `rtdb.temporal/erased-assertion` (OD-T5).
- `rtdb/basis-retired { cause: Erased(anchor) }` is returned when revocation *ended* a root rather than re-basing it (RC OD-RC7).
- `rtdb/erasure-overdue` is a status, never a query error.

### 2.4 Which mechanisms belong to the engine, and which to the platform

| # | Mechanism | Owner | Reason |
| --- | --- | --- | --- |
| 1 | Key domains: identity, membership of incarnations, a domain never spanning two authorities | **Engine** (`storage::reclaim`, `multi` for incarnations) | Only the engine knows which names share bytes (DEC-7). G12's unit. |
| 2 | `taint`, `revoke`, survivor compaction, `erase_gate`, `KeyGrant`, receipts | **Engine** | The observable G11.2 and G12 laws |
| 3 | Sealing every durable unit, sealed spills, no shared plaintext caches beyond a grant | **Engine** (`crypt`, `storage`, `query`) | E2. Only the engine writes bytes. |
| 4 | Key *supply*: `KeyService` implementations (cloud KMS, HSM, `FileKms`, `FileKms::open_replicated`, vault backup exclusion) | **Platform** (hosted operator; Bijection FileKms authority) | 00 G12: "Key *supply* is the platform's". The engine ships `FileKms` and `LocalKms` as reference providers and a refinement test suite (§5). |
| 5 | Legal holds: whether to issue ERASE, floor advances or disposal while a hold is in force | **Bijection** (G22, OD-14) | The engine's only contributions are G6.2, ERASE capabilities (G19) and holds as roots that erasure ends (OD-E6) |
| 6 | Custody placement, release, carriers, "Original" owners, custody groups (`CustodyVault`, `Context::CustodyValue`) | **Bijection** (00 row 8, OD-13) | Application semantics. G12 needs domains only. |
| 7 | Provider ordering for **data objects**: S3 noncurrent versions, delete markers, tombstones, held versions, Object Lock, exact retirement retries (SR increments 4–6; `s3/src/versions/retirement_decision.rs`; `disposal.rs` `purge_application`) | **Engine reclamation adapter** (G7, G20.4 cost) | Under A-keys, destroying the key settles G12. Ciphertext persistence affects cost only. Object Lock retention is a platform bucket policy, and it must never be applied to key storage. |
| 8 | Provider ordering for **key storage** (`S3KeyCustody.tla`: a historical key version) | **Platform**, as an A-keys refinement obligation the engine checks at startup (`attests_non_retention`, OD-E15) | This is the one place where versioning breaks erasure |
| 9 | Signed destruction attestations, fixed commitments, 30-day physical deadlines, per-tenant compliance reports (R7 Option 2; SR increment 7 signed completion) | **Bijection compliance layer**, signing over the engine receipt | The receipt states facts. Signing and regulatory promises are policy (OD-E9). |
| 10 | Who may ERASE or dispose (capability issuance) | **Hosted gateway** (G19). The engine checks one capability at admission. | 00 row 9 |
| 11 | Routine retention | **Bijection** issues floor advances, not ERASE (OD-E12) | U7 |

### 2.5 Deleted, merged and moved

**[Codex]** marks code in the Codex lane (`server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement).

| # | Mechanism (where) | Verdict | Destination and reason |
| --- | --- | --- | --- |
| 1 | Whole-generation keys with the wrapped key inside the envelope (`crypt::seal`, `Generation { database, number }`) | **Replace** | One `KeyName` per stored name (object) and per journal segment (OD-E5). Envelope header `RTDBE\x02` names the key. Granularity then follows reachability. |
| 2 | Whole-database clean-checkpoint rotation: `store/src/erasure.rs` `ErasurePlan`, `PreparedErasure`; `db/src/multi/rotation.rs` (`rotate_clean_checkpoint`, `finish_key_rotation`, `ArmedRotation`, `Record::KeyRotate`, `Record::KeyRetirement`); `db/src/replay.rs` `Rotation` | **Fold** | taint + survivor compaction + revoke + collector. A journal segment key changes at each checkpoint, which keeps the useful part of rotation. **[Codex]** for `db/src/multi`; `store` is outside the lane. |
| 3 | `rtdb/erasure-files` unsupported, pin refusal, `require_destroyed_generation`, `require_armed_rotation` write block (`rotation.rs`) | **Delete** | F1, F2. Erasures batch, and writes never wait for them. **[Codex]** |
| 4 | `Erasure::{Pending, Armed}` in transaction receipts (`tx/src/transact.rs:578`); `complete_erase_receipt` | **Replace** | The ERASE ack is an ordinary G3 ack carrying `{anchor, deadline}`. Progress is `erasure_status`. `tx` is outside the lane; `db/src/multi` is **[Codex]**. |
| 5 | Recovery-key custody in the key service: `RecoveryKeyHold`, `retain_/require_/release_recovery_key`, `abandon_recovery_key`, `Custody::Recovery(..)`, `require_generation_retirement`, `provisioned_generations` census (`crypt/src/lib.rs`, `file.rs`) | **Fold** | Recovery roots in the ledger (RP `Kind::Recovery`). The key service keeps four operations. Callers are in Multi recovery **[Codex]**. |
| 6 | `CustodyVault` and `Context::CustodyValue` (`crypt/src/custody.rs`); `crypt/src/custody_provider.rs` (`verify_family_placement`, `verify_private_replay`) | **Move** | Bijection adapter (00 row 8) |
| 7 | `crypt/src/receiver_clock.rs` | **Delete** | 00 row 10 |
| 8 | `crypt/src/store_watch_drain.rs` | **Move** | Store adapter (00 row 16) |
| 9 | Credential-separated replay broker, domain membership ledger, root-signed selectors, worker join signatures, durable custody roster, "joined drain" (SR increment 7; R7 "Installed journal adapter") | **Delete** | `sharers` and `revoke` compute the same roster from the ledger, and `Γ` grants replace signed drain joins. 00 row 4 already deletes the broker. **[Codex]** for `server/src/multi/dependent_custody/**`. |
| 10 | Local archive broker: capture-key revocation and scheduled expiry (R7 "Operation-only capture revocation") | **Delete** | Independent exports get their own domain. Scheduled expiry is `retire(k, until)`. |
| 11 | Per-provider slot withdrawal, last-slot census, enrolled terminal S3 exact retirement as erasure steps (SR increment 6) | **Fold** | `may_destroy` plus RP `condemn`/`settle` on Key names. Provider ordering for objects goes to row 7 of §2.4. |
| 12 | Default erasure profiles: `defaultLocalErasure`, `defaultKafkaErasure`, enrollment, `PHYSICAL_ERASURE` write feature, maintenance shut-off (DEI; `storage/src/sealing/classic/local_erasure.rs`, `storage/src/local_erasure.rs`, `replication/src/default_erasure/**`, `replication/src/driver/default_erasure_runtime.rs`) | **Fold** | Always-on kernel in default mode once frames are sealed (OD-15, OD-E10). Survivors are compaction, so maintenance stays on. |
| 13 | Kafka erasure route with reference evidence and broker-floor settlement (`kafka/src/erasure.rs`, `storage/src/sealing/classic/{kafka_retirement,kafka_references}.rs`) | **Fold** | Segment keys, `DeleteRecords` after `condemn`, destroy segment keys (RM OD-R5 infinite retention) |
| 14 | Default erasure grant = `garbage_lifetime` (`node/src/database.rs` ~687) | **Delete** | `D` (OD-E2). **[Codex: node]** |
| 15 | Multi deadline = `lease + drift` after KeyRotate (`ErasurePlan::retirement`) | **Delete** | `a_e + D` |
| 16 | Disposal pipeline (`multi/src/application/disposal.rs`): terminal readback, generation census, `purge_application`, retire(0) and destroy loops, stream delete, `ProviderDisposal` timestamps; `db/src/multi/retirement.rs` `inspect_retirement_cut` refusals | **Fold** | `dispose(d)` is ERASE(all) at the terminal cut, then `End` (LK OD-4), then release of every root of `d`. Objects go through G7; the receipt is E14. **[Codex]** |
| 17 | `reader_holds_clear` and Verus area `replicated_terminal_disposal` control `allow_a_live_journal_hold` | **Invert** | Readers get `D`, then are revoked (OD-E14). **[Codex]** |
| 18 | Read lease, plaintext half (`storage/src/read_lease.rs`, `lease_decision.rs`; `sealing/delivery.rs` `ReleasePermit`, `PLAINTEXT_DELIVERY_WINDOW`) | **Keep, rename** | `KeyGrant` with `Γ` = the existing 30 s window. RM D5 hands it to this boundary. |
| 19 | Sealed spill (`query/src/spill.rs`) | **Keep** | An instance of E2 |
| 20 | Erasure-specific survivor builder (R7 "SQL staging rebuilds the selected placement's primary survivor closure"; DEI "existing SQL survivor builder") | **Fold** | Compaction restricted to tainted names (P4 `α`-preservation, T-A4) |
| 21 | Two deadlines, provider target and fixed commitment (00 row 28) | **Param** | `D` (views), `P` (physical, an SLO), `Γ` (internal) |
| 22 | `tokens.rs` (`rtdb_v1` claim tokens, AES-SIV) | Out of this boundary | Its key generation must still be a `KeyName` in its domain. Destroyed with disposal. |

---

## 3. Core laws (Lean-ready), Lean modules and existing models

### 3.1 Definitions (sketch for `RTDB.Erase.Defs`)

```lean
namespace RTDB.Erase
open RTDB.Core RTDB.Reclaim

structure Anchor where inc : Inc; pos : Pos; obs : Time
structure Erasure where anchor : Anchor; scope : Finset Iid; origin : Option Anchor

/-- Pre-erasure material in incarnation `f`'s history (TP: `pre x`). -/
def Material (H : Inc → History) (E : Erasure) (f : Inc) (ev : Event) : Prop :=
  ev ∈ events (H f) ∧ ev.iid ∈ E.scope ∧ ev.coord < (posIn H f E).coord

structure Repr where
  names    : Finset Name
  content  : Name → Finset Event          -- ghost: the events a name's bytes encode
  mayHold  : Name → Iid → Bool            -- decoded over-approximation
  derived  : Name → Finset Name           -- inputs of an artefact
  keyOf    : Name → KeyName

def taint (R : Repr) (E : Erasure) (sharers : Finset Inc) : Finset Name := lfp (fun T =>
  {n ∈ R.names | ∃ i ∈ E.scope, R.mayHold n i} ∪ journalBelow E sharers ∪
  {n ∈ R.names | ∃ m ∈ T, m ∈ R.derived n})

structure View where inc : Inc; cut : Pos; admitted : Pos
def touches (q : Query) (b : Basis) (E : Erasure) : Prop := (touched q b ∩ E.scope).Nonempty
```

### 3.2 Laws

Notation: `D` is the view deadline, `Γ < D` the grant period, `P` the physical bound, `s →* s'` the kernel's step relation (RP steps plus `record`, `publish_survivors`, `revoke`, key steps).
Every safety law is stated over all reachable states, so it is an inductive invariant proof.
TLC checks the liveness laws L1–L3 (§3.4).

**Keys and sealing (G12.4, G6.1)**
- **E1 `key_destroyed_only_unreachable`.** `step s (.destroy k) s' → k ∉ reach s`.
  This is RP R1 instantiated at `Name.key`, with edges `n ↦ keyOf n`.
  Corollary: a key of a name reachable from a live root, including a Hold, Fork or Recovery root, is never destroyed.
- **E2 `durable_names_are_sealed`.** `n ∈ alloc s → durable n → ∃ k, keyOf n = k ∧ k.domain = domainOf n.inc`.
  In Rust this is a type law: no `ObjectStore::put` or journal `append` accepts plaintext.
- **E3 `fresh_names_use_live_keys`.** `step s (.alloc n) s' → keys s (keyOf n) = .live ∧ keyOf n ∉ keysEverUsed s`.
  Keys are never shared across names except journal positions of one segment.
- **E4 `taint_complete`.** `ev ∈ R.content n → Material H E f ev → f ∈ sharers → n ∈ taint R E sharers`.
  It needs a premise `mayHold_sound : ev ∈ R.content n → R.mayHold n ev.iid`, a refinement obligation on each manifest decoder.
  Plus closure: `m ∈ taint R E S → m ∈ R.derived n → n ∈ taint R E S`.

**Disclosure (G11.2, G5.4; refines TP `Temporal.Disclose`)**
- **E5 `no_disclosure_after_deadline`.** `observe v q τ = .rows rs → v.cut < E.pos v.inc → touches q v E → τ < E.anchor.obs + D`.
- **E6 `admission_after_apply_refuses`.** `v.admitted ≥ E.pos v.inc → v.cut < E.pos v.inc → touches q v E → observe v q τ = .refused .erasedUnderView`.
- **E7 `no_substitution`.** `observe v q τ = .rows rs → rs = Ref q (Fold (H v.inc)[..v.cut])`.
  This is TP T-D1 re-exported: erasure never yields absence, an older winner or a different cut.
- **E8 `refuse_only_if_touched`.** `survivorsPublished s E v.inc → (∀ E ∈ erasures s, ¬ touches q v E) → observe v q τ ≠ .refused .erasedUnderView`.
  It can still refuse with `basis-retired` for a non-erasure cause.
- **E9 `rebase_equiv`.** `¬ touches q v E → Ref q (Fold H[..c]) = Ref q (α (survivors R E) ↾ c)` for `c < E.pos`.
  Proof sketch: per-entity isolation (G4), TP T-R9 `erase_as_if_never`, the positional cut on survivors (survivors keep original positions), and P4 for the compaction step.
  E8 depends on this lemma.

**Physical erasure (G12.1–G12.3)**
- **E10 `survivors_clean_and_exact`.** `∀ n ∈ (survivor R E).names, ∀ ev ∈ content n, ¬ Material H E f ev`, and `α (survivor R E) = α R` at every cut `≥ E.pos`.
  Survivors are an ordinary representation step that drops masked events and keeps the ERASE marker (T-A4).
- **E11 `revoke_clears_taint`.** `step s (.revoke E τ) s' → τ ≥ E.anchor.obs + D − Γ → ∀ r ∈ roots s', seeds r ∩ taint E = ∅ ∨ (r.kind = .head ∧ r.inc ∈ sharers ∧ ¬ applied s' r.inc E)`.
  Every Hold root falls under this law (OD-E6).
- **E12 `clean_recovery_before_destroy`.** `step s (.destroy k) s' → k ∈ (taint E).keys → ∃ r ∈ recoveryRoots s, closure s r ∩ taint E = ∅ ∧ r.cut ≥ ackFrontier s`.
  This ports `RecoveryCustodyHandoff.step_preserves_joint_safety` and `recovery_and_deadline_exclude_the_same_suffix_unit`.
  Corollary with G8: after any destruction, `restore (checkpoint r)` replays to `Fold H[..h]` with `h ≥` every acknowledged position.
- **E13 `projection_exact`.** For a sharer `f`, the projected erasure is `Erasure { anchor := ⟨f, e_f, obs_f⟩, scope := E.scope, origin := some E.anchor }`, and `deadline f = E.anchor.obs + D`: the origin's anchor, not the sharer's.
  The scope is entity-wide (OD-E7 (a)).
  A projection never erases an iid outside `E.scope`.
- **E14 `receipt_sound`.** `receipt s E = some ρ → ρ.inventory = (taint (repr s) E (sharers s E)).keys ∧ ∀ k ∈ ρ.inventory, keys s k = .destroyed ∧ ρ.domain = domainOf E.anchor.inc`.
  Never `some` while any inventory key is `live` or `retiring`.
- **E15 `erased_payload_noninterference` (metadata).** Let `H ≈_E H'` mean the two histories differ only in the payload of events in `Material E`.
  Then `meta (Fold H) = meta (Fold H')` for `meta` = retained retry receipts `(key, principal, position, outcome)`, transaction metadata, fresh-view schema and statistics, control-stream records and erasure receipts.
  Leaf digests are modelled as functions of fresh-randomness ciphertext (A-crypto, an axiom in the model).
  This covers G11.3, the metadata part of G11.4 and the G18 interaction.

**Deadline mechanics (A-clock is used only here)**
- **E16 `grant_bounds_use`.** `uses g τ → τ < g.until`, `g.until = issuedAt g + Γ`, and `renew g τ → live (ledgerAt τ) g.root`.
  With E11 timing this gives: no key grant for a root revoked at `a + D − Γ` is usable at `a + D`.
  Key service: `retire k u → ∀ τ ≥ u, ¬ readable (state k) τ` (the shell arms `u = a + D` after survivors are published).
- **E17 `deadline_anchor`.** `deadline E = E.anchor.obs + D`, where `obs` is the recorded append observation.
  For any client-supplied system time `t_e`, `deadline E ≤ obs + D`: a leading `t_e` cannot extend the window.
- **E18 `disposal_is_total_erasure`.** `dispose d = erase (all d) at terminal; end d; release (rootsOf d)`.
  After revocation, `reach s ∩ ownedOnly d = ∅`. Names still shared with a sharer appear in the receipt's `retained_by_sharer` list.

**Liveness (TLC with fairness, stated in Lean as enabledness lemmas)**
- **L1.** Under A-sync, `publish_survivors E f` happens for every sharer within `P_build`.
- **L2.** Every key in `(taint E).keys` reaches `.destroyed` by `obs + D + P`, where `P ≥ P_build + R + P_kms` (RP's `R`).
- **L3.** Every sharer commits its projected ERASE within `P_proj ≤ D − Γ`. If it cannot, `erasure_status` reports `Overdue { blocker: sharer }`, and no law above is weakened.

### 3.3 Lean modules

The modules sit under 00 §7's package `RTDB`, between `RTDB.Reclaim` and `RTDB.Multi`.

```
RTDB/Erase/Defs.lean        Anchor, Erasure, Material, Repr fields, taint (lfp), View, touches      imports Core.Temporal, Reclaim.Defs
RTDB/Erase/Keys.lean        KeyState, retire/destroy, KeyGrant, A-keys as a structure (KeyService model)   E3, E16
RTDB/Erase/Taint.lean       taint monotonicity, closure, completeness                                E4
RTDB/Erase/Disclose.lean    erase_gate; refines Temporal.Disclose.observe with time and admission    E5–E8
RTDB/Erase/Rebase.lean      survivors as a Repr step; rebase equivalence                             E9, E10
RTDB/Erase/Step.lean        record, publish_survivors, revoke, destroy, receipt as Reclaim.Step extensions   E1, E2, E11–E14, E17, E18
RTDB/Erase/Recovery.lean    port of RecoveryCustodyHandoff                                           E12
RTDB/Erase/Meta.lean        ≈_E and metadata noninterference                                         E15
RTDB/Erase/Trace.lean       #eval generator for §5 traces
```
`RTDB.Multi` imports `RTDB.Erase` for sharers and disposal of incarnations (G15, G16).

### 3.4 Existing models: keep, port or retire

| Model (tool) | Verdict | Where it goes |
| --- | --- | --- |
| `verification/lean/RecoveryCustodyHandoff.lean` | **Port** | `RTDB.Erase.Recovery` (E12). Its unit-identity abstraction maps to names and keys. |
| `verification/lean/History.lean` `erase_masks_older_events`, `erase_does_not_mask_other_keys`, `erased_history_cannot_change_fresh_answer` | **Port** (TP's job) | `RTDB.Core.Temporal`. Used by E9. |
| `verification/lean/GenerationRetention.lean` | **Fold** into `RTDB.Reclaim` | It is reader retention, not erasure |
| `verification/multi/compose/ForkCustody.lean` (`dependent_publication_is_in_the_source_domain`, `export_refuses_before_reencryption`) | **Port** | `RTDB.Erase.Defs` domain laws (G12, G16). 00 §7 agrees. |
| `verification/tla/ErasureCustody.tla` | **Restate, then retire** | Its properties (successor before commit, unresolved copy, export independence, old view) become E10–E12 and the domain law. A bounded run of the new erasure actions goes into `RTDB.tla`. |
| `verification/tla/RecoveryCustodyHandoff.tla` | **Retire** after the Lean port | E12. Lean covers arbitrary unit sets. |
| `verification/tla/CaptureKeyRevocation.tla`, `CaptureScheduledExpiry.tla` | **Retire** | Archive broker deleted (§2.5 row 10). Scheduled expiry is the E16 key-service clause. |
| `verification/tla/S3KeyCustody.tla` | **Keep as provider qualification**, outside `RTDB` | The A-keys refinement for S3-hosted vaults (§2.4 row 8). Its `ignore_versioning` mutation is the canonical negative control. |
| TLA `RetirementPublication`, `ResidenceRetirement`, `TombstoneDisposal`, `UnversionedRetirement`, `Hosted*Retirement`, `TerminalRetirementAdmission` | **Not erasure** | Reclamation provider adapter (RP), per §2.4 row 7 |
| TLA `ExactTemporalCutErasureReach.cfg` | **Keep as negative control** | TP OD-T1: masking at an exact cut must now fail |
| `verification/ordered-index/ErasureRelease.tla`, `ErasureCleanup.tla` | **Move** with the Store adapter (00 row 16, RC) | Restated as `RTDB.Erase` instances |
| `verification/multi/tla/RTDBReplayPermit*` (`ErasedMarker` cfg) | **Retire** with the replay permit (00 §7) | |
| Verus `read_lease` | **Keep, re-link** | `RTDB.Erase.Keys.grant_admits` (E16) |
| Verus `replicated_terminal_disposal` | **Rewrite** | Its `reader_holds_clear` law certifies the refusal OD-E14 removes. The new law is `may_destroy` for disposal. **[Codex]** files. |
| Verus `replay_deadline` ("Replacement writers inherit the deadline of the pending command") | **Re-link** to E17 | The original anchor survives writer change. `multi/src/replay_deadline.rs` is **[Codex]**. |
| Verus `temporal_admission` | TP's verdict | The erase law at an exact cut becomes a negative control |
| Verus-annotated `crypt/src/aad.rs` (`associated_prefix`, `journal_binding`) | **Keep**, extended | AAD binds `KeyName` and name identity. Becomes area `envelope`. |
| Verus-annotated `multi/src/application/disposal/decision.rs` `confirms_terminal` | **Fold** into `End` handling | LK OD-4. **[Codex]**. |

No Alloy, Maude, mCRL2, HyperLTL or SMT model concerns this boundary.
FV's suggestion of a hyperproperty for OPT-3 is met by E15: a Lean relation between two histories, so no HyperLTL tool is needed.

---

## 4. Rust shape

### 4.1 The verified kernel (pure, sans-IO)

| File | Functions | Lean | Verus area |
| --- | --- | --- | --- |
| `rust/crates/crypt/src/key_state.rs` (new) | `readable`, `writable`, `retire`, `destroy` | `Erase.Keys` | `key_state` |
| `rust/crates/crypt/src/grant.rs` (new; absorbs `storage/src/lease_decision.rs` `lease_admits`) | `issue`, `admits` | `Erase.Keys.grant` | `read_lease`, renamed `key_grant` |
| `rust/crates/crypt/src/aad.rs` | `prefix`, `bind_name` (replaces `bind_journal` and the generation prefix) | `Erase.Defs` (injectivity) | `envelope` |
| `rust/crates/storage/src/reclaim/erase.rs` (new; beside RP's `decide.rs`) | `taint`, `record`, `publish_survivors`, `revoke`, `may_destroy`, `receipt`, `erasure_status` | `Erase.Step`, `Erase.Taint` | `erase_plan` |
| `rust/crates/temporal/src/disclose.rs` (TP's module) | `erase_gate` | `Erase.Disclose` | `temporal` (TP's merged area) |
| `rust/crates/tx/src/erase.rs` (new, extracted from `transact.rs`) | `apply_erase(state, batch) -> state`: masks scope, strips receipt payloads, records `Anchor { obs }` | `Core.Fold` with `Erase.Meta` | `idempotency_window` (extended by EV-RCPT) |

### 4.2 The shell (thin, unverified, trace-validated)

- **Commit hook** (`tx`, `replication` in default mode; `db/src/multi` **[Codex]**). The ERASE batch is resolved like any batch (G2). The ack carries `{anchor, deadline}`.
- **Erasure driver** (`maintenance/src/erase.rs`, new). It reads the ledger, calls `taint`, then:
  - schedules survivor compaction for the tainted names (the ordinary compactor job API, restricted input set);
  - calls `publish_survivors`;
  - arms `KeyService::retire(k, a + D)` for tainted keys whose names have survivors;
  - calls `revoke` when `now ≥ a + D − Γ`;
  - leaves condemnation to the ordinary collector.
  It is about 200 lines of I/O around the pure calls.
- **Collector** (RP's). For `Key` names, `settle` calls `KeyService::destroy` and then `destroyed`. This is the only destroy call site, and it takes `Condemned` (RP: "never a bare key").
- **Read path** (`query`, `pgwire`, `flight-sql`). Admission records `admitted = applied head`. Each scan passes `touched` IIDs, which come from the candidate set (TP T-A3), to `erase_gate`. Plaintext delivery holds a `KeyGrant`.
- **Sharer projection** (`multi` **[Codex]**). For each `f ∈ sharers`, submit `ERASE(scope)` with `origin = Some(anchor)` through `f`'s ordinary writer.
- **Default mode.** Kafka frames and local log segments are sealed per segment key (OD-15). Trim uses `DeleteRecords` after `condemn` of `Pos` names (RM OD-R5).

Nothing in the shell decides *whether* to destroy, revoke or disclose. It only performs what a pure function returned.

### 4.3 Verus laws

| ID | Area | Statement (ensures) |
| --- | --- | --- |
| EV-KEY-READ | `key_state` | `readable(s, now) == (s is Live) \|\| (s is Retiring && now < s.until)` |
| EV-KEY-WRITE | `key_state` | `writable(s) == (s is Live)` |
| EV-KEY-MONO | `key_state` | `retire` maps `Live` to `Retiring{u}`, `Retiring{u}` to itself, and refuses `Retiring{u'≠u}` and `Destroyed`. Nothing returns to `Live`. |
| EV-KEY-TERMINAL | `key_state` | `destroy(s) is Destroyed`; `forall now, !readable(Destroyed, now)` |
| EV-GRANT | `key_grant` | `admits(g, now) == now < g.until`; `issue(..).until == now + gamma` (checked add) |
| EV-TAINT-CLOSED | `erase_plan` | the output contains every direct hit and is closed under `derived⁻¹` (loop invariant with `decreases` on the unvisited set) |
| EV-TAINT-UNKNOWN | `erase_plan` | a name with `unknown` content is in the output (RP R10: "missing edges = whole scope") |
| EV-REVOKE | `erase_plan` | every root in the output is disjoint from `taint` or is an unapplied sharer head; requires `now >= obs + d - gamma` |
| EV-DESTROY | `erase_plan` | `may_destroy` is `Ok` only if `k ∉ closure`, `closure.version == ledger.ver`, and the clean recovery root condition holds for tainted `k` |
| EV-RECEIPT | `erase_plan` | `receipt` is `Some` only if `taint.keys ⊆ observed_destroyed` |
| EV-GATE | `temporal` | `erase_gate` returns `Refuse` iff `∃E: cut < E.pos ∧ touched ∩ scope ≠ ∅ ∧ (admitted ≥ E.pos ∨ now ≥ E.obs + d)` |
| EV-ANCHOR | `erase_plan` | `deadline == obs + d` with checked arithmetic; the argument is never `t_e` |
| EV-RCPT | `idempotency_window` | after `apply_erase`, no receipt of an erased unit carries a body digest or payload |
| EV-AAD | `envelope` | `prefix` is injective in `(domain, KeyName, name identity)` (extends today's `associated_prefix` laws) |

### 4.4 Verus-to-Lean link

Each `laws.rs` names its Lean definition. A generated check compares the `spec fn` with the Lean source (00 §7 "Verus link").

| Verus `spec fn` | Lean definition | Equivalence obligation |
| --- | --- | --- |
| `key_state::readable_spec` | `Erase.Keys.readable` | Identical. `i64` times embed into `Time := Int` and are total. |
| `key_grant::admits_spec` | `Erase.Keys.Grant.admits` | Identical. `Γ` is a parameter. |
| `erase_plan::taint_spec(names, may_hold, derived, unknown)` | `Erase.Taint.taint` (lfp) | Finite iteration to a fixpoint equals `lfp` on a finite universe (Lean lemma `iter_eq_lfp`) |
| `erase_plan::revoke_spec` | `Erase.Step.revoke` | Root kinds map one-to-one; `Kind::Head` is Lean's `.head` |
| `erase_plan::may_destroy_spec` | `Reclaim.condemn` ∧ `Erase.Recovery.cleanRoot` | Conjunction preserved |
| `erase_plan::receipt_spec` | `Erase.Step.receipt` | `Option` and subset match |
| `temporal::erase_gate_spec` | `Erase.Disclose.gate` | `touched` is a finite set of 16-byte IIDs (`Iid := Fin 2^128`) |
| `envelope::associated_prefix` | `Erase.Defs.aad` | Byte sequences, `Seq u8 ≃ List UInt8` |

Differential `#eval`: `RTDB/Erase/Trace.lean` emits erasure traces, and `cargo test -p rtdb-storage reclaim::erase::trace` and `-p rtdb-temporal disclose::trace` replay them against the Rust functions. PRG W4's 4,096-observation temporal comparison is the template.

---

## 5. Other evidence

### 5.1 Native replays (one fixture each, crate-scoped)

| # | Scenario | Expected observation | Laws |
| --- | --- | --- | --- |
| NE1 | pgwire cursor at `c < e` over entity X, then ERASE X | Rows unchanged until `a + D`, then `rtdb/erased-under-view`. A second cursor at `c` over entity Y keeps answering after `a + D`, with rows equal to the pre-erase answer. | E5, E8, E9 |
| NE2 | Exact token at `c < e` re-admitted after the node applies `e` | Over X: immediate refusal. Over Y: identical answer. | E6, E7 |
| NE3 | ERASE whose client-supplied system time leads the observation by 1 h | The deadline is `obs + D`, not `t_e + D` | E17 |
| NE4 | Fork `f` shares parent files, then the parent erases X | `f` commits a projected ERASE. Shared keys are destroyed only after `f` applies it. `f`'s other entities are unaffected. Status is `Overdue { blocker: f }` while `f`'s writer is down. | E1, E11, E13, L3 |
| NE5 | Kill all compute after key destruction | Recovery from the clean root holds every acknowledged write. Restoring a pre-`e` backup refuses definitely. | E12, G8, OD-E8 |
| NE6 | SIGSTOP a follower holding a grant past `a + D`, then resume | Its reads over X refuse, and its reads over Y re-admit | E16 |
| NE7 | Default mode on Kafka: ERASE, checkpoint, trim | Old segment keys destroyed. The broker may still hold ciphertext, which does not decrypt. | E1, E2, OD-E10 |
| NE8 | ERASE during compaction with concurrent writes; three ERASEs in one second | No write is refused or delayed beyond its budget. One survivor pass covers all three. | §2.5 row 3 |
| NE9 | Column `c` appears only in X's rows | After `e`, fresh `information_schema` lacks `c`. A retry of X's insert returns the original position and no payload. | E15, OD-E11, OD-E13 |
| NE10 | Full-text index: erase one document | BM25 scores of the other documents in fresh views equal those of a history without the document | G11.4, E4 (derived closure) |
| NE11 | Dispose a database with an open cursor | The cursor answers until `a + D`, then refuses. The receipt lists every key. Storage reaches zero within `R`. | E18, OD-E14 |
| NE12 | `FileKms` on a directory with snapshots enabled, or an S3 vault with versioning | Startup refuses with `rtdb/key-service-unqualified` (OD-E15) | A-keys |

### 5.2 Differential tests

- Lean `Erase.Trace` against Rust `taint`, `revoke`, `receipt` and `erase_gate` (the generated traces of §4.4).
- `FileKms`, `LocalKms` and the Lean `KeyService` model driven by one generated operation sequence. Every reply must equal `key_state` on the same input.
- Erase semantics (TIME07, TIME08) against the existing conformance fixtures `rust/conformance/fixtures/as-of-erase.json` and `configurations/as-of-erase*.json`, keeping the JVM as an oracle (OD-20).
- Survivor compaction against ordinary compaction of the same input with the scope removed. `α` must be equal at every cut `≥ e`.

### 5.3 Negative controls (each must fail the named law)

| # | Mutation | Fails |
| --- | --- | --- |
| M1 | `erase_gate` uses `now > obs + d` | EV-GATE; NE1 boundary row |
| M2 | `erase_gate` ignores `admitted` | E6, NE2 |
| M3 | `may_destroy` skips the closure check for Key names | E1; NE4 (shared key destroyed under a fork) |
| M4 | `taint` omits the `derived` closure | EV-TAINT-CLOSED; NE10 leaks a score |
| M5 | `taint` treats `unknown` content as clean | EV-TAINT-UNKNOWN |
| M6 | Survivor compaction keeps one masked event | E10 (differential) |
| M7 | Arm `retire(k, a + D)` before survivors are published | NE8: a fresh read fails, a G14 and E8 regression |
| M8 | Deadline from `t_e` | EV-ANCHOR; NE3 |
| M9 | `revoke` skips `Hold` roots | E11; TLC L2 (key never destroyed) |
| M10 | Destroy before a clean recovery root | E12; NE5 |
| M11 | `receipt` issued with one key still `Retiring` | EV-RECEIPT |
| M12 | `apply_erase` keeps the body digest | EV-RCPT; NE9 |
| M13 | Grant renewal without a ledger read | E16; NE6 |
| M14 | Projection erases the sharer's other IIDs | E13 |
| M15 | Exact cut masks instead of refusing (today's EST rule) | E7; `ExactTemporalCutErasureReach.cfg` |
| M16 | Key vault keeps historical versions (`S3KeyCustody` `ignore_versioning`) | A-keys qualification, NE12 |

---

## 6. Implementation steps

These follow AGENTS.md: crate-scoped `cargo test --locked -p <crate> <filter>` only, no Gradle, no workspace runs, tests in the same commit.
Verus runs through `python3 verification/run.py --only <area>`.
Lean runs as `lake build` of the named modules.
Steps depend on RP S2–S3 (fresh names, default-mode ledger) and TP steps 5 and 9 (temporal area, exact-cut refusal).

| Step | Change | Files (exact ownership) | Gate | Codex lane? |
| --- | --- | --- | --- | --- |
| **E-0** | Lean `RTDB.Erase` with E1–E18 proved (no `sorry`) and `Trace.lean` | `verification/lean/RTDB/Erase/*.lean` (new) | `lake build RTDB.Erase`; `grep -c sorry` = 0; the trace generator emits ≥ 1,000 rows | No |
| **E-1** | `key_state.rs` and `grant.rs` pure modules with Verus. `FileKms` and `LocalKms` delegate their state checks to them, with no behaviour change. | `rust/crates/crypt/src/{key_state,grant}.rs` (new), `crypt/src/{file,local}.rs` (call sites), `storage/src/lease_decision.rs` (re-export), `verification/verus/{key_state,key_grant}/**` | `cargo test --locked -p rtdb-crypt key_state`; `run.py --only key_state`; `--only key_grant`; M16-style tests for monotonicity | No |
| **E-2** | `KeyService` port beside `Kms`, with an adapter `impl KeyService for FileKms/LocalKms`; `KeyName`; envelope v2 (`RTDBE\x02`) naming the key. v1 envelopes still open (hard cutover later). | `crypt/src/{lib,aad}.rs`, `crypt/src/key_service.rs` (new), `crypt/src/tests.rs` | `cargo test --locked -p rtdb-crypt envelope`; `run.py --only envelope` | No |
| **E-3** | Ledger extension: `Name::Key`, `keyOf` edges, `erasures`, `survivors`, `taint`/`record`/`publish_survivors`/`revoke`/`may_destroy`/`receipt`/`erasure_status`, plus Verus | `rust/crates/storage/src/reclaim/erase.rs` (new), `reclaim/decide.rs` (Name enum), `verification/verus/erase_plan/**` | `cargo test --locked -p rtdb-storage reclaim::erase`; `run.py --only erase_plan` with M3–M5, M9–M11 failing; Lean trace replay test | No |
| **E-4** | `erase_gate` and admission position; merge the error codes | `rust/crates/temporal/src/disclose.rs`, `rust/crates/query/src/{context,scan}.rs` (admission and touched set) | `cargo test --locked -p rtdb-temporal disclose`; `-p rtdb-query erase_gate`; M1, M2, M15 fail | No (TP step 9's `node` callers are Codex) |
| **E-5** | `apply_erase`: anchor `obs`, receipt stripping, ordinary ack with `{anchor, deadline}`; `Erasure::{Pending, Armed}` kept only as a deprecated read | `rust/crates/tx/src/erase.rs` (new), `tx/src/transact.rs`, `verification/verus/idempotency_window/**` | `cargo test --locked -p rtdb-tx erase`; `run.py --only idempotency_window` with M12 failing | No, but `db/src/multi` consumers of `Erasure::Pending` are Codex: coordinate |
| **E-6** | Survivor compaction as a restricted compactor job; erasure driver; collector `settle` of Key names calls `destroy` | `rust/crates/maintenance/src/erase.rs` (new), `maintenance/src/{compactor,gc}.rs` (job entry only) | `cargo test --locked -p rtdb-maintenance erase_survivor` (differential §5.2) and `erase_driver` (NE8 in-process) | No |
| **E-7** | Default mode: per-segment keys for local logs and sealed Kafka frames (OD-15); replace `default_erasure/**` and the Kafka retirement route with E-3 and E-6; delete the profiles and maintenance shut-off | `rust/crates/replication/src/default_erasure/**`, `replication/src/driver/default_erasure_runtime.rs`, `rust/crates/kafka/src/{erasure,lib}.rs`, `rust/crates/storage/src/{local_erasure.rs,sealing/classic/**}` | `cargo test --locked -p rtdb-replication default_erasure` (NE7 with an in-process log); `-p rtdb-kafka erasure` (unit level) | No |
| **E-8** | `D`, `Γ` and the deadline wiring in node; delete the `garbage_lifetime` grant | `rust/crates/node/src/database.rs` (~687–698), `node/src/node.rs` (configuration) | `cargo test --locked -p rtdb-node erasure_deadline` (NE1, NE3) | **Yes** (`node`). Hand to Codex or land after their merge. |
| **E-9** | Multi: replace whole-generation rotation with E-3 and E-6; journal segment key per checkpoint; delete `rtdb/erasure-files`, the pin refusal, serialised erasures and the write block; sharer projection | `rust/crates/db/src/multi/{rotation,retirement}.rs`, `db/src/replay.rs` (`Rotation`), `rust/crates/store/src/erasure.rs`, `rust/crates/multi/src/**` (projection driver) | `cargo test --locked -p rtdb-db multi::erase` (NE2, NE4, NE5, NE8); `-p rtdb-store erasure` | **Yes** (`db/src/multi`, `multi`). `store` and `db/src/replay.rs` border the lane: coordinate. |
| **E-10** | Multi disposal as `dispose = erase(all) + End + release`; invert `reader_holds_clear`; new receipt in the directory | `rust/crates/multi/src/application/disposal{,/decision}.rs`, `db/src/multi/retirement{,/decision}.rs`, `rust/crates/directory` (`DisposalReceipt`), `verification/verus/replicated_terminal_disposal/**` | `cargo test --locked -p rtdb-multi disposal` (NE11); `run.py --only replicated_terminal_disposal` | **Yes** |
| **E-11** | Remove `RecoveryKeyHold` custody, `CustodyVault`, `receiver_clock`, `store_watch_drain` and `custody_provider` from `crypt`, after the callers move | `rust/crates/crypt/src/{lib,file,custody,custody_provider,receiver_clock,store_watch_drain}.rs` plus callers found by `git grep -n "RecoveryKeyHold\|CustodyVault\|receiver_clock\|store_watch_drain" -- rust/crates` | `cargo check --locked -p <crate>` for each caller crate; `cargo test --locked -p rtdb-crypt` | Callers in `db/src/multi`, `server/src/multi`, `node`: **Yes** |
| **E-12** | `RTDB.tla` erasure actions with fairness for L1–L3; retire `ErasureCustody`, `RecoveryCustodyHandoff.tla`, `CaptureKeyRevocation` and `CaptureScheduledExpiry` | `verification/tla/RTDB.tla` (the rewrite of `Kernel.tla`, DEC-15), `verification/tla/*.cfg` | TLC bounded run finds the L2 progress witness; M9 makes L2 fail | No |
| **E-13** | Documentation: SR owner decisions and Coordinates (erasure lines), R7 marked superseded, DEI rewritten, product contract states `D`, `P`, client copies (U6) and backups (OD-E8) | `dev/doc/structural-redesign.adoc`, `verification/redesign/R7-eraser.md`, `dev/doc/rtdb-default-erasure-inventory.md`, `docs/src/content/docs/**` (erasure page) | Review only (no build, per AGENTS.md) | No |

Ordering: E-0 to E-3 can land in parallel. E-4 needs TP step 9. E-5 and E-6 need E-3. E-7 needs OD-15 and OD-E10. E-8 to E-11 are for the Codex lane, or come after its merge.

---

## 7. Owner decisions

Each item changes an existing guarantee, owner decision or contract. Recommendations argue from the strongest observable guarantee.

**OD-E1. Anchor the erasure deadline at the ERASE's recorded append observation `a_e`.**
This changes SR Coordinates ("Erasure starts at publication of the erasing generation"), Multi (`observed_at` sampled after KeyRotate) and 00 G11.2's "from commit".
- (a) Publication of the rotation (today). The window then depends on preparation time, which R7 says "may take longer".
- (b) System time `t_e`. A client-led `t_e` extends the window (G1.4 lets a client time lead).
- (c) `a_e`.

**Recommend (c).** It is the only anchor that is known at the ack and that the client cannot move.

**OD-E2. One view deadline `D`, a grant period `Γ < D`, and a published physical bound `P`.**
This changes the three deadlines in code (F3) and refines 00 OD-16.
Recommend `D` = 120 s (00 OD-16), `Γ` = 30 s (the existing `GRANT_WINDOW`), and `P` as an SLO.
R7's engineering target of 24 h is a reasonable first `P`.
Missing `P` is reported as `Overdue`.
The deployment `lease + drift` value and the default `garbage_lifetime` grant are deleted.

**OD-E3. A new admission below an applied ERASE refuses immediately if it touches the scope** (strengthens G11.2 and G5.4).
- (a) Allow it until the deadline.
- (b) Refuse at once.

**Recommend (b).** Once a node knows of the erasure, nothing is gained by disclosing more. Views admitted earlier keep their window.

**OD-E4. Refuse only reads that touch the erased scope; other reads of old views survive by re-basing onto survivors** (strengthens G11.2 relative to the current implementation, and adopts TP T-D2 as a product promise).
- (a) Every old-view read fails after the deadline (today's effect of whole-generation rotation).
- (b) Only reads that touch the scope fail.

**Recommend (b).** A long-running report should not die because an unrelated row was erased.

**OD-E5. Key granularity: one key per stored name and per journal segment.**
This replaces `Generation`-wide keys. It disagrees with P·OD-6's generation-derived keys, which 00 row 18 left for step 1.
- (a) Per-incarnation generations with full rewrite on every erasure: today's Multi, O(database) per erasure.
- (b) Generation-derived per-object keys: the same rewrite cost, because one object's key cannot be destroyed without the generation.
- (c) Per-name keys stored only in the vault: rewrite O(tainted names); the vault holds one entry per live name.
- (d) Per-entity keys: derived artefacts (statistics, search, blooms) still embed erased values, so it fails E4.

**Recommend (c).** It makes key destruction literally reclamation and cost proportional to what is erased. The cost is vault size and key-service calls, cached under `Γ` grants.

**OD-E6. Erasure takes precedence over every G6 obligation below it, including explicit holds and readers** (makes SR GC-1's "subject to ordered erasure" explicit in G6.1; changes Multi's "Release drained pins before erasing rows").
- (a) Readers and holds block erasure (today).
- (b) Erasure revokes them at `a + D − Γ`, with `rtdb/erased-under-view` or `basis-retired { Erased }`.

**Recommend (b).** Legal holds are protected *before* ERASE is issued (OD-14 (a)), not by making erasure unavailable.

**OD-E7. Fork reach: erasure reaches every sharer in the domain, as an entity-wide projected ERASE in each sharer's own history. A fork to another principal must be an independent domain** (changes R7 "preserving events authored on its branch" and the broker cohort).
- (a) Entity-wide in each sharer, with no new `Ref` operation.
- (b) Origin-scoped erase, which needs a fourth `Ref` operation (a TP change).
- (c) Sharers keep the data, so physical erasure of shared bytes cannot complete.

**Recommend (a).** ERASE means physical erasure, and physical erasure of shared bytes is domain-wide by construction. The subject's data on the branch is the same subject's. A branch that wants only to hide inherited data uses DELETE. Cross-principal forks being independent domains keeps G19 intact.

**OD-E8. Backups are recovery roots in the domain.**
Erasure re-bases them: the engine publishes a post-erasure verified cut before destroying keys (E12). Pre-erasure backups become unrestorable, and the operator is told so.
This affects G9 coverage (LK OD-8) and SR "An independent export or archive is re-encrypted and governed by its own custody authority".
- (a) In-domain, re-based.
- (b) Independent-domain backups with erasure replay on restore. Erased data then survives in backups until they expire, so G12 does not cover backups.

**Recommend (a)** for critical infrastructure. The cost is one incremental backup of the tainted names per erasure batch.

**OD-E9. The engine's erasure receipt is an unsigned statement of facts, recorded in `H_d`.** It contains the domain, anchor, deadline, scope digest, inventory digest, key dispositions, sharers and survivors.
Signing, fixed commitments, deadline reservations and attestations move to the Bijection compliance layer (changes SR increment 7 and R7 Option 2).

**Recommend.** In Multi the receipt record is verifiable through G18 without any extra signer.

**OD-E10. Physical erasure is always on in default mode** (requires OD-15 sealing and RM OD-R5 infinite Kafka retention; deletes the `defaultLocalErasure` and `defaultKafkaErasure` profiles and their maintenance shut-off).
- (a) Opt-in profile (today).
- (b) Always on.

**Recommend (b).** Critical infrastructure needs G12 in its default mode, and survivors as compaction removes the reason for the shut-off.

**OD-E11. Retry receipts of an erased unit keep `(key, principal, position, outcome)` and drop the body digest. A retry of such a key returns the original outcome without comparing bodies** (narrows G10.2's conflict detection for erased units only).

**Recommend.** A body digest of low-entropy data is an oracle for the erased value. Returning the original outcome still guarantees one effect.

**OD-E12. Routine retention uses a native retention-floor advance (G6.2), not ERASE** (Bijection call-site change, flagged in R7).

**Recommend.** ERASE pays for survivors, a deadline and key destruction. A floor advance pays only reclamation.

**OD-E13. Fresh-view metadata forgets erased data.** This covers inferred schema, statistics, `EXPLAIN` estimates and search corpus statistics. It extends G11.1 and G11.4 to metadata; timing stays excluded.
Also: no compression before encryption for records that carry erasable payloads, or padding to a size class.
- (a) Rows and scores only (PRG today).
- (b) Plus metadata (E15).

**Recommend (b).** A column name or a distinct count can itself be personal data.

**OD-E14. Deleting a database revokes its readers on the same deadline as erasure** (replaces the `rtdb/deployment-held` refusal and the Verus law that certifies it).

**Recommend.** A tenant's deletion must complete. Readers get `D`, then `rtdb/erased-under-view`.

**OD-E15. The engine refuses to start on a key service that does not attest non-retention.** This covers versioned vault buckets, snapshotting file systems and vault backups (makes A-keys checkable).
- (a) Warn.
- (b) Refuse (`rtdb/key-service-unqualified`).

**Recommend (b)**, with an explicit, logged test-only override.

**OD-E16. The domain, not the incarnation, owns the reclamation ledger for shared names** (coordinates with RP's "one ledger per database incarnation").

**Recommend:** keep per-incarnation ledgers for unshared names. A sharer's Fork root lives in the domain ledger, and `taint`, `sharers` and `may_destroy` read the domain view. To be settled jointly with the reclamation boundary.

---

## 8. Conflicts with the repository and the other drafts

- **C1.** SR Coordinates "Erasure starts at publication of the erasing generation" against SR owner decision 4, PRG "(≤ 120 s)", Multi `lease + drift` and default `garbage_lifetime` (F3). Resolved by OD-E1 and OD-E2.
- **C2.** 00 row 18 records P·OD-6's generation-derived keys. This draft recommends per-name keys (OD-E5). The law (E1) is identical and only the cost differs, so the choice does not affect any guarantee statement.
- **C3.** RP keeps one ledger per incarnation, while fork sharing needs a domain-wide reach (OD-E16).
- **C4.** RP §1.1 puts read-lease provider cutoffs in "the G12 boundary (P7)", and RM D5 moves the plaintext half here. This draft adopts both as `KeyGrant` (§2.5 row 18).
- **C5.** 00 primitive P7 `destroy(domain, key_generation)` becomes `may_destroy` on `Key` names, which is RM OD-R7 (b). There is no separate destroy primitive. The inventory-completeness obligation is E4 plus E14.
- **C6.** R7 links `rust/crates/multi/src/keys/{assertion_deadline,assertion,s3/assertion_deadline}.rs`, which are absent at `79843c049f`. The "Option 2" profile is documented but has no code at the pin.
- **C7.** MW §4: "The control stream stays plaintext JSON." E15 requires that control records never carry erasable values. Step 1 must audit the control-record schema (lineage, bindings, receipts).
- **C8.** TP OD-T1: the exact-cut masking (`position_visible`'s erase rule and its Verus law) is today's behaviour, and E7 makes it a negative control (M15).

## 9. Traceability (old to new)

| Old | New |
| --- | --- |
| CAT TIME07, TIME08 | TP T-R9, T-R10 (consumed); E9 |
| CAT GC09 | E5, E11, E1, L2 |
| CAT GC10 | E14, E18 |
| CAT STORE12 | E2, E3, E16, A-keys (§2.4 row 8) |
| FV OPT-2 | E1–E4, E10–E14, L2 |
| FV OPT-3 (rows, scores; extended by OD-E13) | TP G11.4; E15 |
| FV TIME-2 (ERASE half) | TP; E5–E8 |
| SR owner decision 4 (views until deadline) | E5, E6, OD-E1–E3 |
| SR owner decision 5 (forks; exports) | E13, OD-E7; independent domain = new `Domain` |
| SR owner decision 6 (metadata) | E15, OD-E11 |
| SR GC-1 "subject to ordered erasure" | E11, OD-E6 |
| SR "History retention and privacy erasure", "Shared bytes and independently erasable custody", increments 6–7 | §2.5 rows 1–2, 9–13; OD-E5 |
| R6, R7, R8 | §2; OD-E9, OD-E11, OD-E12 |
| PRG "Erasure versus admitted views", "Forks", "Physical erasure and non-interference" | E5–E8, E13, E15 |
| MW §4.12 disposal; `DisposalReceipt` | E18, E14, OD-E14 |
| Lean `RecoveryCustodyHandoff`, `ForkCustody` | E12; `RTDB.Erase.Defs` domain laws |
| TLA `ErasureCustody`, `CaptureKeyRevocation`, `CaptureScheduledExpiry`, `S3KeyCustody` | E10–E12, E16; A-keys qualification |
| Verus `read_lease`, `replicated_terminal_disposal`, `replay_deadline` | EV-GRANT; E-10 rewrite; E17 |
