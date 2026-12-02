# Boundary 6 (minimal lens): erasure as a layer over reclamation and the temporal resolver

2026-12-02. Lens: **minimalist**.
RTDB snapshot: `79843c049f`, read only through `git show`, `git ls-tree`, `git grep` and `git diff --stat`.
Nothing was built or run.
`origin/main` has since moved to `4c85434948` (Codex-lane Multi commits). `git diff --stat 79843c049f origin/main` over every file cited below (`crypt`, `replication/src/default_erasure*`, `db/src/multi/{rotation,retirement}.rs`, `store/src/erasure.rs`, `multi/src/application/disposal.rs`, `node/src/serving/custody.rs`, `node/src/database.rs`, `storage/src/sealing`, `dev/doc/structural-redesign.adoc`, `verification/redesign`) is empty, so the drift changes no conclusion here.

Inputs:
- **CG**: `/Users/sachaichbiah/code/rtdb-kernel-design/00-guarantees.md` (G-ids, DEC-n, OD-n, section-6 rows).
- **B2**: `drafts/2-reclamation-minimal.md` (reclamation kernel: `Name`, `Root`, `reach`, `create/retain/release/end/grant/settle`, laws L1–L11, OD-R1–R9).
- **B3**: `drafts/3-temporal-minimal.md` (temporal kernel: `assign_time`, `admit`, `step`; laws L1–L26; OD-T1–T7).
- **LK**: `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/00-guarantees.md` and `4-durability.md`.

Abbreviations as in CG: **SR** `dev/doc/structural-redesign.adoc`, **PRG** `verification/PROGRAMME.md`, **R6** `verification/redesign/R6-sealing.md`, **R7** `verification/redesign/R7-eraser.md`, **RR** `verification/redesign/README.md`, **DBA** `dev/doc/db.allium`, **CAT** `dev/doc/rtdb-engine-proof-properties.md`, **FV** `dev/doc/rtdb-formal-verification-design.adoc`.
All paths are at `79843c049f`, relative to the RTDB repository root.

---

## 0. Verdict on the starting hypotheses

| Hypothesis | Verdict | Correction |
| --- | --- | --- |
| **H1.** After the erasure deadline, no read returns erased data (`rtdb/erased-under-view`). | **Confirmed, sharpened.** | `erased-under-view` gets **one origin**: the temporal kernel's `admit → Refuse` (B3 L19). Today 15+ sites raise it directly from key failures (`crypt/src/local.rs`, `crypt/src/file.rs`, `node/src/serving/custody.rs:96`, `node/src/serving/custody_release.rs:332–427`, `node/src/serving/default.rs:96`, `replication/src/blocks.rs:463`, `replication/src/default_erasure/local_read.rs:63`, `flight-sql/src/v1/original_family_landing/vault.rs:102,319`). A key failure becomes `Readmit` or a declared loss (law E10). The deadline is anchored at the **rotation record** in `H`, not at the ERASE (OD-E2), as SR Coordinates already says: "Erasure starts at publication of the erasing generation". |
| **H2.** Keys are destroyed only when no reachable object needs them (reclamation's reachability). | **Confirmed, with two additions.** | (a) Erasure must first **move every root off the old generation** (re-base at `τ`); only then is the old key unreachable. (b) Reachability alone gives no deadline: B2's G7 is liveness. So the key service must be **armed** with `τ` in advance, and arming is the one safety-carrying primitive this boundary adds. `destroy` itself is B2's `settle` on a `Key` name (refines B2 OD-R7). |
| **H3.** Erasure reaches forks within one custody domain. | **Confirmed; "custody domain" stops being stored state.** | The domain is derived: the incarnations whose roots reach a key generation. Two rules make it precise: a fork starts a **fresh generation on both sides** (rule F, law E12), and the erasure reaches a dependent child as an **ERASE committed in the child's own history** (G6.2), not as a broker projection of origins. |
| **H4.** Custody, FileKms, legal holds and provider ordering are mechanisms; decide the owning layer. | **Decided** (§2.4). | Engine keeps a 5-method key-service **port**, one key per `(database, generation)`, and the rotation law. Key **supply** (FileKms as reference adapter, KMS, Bijection authority) is the platform's. Custody groups, custody release/placement/transfer and provider signatures move to Bijection. Legal holds have no engine concept (CG OD-14). **Provider ordering (S3 versioning, held versions, tombstones) leaves G12 entirely**, because crypto-shredding makes surviving ciphertext harmless. It stays only in G7 (cost) and in the key-vault adapter's qualification. |

The result: erasure adds **no new history operation and one new key-service verb**.
ERASE is already a `Resolve`/`Apply` operation (G11.1, B3).
The rotation is an ordinary checkpoint whose `key_generation` advances (P5).
Destruction is B2's `settle` on a `Key` name.
What this boundary owns is four pure decisions (`tainted`, `plan_rotation`, `admit_rotation`, `may_arm`), one classifier (`classify_key_failure`) and the laws that tie them to B2 and B3.

---

## 1. Guarantees delivered, and assumptions

### 1.1 Delivered

| G-id | Clause | How |
| --- | --- | --- |
| **G11.2** | A view admitted before the ERASE keeps its answers until `τ`. After `τ`, a read that needs erased material fails with `rtdb/erased-under-view`; it never returns the erased bytes and never substitutes an older version. | E5, E6, E10 (with B3 L19, L20, L25) |
| **G11.3** | Erased transaction metadata and receipt payloads leave physical storage with the rest. | They are content of units, so `tainted` covers them (E3). Their *logical* removal is `Apply`'s (logfold boundary). |
| **G11.4** | Fresh rows and scores do not depend on erased data. | *Interface*: B3 L14 plus E5; search-statistics independence is the representation boundary's. |
| **G12.1** | By `τ`, no storage class in the inventory can yield erased material. | E1 (seal everything), E4 (clean successor), E7 (arm), E8 (A-keys) |
| **G12.2** | Disposal destroys all of the database's material, except generations a dependent fork still shares, which the receipt names. | E13 |
| **G12.3** | Each erasure and disposal yields a receipt an auditor can check against `H` (in Multi via G18). | E14 |
| **G12.4** | The only physical step is key destruction over a complete inventory. | E1, E9 |
| **G12.5** | Default mode makes a G12 claim only once its logs are sealed (CG OD-15). | E1 lists the default-mode gaps (§8). |
| **G13** | An unexpected key failure is a typed, fail-closed error, never absence and never `erased-under-view`. | E10 |
| **G9** | A key destroyed outside the engine's own arming is a declared loss. | E10, OD-E9 |
| **G15** | Erasure or disposal of `d` changes nothing in `d'` unless `d'` reaches a key of `d` through a fork. | E11, E12 |
| **G6.2 / G22.3** | *Interface*: erasure removes history only through operations in `H` (ERASE, rotation checkpoint, `End`); holds are roots that erasure re-bases and never a reason to keep erased bytes. | E6, E16 |
| **G7** | *Interface*: old ciphertext is reclaimed by B2 without deadline; G12 no longer depends on it. | §2.4 X22 |

Owner layer: **engine kernel** (`crypt` port, `reclaim::erase` kernel, one rotation driver), as CG DEC-7 assigns.
Key supply: **platform** (CG G12 owner line). Legal-hold policy: **Bijection** (CG G22, OD-14).

### 1.2 Assumptions

- **A-keys (strengthened; the key-service port contract, §2.2).**
  (i) `unwrap(g)` refuses from the armed instant `τ_g` on, by the key service's clock.
  (ii) `arm` is durable and idempotent for the same `τ`; a different `τ` is a conflict.
  (iii) A destroyed generation is never revealed, including from backups or provider versions of the vault itself.
  (iv) `create` of an armed or destroyed generation is refused (no reuse).
  `LocalKms` (`crypt/src/local.rs`: `State::{Active, Retiring{unreadable_by}, Destroyed}`) and `FileKms` (`crypt/src/file.rs`: `State::readable(now)`, `destroy` refusing before the deadline) already implement (i), (ii) and (iv). (iii) is a deployment premise today: R6 requires "the vault directory … outside payload and disk-cache backup roots", and "the S3 vault conditionally creates slots in a dedicated never-versioned bucket".
- **A-crypto.** AES-256-GCM with HKDF one-time keys (`crypt/src/aead.rs`) and the AAD binding of generation and context (`crypt/src/aad.rs`, Verus-specified `associated_prefix`, `journal_binding`).
- **A-clock(ε)**, used **only** for `τ`. `τ = t(r) + D`, where `t(r)` is the recorded system time of the rotation record (G1.4) and `D` is the one configured deadline (CG OD-16). The physical error is at most `2ε`: G1.4 accuracy plus the key service's clock. No other law here mentions a clock.
- **A-node.** Nodes follow the protocol: at `τ` they stop using data keys of tainted units and re-base their roots (E6). Plaintext already delivered to a client is outside every erasure contract, as R7 already states ("The contract excludes plaintext already returned").
- **B2.** L1 (live roots never reach granted names), L2 (no resurrection), L4 (unknown keeps), L7 (enabledness), L8 (locality).
- **B3.** L13 (erase masks at every cap), L14 (no resurrection), L15 (entity isolation), L19 (an erase beyond the cut refuses), L20 (refusal is sound and justified), L25 (a withheld payload never substitutes), T-A4 (the representation retains erase markers above the cut, B3 OD-T7).
- **LK.** Logkeeper promises no physical deadline for trimmed or ended records: `End` and `trim` "reply when the entry is durable … RTDB keeps cryptographic erasure" (LK `4-durability.md` OD-D3). So every journal record must be sealed under a destroyable RTDB key (E1).
- **P5 (recovery boundary).** A checkpoint at cut `c` restores `Fold(H[..c])` and becomes the recovery root; the log prefix it covers is trimmable (CG G6.3).

---

## 2. The minimal kernel

### 2.1 State

The erasure layer adds no stored state of its own beyond what `H`, the key service and B2 already hold.

```
Key      := (Incarnation, Gen)                       -- = crypt::Generation { database, number }
Unit     := Obj ObjectId | Rec Position               -- every sealed durable unit (objects, journal / Kafka / source records)
wraps    : Unit → Finset Key                          -- keys under which the unit's data key is wrapped:
                                                       --   its envelope (crypt::seal) plus every key table that lists it
current  : Incarnation → Key                          -- generation new units are sealed under; a fold of H
rotations: from H: Checkpoint { manifest, through, key_generation } records whose generation advances
armed    : Key ⇀ Instant                              -- held by the key service (A-keys ii)
destroyed: Set Key                                    -- held by the key service
B2 state : edges include  Unit u → Key k  for every k ∈ wraps u;  Key names are born before provisioning
```

Derived:

```
tainted(u, x)      := u's plaintext contains a version of x.scope positioned before x.at,
                      or receipt / metadata payload of x's erased unit            (x = an ERASE in H)
Readable(u, now)   := ∃ k ∈ wraps u, k ∉ destroyed ∧ (k ∉ dom armed ∨ now < armed k)
members(k)         := { d | some live root of d reaches Key k in B2 }             -- "custody domain" of k, derived
```

No `custody domain` record, membership ledger, enrolled-root roster or slot census exists.
Membership is B2 reachability over `Key` names.
The inventory is `{ k | Key k ∈ B2.born }`, because a key name is registered (B2 `create`) before the key service provisions it.

### 2.2 Primitives (exact signatures)

**Key-service port** (`crypt`, I/O, refined by adapters; the laws are A-keys):

```rust
#[async_trait]
pub trait KeyService: Send + Sync {
    fn durable(&self) -> bool;                                                           // false only for in-memory databases (no G12 claim)
    async fn create(&self, k: Key) -> Result<()>;                                         // idempotent; Refused if k armed or destroyed
    async fn wrap  (&self, k: Key, dk: &DataKey, aad: &[u8]) -> Result<Vec<u8>>;          // only while k is not armed
    async fn unwrap(&self, k: Key, wrapped: &[u8], aad: &[u8]) -> Result<DataKey, KeyFailure>; // KeyFailure::{Revoked, Unknown, Unavailable}
    async fn arm   (&self, k: Key, tau: Micros) -> Result<()>;                            // = today's retire(generation, unreadable_by)
    async fn destroy(&self, k: Key) -> Result<Destroyed>;                                 // only at/after tau; idempotent; returns evidence
}
```

That is today's `Kms` (`crypt/src/lib.rs`) **minus** `check_readable` (folded into `unwrap`, which already rechecks), `generation_destroyed` (returned by `destroy`), `protects_replay_keys` and `supports_durable_generation_retirement` (one `durable`), and `retain_recovery_key`/`require_recovery_key`/`release_recovery_key` (a recovery that needs an old generation holds a B2 `Recovery` root on `Key k`; X6).

**Erasure kernel** (`rust/crates/reclaim/src/erase.rs`, pure, sans-IO, no clock):

```rust
pub struct UnitSummary { pub unit: Unit, pub wraps: BTreeSet<Key>, pub iids: IidCover, pub first: Pos, pub receipts: bool }
pub struct Erasure     { pub at: Pos, pub scope: Scope }                     // Scope = per-IID set after Resolve expands unit erases (B3 T14)
pub struct RotationPlan{ pub from: Key, pub to: Key, pub cut: Lsn,
                         pub rewrite: BTreeSet<Unit>,                        // tainted live units: re-sealed clean under `to`
                         pub rekey:   BTreeSet<Unit> }                       // untainted live units: data key re-wrapped under `to`
pub enum KeyFailureClass { Readmit, Loss }

pub fn tainted(u: &UnitSummary, xs: &[Erasure]) -> bool;                     // sound over-approximation allowed
pub fn plan_rotation(current: Key, live: &[UnitSummary], xs: &[Erasure], cut: Lsn)
    -> Result<RotationPlan, Refusal>;                                        // Refusal::GenerationOverflow
pub fn admit_rotation(plan: &RotationPlan, successor: &[UnitSummary])
    -> Result<(), Refusal>;                                                  // Refusal::{Tainted(u), Uncovered(u), WrongKey(u)}
pub fn deadline(rotated_at: Ts, d: Micros) -> Option<Micros>;                // None on overflow: fail closed
pub fn may_arm(k: Key, reaching: &BTreeSet<Incarnation>,
               rotated_off: &BTreeMap<Incarnation, Ts>, d: Micros) -> Option<Micros>; // Some(max t + D) iff every reaching member rotated off k
pub fn classify_key_failure(wraps: &BTreeSet<Key>, armed: &BTreeMap<Key, Micros>, now_lower: Micros)
    -> KeyFailureClass;                                                      // Readmit iff every key of the unit is armed with tau <= now_lower
pub fn plan_disposal(keys: &BTreeSet<Key>, shared: &BTreeSet<Key>, ended_at: Ts, d: Micros)
    -> DisposalPlan;                                                         // arm keys \ shared at ended_at + D; report shared as retained_by_fork
pub fn verify_receipt(r: &ErasureReceipt, h: &dyn HistoryView) -> Result<(), Refusal>;
```

`destroy` has no kernel function of its own: it is B2 `grant` then `settle` of `Name::Key k`, with the extra precondition `now ≥ τ_k`, which the key service enforces (A-keys ii).

**Shell** (one driver for both modes, §4.2): ERASE commits at `e` → `plan_rotation` over the live units at a cut `c ≥ e` → rewrite tainted units clean (with erase markers, B3 OD-T7) and re-wrap the rest under `to` into the new manifest's key table → `admit_rotation` → append `Checkpoint { key_generation: to }` at `r` (B2: `retain` the new `Recovery` root, `release` the old) → propagate the ERASE into each dependent fork, which runs the same steps → `may_arm` → `arm(from, τ)` → at `τ` every node re-bases roots off `from` and evicts tainted data keys → B2 `grant`/`settle` of `Key from` = `destroy` → receipt.

### 2.3 Why this is minimal

- **`tainted` and `plan_rotation` are forced by G12.1.** Something must decide which bytes may survive under the new key.
  Without `rekey`, every erasure rewrites the whole database (today's behaviour, §2.4 X5). That is correct but O(database) per erasure batch, so the deadline cannot be bounded for large databases. `rekey` is a set, not a mechanism: the data key of an untainted unit is wrapped once more, under `to`, inside the new manifest. `crypt::{seal_detached, open_detached}` already exist for "an immutable object whose data key is held and transferred separately" (`crypt/src/lib.rs`). The full-rewrite design is the degenerate case `rekey = ∅` (OD-E1).
- **`admit_rotation` is forced** because the successor is produced by a shell (the compaction-like rewrite). The kernel must check that no unit wrapped under `to` is tainted (E4) and that every live unit is covered (E5's precondition).
- **`arm` is forced by G12's deadline.** B2 L7 gives only enabledness and fairness: reclamation has no bound. Without a pre-armed `τ`, the physical deadline would depend on collector progress. With it, the key service refuses `unwrap` at `τ` even if every RTDB process is down.
- **`may_arm` is forced by G15 together with "reaches forks".** Arming a key a fork child still reaches would destroy the child's live data. That is a silent loss, which G9 forbids.
- **`classify_key_failure` is forced by G13.** Without it, a key failure has two indistinguishable causes: an armed erasure (re-admit) and an external destruction or vault fault (loss).
- **`plan_disposal` is the degenerate erasure** with scope "everything": all keys of `d` not shared by a fork, armed at `t(End) + D`.
- **Nothing else is forced.** In particular there is no per-publication key slot, no slot census, no plaintext delivery lease, no read-closure witness, no signed root roster, no domain drain and no provider disposition (§2.4).

### 2.4 Deleted, merged, moved

**[Codex]** marks rows whose code lies in the Codex lane (`server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement).

| # | Mechanism | Path(s) | Forced by | Verdict | Destination |
| --- | --- | --- | --- | --- | --- |
| X1 | Per-publication key slots, slot registration shards, slot census, scope withdrawal, "Classic key vault" (R6 "A publication has a unique key slot"; SR Mechanisms "Shared bytes…") | `storage/src/sealing/{publication,object,classic}.rs`, `ClassicKeyVault`, `ClassicObjectKeys`, `ObjectCipher::withdraw` | — (G12 needs a destroyable key over a complete inventory; the generation key with envelope data keys gives both) | **Fold** into one key per `(incarnation, generation)` plus key tables in manifests (OD-E1; settles CG row 18) | `crypt` port + manifest `keys` field |
| X2 | Per-frame Kafka key slots, per-offset census before acknowledgement, prefix-retirement arming, reference evidence ("Kafka publishes each durable offset and ciphertext identity into the original topic vault before acknowledging the append", R6) | `storage/src/sealing/classic/{kafka_retirement,kafka_references}.rs` (635 lines), `kafka/src/erasure.rs` (208) | — | **Delete.** Frames are sealed under the current generation with `Context::Journal{lsn}` and die with it. This also removes a key-service write from the commit path. | `kafka` writes `crypt::seal` frames |
| X3 | Local erasure custody, local log erasure, Classic retirement | `storage/src/local_erasure.rs` (452), `storage/src/sealing/classic/local_erasure.rs` (353), `storage/src/log/local/erasure.rs` (244), `storage/src/classic_retirement.rs` (233) | — | **Merge** into the one rotation driver | `replication` driver |
| X4 | Default-mode erasure: `AppliedErasure`, `SelectedRewrite`, `ErasureRetirement`, `ErasureCompleted`, `RETIREMENT_FRAME`/`COMPLETED_FRAME`, `DefaultErasureReadFence::{seal_prior, close, verify}` witness | `replication/src/default_erasure.rs` (704), `default_erasure/{inventory,terminal,local_read}.rs` (827), `driver/default_erasure_runtime.rs` (296) | G12 (its *law* is kept) | **Merge** into the driver over the kernel. The read-closure witness is replaced by re-base at `τ` (E6). The two control frames fold into the rotation checkpoint record. | `replication` driver |
| X5 | Multi rotation: `ErasurePlan` with `grant_micros = lease + drift`, separate `Record::KeyRotate` after `Record::Checkpoint`, `rotate_clean_checkpoint(&[])` (no file rewrite), `check_erase_storage` refusing while pins exist ("Release drained pins before erasing rows") or files need rewriting (`rtdb/erasure-files`) | `store/src/erasure.rs`, `db/src/multi/rotation.rs`, `db/src/multi/retirement.rs` | G12 (law kept) | **Merge**. `KeyRotate` folds into `Checkpoint { key_generation }`, which already carries the generation. Pins and holds are re-based, not blocking (E16, OD-E10). File rewrite is supported through `rewrite`. **[Codex]** for `db/src/multi` | driver |
| X6 | `Kms` extras: `check_readable`, `generation_destroyed`, `protects_replay_keys`, `supports_durable_generation_retirement`, `retain/require/release_recovery_key`, `RecoveryKeyHold`; FileKms `abandon_recovery_key`, `require_recovery_key_custody`, `require_generation_retirement`, `provisioned_generations` as a safety census | `crypt/src/{lib,file}.rs`; callers `db/src/multi/backup.rs:493,524`, `server/src/multi/activation/operator.rs:576,987,1073` | — | **Narrow** to the 5-verb port. Recovery key holds become B2 `Recovery` roots on `Key k`. `provisioned_generations` survives only as a differential cross-check (§5). **[Codex]** callers | `crypt` port; B2 |
| X7 | Custody groups: `CustodyVault` (per-group key derived from incarnation and group), `CustodyPayload`, `custody_revocations` (deadline = the revocation's own system time) | `crypt/src/custody.rs`, `node/src/serving/custody.rs`, `tx/src/transact/custody_{prepare,release}.rs`, `index/src/branches/custody.rs` | — (G12 is per ERASE; per-subject crypto-shredding is an application choice) | **Move** to Bijection as client-side encryption under its key authority. The engine stores opaque bytes. (OD-E6, elaborates CG OD-13) **[Codex]** for `node` | Bijection adapter |
| X8 | Custody provider signatures (`verify_family_placement`, `verify_private_replay`, `verify_response`) | `crypt/src/custody_provider.rs`, `server/src/custody_provider.rs` | — | **Move** | Bijection |
| X9 | Custody release, placement, transfer, dependent custody | `index/src/branches/custody_{placement,release,transfer}.rs`, `custody_transfer/dependent.rs`, `node/src/serving/custody_release/**`, `flight-sql/src/v1/custody.rs`, `flight-sql/src/v1/original_family_landing/vault.rs`, `server/src/multi/dependent_custody/**` | — | **Move** (CG row 8, OD-13). **[Codex]** for `node`, `server/src/multi` | Bijection |
| X10 | Capture-key revocation and scheduled capture expiry (archive broker) | R7 "Operation-only capture revocation"; TLA `CaptureKeyRevocation`, `CaptureScheduledExpiry` | — | **Delete** with the broker (CG row 4) | — |
| X11 | Option 2 fixed-deadline profile: 120 s reader cap, 90 s Bijection cap, 30-day physical deadline, "a covering hold suspends only the physical clock", `AssertionDeadline`, RTAB/RTAS backup entries | R7 "Option 2 assertion deadline" (links to `multi/src/keys/assertion_deadline.rs`, which does not exist at the pin) | — | **Delete**: one `D` (OD-E4); holds are Bijection policy | — |
| X12 | Plaintext delivery lease: `ReleasePermit`, `DeliveryDeadline`, `PlaintextDelivery.lease`, `GRANT_WINDOW = 30 s` (handed over by B2 D5) | `storage/src/sealing/delivery.rs` (785) | G11.2 needs "no tainted plaintext used after `τ`" | **Fold**: each cached data key carries `τ` of its key; any open or delivery from a tainted unit at or after `τ` re-bases (E6). The 30 s window becomes a lower bound on `D`. | `storage` key cache |
| X13 | Four erasure-deadline sources: `garbage_lifetime` (default 24 h) as the default-mode erasure grant (`node/src/database.rs:686–697`, DBA "Default erasure keeps the prior generation readable for the configured `garbage_lifetime`"); `lease + drift` (`store/src/erasure.rs`); custody-group revocation time; R7's 120 s target versus fixed commitment | as listed | G11.2/G12 need one `D` | **One** `D` (OD-E4, confirms CG OD-16). **[Codex]** for `node/src/database.rs` | config |
| X14 | `erased_under_view()` raised from key failures at 15+ sites | §0 H1 | — | **Single origin**: temporal `admit → Refuse` only; key failures go through `classify_key_failure` | E10 |
| X15 | `DisposalReceipt` with wall-clock `*_at_ms` fields and `ServingInventory::{LocalDirectory, S3VersionsAndUploads}`; prefix purge and `versioned_inventory().require_versioned()` as a disposal step | `multi/src/application/disposal.rs:66–80,489–528`, `rtdb_directory::DisposalReceipt` | G12.3 needs domain, keys, `τ` and destruction evidence only | **Fold** into `ErasureReceipt`; the purge becomes G7 cost work with no deadline. **[Codex]** | E14 |
| X16 | Disposal refusals: live journal or Store holds (`reader_holds_clear`), pins, `independent_custody_required`, writer-lease drain | `db/src/multi/retirement.rs:59–92`, `multi/src/application/disposal.rs` | — | **Replace** by `plan_disposal`: `End` ends every root of `d`; keys still shared with a fork are retained and named (E13). **[Codex]** | E13 |
| X17 | `DeploymentErasureEvidence`, `CustodyReadProof` | `crypt/src/tokens.rs:131–160` | — | **Delete** (replaced by `ErasureReceipt`) and **move** (custody) | — |
| X18 | Token key generations retired with data (`flight-sql/tests/flight/v1_contract.rs:894` retires `token_gen`) | `crypt/src/tokens.rs` `TokenKey` | — (tokens are logical coordinates with no data, CG OD-6) | **Out of the erasure inventory**; token integrity keys belong to G5 | G5 boundary |
| X19 | `SourceAdmissionKey`: one fixed key per incarnation, **stored in plaintext in the object store** at `~rtdb-v1/{incarnation}/source-admission-key`, sealing source-log records | `crypt/src/source.rs`, `replication/src/serving/source.rs:63–79` | G12.1 inventory includes the source log | **Change**: source records sealed under the current generation; admission authenticity keeps a MAC (OD-E7) | E1 |
| X20 | Erasure broker, coordinator, signed root statements, joined custody, worker drain observations, domain-membership ledger (SR increment 7) | SR increment 7; `server/src/multi/**` | — | **Delete** with CG row 4; re-base plus `τ` replaces drain evidence. **[Codex]** | — |
| X21 | Erase scope by inherited origins; the broker "projects the union of inherited event origins into each root through the authenticated fork maps" (SR increment 7; DBA lines 32, 184) | `replication`, `server/src/multi/**` | G6.2: a child's history changes only by operations in its own `H` | **Replace** by propagation: ERASE committed in each dependent child (E12). **[Codex]** for lineage | driver + `tx` |
| X22 | Provider ordering in erasure: `ObjectVersionHold` and S3 version or tombstone settlement as erasure evidence; "Versioned S3 reads exact version prefixes … before withdrawing a slot" (R6) | `storage/src/object_store.rs`, `multi/src/application/disposal.rs` | — (crypto-shredding) | **Move** out of G12: G7 cost and hosted billing; the key vault's own storage must be unversioned (A-keys iii, adapter qualification) | B2 shell; key adapter |
| X23 | Legal holds as an engine concept | R7 Option 2; SR | — | **None** (CG OD-14, DEC-12) | Bijection |
| X24 | "Custody domain" as stored state | R6 "custody domain is the authority that can enumerate and revoke …" | — | **Derived**: `members(k)` | §2.1 |
| X25 | `FileKms` inside the engine crate with replicas, vault identity enrollment, recovery custody | `crypt/src/file.rs` (740), `file/replicas.rs` (277) | A-keys must hold for some key service in default mode | **Keep as the reference adapter** behind the port; strip recovery custody (X6). Vault identity checks stay inside the adapter (fail closed on the wrong vault, G13). OD-E8 | `crypt` adapter module |

What this boundary does **not** own: the logical semantics of ERASE (B3), erase-marker retention in compaction output (B3 OD-T7, compaction boundary), `Apply`'s removal of receipt payloads (logfold), root bookkeeping (B2), recovery roots and checkpoints (P5), and journal trim (LK G6).

---

## 3. Core laws (ready to become Lean theorems)

Let `Sys` be the composed state: `H`, the B2 state, `wraps`, the key-service state `(armed, destroyed)` and a monotone clock `now`.
`Step` is generated by B2's six primitives, `Apply` of a batch, the five key-service verbs, rotation publication, node re-base, and `Tick`.
`x` ranges over ERASE operations in `H`; `r(x)` is the rotation that first excludes `x`'s tainted units, and `τ_x = armed(from(r(x)))`.

**E1 (seal everything: inventory completeness).**
`∀ u written for d, wraps u ≠ ∅ ∧ wraps u ⊆ keysOf d`, and `∀ k ∈ keysOf d, Key k ∈ B2.born` before the key service's `create k` takes effect.
Corollary: the inventory of G12.1 is `keysOf d`, a finite, `H`-and-ledger-derived set. No provider listing is consulted.

**E2 (no generation reuse).**
`create k` succeeds only if `k ∉ dom armed ∪ destroyed`, and the B2 refusal `Reused` covers `Key` names.
Ports S3KeyCustody's "reinstall" control and KeyLineageEnrollment's "forget_tombstone" control.

**E3 (taint is sound).**
`exactTaint x u → tainted u [x]`. Over-approximation is allowed; under-approximation is not.
It covers every unit kind: tries, search runs, directory pages, receipt tries, checkpoint payloads, journal records, Kafka frames and source records.

**E4 (clean successor).**
`admit_rotation plan succ = ok → ∀ u ∈ succ, to ∈ wraps u → ¬ tainted u xs`.
And `rewrite ∪ rekey = live`, `rewrite ∩ rekey = ∅`, `rewrite ⊇ {u ∈ live | tainted u}`.

**E5 (the successor answers exactly; erasure meets the temporal kernel).**
Let `clean x R` be representation `R` with every pre-`x.at` version of `x.scope` removed and an erase marker for `x.scope` at `x.at` retained.
Then for every basis `⟨c, s⟩` with `c ≥ floor`:
- `c ≥ x.at → resolve (clean x R) ⟨c,s⟩ = resolve R ⟨c,s⟩` (B3 L13, L14);
- `c < x.at ∧ the query meets x.scope → resolve (clean x R) ⟨c,s⟩ = .error ErasedUnderView` (B3 L19, T-A4);
- `c < x.at ∧ the query does not meet x.scope → resolve (clean x R) ⟨c,s⟩ = resolve R ⟨c,s⟩` (B3 L15).

This is the one theorem that makes erasure a *layer*: it is stated only in B3's terms.

**E6 (old views until `τ`, exactly after; G11.2).**
For a root `ρ` admitted at cut `c` whose physical basis contains units wrapped only under `from`:
- `now < τ_x → ρ's reads return Ref(H[..c])` (no key used by `ρ` is armed before `τ_x`, by E7 and A-keys);
- `now ≥ τ_x →` every read of `ρ` either returns `Ref(H[..c])` re-evaluated on the successor or returns `ErasedUnderView`, the latter iff it meets `x.scope` and `c < x.at` (E5 + E10 + re-base).

It never returns a tainted byte and never an older version (B3 L25).

**E7 (arming).**
`arm(k, τ)` is issued only if `may_arm k = some τ`, that is: every `d ∈ members k` has a recorded rotation off `k` at `r_d`, and `τ = max_d t(r_d) + D`.
Corollary (no collateral loss): no live root of any member needs `k` after `τ` except through re-base.

**E8 (physical erasure; G12.1).**
`∀ x u, tainted u [x] → now ≥ τ_x → ¬ Readable(u, now)`.
Proof: by E4, `to ∉ wraps u` for every later generation; every `k ∈ wraps u` is a generation the member has rotated off, hence armed by `τ_x` (E7); A-keys (i) then refuses `unwrap`.
This is G12's main theorem. It uses A-keys and A-clock and no provider property.

**E9 (destroy only the unneeded; reuses B2).**
`destroy k` happens only via B2 `settle (Key k)`, so `Key k ∉ reach` (B2 L1) and `now ≥ τ_k` (A-keys ii).
Corollary: B2 L3 extends to keys. A live root never loses a key it reaches.

**E10 (classification is exact and single-origin; G13, G9).**
`classify_key_failure (wraps u) armed now = Readmit ↔ ∀ k ∈ wraps u, k ∈ dom armed ∧ armed k ≤ now`; otherwise `Loss`.
`Loss` surfaces as the declared-loss path (G9) or as a typed unavailability, never as absence and never as `ErasedUnderView`.
`ErasedUnderView` reaches a client only from B3 `admit → Refuse`.

**E11 (noninterference; G11.4, G15).**
(a) Fresh answers at `c ≥ x.at` are equal for any two histories that differ only in pre-`x.at` versions of `x.scope` (B3 L14 lifted through E5).
(b) An erasure or disposal in `d` changes no answer, readability, key or root of `d'` unless `d' ∈ members k` for some `k ∈ keysOf d`.

**E12 (forks: rule F and propagation).**
`fork(src, s)` makes `current src` and `current child` fresh and distinct, and shares only generations `≤` the source's generation at `s`.
Hence an erasure whose tainted units are all sealed after `s` arms no key that the child reaches.
An erasure tainting a shared unit is complete only when an ERASE of `x.scope ∩ inherited` is committed in every child that reaches the shared key. By G6.2 that is the only way the child's readable history changes.

**E13 (disposal; G12.2).**
After `End(d)` at position `z` (LK G8), `plan_disposal` arms every `k ∈ keysOf d \ shared` at `t(z) + D`, with `shared = { k | ∃ d' ≠ d, d' ∈ members k }`.
Every root owned by `d` is ended at `End` (B2 `end`).
The receipt names `shared` with its holders.

**E14 (receipt soundness; G12.3).**
`verify_receipt r h = ok →` `r.rotation` is a checkpoint at position `r.at` in `h` with `key_generation = r.to`; the manifest digest matches; `r.tau = t(r.at) + D`; and `r.destroyed` is key-service evidence for `r.from`.
In Multi, `h` is checkable from LK proofs alone (G18).

**E15 (no clock in safety beyond `τ`).**
E1–E5 and E9–E14 quantify over every assignment of times to events. Only E6 and E8 mention `now`, and only through `τ`.

**E16 (holds never preserve erased bytes; G22.3).**
Every B2 root, including `Hold` and `Fork` roots, is re-based or ended at `τ`. No root type exempts a tainted unit from E8.
Legal-hold policy is therefore Bijection's alone: it must not issue the ERASE (CG OD-14).

### 3.1 Lean module structure

Inside CG §7's single Lake package (`RTDB.Erase` in CG's hierarchy):

```
RTDB/Erase/Keys.lean       KeyService as an abstract machine; A-keys as a structure of hypotheses     E2
RTDB/Erase/Seal.lean       Unit, wraps, Readable, AAD injectivity (link to crypt/src/aad.rs)            E1
RTDB/Erase/Rotation.lean   tainted, plan_rotation, admit_rotation                                       E3, E4
RTDB/Erase/Successor.lean  clean x R; imports RTDB.Core.Temporal.{Ref,Basis}                             E5
RTDB/Erase/Deadline.lean   τ, may_arm, re-base, classify                                                 E6, E7, E8, E10, E15, E16
RTDB/Erase/Reclaim.lean    Key names as RTDB.Reclaim names; destroy = settle                            E9
RTDB/Erase/Fork.lean       rule F, propagation, plan_disposal                                           E11, E12, E13
RTDB/Erase/Receipt.lean    verify_receipt                                                               E14
RTDB/Erase/Exec.lean       decidable Finset versions for #eval and the Verus link
```

Imports: `RTDB.Core.History`, `RTDB.Core.Temporal` (B3), `RTDB.Reclaim` (B2), `RTDB.Recovery` (P5's checkpoint law, as a hypothesis).
`Successor.lean` and `Deadline.lean` are the only files that import both B2 and B3.
Liveness (an armed erasure is eventually destroyed, propagation terminates) is a TLC property of the composed `RTDB.tla` (CG DEC-15); Lean proves the enabledness lemmas (`may_arm` becomes `some` once every member has rotated; `settle (Key k)` is enabled at `τ`).

### 3.2 Existing models: keep, port, retire

| Model | Verdict | Reason |
| --- | --- | --- |
| TLA `tla/ErasureCustody.tla` (81 lines) | **Port** its invariants, then **retire**: `FreshRootKeepsSurvivors` → E4/E5 precondition; `NoLateSourceAccess` → E8; `HeldViewReadableUntilDeadline` → E6; `NoUnresolvedKeyInstall` → E1/E2; `IndependentExportReadable` → E12's export case. `ExpiryProgress` → TLC liveness in `RTDB.tla`. Keep its mutation names (`skip_successor`, `accept_unknown_copy`, `keep_copied_key`, `share_export_key`, `no_expiry`) as Lean counterexample theorems. | CG §7 "restated as properties then retired" |
| TLA `CaptureKeyRevocation`, `CaptureScheduledExpiry` | **Retire**. "Scheduled expiry survives restart" becomes A-keys (ii) and a port conformance test. | X10 |
| TLA `S3KeyCustody`, `KeyLineageEnrollment` | **Port** the reinstall and forgotten-tombstone controls as E2. Move the "ignore versioning" control to the key-vault adapter's qualification (A-keys iii). **Retire.** | X22 |
| TLA `ordered-index/ErasureRelease.tla`, `ErasureCleanup.tla` | **Port** as instances of E3/E8 for ordered-index pages (a superseded write after the erase must be tainted or sealed under `to`). **Retire.** | One law per unit kind |
| TLA `TombstoneDisposal`, `ReferenceDisposalPublication`, `ReferenceReadDisposal`; Lean `ReferenceDisposalPublication.lean`, `ReferenceReadDisposal.lean` (`erasure_excludes_every_pending_reader`) | **Port** the reader statement as E6/E16 and disposal as E13. **Retire.** | |
| Lean `RecoveryCustodyHandoff.lean` (`commit_can_arm_erasure_with_a_clean_replacement`, `all_reachable_states_preserve_recovery_and_erasure`) | **Port** as E7 + E4: arm only after a clean replacement is the recovery root. **Retire** the custody-handoff part. | |
| Lean `multi/compose/ForkCustody.lean` | **Port** to `Fork.lean` (CG §7 already says port). `export_refuses_before_reencryption` becomes E12's export clause; `dependent_publication_is_in_the_source_domain` becomes `members`. **[Codex]** file location | |
| Lean `History.lean` erase theorems, multi `TemporalHistory.lean`, `ordered-index/Temporal.lean` `erase_cuts_history`, `ExactTemporalCut.lean` `original_or_erased`, `Minimality.lean` | Owned by B3; `Successor.lean` **imports** them | |
| Verus: no area states key retirement or destruction today | **New** `erase_kernel` (kernel functions) and `key_service` (LocalKms/FileKms `State` helpers) | §4.3 |
| Verus inline in `crypt/src/aad.rs` (`associated_prefix`, `journal_binding`) | **Keep and link** to `Seal.lean` (AAD binds generation and context, so a unit cannot be opened as another unit or generation) | |
| Verus `replicated_terminal_disposal` (`reader_holds_clear`, controls `allow_a_live_journal_hold`, `allow_a_live_store_hold`) | **Retire** with X16: holds no longer block disposal. Its controls invert into E13's "disposal arms a shared key" control. **[Codex]** | |
| Verus `search_visibility` erase law (`an_erase_can_shadow_a_closed_historical_rectangle`) | Representation boundary; **out of scope** here | |
| Verus `sealed_stage_audit`, `hosted_replay_custody`, `retained_watch_keys` | **Retire or move** with CG rows 4 and 16 | |
| Multi TLA `RTDBServingPrefixRetirement` | B2 retires it | |

---

## 4. Rust shape

### 4.1 Verified kernel (pure, sans-IO)

`rust/crates/reclaim/src/erase.rs`, in B2's new `rtdb-reclaim` crate: `std` only, no async, no clock.
It sits outside the Codex lane and closes its Verus scope.
It holds the §2.2 functions; `UnitSummary` is built by shell decoders (`index` trie manifests, `format` journal records, search manifests), the same edge enumerators B2 uses.
Expected size: about 200 lines plus specs.

`crypt` keeps the port, the envelope (`seal`, `open`, `seal_detached`, `open_detached`, `aad`, `aead`), `LocalKms` (tests and in-memory databases, `durable() = false`) and `FileKms` as the reference durable adapter.
Its pure state transitions (`local.rs` `State::read`, `file.rs` `State::{readable, writable, require_retirement}`, `Custody::deadline`) become a Verus area: these are where A-keys (i), (ii) and (iv) are actually implemented.

### 4.2 Shell (thin)

One **rotation driver**, `replication/src/erasure.rs`, written against a small port that both modes implement: `live_units(cut)`, `rewrite(units, to)`, `rekey(units, from, to)`, `publish_checkpoint(manifest, to)`, `propagate(child, scope)`.
- **Default mode**: the existing block or checkpoint publisher and Kafka/local logs. X2–X4 and X13 disappear into it.
- **Multi**: the `db/src/multi` adapter of the same port (`rotation.rs` and `retirement.rs` shrink to it). **[Codex]**
- **Key cache**: `storage` keeps unwrapped data keys tagged with `τ` of their key; at `τ` the cache drops entries of tainted units and the reader re-bases (X12). One check, no lease object.
- **Re-base**: a node-local action on B2's `RootTable` (B2 §4.2): `retain` the current catalog for the same logical cut, then `release` the old one. The logical cut is unchanged, so G5.1 holds (G4 makes the representation unobservable; CG OD-6 makes tokens logical).
- **Arming and destruction** run in B2's single collector loop: `may_arm` → `arm`; at `τ`, `grant`/`settle (Key k)` → `destroy` → `ErasureReceipt`.

### 4.3 Verus laws and Lean links

Area `verification/verus/erase_kernel`:

| Verus `ensures` | Lean counterpart |
| --- | --- |
| `plan_rotation`: `rewrite ∪ rekey == live`, disjoint, `∀u ∈ live, tainted_spec(u) ⇒ u ∈ rewrite`, `to == from + 1` | `Rotation.plan_partition`, E4 |
| `admit_rotation`: `Ok ⇒ ∀ u ∈ succ, wraps(u).contains(to) ⇒ !tainted_spec(u)`; and the covering condition | `Rotation.admit_clean` (E4) |
| `tainted`: `exact_taint_spec(u, xs) ⇒ out` | E3 |
| `deadline`: `out == Some(t + d)` iff no overflow | `Deadline.tau` |
| `may_arm`: `Some(τ) ⇒ ∀ m ∈ reaching, rotated_off.contains(m) ∧ τ == max + d` | E7 |
| `classify_key_failure`: `Readmit ⇔ ∀ k ∈ wraps, armed[k] ≤ now` | E10 |
| `plan_disposal`: `arm ∩ shared == ∅`, `arm ∪ shared == keys` | E13 |
| `verify_receipt`: `Ok ⇒ receipt_valid_spec(r, h)` | E14 |

Area `verification/verus/key_service` (on `crypt/src/local.rs` and `crypt/src/file.rs`):
- `State::read(now)` / `State::readable(now)`: `Ok ⇒ deadline.is_none() ∨ now < deadline` (A-keys i);
- `destroy`: `Ok ⇒ now ≥ deadline` (A-keys ii);
- `create` on `Retiring | Destroyed` returns `Err` (A-keys iv).

**Link mechanism**: as in B2 and B3. Each `laws.rs` names its Lean definition (`// lean: RTDB.Erase.Rotation.admit`). A projection script, following the `verification/lean/*.py` pattern in the reverse direction, emits Lean `def`s from the first-order `spec fn`s, and Lean proves them equal to the canonical definitions by `rfl` or `simp`. A differential `#eval` of `RTDB.Erase.Exec` against the Rust kernel on generated inputs backs it (PRG W4's 4,096-observation comparison is the template).

---

## 5. Other evidence

**Native replays** (crate-scoped `cargo test --locked -p <crate> <filter>`):
1. **Old view across an erasure** (default mode, memory and local stores). A view is admitted at `c < e` and reads `E` and `X` before `τ`: both answer. After `τ`: `X` still answers through re-base, `E` gives `erased-under-view`, and the key cache holds no tainted data key.
2. **Fresh view**: at every `c ≥ e`, `E` is absent at every system and valid time (B3 L13).
3. **Sweep for unsealed bytes** (the E1 gate): run a default-mode database with writes, ERASE, compaction and a checkpoint on a memory object store and a memory log. Every stored object and log record under the database must start with `RTDBE\x01` (`crypt/src/aad.rs` `HEADER`). Today this fails for the source-admission key object and source records (X19). Crash logs need a check: `replication/src/crash_log.rs` writes `tx-ops.arrow` and `live-table.arrow` through a plain `ObjectStore`.
4. **Key-service restart**: `FileKms` reopened after `arm`; `unwrap` after `τ` refuses; `destroy` is idempotent and returns evidence.
5. **Lost reply on `create(to)`**: the orphan `Key to` is in B2 `born` and is destroyed after its session ends (E1, B2 L7).
6. **Kafka (after OD-15)**: frames before `r` are unreadable after `τ` while the broker still retains the segment.
7. **Forks** **[Codex]**: the parent erases an inherited entity, the child receives the ERASE, both rotate, the shared generation is destroyed, and the child refuses `E` at its cuts below its own `e`. The parent's post-fork erasure arms nothing the child reaches (E12).
8. **Disposal with a dependent child** **[Codex]**: the parent-only generation is destroyed; the shared generation is retained and named in the receipt.
9. **Multi erasure with files** **[Codex]**: today refused (`rtdb/erasure-files`); afterwards it succeeds through `rewrite`.

**Differential tests:**
- Lean `Exec` against the Rust kernel (S2).
- **Port conformance**: identical operation sequences on `LocalKms`, `FileKms` and the Lean `Keys` machine.
- `provisioned_generations` (FileKms listing) against B2 `born ∩ Key` on every test database: equal, or the listing is a subset (E1 cross-check).
- Old default erasure (X4) against the new driver on recorded fixtures: same surviving answers at every retained cut; the new driver rewrites only `rewrite`.

**Negative controls** (each mutation must fail the named law; Verus `area.json` style where the code is in a verified area):

| Mutation | Must fail |
| --- | --- |
| Clean rewrite drops the erase marker | E5 (a cut `< e` answers absence; B3 L20; replay 1) |
| `rekey` includes a tainted unit | E4, E8 |
| `tainted` ignores one unit kind (receipt tries, search runs, journal records) | E3, E8 (replay 3) |
| `arm` before a child's rotation | E7 (child gets `Loss`; replay 7) |
| `τ` from `t(e)` instead of `t(r)` with a slow rotation | E6 (old views lose access before the deadline) |
| `destroy` before `τ` | E9 / A-keys ii (`key_service` control) |
| `classify` maps an unarmed `Revoked` to `ErasedUnderView` | E10 |
| Key cache not evicted at `τ` | E6 (replay 1) |
| `create` accepted for an armed generation | E2 |
| Fork without a generation advance | E12 (a parent erasure needs child work or breaks the child) |
| `plan_disposal` arms a shared key | E13 (replay 8) |
| Source records sealed under a fixed key | E1 (replay 3) |
| A `Hold` root exempted from re-base | E16, E8 |

---

## 6. Implementation steps

Ordered, tidy-first. Per RTDB `AGENTS.md` "Fast iteration mode": never run Gradle; only crate-scoped `cargo test --locked -p <crate> <filter>`; tests in the same commit; Allium specs updated in the commit that changes behaviour; anything not run is reported as unverified.
Lean gates build only the touched modules. Verus gates run one area with its controls (B3 S11 adds `run.py --only <area>`).

| Step | Files (exclusive during the step) | Change | Gate | Codex lane? |
| --- | --- | --- | --- | --- |
| **S0** Lean | `verification/lean/RTDB/Erase/*.lean` (new) | §3.1; ports of §3.2 | `lake build RTDB.Erase`; `#print axioms` shows only `propext`, `Classical.choice`, `Quot.sound`; every control in §5 exists as a counterexample `theorem` | No (the `ForkCustody` port only reads `verification/multi`) |
| **S1** Kernel | `rust/crates/reclaim/src/erase.rs` (new; after B2 S1) | §2.2 | `cargo test --locked -p rtdb-reclaim erase`; Verus `erase_kernel` verifies; every control fails at its law | No |
| **S2** Link | `verification/lean/erase_projection.py` (new), `verification/verus/erase_kernel/laws.rs` | §4.3 | projection check clean; 4,096 differential cases agree | No |
| **S3** Port narrowing | `crypt/src/{lib,local,file}.rs`, `crypt/src/tests.rs`, `verification/verus/key_service/**` (new) | `KeyService` with the five verbs and `durable`. Keep the old `Kms` methods as default-implemented shims so consumers compile. `unwrap` returns `KeyFailure` | `cargo test --locked -p rtdb-crypt`; port conformance suite on `LocalKms` and `FileKms`; Verus `key_service` | No for `crypt`. Shim removal in `db/src/multi/backup.rs` and `server/src/multi/activation/operator.rs` is **Codex** |
| **S4** Single `erased-under-view` origin | `replication/src/blocks.rs`, `replication/src/default_erasure/local_read.rs`, `storage/src/sealing/delivery.rs` (key-cache `τ`) | Key failures go through `classify_key_failure`; X12 | `cargo test --locked -p rtdb-replication erasure`; `-p rtdb-storage sealing` | No. `node/src/serving/default.rs:96` and `node/src/serving/custody*.rs` are **Codex** |
| **S5** Seal everything (default mode) | `replication/src/serving/source.rs`, `crypt/src/source.rs`, `kafka/src/lib.rs` (frame sealing under generation), `storage/src/log/**`, `replication/src/crash_log.rs` | X19, OD-15, OD-E7 | Replay 3 passes; `cargo test --locked -p rtdb-kafka` unit tests (no broker) | No |
| **S6** One driver (default mode) | `replication/src/erasure.rs` (new), delete `replication/src/default_erasure*.rs`, `driver/default_erasure_runtime.rs`; manifest `keys` field in `format`; `dev/doc/db.allium` erasure lines (27–46, 85–91) | X3, X4, rewrap (OD-E1), one `D` | `cargo test --locked -p rtdb-replication erasure`: replays 1, 2, 4, 5, 6; the differential against the old path on fixtures | No. The `garbage_lifetime` grant in `node/src/database.rs:686–697` is **Codex**: the lane deletes it after S6 lands |
| **S7** Delete slot machinery | `storage/src/sealing/{publication,object,classic}.rs`, `classic/{kafka_retirement,kafka_references,local_erasure}.rs`, `storage/src/{local_erasure,classic_retirement}.rs`, `storage/src/log/local/erasure.rs`, `kafka/src/erasure.rs` | X1–X3 | `cargo test --locked -p rtdb-storage`; `-p rtdb-kafka`; `cargo check --locked -p` on each consumer crate found by `git grep` | Consumers in `db/src/multi`, `server/src/multi`, `node`: **Codex** |
| **S8** Multi driver adapter | `db/src/multi/{rotation,retirement}.rs`, `store/src/erasure.rs` | X5: fold `KeyRotate` into `Checkpoint`; no pin or hold refusal; file rewrite through `rewrite` | `cargo test --locked -p rtdb-db multi::tests` filtered to rotation and erasure; replay 9 | **Yes** |
| **S9** Forks: rule F and propagation | fork and lineage code in `db/src/multi/**`, `server/src/multi/**`, `tx` (ERASE submission into a child) | E12, X21 | replay 7 | **Yes** (lineage) |
| **S10** Disposal | `multi/src/application/disposal.rs`, `db/src/multi/retirement.rs`, `rtdb_directory::DisposalReceipt` | E13, X15, X16 | replay 8; `cargo test --locked -p rtdb-multi disposal` | **Yes** |
| **S11** Custody out | `crypt/src/{custody,custody_provider}.rs`, `crypt/src/tokens.rs` (custody and erasure-evidence structs), `tx/src/transact/custody_*.rs`, `index/src/branches/custody*.rs`, `flight-sql/src/v1/{custody.rs,original_family_landing/vault.rs}`, `node/src/serving/custody*.rs`, `server/src/{custody_provider.rs,multi/dependent_custody/**}` | X7–X9, X17; Bijection adapter first (CG OD-13) | Per crate `cargo test --locked -p rtdb-{crypt,tx,index,flight-sql}` | **Yes** for `node`, `server/src/multi` |
| **S12** Retire models | §3.2 files; `verification/tla/*.cfg` of retired modules | | `git grep` finds no reference to retired names; `lake build RTDB` | Multi files: coordinate |
| **S13** Docs | SR owner decisions (erasure bullets), SR Coordinates ("custody authority's bounded grant clock" → `τ = t(r) + D`), SR increments 6–7 status, R6, R7, RR README R6/R7 rows, PRG "Erasure versus admitted views" and "Forks", CAT TIME07/TIME08/GC09/GC10/STORE12 → E-ids | Documentation only; no build | review | No |

S0–S7 and S12–S13 are outside the Codex lane, apart from the flagged consumer edits. S8–S11 are proposals for the Codex lane.

---

## 7. Owner decisions

**OD-E1. The key unit is one key per `(incarnation, generation)`, with envelope data keys and rotation by re-wrapping** (changes R6 "A publication has a unique key slot" and SR increments 6–7; settles CG row 18).
- (a) Per-publication key slots with a census (R6, status quo).
- (b) Per-generation keys with a full rewrite on each erasure (today's `store/src/erasure.rs`, default erasure).
- (c) Per-generation keys with key tables: tainted units rewritten, untainted units re-wrapped.
- (d) Per-subject custody-group keys in the engine.

**Recommend (c).** It keeps (b)'s trivially complete inventory (one key to destroy, no slot census), while its cost is proportional to the *tainted* data, as (a) promises. (a) puts a key-service write on every publication, and per frame on the Kafka commit path. (d) is application policy (OD-E6). The kernel laws hold for all four; only `rekey` differs.

**OD-E2. The deadline is anchored at the rotation record: `τ = t(r) + D`; the lag `r − e` is a published SLO, reported in the receipt** (changes CG G11.2 "until `D`" and G12.1 "after an ERASE commits"; matches SR Coordinates "Erasure starts at publication of the erasing generation").
- (a) Anchor at `e`. This needs a bounded rewrite, which no design gives for large erasures.
- (b) Anchor at `r`.

**Recommend (b)**, and amend CG G11.2/G12.1 accordingly. Logical masking for fresh views still starts at `e` (G11.1).

**OD-E3. After `τ`, old views are re-based to the same logical cut; `erased-under-view` is exact per entity** (refines SR owner decision "a read that needs destroyed key material fails").
- (a) Re-base: answers for non-erased entities continue, erased ones refuse.
- (b) Refuse any read that touches a tainted unit (collateral refusals for co-resident rows).
- (c) End every old view at `τ`.

**Recommend (a).** It is the only option where `erased-under-view` means exactly "needs erased material". It costs no new primitive, since re-admission at a logical cut is G5.4 and representation independence is G4.

**OD-E4. One `D`, default 120 s, with `D ≥` the plaintext delivery window** (confirms CG OD-16).
It deletes `garbage_lifetime` as the default-mode erasure grant (24 h by default, `node/src/database.rs:686–697`), `lease + drift` (`store/src/erasure.rs`), the custody-group revocation time and R7's fixed-commitment profile. **[Codex]** for `node`.

**OD-E5. Forks start fresh generations on both sides (rule F); an erasure reaches a dependent child as an ERASE in the child's history; disposal of a parent retains generations a child still shares and names them** (refines SR owner decision "An erasure reaches forks that retain shared custody"; replaces SR increment 7's origin projection; changes Multi's disposal refusal `independent_custody_required`).
**Recommend.** The alternative, a child keeping erased bytes, contradicts the SR decision. Blocking disposal on children makes a parent's lifetime hostage to its forks. **[Codex]**

**OD-E6. Custody groups, Original-family custody and custody release, placement and transfer leave the engine; per-subject crypto-shredding is client-side encryption under Bijection's key authority** (elaborates CG OD-13; changes DBA custody lines and `node/src/serving/custody.rs`).
**Recommend.** No engine guarantee needs a second key hierarchy. **[Codex]** for `node`, `server/src/multi`.

**OD-E7. Every durable byte derived from `H` is sealed under the current generation, including the default-mode source log and any crash log carrying rows** (extends CG OD-15; changes `SourceAdmissionKey`, which is stored in plaintext beside the data, and possibly `replication/src/crash_log.rs`).
- (a) Seal.
- (b) Exclude the source log and crash logs from the G12 inventory and document it.

**Recommend (a).** Otherwise the Kafka source topic keeps every erased PUT readable to anyone with object-store access.

**OD-E8. The engine owns the key-service port, its laws and `LocalKms`; `FileKms` is the reference durable adapter qualified against the port; key supply (KMS, Bijection authority) is the platform's** (changes `crypt`'s scope; deletes recovery key holds in favour of B2 roots). **[Codex]** for the hold callers.
**Recommend.**

**OD-E9. A key failure on a generation the engine did not arm is a declared loss (G9), never `erased-under-view`** (today `LocalKms::create` and `FileKms::writable` return `erased_under_view()` even for create and wrap conflicts).
**Recommend.**

**OD-E10. Erasure is never blocked by pins, holds or readers; they are re-based at `τ`** (changes `db/src/multi/rotation.rs` `rotation_busy` and confirms CG OD-14 / DEC-12 for legal holds). **[Codex]**
**Recommend.** Otherwise any reader or exporter can postpone a privacy deadline without bound.

**OD-E11. Routine history removal uses a retention-floor advance (G6.2), not ERASE** (R7: "Bijection's routine reclaim currently issues SQL `ERASE` batches … Migration requires a native collection operation").
**Recommend**: ERASE is reserved for privacy, which keeps rotations rare. Needs Bijection's agreement.

**OD-E12. Provider ordering (S3 versioning, held versions, tombstones, provider dispositions) is removed from erasure and disposal evidence** (changes R6/R7 evidence chains and the `DisposalReceipt` serving inventory).
**Recommend.** Under E8 surviving ciphertext is harmless. The one provider premise that remains is that the key vault's own storage keeps no versions (A-keys iii), checked in adapter qualification.

---

## 8. Repository facts found (conflicts and gaps)

1. **Three deadlines for one guarantee.** Default mode grants `max(garbage_lifetime, 30 s)` (`node/src/database.rs:686–697`; 24 h by default). Multi grants `lease + drift` (`store/src/erasure.rs` `grant_micros`). Custody groups use the revocation's own system time (`node/src/serving/custody.rs` `reconcile_revocations`). PRG and RR say "≤ 120 s".
2. **The source-admission key sits in plaintext in the object store** (`replication/src/serving/source.rs:63–79`, `~rtdb-v1/{incarnation}/source-admission-key`) and never rotates. It is a G12 hole for the default-mode source log.
3. **Multi erasure cannot rewrite files**: `check_erase_storage` refuses with `rtdb/erasure-files` when `requires_file_rewrite()`, and `finish_pending_erasure` calls `rotate_clean_checkpoint(&[])`. It also refuses while any pin exists.
4. **`erased_under_view()` is overloaded**: `LocalKms::create` on a retiring generation and `FileKms::State::writable` return it for writer-side conflicts, which are not view failures.
5. **Two parallel key systems coexist**: generation keys (`Kms`, `crypt::seal` with per-envelope data keys) and per-publication slots (`storage/src/sealing`, `ObjectCipher::withdraw`). A third (custody groups) and a fourth (capture keys, R7) sit beside them.
6. **Stale links**: R6/R7 cite `rust/crates/multi/src/keys.rs`, `keys/assertion_deadline.rs`, `keys/s3/assertion_deadline.rs` and `multi/src/reference.rs`; none exists at the pin.
7. **RR README (R6 row: "classic unsealed; no per-unit keys") contradicts SR increment 6 and R6 ("Classic Kafka database logs use the same vault")** (CG §9, OD-15). The code has `KafkaFrameKeys`, so RR is the stale one.
8. **No Verus area covers key retirement or destruction.** The deadline logic lives in unverified `State::readable` helpers in `crypt/src/{local,file}.rs`.
9. **Crash logs** (`replication/src/crash_log.rs`, DBA `ProcessingErrorHaltsNode`) write `tx-ops.arrow`, `live-table.arrow` and `query-rel.arrow` through a plain `ObjectStore` under `crashes/<node-id>/…`. Whether that store is the sealed wrapper was not established from source: **unverified**. Either way the files are not names B2 tracks.
10. **The `custody` footprint**: 2,420 occurrences in 223 files under `rust/crates` (`git grep -c custody`). Most of it is X7–X9 and X20.

---

## 9. Codex-lane map

| Step / row | Touches the lane |
| --- | --- |
| S3 (shim removal), S4 (`node/src/serving/*`), S6 (`node/src/database.rs` grant), S7 (consumers), S8, S9, S10, S11 (`node`, `server/src/multi`), S12 (multi models) | **Yes** |
| X5, X6 (callers), X7 (`node`), X9 (`node`, `server/src/multi`), X13 (`node`), X15, X16, X20, X21 | **Yes** |
| S0–S2, S5, S6 (`replication` part), S7 (`storage`, `kafka`), S13; X1–X4, X8 (`crypt` part), X10–X12, X14, X17–X19, X22–X25 | No |
