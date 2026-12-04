# Boundary 6: erasure as a layer over reclamation and the temporal resolver, converged

2026-12-02. RTDB snapshot `79843c049f`, read only through `git show`, `git ls-tree` and `git grep`.
Nothing was built or run, and neither repository was modified.
`origin/main` is now `4c85434948`, seven commits and 37 files ahead (Codex-lane Multi work).
Among the files cited here only `s3/src/versions.rs` changed in a way that matters: it gains `observe_held_current`, which reads an S3 Object Lock legal hold on the *current* version as a custody pin (F14). `db/src/multi/backup/custody.rs` and `db/src/journal.rs` also changed, but not in any erasure path cited below. No conclusion depends on the drift.

This document converges three drafts:

| Key | Draft | Lens |
| --- | --- | --- |
| **M** | `drafts/6-erasure-minimal.md` (E1–E16, X1–X25, OD-E1–E12) | minimal kernel |
| **C** | `drafts/6-erasure-consumer.md` (E1–E18, L1–L3, F1–F10, U1–U9, OD-E1–E16) | what each party observes |
| **P** | `drafts/6-erasure-proof.md` (X0–X19, C1–C15, OD-X1–X14) | proof first |

Inputs:
- **CG**: `00-guarantees.md` (G-n, DEC-n, OD-n, §6 rows).
- **B1**: `1-logfold.md` (converged; L7e, L19, `may_destroy`, OD-LF-10).
- **B2**: `2-reclamation.md` (converged; `Name::Key`, `create/retain/release/end/grant/settle/clip`, `RootTable`, RL-1–RL-17, DEC-R1–R18, OD-RK1–RK15).
- **B3**: `drafts/3-temporal-{minimal,proof}.md` (not yet converged): cap-as-cut T-R6, erase-as-if-never T-R9, no resurrection T-R10, disclosure T-D1–T-D3, marker retention T-A4, exact-cut refusal OD-T1, withheld payload L25.
- **LK**: Logkeeper `verification/kernel/00-guarantees.md` (G6 "A trim discards records only. Links and leaves are never discarded", G8 `End`) and `4-durability.md` OD-D3(b) ("RTDB keeps cryptographic erasure"). LK `2-takeover.md` now exists; it concerns tenure and fencing and contains no erasure rule.

Abbreviations: **SR** `dev/doc/structural-redesign.adoc`, **PRG** `verification/PROGRAMME.md`, **R6** `verification/redesign/R6-sealing.md`, **R7** `verification/redesign/R7-eraser.md`, **RR** `verification/redesign/README.md`, **DEI** `dev/doc/rtdb-default-erasure-inventory.md`, **MW** `dev/doc/rtdb-multi-writer-driven.md`, **CAT** `dev/doc/rtdb-engine-proof-properties.md`, **FV** `dev/doc/rtdb-formal-verification-design.adoc`.
Crate paths drop `rust/crates/`. Convergence decisions are **DEC-En** (§2.0). Laws are **ER-n** (§3). Owner decisions are **OD-ERn** (§7), numbered apart from CG's OD-1…22, B1's OD-LF-n and B2's OD-RKn.

**The answer in one paragraph.**
All three drafts confirm the four starting hypotheses, with the same corrections, and they agree that erasure adds **no new kind of storage and no custody machinery**: an ERASE is an ordinary operation of `H`; its *logical* effect is the temporal resolver's (B3); its *physical* effect is reclamation (B2) of key names after a rotation.
What this boundary adds is small:
- **one clocked record**, the armed deadline `δ_x = w_x + D`, written once into B2's ledger by `arm` after the ERASE commit has been read back;
- **one representation rule**, a rotation that rewrites only *tainted* units and re-wraps the data keys of the rest under a fresh key generation;
- **one clip**, at `δ_x` and the rotation cut, which ends or re-targets every root below the rotation so the old generation becomes unreachable and B2 destroys it like any other name;
- **one pure gate** a serving process applies for erasures whose marker it has not applied yet.
Everything else is deleted or moved: per-publication key slots and their census, the per-offset Kafka key census, default-mode erasure profiles, `Erasure::Pending` write stalls, clocked key retirement, recovery key holds in the key service, custody groups, the archive broker, R7's 30-day commitment, S3 version ordering as evidence, and engine-placed S3 legal holds.
No safety law uses a clock except the deadline laws ER-6–ER-8, which use A-clock(ε) exactly as CG permits.

### Verdict on the starting hypotheses

| Hypothesis | Verdict | Correction (agreed by all three unless noted) |
| --- | --- | --- |
| **H1.** After the erasure deadline no read returns erased data | **Confirmed, sharpened.** | (a) After `δ` a view below `e` keeps answering everything that does not *need* erased material; only reads that touch the scope refuse, with `rtdb/erased-under-view`, and nothing is ever substituted (B3 T-D1–T-D3, ER-7). (b) The deadline is enforceable only if it starts after the commit is observed and exceeds the serving staleness bound: `D > Λ + 2ε` (P X6, ER-8). (c) It is anchored at a post-commit observation, never at the client-movable system time `t_e` (DEC-E3, OD-ER2). (d) `rtdb/erased-under-view` gets one origin, the resolver; today 15+ sites raise it from key failures (M H1, F8). |
| **H2.** Keys are destroyed only when no reachable object needs them | **Confirmed; it is the whole physical kernel.** | Key generations are B2 `Key` names (B2 DEC-R9). Destruction is `grant`/`settle` of a `Key` name with a `Condemned` capability, so its safety is B2 RL-1 with no new proof. Two additions make it *sufficient*: a sealing invariant (every stored copy is ciphertext under a key in the graph, ER-1) and a sound taint summary per unit (ER-3). Reachability alone gives no deadline, so the clip at `δ` is what makes old keys unreachable (C's insight, ER-11). |
| **H3.** Erasure reaches forks within one custody domain | **Confirmed; the domain becomes derived, not stored.** | The domain of a key is the set of incarnations whose live roots reach it (M). A sharing fork receives a **bounded** inherited ERASE in its own history (G6.2), committed before its next batch, and its inherited root is re-targeted onto the source's clean representation, so the source never waits for the fork (DEC-E11, OD-ER6). Forks across authorities are independent copies under new keys. |
| **H4.** Custody, FileKms, legal holds and provider ordering are mechanisms; decide their owner | **Decided (§2.4).** | Engine: a six-method key-service **port**, the sealing invariant, the rotation, the clip, the receipt. Platform: key **supply** (FileKms as a reference adapter in its own crate, cloud KMS, Bijection key authority). Bijection: custody groups, placement, release, signatures, legal-hold policy (CG OD-13, OD-14). Provider ordering (S3 versions, tombstones, Object Lock) **leaves G12 entirely**: under crypto-shredding surviving ciphertext is harmless (P X0); it stays a G7 cost concern and an A-keys qualification of the key vault's own storage. |

---

## 1. Guarantees delivered, and assumptions

### 1.1 Delivered

| G-id | Clause delivered | Laws |
| --- | --- | --- |
| **G11.2** | A view below `e` answers exactly until `δ`. After `δ`, a read that needs erased material fails with `rtdb/erased-under-view`; every other read of that view answers exactly; nothing is substituted. No process discloses erased material at true time `≥ δ + ε`. | ER-5–ER-8, ER-12 |
| **G11.3** | Retry receipts and transaction metadata of erased units lose their payload (`Apply`'s redaction, specified here) and leave storage with the units that hold them. | ER-3, ER-17 |
| G11.1, G11.4 | **Consumed** from B3 (T-R9, T-R10). This boundary adds the physical half (fresh representations hold no material, ER-4) and, if OD-ER12 is adopted, metadata noninterference (ER-13b). | ER-4, ER-13 |
| **G12.1** | By `δ + P`, no storage class in the inventory (journal and Kafka frames, source log, objects and their versions, disk caches, replicas, recovery images, in-domain backups, sharing forks) can yield the material. | ER-1, ER-3, ER-4, ER-10, ER-11 |
| **G12.2** | Disposal destroys every key of the database except generations a live sharing fork still reaches, which the receipt names. | ER-15 |
| **G12.3** | Each erasure and disposal yields a deterministic receipt in `H_d`, checkable against `H_d` (G18 in Multi). | ER-16 |
| **G12.4** | The only physical step is key destruction over a complete inventory; no deletion is needed for G12, and deletion alone cannot achieve it. | ER-1, ER-9, ER-10 (with P's X0) |
| **G12.5** | One kernel in both modes once default-mode frames and the source log are sealed (CG OD-15(a), OD-ER10). | ER-1 |
| G6.1 (keys) | No key reachable from a live root is destroyed; recovery is never stranded. | ER-9 (B2 RL-1; B1 L19) |
| G6.2, G22.3 | Erasure removes history only by operations in `H` (ERASE, inherited ERASE). Holds are roots the clip ends; no root kind preserves erased bytes. | ER-14, ER-19 |
| G9, G13 | A key failure under a live root is a declared fault, never absence and never `erased-under-view`. Every erasure refusal is typed. | ER-12 |
| G10 | A keyed retry of an erased batch still has exactly one effect (OD-ER11). | ER-17 |
| G15 | Erasure or disposal of `d` changes nothing in `d'` unless `d'` reaches a key of `d` through a sharing fork. | ER-13c |
| G18 | Journal leaves digest ciphertext, so proofs survive erasure; the transaction a leaf encodes is verifiable only while its generation lives (OD-ER15). | ER-22 |

Owning layer: **engine kernel** (`crypt` port and envelope, `reclaim` erasure module, `format` summaries, `tx` redaction, `maintenance` eraser). Fork propagation and disposal drivers are Multi (**Codex lane**). Key supply is the **platform**'s. Custody, signatures and legal-hold policy are **Bijection**'s.

### 1.2 Assumptions (CG §1 ids, narrowed)

| Id | Used for | Statement here |
| --- | --- | --- |
| **A-keys** (sharpened) | ER-9, ER-10 | `destroy(k)` is irreversible across the key service's replicas, snapshots, backups and object versions; a destroyed key is never revealed and never re-created; `unwrap` releases a key only to authorized holders. This is a **platform** obligation, checked at startup by `qualification()` (OD-ER8) and, for S3-hosted vaults, by the kept `S3KeyCustody.tla` model. |
| **A-crypto** | ER-10, ER-22 | AES-256-GCM with HKDF one-time keys (`crypt/src/aead.rs`), a fresh random data key per unit (`crypt::seal`), and AAD binding generation and context (`crypt/src/aad.rs`, Verus `associated_prefix`, `journal_binding`). Ciphertext and its digest reveal nothing without the key. |
| **A-clock(ε)** | ER-6–ER-8 only | `δ_x = w_x + D`, where `w_x` is the arming process's clock read after it read back the commit; serving leases `Λ`. No other law takes a clock. |
| **A-node** | ER-8, ER-10 | A serving process serves only within `Λ` of its last successful ledger read, and holds plaintext of a unit only while a local root reaches it (P X9). Plaintext already returned to a client is outside every contract (R7: "The contract excludes plaintext already returned"). |
| **A-obj** | G7 only | G12 does not assume any deletion succeeds. |
| **A-sync** | ER-L1–L5 | Liveness only: the bound `P`, rewrite progress, fork propagation. |
| **B2** | ER-9, ER-11 | RL-1 (live roots never reach granted names), RL-2 (no re-reference), RL-12 (exact classification), RL-14 (clip), RL-16 (enabledness), `RootTable`. |
| **B3** | ER-5, ER-7 | T-R6 cap-as-cut, T-R9, T-R10, T-D1–T-D3, T-A4 (a representation drops an event only if it keeps an ERASE masking it), OD-T1 (an erase beyond an exact cut refuses), L25 (a withheld payload never substitutes). Also a requested generalization, **X1**: ERASE with a `bound ≤ at` (DEC-E11). |
| **B1** | ER-9 | L7e (an image after ERASE carries no erased payload), L19 (`always_recoverable` under `mayDestroy`). |
| **LK** | ER-1, ER-22 | `End` and `trim` reply when durable, physical reclamation is background (OD-D3(b)); leaves and links are never discarded (G6). So every journal record must be sealed under a destroyable RTDB key. |
| **G1.4** | ER-20 | System time strictly increases and a client time may lead the append observation, which is why `t_e` cannot anchor a deadline. |

### 1.3 Traceability (old → this boundary)

| Old | New |
| --- | --- |
| CAT TIME07, TIME08; FV TIME-2 (ERASE half) | B3 T-R9, T-R10 (consumed); ER-5 |
| SR owner decision 4 ("keeps its answers until the erasure deadline"); PRG "Erasure versus admitted views"; `crypt::erased_under_view` | ER-5–ER-8, ER-12 |
| SR owner decision 5 (forks; independent exports); PRG "Forks"; Lean `ForkCustody` | ER-13c, ER-14 |
| SR owner decision 6; R8 "exact record erase co-orders erasure of transaction metadata" | ER-17 |
| FV OPT-2; CAT GC09, STORE12; SR "History retention and privacy erasure", "Shared bytes and independently erasable custody", increments 6–7; R6; R7 steps | ER-1, ER-3, ER-4, ER-9–ER-11 |
| CAT GC10; `DisposalReceipt`; `DeploymentErasureEvidence`; SR increment 7 "signed completion" | ER-15, ER-16 |
| FV OPT-3 (rows, scores) | B3 (consumed); ER-13 |
| TLA `ErasureCustody` (all invariants), `CaptureKeyRevocation`, `CaptureScheduledExpiry`, ordered-index `ErasureCleanup`, `ErasureRelease` | ER-6, ER-8, ER-10, ER-4, ER-13c, ER-18; TLC `EventuallyComplete` |
| TLA `S3KeyCustody`, `KeyLineageEnrollment` | A-keys qualification; ER-2 |
| Lean `RecoveryCustodyHandoff` | ER-9 (B1 L19 instance) |
| `Kms` deadlines, `RecoveryKeyHold`, `FileKms` `Custody`, `ErasurePlan`, `Retirement` | `arm`, the clip, B2 `Recovery` roots, `KeyService` |
| `Erasure::{Pending, Armed}`, `rtdb/erasure-pending`, `rtdb/erasure-required` | deleted (OD-ER5) |
| Verus `read_lease` (plaintext half, B2 DEC-R16), `replicated_terminal_disposal`, `replay_deadline` | ER-8 (`fresh_enough`); ER-15; ER-20 |

---

## 2. The minimal kernel

### 2.0 Convergence decisions

| DEC | Question | M | C | P | Decision and reasoning |
| --- | --- | --- | --- | --- | --- |
| **DEC-E1** | Key unit (CG row 18) | One key per `(incarnation, generation)`; data keys re-wrapped into manifest key tables; tainted units rewritten (M OD-E1(c)) | One vault key per stored name and per journal segment (C OD-E5(c)) | Per-name object slots, per-segment log slots, a domain root (P OD-X1(a)) | **M.** All three give the same laws; they differ in where data keys live. (1) B1 (OD-LF-10, "destroying the old key generation") and B2 (`Key (dom) (gen)`, RL-14) are already converged on generation names, and M composes with them unchanged. (2) Per-name vault keys put a durable key-service write on every object publication and make the vault an O(live objects) database that must itself satisfy A-keys; per-generation keys keep the A-keys surface to a handful of keys. (3) Cost per erasure is the same order: C/P rewrite tainted units and destroy their slots; M rewrites tainted units and re-wraps the rest, which is metadata (one key table sealed under the new generation per manifest). (4) P's own table shows the per-generation design is its "one slot" special case, so its laws carry over. The domain root key (P) has no remaining use and is dropped. OD-ER1. |
| **DEC-E2** | Where the key edge lives | `wraps u` includes every table that lists `u` | `keyOf n` fixed at allocation | `n → keyOf n` fixed at allocation | **Per reference (new, forced by DEC-E1).** A re-wrapped unit's own envelope still wraps its data key under the *old* generation. If the edge were per unit, every re-wrapped unit would keep the old generation reachable forever and nothing could be destroyed. So the edge belongs to the referencing record: a manifest's key-table entry `(u, Key g)` gives edges `M → u` and `M → Key g`; a unit with no table entry is read through its envelope and has the edge `u → Key g_birth`; a journal position `Pos n` has the edge to the generation that sealed it. Ghost `wraps u` (every key that ever wrapped `u`'s data key) is used only in ER-10. |
| **DEC-E3** | Deadline anchor | `τ = t(r) + D`, at the rotation record | `a_e + D`, the batch's recorded append observation | `δ = observed + D`, sampled after reading back the commit, recorded by `arm` | **P.** `t(r)` (M) makes the *view* deadline depend on rewrite progress; that is unnecessary once views move to the clean representation by re-admission (DEC-E4), so G11.2 and G12 get separate bounds (`δ` and `δ + P`). `a_e` (C) is sampled before commit, so commit latency eats into `D` and ER-8 fails without A-sync. B2 DEC-R10's `t_e + D` fails because a client time may lead (G1.4, CG OD-4), postponing the deadline by the lead. Only a post-commit sample, written once by ledger CAS, is both safe (ER-8) and not client-movable (ER-20). Multi already does this: `rotation.rs` "Sample only after seeing KeyRotate commit. Persist the observation before arming the KMS so successors use the original deadline." OD-ER2 (amends B2 DEC-R10/OD-RK6 and CG G11.2). |
| **DEC-E4** | What happens to a view below `e` | Re-base onto the successor at `τ` | `revoke` re-bases or ends roots at `a_e + D − Γ`; survivors | `view_disposition`: `Keep`, `Rebase`, `Release` | **B2's ERASE `Hold` plus a clip, and re-admission by the shell.** Until `δ` the ERASE batch's `Hold{Point(e−1)}` keeps the pre-erase representation, so every read below `e` answers exactly (B3 T-D3 premise). At `max(δ, rotation published)` the collector clips every root below the rotation cut `r` (not `e`, as B2 had it: roots in `[e, r)` would otherwise keep the old generation reachable indefinitely). A read whose root was clipped with cause `Erased(e)` is re-admitted at the same **logical** cut on the current representation, which B2 OD-RK5 already does for tokens. B3 then answers exactly or refuses only if the read touches the scope. Where a `Ref` input is not cap-stable (B2 DEC-R2 names cursor continuation and corpus statistics), re-admission refuses definitely. This keeps B2's rule that re-basing is not the general read mechanism: it happens only after an erasure clip, and only as a G5.4 re-admission. |
| **DEC-E5** | New admissions below `e` after the node applied `e` | (not addressed) | Refuse at once if touching (C OD-E3(b)) | Uniform | **Uniform window (G11.2 as written).** A token redeemed or a page fetched below `e` before `δ` is served from the held representation and answers; after `δ` it refuses if it touches the scope. C's rule needs an `admitted` field in every view and breaks paginating clients for a privacy gain bounded by `D`. Recorded as OD-ER3(b) for the owner. |
| **DEC-E6** | Staleness bound and plaintext | Key cache tagged with `τ`; 30 s delivery window as a lower bound on `D` | `KeyGrant` with period `Γ` renewed by ledger read | Serving lease `Λ` renewed by ledger read; plaintext follows roots (X9) | **One serving lease `Λ` (P = C's `Γ`), default 30 s (today's `GRANT_WINDOW`).** A process serves only within `Λ` of its last successful ledger read, which carries the armed erasures. Plaintext residency follows local roots (B2 `RootTable` drain), so no lease object, permit or delivery deadline exists. Replaces `storage/src/sealing/delivery.rs` (785 lines: `ReleasePermit`, `PlaintextDelivery.lease`, `drain_unit_delivery` sleeping `GRANT_WINDOW * 2`), which B2 DEC-R16 handed here. **Status:** plaintext residency is implemented as the local plaintext cache, whose entries follow the unit-key lease rather than local roots; see the key-lease paragraph below. |
| **DEC-E7** | Clock in the key service | `arm(k, τ)`: the service refuses `unwrap` from `τ` even if RTDB is down | `retire(k, until)` kept as defence in depth | No deadline, no clock, no hold in the key store | **P.** Arming can be issued only after every member has rotated off the key, which is the slow part; after that the clip and `settle` follow within one collector cycle, so arming closes no meaningful gap. It also cannot bound plaintext already held, and it gives the key service a second, clocked authority over reachability (today `FileKms::destroy` refuses before its deadline, and `rotation.rs` destroys only when `(self.clock)().0 >= unreadable_by`). `destroy` takes a `Condemned<Key>` from B2 `grant`, so it is unreachable by type. OD-ER8. |
| **DEC-E8** | Taint | `tainted(u, xs)` over `UnitSummary { iids, first, receipts }` | `taint` with `mayHold`, `unknown`, closure over `derived` | `Summary = Known{table, iids, lo, hi} \| Opaque`, recorded at `alloc` | **P's summary, recorded at `create`, with C's closure applied at production.** A derived artefact (statistics, search runs, blooms, receipt tries) records the union of its inputs' summaries, so the closure is computed once when the artefact is made rather than searched at erase time. `Opaque` is tainted for every erasure (B2's unknown-edge discipline). Journal positions need no summary: they die with their generation (DEC-E13). |
| **DEC-E9** | Publication guard | `admit_rotation` (no unit under `to` tainted; every live unit covered) | (survivor check inside `publish_survivors`) | `may_publish` (no dirty name newly reachable after arming) | **One guard, `admit_publish`, with both conditions.** After `arm(x)`, any manifest published by any producer (eraser or ordinary compactor) must list no unit tainted for an unrotated armed `x` under a generation `≥ to_x`, and a rotation manifest must cover every live unit. This closes P's "late compactor" case (ordered-index `ErasureRelease` `Superseded`). |
| **DEC-E10** | Key failures and error codes | `classify_key_failure` → `Readmit` or `Loss`; single origin of `erased-under-view` | Merge `rtdb.temporal/erased-assertion` into `erased-under-view`; `basis-retired{Erased}` | (typed refusals) | **B2 `classify` extended to `Key` names, plus C's merge.** An unwrap failure on a key a live root reaches is `Fault` (G9/G13); on a key whose roots were clipped, `classify` returns the clip cause and the shell re-admits (DEC-E4). `rtdb/erased-under-view` comes only from B3's refusal. `rtdb.temporal/erased-assertion` (`temporal/src/lib.rs:507`, `query/src/scan.rs:1219`) is deleted with B3 T4. |
| **DEC-E11** | Forks | Rule F (fresh generations on both sides at fork); ERASE of `x.scope ∩ inherited` committed in each child | Entity-wide projected ERASE in each sharer; domain ledger | Inherited **bounded** ERASE `min(β, s+1)`; append guard; fork root re-based onto the source's clean cut capped at `s` | **P's bounded erase and re-target, M's rule F, no domain ledger.** Entity-wide (C) also erases the fork's own later writes, which nobody asked to erase. Re-targeting the parent-held `Fork` root (B2 owner `Fork`) onto the clean representation restricted to positions `≤ s` lets the parent's erasure complete while the child is dormant (G14, G15). The child's ledger receives the pending inherited erasure by CAS at `arm`; its serving processes gate on it (ER-7) and its writer prepends it before any other batch. Rule F keeps parent erasures of post-fork data local. C's domain ledger (C OD-E16) is unnecessary: membership is B2 reachability through `Fork` roots. Sharing forks are allowed only within one authority (C OD-E7, P X13). OD-ER6. |
| **DEC-E12** | Disposal | `plan_disposal` arms non-shared keys at `t(End) + D` | `dispose = ERASE(all) + End + release`; readers get `D` | `dispose` releases every root; keys first; prefix purge only after the domain root is destroyed | **End, then `δ_z`, then end every non-`Fork` owner with cause `Disposed`.** Readers get the same window as G11.2 (C). Keys become unreachable and B2 destroys them; keys a live `Fork` root reaches are retained and named (M). There is no separate prefix purge: B2's collector and orphan sweep remove ciphertext as G7 work, after keys, by construction (P's ordering, without its domain root). |
| **DEC-E13** | Journal, Kafka and source frames | Sealed under the current generation, die with it | Per-segment keys; `DeleteRecords` after condemn | `Seg` slot rotated at arming | **One rule: frames are sealed under the generation current at append, and `arm` advances the current generation (P).** "Segment" is then just the run of positions under one generation. Frames before the rotation checkpoint become unreachable when the recovery root moves (B2 RL-9) and die with their generation; Kafka trims with `DeleteRecords` at `trim_bound` (B2 OD-RK9). The default-mode source log is sealed the same way (M OD-E7; F4). |
| **DEC-E14** | Completion and receipt | `ErasureReceipt` verified against `H` | Unsigned facts recorded in `H_d`; `erasure_status` with `Overdue` | `completion` deterministic digest; `ErasureComplete` record in `H_d` | **All three combined.** The ERASE ack is an ordinary G3 ack carrying `(e, δ)`. Progress is `status(x) ∈ {Pending, Overdue, Complete}`. On completion the writer appends one system batch carrying the receipt (no `Fold` effect beyond the receipt index), whose digest is a pure function of `(incarnation, x, δ, r, destroyed keys, settle versions, retained keys)`. Unsigned; Bijection may sign over it. |
| **DEC-E15** | Kernel location | `reclaim/src/erase.rs` in B2's crate | `storage/src/reclaim/erase.rs` | `storage/src/reclaim/erase.rs` | **`rust/crates/reclaim/src/erase.rs`.** B2 DEC-R8 already chose a separate `rtdb-reclaim` crate; erasure extends its `State` and reuses its Verus scope. |
| **DEC-E16** | `FileKms` | Reference adapter inside `crypt` | Platform implementation; engine ships it | Separate crate `keystore-file` | **P.** Key supply is a platform concern (CG G12 owner line). `crypt` keeps the port, the envelope and the in-memory `LocalKms`; `FileKms` (740 + 277 lines, `file.rs`, `file/replicas.rs`) moves to `rust/crates/keystore-file`, qualified against the port. |
| **DEC-E17** | Key-vault qualification | Adapter premise | Refuse to start (`rtdb/key-service-unqualified`) | Claim G12 only when `irreversible_destroy()` | **C, with P's capability.** A durable database refuses to open on a key service that does not declare irreversible destruction, unless the deployment explicitly declares a no-G12 profile, which status and every receipt then report. Silence is the one outcome G9's spirit forbids. OD-ER8. |
| **DEC-E18** | Erase-marker residue | (not addressed) | (not addressed) | `HMAC(domain key, iid)` markers | **Declared residue, plain IID inside sealed units.** The refusal itself already reveals to any querier that `k` was erased (it is what G5.4 requires instead of absence), so a keyed hash protects only against an adversary who also holds the engine's keys, who can compute it. The marker lives only while cuts below `e` are admissible; a retention-floor advance past `e` removes it. OD-ER13. |
| **DEC-E19** | Backups and recovery roots | (recovery holds become B2 roots) | Backups are recovery roots, re-based; pre-erase backups unrestorable (C OD-E8(a)) | In-domain portable backups die with their keys; independent exports re-encrypt | **C = P.** In-domain backups and `K` recovery roots below `r` are clipped like any root; B1 L19 guarantees a clean base (the rotation checkpoint) exists before any old generation is destroyed. The operator sees which backups became unrestorable. OD-ER14. |
| **DEC-E20** | Models in other tools | Port `ErasureCustody`, `S3KeyCustody`, `KeyLineageEnrollment`, retire all | Retire `ErasureCustody`; **keep** `S3KeyCustody` as provider qualification | Same as C | **C = P.** `S3KeyCustody.tla` checks a platform adapter's A-keys obligation, not the engine; it moves with `keystore-file`'s qualification. Everything else is ported to `RTDB.Erase` and retired (§3.2). |

**Implementation status of DEC-E1 and DEC-E2.**
DEC-E1 is implemented per generation, without manifest key tables.
Each `(incarnation, generation)` has one random unit key, sealed through the key service and stored create-only at `unit-keys/<incarnation>/<generation>`.
Every published object and catalog page is a framed AES-256-GCM envelope under a subkey derived from that unit key and the object key, and its header names the generation.
Re-wrapping is not used: a unit is moved to a new generation by rewriting it under a fresh name, as a `Rewrite` job for files and by renaming every page at the first root of the new generation.
DEC-E8 taint is implemented with every summary opaque: a live file admitted before its table's last erase is tainted, and is rewritten through the merge, at its own level and partition under the next epoch of its trie key, so the erased rows are dropped rather than copied; the generation `Rewrite` never byte-copies a tainted file.
DEC-E2 is implemented per reference: each file reference records the `(incarnation, generation)` that sealed it, and each root counts them in a fixed-size summary, beside the generations its pages may be sealed under.
A root's `Announce` names those generations; collection marks a unit key reached exactly when a walked root's summary counts it.
A journal record is sealed under the key-service key `(incarnation, generation)` that also wraps that generation's unit key, so destroying a generation leaves its journal records, and every archive copy of their bytes, unopenable.
A destroyed generation's units refuse `rtdb/unit-unreadable` to every reader within `UNIT_KEY_LEASE` (30 seconds) of the destruction, the longest a node serves a cached unit key (DEC-E6).
DEC-E6's plaintext residency is implemented as a local plaintext cache above `UnitStore` (`storage/src/sealing/plaintext_cache.rs`), keyed by unit and tagged with the generation that sealed it and, for a custody cell, the group's origin and group.
An entry expires with the lease of the unit key that opened it and is renewed only by leasing that key again, so no plaintext outlives `UNIT_KEY_LEASE`; the destroying node evicts a generation's or custody key's entries before the destroy reports done.
The cache keeps bytes, not answers, so the read-time erase mask still applies above it.
Plaintext in RAM is a copy, so enabling the cache turns off core dumps (`RLIMIT_CORE` 0, and `PR_SET_DUMPABLE` 0 on Linux) and locks each entry's pages with `mlock`; where the budget cannot be locked, the cache stays off with a warning unless the configuration declares the swap encrypted.
A spill to disk is sealed under a key held only in the process's memory, so a restart leaves it unreadable, and nothing in the cache is offered to zone peers.
A journal record or store object sealed under a destroyed generation refuses `rtdb/unit-unreadable` too, not a key-service fault.
The erasure deadline is the rotation's recorded retirement deadline plus the ledger grace.
δ_e is when the erased data must be unreadable on every node, not when its key is destroyed: another node that unwrapped the key, or cached plaintext under it, serves on until its lease ends.
So every key an erasure deadline covers, a retired generation's and a revoked custody group's, is destroyed by its destroy time, and the destroy time satisfies

    destroy time + UNIT_KEY_LEASE ≤ δ_e

with the destroy time δ_e − `UNIT_KEY_LEASE` − `ERASURE_DESTROY_MARGIN` (`fold_meta::destroy_by`), where the margin, 10 seconds, covers the destroy pass's own duration and the clock skew between nodes.
At the destroy time the generation is destroyed whatever still names it, and each incarnation whose registered or pinned root still names it is reported with an error-level event (`rtdb_erasure_forced_unreadable`); the clean destroy, between the retirement deadline and the destroy time, has the destroy time as its latest.
A domain refuses a ledger grace shorter than `UNIT_KEY_LEASE` plus the margin, so the destroy time never precedes the retirement deadline.
`ErasureDeadline` and `CustodyDestroy` are owed at the destroy time, not at δ_e.
Before the destroy time a live session lease on the generation delays its destruction; at it a lease does not, and the session's reads refuse `rtdb/unit-unreadable` by δ_e.
Once a key's δ_e is known, the reclaim pass records it in the key's ledger, and every session lease taken on the key afterwards expires no later than δ_e.
Every incarnation plans `Rewrite` jobs from the moment its root counts a generation other than its own, so descendants start draining at the rotation rather than at a margin before the deadline.
DEC-E11 is implemented through erasure notices rather than a parent-held re-targeted `Fork` root.
An erase writes a create-only notice of the rows it erases at `data/<domain>/erasures/<incarnation>/<position>.<generation>`, its pages beside it under `data/<domain>/erasures/pages/`, all sealed under the generation its rotation retires, before that rotation starts the erasure deadline; destroying the generation erases the notice too.
The name carries the sealing generation, so a listing tells which generation each notice needs without opening it.
Each incarnation's fold keeps its fork ancestors, parent first, with the position of the last notice of each it has applied; a child starts its parent's cursor at the fork position and inherits its parent's cursors for older ancestors, so an erase already absent from the copy is never re-applied.
A holder's reclaim pass applies each newer notice as its own erase, keyed by the notice, followed by a `NoticeApplied` record; that erase taints the inherited copies, and the taint merge drops the rows.
Only the notices sealed under a generation hold it: before the erasure deadline the generation goes only once every descendant's newest registered root has applied the eraser's newest notice sealed under it, so a rotation that wrote no notice is never held by a lagging or parked descendant.
At the erasure deadline, an incarnation whose newest registered root has not applied that notice is reported with the generation's other namers.
RTDB cannot start a parked database, so each reclaim pass asks the control plane's `DescendantWaker` to wake every descendant that has not applied one of the eraser's notices, at most once per descendant per collection grace.
The woken descendant applies its notices in its own reclaim pass and parks again; `DomainStorage::owes_notices` tells the control plane whether it still owes one before it re-parks it.
A parked database runs no reclaim pass, so every route to idle hands the control plane the database's timed obligations, and the control plane arms a durable due item for each, which activates the database, before it releases the tenure.
An orderly park returns them in `Parked`; after a crash, a takeover or a drain, `DomainStorage::obligations` folds the same from the newest root and the journal tail, without the ledger key and without creating or writing anything.
They are the retirement deadline and the erasure deadline of a retired generation not yet destroyed, and the next wake while a descendant lags its notice, capped at the erasure deadline.
A rotation whose retirement deadline is not yet recorded owes an immediate wake, so that a writer finishes it, and owes the deadlines it would have if the writer recorded it now, the earliest the recorded deadline can be.
The deadline cannot ride in the record that commits the rotation, because it is sampled only after that commit is read back (DEC-E3).
Erased rows read as absent at every cut.
At a cut at or after an erase, the head included, temporal resolution applies the erase as a mask over every older event of the entity, whichever file still holds them, so a read does not wait for the rewrite.
An erased or revoked cell whose rewrite has not run, while its key still exists, reads as absent rather than refusing.
`rtdb/erasure-pending` is the retryable refusal of the work that waits on an erasure, such as its receipt and its rotation (`Busy`; SQLSTATE `40001` over pgwire, a retry delay over Flight SQL).
A read that reaches a unit whose key is gone refuses with `rtdb/unit-unreadable`: storage cannot tell why a key is gone, so a punctured or destroyed key reads the same, and a served read restarts once on the newest root before returning it.
A key reclamation pass skips a key whose erasure is pending and fails on a destroyed unit.
A read or change feed whose cut precedes a table's latest erase is served before the rewrite, masked by the full lineage ledgers; it refuses `rtdb/erasure-pending` only while its masks do not yet hold that erase and a file or live segment may still hold its rows, so the refusal clears when the erase is armed, never at the rewrite.
Every erase has a legal deadline, `erase_by`: the erase's recorded system time plus the legal erasure bound L, 30 days (`LEGAL_ERASURE_BOUND`).
The invariant is that `erase_by` is never later than the legal deadline; earlier is safe.
It is computed from the recorded system time alone, so every node folds the same value, and the fold keeps it per erase until the head passes it, at most 1,024 apart, past which a new erase lowers the newest one's deadline instead.
The erasure deadline δ_e of a rotation is the earlier of its retirement deadline plus the ledger grace and the earliest `erase_by` of the erases before its cut.
Its retirement deadline is capped at the destroy time of the same `erase_by`, but never set before the rotation's own observation, so that the forced destroy can happen at that destroy time.
This holds for the eraser as for a descendant: a grace longer than L is cut to it.
A notice carries its erase's `erase_by`, and a descendant applying it lowers its own erase's deadline to it through the `NoticeApplied` record, so a descendant that wakes late, and its own descendants after it, keep the ancestor's deadline rather than extending it.
The descendant's own notice for that erase carries the lower of the two.
An erase that finds the previous erase's generation not yet destroyed waits, and its notice is applied by a later reclaim pass.
`erasure_deadline` reads δ_e from the fold, so it survives a trim; an erase whose deadline is unknown, such as one inherited through a fork, is admitted to the erasure slot as due now and raises `rtdb_erasure_deadline_unknown`.
An erase also reaches the copies that exist only because of its database: files of a fork ancestor, disposed or not, that its erasure rewrite superseded.
When the rewrite is appended, the eraser's holder condemns each such file under the erase's δ_e, in the domain's `collection/condemned` record.
From the destroy time of that δ_e, the eraser's reclaim pass and every collection pass delete a condemned file, without waiting for the ancestor's tombstones to lapse, unless a database that is neither disposed nor the eraser or one of its descendants reaches it, through a registered, pinned or walked tombstoned root, or a lease.
A copy such a database reaches, a sibling fork's say, is that database's to erase: it stays under collection's grace, and `ErasureObserver::copy_retained` names each new holder with a `CopyRetention`.
`Expected` is a live database holding it through a registered, pinned or walked tombstoned root that names its generation; that is logged at info level, as only a family-wide erase would reach it.
`Miss` is anything else, a disposed holder or one whose hold no root in its registry backs, such as a lease alone; that raises the error-level `rtdb_erasure_copy_retained`.
Before each deletion the pass walks every root registered or leased since its walk, as collection does, and concurrent passes count each deletion once.
Once every condemned copy under an ended ancestor's generation is deleted, the eraser's holder destroys that generation through the forced path at the same destroy time, unless the newest registered root of the eraser or a descendant, or any root or lease of a live database outside that family, still names it.
No tenure governs an ended ancestor's key domain, so that condemn runs under `ErasureAuthority::Descendant`: the domain ledger installs the epoch the key domain's state last recorded, rather than fencing the eraser's lower epoch against the ancestor's, and releases an allocation in the ancestor's name; every other condemn keeps `ErasureAuthority::Tenure` and its fencing.
A refused destroy raises the error-level `rtdb_erasure_ancestor_generation_refused` and keeps the generation owed.
The eraser owes each undeleted copy not yet left to the grace, and each copy whose generation's destroy was refused, as an `ErasureDeadline` obligation at its destroy time.
Revoking a custody group a database created makes its rows unreadable everywhere by the revocation's recorded system time plus L, its δ_e, and so owes the destruction of its key by the destroy time of that δ_e, which the database's obligations report as `CustodyDestroy` while the key exists.
At the destroy time reclaim destroys the key whatever still needs it, a root from before the revocation, an undrained release or a live session, and reports the incarnations that still read it as the erasure deadline does.
Those are the database itself, its pinned children, and every incarnation whose newest registered root lists it among its ancestors and carries the group unrevoked, which finds a descendant whatever became of the incarnations between them.
A committed erase steps its tables' `last_erase` in the catalog at its position, on the leader and on every follower alike; that is what taints the files admitted before it.
Only `Taint::erased` steps it for an erase, and it returns the notice the erase owes; the fold keeps that notice, and the holder writes it from there after the erase's own commit, an applied ancestor notice's included, and again before a rotation if a holder stopped before writing it.
The only other step is `Taint::revoked`, for an ancestor's custody group revoked where the fold records it; that rewrite masks no subject and owes no notice, so a mask is complete at such a witness without one.
Ordinary compaction and the byte rewrite leave a tainted file alone; the erasure rewrite replaces it.
The holder plans it, with the file's level peers in the roll-up or merge that takes it, or alone at its own level and partition under the next epoch of its trie key, at most 16 alone per table per plan, ahead of every other job of the pass.
Its mask is the ordered erase source: the incarnation's own erasure notices, one per erase it committed, a descendant's applied ancestor erases included, each giving the subjects it removed from the table.
A fork child's source adds each ancestor's notices at or below the position through which the child's history is that ancestor's, which its fold records per ancestor; a copied file admitted before such an erase is tainted in the child too.
Those notices stay readable under the ancestor's generation while it lives.
A position names one notice across the chain, since each incarnation writes its notices after it forked.
A mask is complete only if it reaches the table's latest erase; otherwise the plan takes none of the table's tainted files, which wait rather than be copied under a new generation with the erased rows.
A file admitted at `a` loses every event of a subject that an erase after `a` removed; an erase is entity-wide and every event of such a file predates it, and a file admitted after an erase keeps the subject written again.
A notice holds each table's subjects in pages of 4,096 in IID order, and the merge streams each erase's pages against the IIDs it reaches, holding at most one page of each erase, charged to its memory budget.
A mask has no subject cap; only a notice whose generation is destroyed leaves the table's tainted files to the erasure deadline.
The rewrite's publication witnesses the table's latest erase (`absorbs_erase`), which is what lets the catalog accept it as consuming a tainted input.
A holder that stopped between an erase's commit and its notice writes the notice from the erase's record, still in the journal tail, before it rotates; otherwise a rewrite would witness an erase it cannot mask.
A custody group's key is named by the group's origin, the incarnation that created it, so a fork child reads the protected rows it inherits under its ancestor's key and seals the groups it creates under its own.
Revocation follows ownership: a holder destroys the key of a group whose origin is its own incarnation, once its releases drain and nothing reads before the revocation.
A fork child that revokes an inherited group destroys nothing; its fold marks the group revoked, so its reads refuse the group's rows at once, and every one of its tables is tainted at the revocation, since the fold does not record which tables hold a group's rows.
The child's merge writes each version of an inherited group it has revoked as a delete over the same valid time and system time, so its rewritten files no longer hold the sealed cells and the versions beneath stay masked.
The delete masks only that version: another group's version of the same key, at its own system time, survives and reads at its cuts.
A cut after the revoked version and before a later one of another group reads the key as absent, as it did before the rewrite, since the revoked version superseded the earlier one and reads as erased.
An inherited revocation taints every one of the child's tables, because the fold does not record which tables hold a group's rows; the cost is a rewrite of the child's whole dataset, accepted while such revocations are rare.
An ancestor's revocation destroys the shared key, and the child's inherited rows of that group then refuse with `rtdb/erased-under-view`.
A fork child holds the releases still live at its fork as drained: they are the ancestor's deliveries, which the ancestor's carriers settle and its own revocation waits on, and re-issuing them under the child would deliver twice.
Not implemented yet: the erase is entity-wide (no valid-time bound), and notices are never deleted, only erased with their generation.

**Owner decisions of 2026-12-03: erase scope, pins, verification and the after-M4 roadmap.**
Each item below says whether it is implemented; nothing marked decided is implemented until a later commit says so.

*Erase scope.*
The default erase covers the issuing database and all its descendants.
This is implemented: the erasure notices above carry each erase to every fork descendant (`rust/crates/db/src/multi/notices.rs`), and the `DescendantWaker` wakes a parked one to apply them.
Decided, current work, not yet implemented: a family-wide erase, one verb that erases a subject in every database of the lineage family, its ancestors, its siblings and their descendants included.
Until it is served, the adapter's `FAMILY` erase refuses `Forbidden` from a database below the lineage root and `Unsupported` from the root (`rust/crates/db/src/multi/adapter_erase.rs`).
It requires the authority of the lineage root database, so a test fork can never erase production.
It uses the same mechanism as the default erase, with the scope set to the lineage root.

*Pins.*
No history pin outlives `W_max`, the 35-day maximum history window.
For history pins this is implemented: the fold refuses a pin whose expiry lies past `MAX_HISTORY_WINDOW` of its time with `rtdb/pin-out-of-window` (`rust/crates/index/src/fold_meta/pins.rs`), and only the checkpoint export brings an unbounded expiry within it (`rust/crates/node/src/multi_serving.rs`).
A pin expires once the folded keeper-witnessed lower bound on now reaches its expiry, never by a node's clock or a batch's system time.
Long-term snapshots are parked forks: ordinary databases, billed for the bytes they keep, reached by erasure as descendants, and never holding the parent's floor.
So there are no paid holds past `W_max`.
A fork-basis pin is the child's own reference to the files it reads, not a history pin, so in substance it is the child's data.
It holds neither the parent's history floor nor its compaction horizon: `compaction_horizon` takes the minimum of the read floor, the scoped and Store hold floors and `oldest_pin`, which reads history pins alone (`rust/crates/db/src/replay.rs:201`, `rust/crates/index/src/fold_meta/pins.rs:26`), and fork pins are a separate fold map (`rust/crates/index/src/fold_meta/fork_pins.rs`).
It lasts as long as the child needs it: until the child's own registered root takes over the reference, or the child is disposed (`ForkReleased`, `rust/crates/db/src/multi/fork.rs`).
Erasure reaches it both ways, and this is implemented.
The parent's erases reach it by descent, and a forced destruction names a child that has only its pin among the readers it makes unreadable (`rust/crates/db/src/multi/key_reclaim.rs:91`, `:143`).
The child's own erases reach it by the child's condemnation: its holder condemns the inherited files its rewrite supersedes, and a pinned root counts as the child's, not as a holder outside the eraser's family (`rust/crates/db/src/domain/collection/condemned.rs:78`, `:104`).
A database declared lost is succeeded by a fork of it, so the forks taken of it before the loss are its successor's siblings by lineage.
For erasure they count as the successor's descendants: the domain records each loss (`lost/<from>` names the successor, `DomainStorage::declare_lost`), a fork applies the notices of every lost ancestor's successor as it applies its ancestors', and the family the ancestor-copy condemnation and the notice laggards are computed over follows the same links.
The control plane's declared-loss salvage must call `declare_lost` before the successor serves.
It is billed to the child: a parked fork's bytes include the inherited files its basis pin holds.
Not implemented yet: nothing counts any database's bytes for billing today (the Store's `StorageSizes` reports key and value balances, not files), so neither a parked fork's own files nor its inherited ones are counted to it; it lands with the billing of parked forks.

*Erasure verification.*
Decided, not yet implemented, scheduled right after M4.
An erasure is not complete until a targeted check passes: the catalog's IID prefixes locate the candidate pages and objects, and each is decrypted to confirm the IID is absent.
Only then may old keys be destroyed or the erasure be marked complete.
A miss is an incident, raised while δ_e still has weeks left.
A weekly sampled sweep covers every reachable page.
Each locator gets a property test.

*IDEAL draft 4, in order* (design: Logkeeper `endgame-ideal/IDEAL.md` draft 4 §6; owner-confirmed 2026-12-03):
1. Keyrings (§6.1): one keyring per publication, holding a GGM seed over `(object, page)`, the successors that replace erased pages, and the punctures.
   The key home and the keyring object exist as the standalone `rust/crates/keyhome` crate; nothing in the engine reads or writes through them yet.
2. Footprints and successors: an erase writes patch objects and records successors in each touched keyring; readers follow them.
   This deletes erasure notices, notice cursors, inherited deadlines and fork wake-ups.
   A descendant sees an ancestor's custody revocation by reference exactly as it sees an ancestor's erase, whether made before or after the fork; otherwise a fork child's rows refuse `unit-unreadable` where they should read absent.
3. Puncture replaces destroying a whole key generation.
4. Per-erasure verification, as above.
5. Family-wide erase: the same mechanism, scoped to the lineage root.

*The key home.*
Key material exists only in the key home: two unversioned buckets under `keys/<domain>/`, separate from the data store.
A write or tombstone is acknowledged only once both buckets acknowledge it, and a puncture or tombstone counts only then.
Nothing in the key home is deleted: retiring a lineage key, an epoch key or a keyring overwrites its key material with a small, permanent tombstone, and a tombstoned name refuses `Punctured` and is never created again.
Nothing else copies it: no versioning, no replica, no backup export and no read tier.
No data-store `ObjectKey` may have `keys` as its first segment, so no store, read tier, replica, peer or disk cache can be handed a key-home object.
The primary bucket decides every compare-and-swap; the secondary follows by a revision that only grows, so a slow writer never rolls it back past a puncture.
A lineage key (one per fork family) is wrapped by KMS and seals that family's keyrings.

Keyring leaves are `(object ordinal, page ordinal)` at 16 + 16 bits, recorded in the keyring header; an ordinal past either width is refused, never wrapped.
A page puncture adds at most 32 cover nodes of 41 bytes (1,312 bytes); an object puncture, which removes every page of the object, at most 16.
Keyring changes are set additions, so a writer applies its change to the keyring as freshly re-read after every conflict, never to a copy held across one, and a seed a concurrent puncture removed cannot return.
Retries are bounded, with jitter, and refuse `Busy` past the bound.

`L_key` (30 s) bounds how long a process uses a key it unwrapped or derived before reading the key home again.
It is checked before every use against a clock that counts through suspend (`CLOCK_BOOTTIME` on Linux).
It bounds when an erasure becomes final on every node, which is a deadline property; no read's correctness depends on it.
Reads are exact or refused whatever the clocks say, so this does not conflict with §10.
A plaintext cached from a page expires with the key lease it was decrypted under; otherwise a puncture would never reach the cache.

A sealer seals each page under `PageKey::seal_key(salt)`, with a salt fresh to that sealing, never under the page key itself.
Unit frames take counter nonces, which are safe only while each frame key seals once; a re-sealed page therefore gets a new key.
`LineageSecrets::lineage_secret` derives a secret shared by a fork family from its lineage key, for keyed iids; the lineage key itself never leaves the `keyhome` crate.

### 2.1 State

This boundary adds four fields to B2's per-incarnation `State` (B2 §2.1) and one to each unit's creation record. Nothing else is stored.

```
Gen      := Nat                                   -- Key name = B2 `Key (dom := incarnation) (gen)`
Scope    := { table : TableId, iids : Finset Iid }  -- unit erases expanded to IIDs by Resolve (B3)
Erase    := { at : Pos, scope : Scope, bound : Pos } -- direct ERASE: bound = at; inherited: bound = min(β, s+1)
Summary  := Known { tables : Finset TableId, iids : IidCover, lo hi : Pos } | Opaque
Armed    := { x : Erase, delta : Micros, from to : Gen, rotation : Option Pos, receipt : Option Digest }

State (B2) gains:
  current   : Gen                         -- generation new frames and units are sealed under
  armed     : Pos ⇀ Armed                 -- by x.at; written by arm, completed by receipt
  inherited : List (Incarnation × Erase × Micros)  -- pending inherited erasures (a child ledger)
  summary   : Name ⇀ Summary              -- set once at create, like edges
Edges (B2) gain, per DEC-E2:
  manifest M with key-table entry (u, g)  →  u and Key g
  unit u read through its envelope        →  Key g_birth(u)
  Pos n                                    →  Key g_seal(n)
```

Derived:

```
material x      := events of x.scope at positions < x.bound, plus receipt and metadata payloads
                   of batches below x.bound that wrote x.scope                         (P, C)
tainted x u     := summary u = Opaque ∨ (x.scope.table ∈ tables ∧ iids meets x.scope.iids ∧ lo < x.bound)
keysOf d        := { Key d g | Key d g ∈ born }                                        -- the inventory
members k       := { d' | some live root in d' reaches k }                             -- "domain", derived (M)
due x now       := now ≥ (armed x).delta ∧ (armed x).rotation ≠ none
```

There is no custody-domain record, enrolled-root roster, slot census, delivery lease or provider disposition (§2.4).

### 2.2 Primitives (exact signatures)

**Pure kernel** (`rust/crates/reclaim/src/erase.rs`; `std` only, no async, no I/O, no clock read):

```rust
pub fn tainted(s: &Summary, x: &Erase) -> bool;                      // Opaque ⇒ true

pub fn arm(s: &State, x: Erase, readback: CommitReadback, observed: Micros,
           p: &Params /* d, lambda, eps */) -> Result<State, Refusal>;
    // x committed at x.at (readback names position and digest); d > lambda + 2*eps (else DeadlineTooShort);
    // idempotent on the same x, Conflict on a different x at x.at;
    // armed[x.at] := {x, delta: observed + d, from: current, to: current+1, rotation: None, receipt: None};
    // born += Key(to); current := to. One ledger CAS. Overflow ⇒ Refusal (fail closed).

pub fn plan_rotation(s: &State, live: &[Name]) -> RotationPlan;     // { to: current, rewrite, rewrap }
    // rewrite = { u ∈ live | ∃ unrotated armed x, tainted x u }; rewrap = live \ rewrite

pub fn admit_publish(s: &State, m: &ManifestEntries, rotation: Option<&RotationPlan>) -> Result<(), Refusal>;
    // ∀ (u, g) ∈ m: g ≥ to_x ⇒ ¬tainted x u for every unrotated armed x   (else Tainted(u))
    // rotation = Some(p) ⇒ m covers every live unit, each wrapped under p.to   (else Uncovered(u))

pub fn record_rotation(s: &State, r: Pos, plan: &RotationPlan) -> State;  // armed[x].rotation := Some(r) for covered x

pub fn clip_plan(s: &State, x: Pos, now: Micros) -> Result<Vec<ClipOp>, NotDue>;
    // requires due x now. For every live root below r:
    //   Fork(child) root      → Retarget(child, restrict_le(s_child, M_r))        (DEC-E11)
    //   every other root      → End(Erased(x.at))   (Hold, Pin, Session points, Recovery < r, backups)
    // realized by B2 retain / end / clip; RecoveryRoot invariant (B2 RL-9c) holds because M_r is a Recovery root

pub fn withheld(armed: &[(Erase, Micros)], inherited: &[(Erase, Micros)],
                cut: Pos, applied: Pos, touched: &IidSet, now: Micros) -> Option<Pos>;
    // Some(x.at) iff ∃ x: touched meets x.scope ∧ now ≥ delta ∧ (cut < x.at ∨ x pending-inherited ∨ applied < x.at)
    // the process-side gate for reads the representation cannot yet refuse by itself (ER-7, ER-8)

pub fn fresh_enough(last_ledger_read: Micros, now: Micros, lambda: Micros) -> bool;  // now < last + lambda

pub fn inherited_for(x: &Erase, fork_at: Pos) -> Option<Erase>;     // bound = min(x.bound, fork_at + 1); None if nothing inherited
pub fn admit_append(pending: &[Erase], batch: &BatchHead) -> Result<(), PendingInherited>;  // pending empty ∨ batch = head

pub fn arm_disposal(s: &State, end: Pos, readback: CommitReadback, observed: Micros, p: &Params) -> Result<State, Refusal>;
pub fn dispose_plan(s: &State, now: Micros) -> Result<Vec<ClipOp>, NotDue>;  // End(Disposed) for every owner except Fork

pub fn receipt(s: &State, x: Pos) -> Option<ErasureReceipt>;        // Some iff every Key in scope of x is dead (B2)
pub fn verify_receipt(r: &ErasureReceipt, h: &dyn HistoryView) -> Result<(), Refusal>;
pub fn status(s: &State, x: Pos, now: Micros, p_bound: Micros) -> Status;  // Pending{phase} | Overdue{blocker} | Complete(digest)
```

Destruction has no function of its own: it is B2 `grant` then `settle` of `Name::Key`, and `KeyService::destroy` accepts only the resulting `Condemned<Key>` (private constructor in `reclaim`).
Key failures are classified by B2 `classify` (DEC-E10).

**Representation and logical functions owned elsewhere, specified here:**

```rust
// format/src/summary.rs (new): sound by construction, union for derived artefacts (DEC-E8)
pub fn summarize(tables: impl Iterator<Item = (TableId, Iid, Pos)>) -> Summary;
pub fn summarize_derived(inputs: &[Summary]) -> Summary;

// tx (Apply, B1/resolver boundary): redaction of receipts and metadata (G11.3)
fn apply_erase_to_receipts(index: &mut ReceiptIndex, x: &Erase);

// maintenance (B4 compaction boundary): the eraser is compaction restricted to `rewrite`,
// dropping material and keeping every ERASE marker while cuts < x.at are admissible (B3 T-A4)
fn erase_rewrite(inputs: &[TrieInput], armed: &[Erase]) -> MergeOutput;
```

**Key-service port** (`crypt`; replaces `Kms`, `crypt/src/lib.rs:48`):

```rust
#[async_trait]
pub trait KeyService: Send + Sync {
    fn qualification(&self) -> Qualification;            // { durable: bool, irreversible_destroy: bool }
    async fn create(&self, k: Key) -> Result<()>;         // idempotent; Refused for a destroyed key (no reuse)
    async fn wrap(&self, k: Key, dk: &DataKey, aad: &[u8]) -> Result<Vec<u8>>;
    async fn unwrap(&self, k: Key, wrapped: &[u8], aad: &[u8]) -> Result<DataKey, KeyFailure>; // Destroyed | Unknown | Unavailable
    async fn destroy(&self, g: Condemned<Key>) -> Result<Destroyed>;   // idempotent; evidence for the receipt
    async fn destroyed(&self, k: Key) -> Result<bool>;
}
```

That is today's `Kms` minus `retire`, `check_readable`, `protects_replay_keys`, `supports_durable_generation_retirement`, `retain_/require_/release_recovery_key` and `generation_destroyed` (renamed `destroyed`). A recovery that needs an old generation holds a B2 `Recovery` root, whose closure reaches the `Key` name.

**Shell** (one driver for both modes; thin, async, unverified, trace-validated against `RTDB.tla`):
1. **Writer.** After reading back an ERASE commit, sample the clock and CAS `arm`; then ack with `(e, δ)`. Seal later frames under `current`. If `x` touches a `Fork` root's closure, CAS `inherited` into the child's ledger.
2. **Eraser** (`maintenance/src/eraser.rs`, a compactor mode). `plan_rotation` over the live units; `erase_rewrite` the `rewrite` set; build the new manifest's key table (one table key wrapped under `to`; re-wrapped data keys for `rewrap`); `admit_publish`; publish manifest and checkpoint at `r` as the new `Recovery` root; `record_rotation`.
3. **Collector** (B2's loop, writer tenure). When `clip_plan` is due, apply it; then `grant`/`settle` unreachable `Key` names through `KeyService::destroy`; when `receipt` returns `Some`, append the receipt batch.
4. **Serving processes.** Renew by reading the ledger (B2 sessions); stop serving when `!fresh_enough`; apply `withheld` before answering a read; on `classify = Erased(e)`, re-admit at the same logical cut (DEC-E4); drop plaintext on `drop_local`.
5. **Child writer.** On activation and before each batch, `admit_append` forces pending inherited erasures first.

### 2.3 Why these and no fewer

- `arm` is forced by G11.2's deadline: some process must fix `δ` after the commit is known (ER-8), exactly once (ER-20).
- `tainted`, `plan_rotation` and `admit_publish` are forced by G12.1: something must decide which bytes may survive under the new generation, and no producer may undo it (ER-4).
- `clip_plan` is forced because reachability has no deadline (B2 RL-16 is enabledness only): without ending roots below `r`, one long-lived reader keeps the old generation alive forever.
- `withheld` and `fresh_enough` are forced by ER-8: a process that has not applied `e` still must not disclose after `δ`.
- `inherited_for` and `admit_append` are forced by "erasure reaches forks" together with G6.2: a child's history changes only by operations in its own `H`.
- `receipt` and `status` are forced by G12.3 and by C's U8 (a DPO needs a definite terminal answer and visible overdue state).
- Rejected as unforced: per-name or per-publication key slots (DEC-E1), key-service arming (DEC-E7), a domain record (DEC-E11), a domain root key (DEC-E1), a delivery lease (DEC-E6), an `admitted` position per view (DEC-E5), a disposal prefix purge (DEC-E12).

### 2.4 Deleted, merged, moved

**[Codex]** marks code in the Codex lane (`server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement).

| # | Mechanism (path at `79843c049f`) | Verdict | Destination and reason |
| --- | --- | --- | --- |
| 1 | Per-publication key slots, slot registration, census, scope withdrawal, `ClassicKeyVault` (`storage/src/sealing/{publication,object,classic}.rs`, `cipher.rs`; R6 "A publication has a unique key slot", SR l.111) | **Fold** | One key per `(incarnation, generation)` plus manifest key tables (DEC-E1, OD-ER1). Settles CG row 18. |
| 2 | Per-frame Kafka key slots, per-offset reference census before acknowledgement, prefix retirement (`storage/src/sealing/classic/{kafka_retirement,kafka_references}.rs`, `kafka/src/erasure.rs`) | **Delete** | Frames sealed under the current generation (DEC-E13). Removes a key-service write from the commit path. |
| 3 | Local erasure custody and Classic retirement (`storage/src/local_erasure.rs`, `sealing/classic/local_erasure.rs`, `log/local/erasure.rs`, `classic_retirement.rs`) | **Merge** | The one eraser and collector |
| 4 | Default erasure: `AppliedErasure`, survivor rewrite, inventory digest, `DefaultErasureReadFence`, terminal frames (`replication/src/default_erasure{,/inventory,/local_read,/terminal}.rs`, `driver/default_erasure_runtime.rs`) | **Delete** | Same eraser; the read fence becomes the clip plus re-admission |
| 5 | Default erasure **profiles** `defaultLocalErasure`/`defaultKafkaErasure`, `PHYSICAL_ERASURE` write feature, maintenance shut-off ("stops background compaction, derived artefact publication and automatic collection", DEI l.36), `rtdb/erasure-required` (`replication/src/serving.rs:379`) | **Delete** | Erasure always on in default mode (OD-ER10) |
| 6 | Multi whole-database rotation: `ErasurePlan` (`grant_micros = lease + drift`), `PreparedErasure`, `Retirement` (`store/src/erasure.rs`); `rotate_clean_checkpoint(&[])`, `rtdb/erasure-files`, pin refusal, `require_destroyed_generation`, `require_armed_rotation` write block, `Record::{KeyRotate, KeyRetirement}` (`db/src/multi/rotation.rs`, `format/src/journal.rs:193,204`) | **Restate** | Shell over the kernel; `KeyRotate` folds into the checkpoint's existing `key_generation`; `KeyRetirement.observed_at` becomes `arm`'s ledger record. **[Codex]** for `db/src/multi`; `store` borders the lane |
| 7 | `tx` `Erasure::{Pending, Armed}` (`tx/src/transact.rs:578`), `pending_erasure`, `rtdb/erasure-pending` (`db/src/multi.rs:2043`, `replication/src/serving.rs:1178`, `flight-sql/src/v1/error.rs:155,264`) | **Delete** | Ordinary ack with `(e, δ)`; `status` (OD-ER5). **[Codex]** for `db/src/multi.rs` |
| 8 | `Kms::retire`, `check_readable`, clocked `readable(now)`, `Custody::{Unrestricted, Retiring, Recovery}`, `RecoveryKeyHold` and `retain_/require_/release_recovery_key`, `abandon_recovery_key`, `require_generation_retirement`, `provisioned_generations` as a safety census (`crypt/src/{lib,file,local}.rs`); callers `db/src/multi/backup.rs:493,524`, `server/src/multi/activation/operator.rs:576,987,1073` | **Delete / fold** | Six-method port; recovery holds become B2 `Recovery` roots; `provisioned_generations` survives only as a differential cross-check. **[Codex]** for the callers |
| 9 | `FileKms` with replicas and vault identity (`crypt/src/file.rs`, `file/replicas.rs`) | **Move** | `rust/crates/keystore-file` (DEC-E16) |
| 10 | Four deadline sources: `garbage_lifetime` (24 h) as the default erasure grant (`node/src/database.rs:686-697`), `lease + drift` (`store/src/erasure.rs:34`), custody-group revocation time, R7's 120 s / 30-day profile | **One `D`** | OD-ER4. **[Codex: node]** |
| 11 | `PLAINTEXT_DELIVERY_WINDOW`, `ReleasePermit`, `PlaintextDelivery.lease`, `drain_unit_delivery` (`storage/src/sealing/delivery.rs`) | **Fold** | Serving lease `Λ` and root-bound plaintext (DEC-E6) |
| 12 | `erased_under_view()` raised from key failures (`crypt/src/local.rs:54,85,94`, `crypt/src/file.rs:318,320,329,331,339`, `replication/src/blocks.rs`, `replication/src/default_erasure/local_read.rs`, `node/src/serving/{default,custody,custody_release}.rs`, `flight-sql/src/v1/original_family_landing/vault.rs`) | **Single origin** | B3 refusal only; key failures through B2 `classify` (DEC-E10). **[Codex]** for `node` |
| 13 | `rtdb.temporal/erased-assertion` (`temporal/src/lib.rs:507`, `query/src/scan.rs:1219`) | **Delete** | B3 T4/L25; one code |
| 14 | `CustodyVault`, `Context::CustodyValue` (`crypt/src/custody.rs`), custody provider signatures (`crypt/src/custody_provider.rs`, `server/src/custody_provider.rs`), custody release, placement, transfer, dependent custody (`index/src/branches/custody*`, `tx/src/transact/custody_*`, `node/src/serving/custody*`, `flight-sql/src/v1/custody.rs`, `server/src/multi/dependent_custody/**`) | **Move** | Bijection: per-subject crypto-shredding is client-side encryption under its key authority (CG OD-13, row 8; OD-ER9). **[Codex]** for `node`, `server/src/multi` |
| 15 | `receiver_clock.rs`, `store_watch_drain.rs` in `crypt` | **Move / delete** | CG rows 10, 16 |
| 16 | `DeploymentErasureEvidence`, `CustodyReadProof` (`crypt/src/tokens.rs`) | **Delete / move** | `ErasureReceipt`; custody to Bijection |
| 17 | Erasure broker, signed root statements, worker joins, domain drains, membership ledger, origin projection by "authenticated fork maps" (SR increment 7) | **Delete** | B2 reachability plus `inherited` (DEC-E11); CG row 4. **[Codex]** |
| 18 | Archive broker capture-key revocation and scheduled expiry (R7; TLA `CaptureKeyRevocation`, `CaptureScheduledExpiry`) | **Delete** | Independent exports get their own keys |
| 19 | R7 "Option 2": 120 s logical, 30 days physical, "A covering hold suspends only the physical clock" (R7 l.61) | **Delete** | One `D`, `P` as SLO; holds are Bijection policy (CG OD-14) |
| 20 | Disposal pipeline: list-and-purge before keys, `retire(generation, 0)`, destroy loop, wall-clock `ProviderDisposal` stamps (`multi/src/application/disposal.rs:402-441`); `reader_holds_clear`/`rtdb/deployment-held` (`db/src/multi/retirement.rs:82`) | **Restate** | `arm_disposal` + `dispose_plan` + B2 collector, keys first (DEC-E12, OD-ER7). **[Codex]** |
| 21 | S3 Object Lock legal holds as engine retention pins (`s3/src/versions.rs` `acquire_legal_hold`, `release_legal_hold`, `require_held`, and after the drift `observe_held_current`; callers `server/src/multi/portable_backup/held_objects/**`) | **Delete from the engine** | B2 roots are the engine's retention; a lock can block disposal; name collision with G22 (OD-ER17). **[Codex]** for the callers |
| 22 | Provider ordering as erasure evidence (S3 versions, tombstones, `require_versioned`, `ObjectVersionHold`) | **Move** | G7 cost in B2's shell; the key vault's own storage must be unversioned (A-keys) |
| 23 | `SourceAdmissionKey` stored in plaintext beside the data at `~rtdb-v1/{incarnation}/source-admission-key` (`replication/src/serving/source.rs:63-79`) | **Change** | Source records sealed under the current generation; admission authenticity keeps a MAC under a sealed key (OD-ER10) |
| 24 | Legal holds as an engine concept | **None** | Bijection (CG OD-14, DEC-12) |
| 25 | Sealed spill under a per-query in-memory key (`query/src/spill.rs`) | **Keep** | An instance of A-node's plaintext residency |

What this boundary does **not** own: ERASE's logical semantics and marker retention (B3, B4), `Apply` itself (B1/resolver), root bookkeeping and `classify` (B2), recovery coverage `may_destroy`/L19 (B1), journal trim (LK G6), key supply (platform), hold policy (Bijection).

---

## 3. Core laws (ready to become Lean theorems)

`Sys` is the composed state: `H`, the B2 `State` extended per §2.1, the key-service state `destroyed`, a physical store `stored : Class → Name → Bytes`, per-process plaintext sets, and true time `T`.
`Step` is generated by B2's steps, `Apply`, `arm`, rotation publication, `clip_plan`, the key-service verbs, renewal, `Tick`.
`x` is an armed erasure with position `e`, bound `β`, deadline `δ`, rotation cut `r`.
Every safety law except ER-6–ER-8 and ER-20 quantifies over all assignments of times to events.

| Id | Statement | Lean name | Sources |
| --- | --- | --- | --- |
| **ER-1** Sealing and inventory | `stored c n = some b → b = seal (k, aad n, plaintext n)` for some `k` with `Key k ∈ born`, and `Key k ∈ born` before `create k` takes effect. Hence the inventory is `keysOf d`, finite and ledger-derived; no provider listing is consulted. | `sealed_everywhere`, `inventory_in_ledger` | M E1, C E2, P X8 |
| **ER-2** No key reuse | `create k` refuses for `k` dead or granted; B2 `Reused` covers `Key` names. | `key_never_recreated` | M E2; `KeyLineageEnrollment` |
| **ER-3** Taint soundness | `ev ∈ content u → ev ∈ material x → tainted x u`, given `summarize_sound` (each producer) and `summarize_derived ⊇ inputs`. `Opaque` is tainted for every `x`. | `material_implies_tainted` | M E3, C E4, P X11 |
| **ER-4** Clean publication | `arm x` happened ∧ `admit_publish s m _ = ok` → every `(u, g) ∈ m` with `g ≥ to_x` has `¬tainted x u`. A rotation plan satisfies `rewrite ∪ rewrap = live`, disjoint, `{u | tainted} ⊆ rewrite`. | `publish_clean_after_arm`, `plan_partition` | M E4, P X12 |
| **ER-5** Successor exactness (the layer theorem) | Let `R'` be `R` with `material x` removed and the marker for `x` kept (B3 T-A4). For every basis `⟨c, s⟩`: `c ≥ e → observe R' = observe R` (B3 T-R9, T-R10); `c < e ∧ touches → observe R' = refused erasedUnderView` (B3 T-D2, OD-T1); `c < e ∧ ¬touches → observe R' = rows (Ref (Fold H[..c]))` (B3 T-D1, entity isolation). Stated only in B3's terms. | `successor_exact` | M E5, C E9/E10, P X5 premise |
| **ER-6** Before the deadline | If root `ρ` is live at cut `c < e` and the process's local clock is `< δ`, then every read of `ρ` returns `rows (Ref (Fold H[..c]))`. Proof: the ERASE `Hold` keeps the held representation complete (B2 RL-1, RL-3) and B3 T-D3. | `held_view_exact_before_deadline` | P X4, C E5, M E6 |
| **ER-7** After the deadline | Every read at cut `c` answered after `δ` is either `rows (Ref (Fold H[..c]))` or `refused erasedUnderView`, the latter iff it touches `x.scope` and (`c < e` or `x` is pending-inherited in this incarnation). It never substitutes a cut, an older winner or absence (B3 L25). Fresh reads (`c ≥ e`, `x` committed locally) are never refused for `x`. | `rebased_view_exact_or_needed_refusal` | P X5, C E7/E8, M E6 |
| **ER-8** No late disclosure (timed) | Hypotheses: (i) a process serves only while `fresh_enough`; (ii) a renewal is a linearizable ledger read; (iii) `arm` samples `w ≥` commit time `− ε`; (iv) clocks within `ε`; (v) `D > Λ + 2ε`. Then no process returns material of `x` at true time `T ≥ δ + ε`. Sketch: serving at `T` needs a renewal at `T' ≥ T − Λ − ε ≥ w + D − Λ − ε > ` the arm CAS, so the process saw `x` and `withheld` refuses. | `no_late_disclosure` | P X6, C E16 |
| **ER-9** Key destruction is safe | `Inv s → reach s ∩ { Key k | k ∈ granted ∪ dead } = ∅`, preserved by every step: B2 RL-1 instantiated with the DEC-E2 edges. With B1 L19: after any destruction some retained base is admissible, readable and not under a destroyed generation. | `key_condemned_unreachable`, `destroy_keeps_recovery` | B2 RL-1, P X7, C E1/E12, M E9; B1 L19 |
| **ER-10** Physical completeness | `receipt s x = some _ ∧ ER-1 ∧ ER-3 ∧ ER-4 ∧ A-node ∧ A-keys → ∀ u c, content u ∩ material x ≠ ∅ → stored c u ≠ none → ∀ k ∈ wraps u, k destroyed`, and no process holds plaintext of `u`. Corollary (P X0): a deletion-only eraser has a run that reports completion while a provider-retained copy stays readable. | `erasure_complete_unrecoverable`, `deletion_only_incomplete` | M E8, P X10/X0, C E14 |
| **ER-11** The clip clears tainted keys | After `clip_plan x` is applied, no live root reaches a `Key` in `⋃ {wraps u | tainted x u}`; `Fork` roots are re-targeted, all others below `r` ended with `Erased e`. | `clip_unreaches_tainted_keys` | C E11, B2 RL-14 |
| **ER-12** Exact classification, single origin | An unwrap failure for `k` under a live root covering the read is `Fault` (G9/G13); otherwise `classify` returns the recorded cause. `erasedUnderView` reaches a client only from B3's refusal or `withheld`. | `key_failure_classified`, `erased_single_origin` | M E10, B2 RL-12 |
| **ER-13** Noninterference | (a) Fresh answers at `c ≥ e` are equal for histories differing only in `material x` (B3, lifted by ER-5). (b) If OD-ER12 is adopted: inferred schema, statistics, `EXPLAIN` estimates, search corpus statistics and retained receipts of fresh views are equal too. (c) An erasure or disposal in `d` changes no answer, root or key of `d' ≠ d` unless `d' ∈ members k` for some `k ∈ keysOf d`. | `fresh_noninterference`, `meta_noninterference`, `erase_frame` | M E11, C E15, P X13 |
| **ER-14** Forks | For a sharing fork `f` of `src` at `s`: (a) `inherited_for x s = some x'` with `x'.bound = min(β, s+1)`, and `Ref (Fold (H_f ++ [x']))` erases exactly the inherited material, never `f`'s own later writes; (b) `admit_append` → pending empty or the batch is its head; (c) the re-targeted `Fork` root (`restrict_le s M_r`) equals the inherited state minus `material x`, with the marker; (d) rule F: a fork advances `current` on both sides, so an erasure whose material lies entirely after `s` reaches no key of `f`. | `inherited_erase_exact`, `fork_append_waits`, `fork_retarget_exact`, `rule_f_locality` | P X14, M E12 |
| **ER-15** Disposal | After `End` at `z` and `δ_z`, every owner of `d` except `Fork` owners is ended with `Disposed`; every `k ∈ keysOf d` not reached by a live `Fork` root becomes grantable; the receipt names the retained keys and their holders. | `dispose_unrecoverable`, `dispose_preserves_fork` | M E13, C E18, P X15 |
| **ER-16** Receipt soundness | `receipt s x = some ρ → ρ.destroyed = { k ∈ keysOf d | k reachable only below r_x at clip } ∧ ∀ k ∈ ρ.destroyed, k ∈ dead`, `ρ.delta = δ`, and `ρ.digest` is a function of its fields only, so every retry yields the same bytes. `verify_receipt ρ h = ok` iff the ERASE, the rotation checkpoint at `r` with `key_generation = to` and the receipt batch are in `h` and agree. | `receipt_exact`, `receipt_deterministic`, `verify_sound` | M E14, C E14, P X16 |
| **ER-17** Receipt redaction | After `apply_erase_to_receipts`, each receipt meeting `x` keeps `(key, principal, position, outcome)` and has no body digest or payload; others are unchanged. A keyed retry of an erased batch returns the original outcome with no second effect. | `apply_erase_redacts`, `redaction_preserves_outcome` | P X3, C E15/EV-RCPT |
| **ER-18** Obligations persist | An armed entry leaves `armed` only through `receipt`; recovery and writer turnover reload it from the ledger. | `armed_persists` | P X17; `ErasureCleanup` `NoLostCleanup` |
| **ER-19** No root preserves erased bytes | Every root kind (Session, Hold, Pin, Fork, Recovery, backup) is ended or re-targeted by the clip. No hold postpones `δ` or the clip. | `no_root_exempt` | M E16, C OD-E6 |
| **ER-20** Deadline anchor | `δ = w + D` with `w` the arming sample, written once; a later `arm` of the same `x` by a successor writer does not change it; `t_e` occurs nowhere in `δ`. Any client-supplied `t_e` leaves `δ` unchanged. | `deadline_fixed_once`, `deadline_not_client_movable` | P OD-X2, C E17 |
| **ER-21** Clock confinement | Only ER-6, ER-7 (through `δ`), ER-8 and ER-20 mention `Micros`. `RTDB.Erase.Ledger`, `Keys`, `Physical` and `Forks` contain no clock type. | (syntactic check in CI) | M E15 |
| **ER-22** History proofs survive | Journal leaves digest sealed record bytes (`db/src/journal.rs` seals with `Context::Journal { lsn }`), and LK G6 keeps only leaves and links, so after destruction a leaf reveals nothing (A-crypto); position, digest and prefix consistency stay verifiable. | `leaf_digest_of_ciphertext` | P X18 |

**Liveness** (Lean enabledness lemmas; TLC with fairness on `RTDB.tla`):
- **ER-L1** after `arm`, the eraser publishes a rotation covering `x` (under A-sync, within `P_build`);
- **ER-L2** once due, `clip_plan` is enabled and applied;
- **ER-L3** after the clip every `Key` in the scope of `x` is grantable (B2 RL-16 d) and `|undestroyed|` strictly decreases on `settle`;
- **ER-L4** a child with a live writer commits its pending inherited erasure at its next append;
- **ER-L5** `EventuallyComplete`: `Armed(x) ∧ WF(eraser, collector, writers) ⇒ ◇ Complete(x)`. If `P` passes first, `status` is `Overdue{blocker}` and no safety law is weakened.

### 3.1 Lean module structure (inside CG §7's single `RTDB` package, `verification/lean/RTDB/`)

```
RTDB/Erase/Scope.lean     Erase{at,scope,bound}, material, Summary, covers, tainted          ER-3
RTDB/Erase/Keys.lean      Key names (= RTDB.Reclaim.Name.key), KeyService abstract machine,
                          A-keys as a structure of hypotheses                                 ER-1, ER-2
RTDB/Erase/Ledger.lean    State extension; arm, plan_rotation, admit_publish, clip_plan,
                          arm_disposal, dispose_plan, receipt as total `Except` defs;
                          step_fn_sound                                                        ER-4, ER-9, ER-11, ER-15, ER-16, ER-18, ER-19
RTDB/Erase/Views.lean     withheld; imports RTDB.Core.Temporal.Disclose                        ER-5, ER-6, ER-7, ER-12
RTDB/Erase/Timed.lean     timed trace model (clocks within ε, Λ leases, renewals)               ER-8, ER-20, ER-21
RTDB/Erase/Physical.lean  storage classes, seal, plaintext residency, deletion-only eraser       ER-10, ER-22
RTDB/Erase/Receipts.lean  apply_erase_to_receipts over RTDB.Core.Resolve's receipt index        ER-17
RTDB/Erase/Forks.lean     inherited_for, admit_append, restrict_le, rule F                      ER-13c, ER-14
RTDB/Erase/Meta.lean      ≈ₓ relation and metadata noninterference                              ER-13a/b
RTDB/Erase/Live.lean      enabledness and variant                                               ER-L1–L5
RTDB/Erase/Exec.lean      decidable Finset versions for #eval and the Verus projection
RTDB/Erase/Controls.lean  one `theorem … : ¬ …` counterexample per §5.3 mutation
```

Imports: `RTDB.Core.{History, Resolve, Temporal}`, `RTDB.Reclaim` (RL-1, RL-12, RL-14, `Key` names), `RTDB.Recovery` (B1 L19 as a hypothesis). `RTDB.Erase` imports no `RTDB.Multi` module; `Forks` is stated over two incarnations, and `RTDB.Multi` instantiates it with lineage (G16).
Requested from B3: X1 `erase_as_if_never_bounded` (ERASE with `bound ≤ at`; T-R9 is the case `bound = at`) and `restrict_le` cap stability for ER-14c.
Hygiene as B2: no `sorry`; `#print axioms` shows only `propext`, `Classical.choice`, `Quot.sound`; every executable def has `step_fn_sound`.

### 3.2 Existing models: keep, port, retire

| Model (at `79843c049f`) | Verdict |
| --- | --- |
| TLA `tla/ErasureCustody.tla` (read: `FreshRootKeepsSurvivors`, `NoLateSourceAccess`, `IndependentExportReadable`, `ExpiryProgress`, `NoUnresolvedKeyInstall`, `HeldViewReadableUntilDeadline`) | **Port** then **retire**: → ER-4 precondition, ER-10, ER-13c, ER-L5 (TLC), ER-1, ER-6. Its mutations (`skip_successor`, `accept_unknown_copy`, `keep_copied_key`, `share_export_key`, `no_expiry`) become controls. |
| TLA `CaptureKeyRevocation`, `CaptureScheduledExpiry` | **Retire** with the archive broker (row 18). `NoPostClosureUse` is A-node plaintext residency; "expiry survives restart" is ER-18. |
| TLA `S3KeyCustody` | **Keep**, moved to `keystore-file` qualification (DEC-E20); its `ignore_versioning` mutation is the canonical A-keys control. |
| TLA `KeyLineageEnrollment` | **Port** "never re-created" as ER-2; **retire** (enrollment goes with the profiles, row 5). |
| ordered-index TLA `ErasureCleanup`, `ErasureRelease` | **Retire** after porting: `NoLostCleanup` → ER-18; `NoResurrectedObject` → ER-4 + B2 RL-2; `NoRetainedReplica` becomes vacuous under ER-10. Failure configs (`ForgetOnAdvance`, `Superseded`, `Replica`) become controls. |
| TLA `ExactTemporalCutErasureReach.cfg` | B3 retires the module; its case becomes the `expect-refuse` trace rows and replay N2 here. |
| TLA `RecoveryCustodyHandoff`, `ReferenceReadDisposal`, `ReferenceDisposalPublication`, `TombstoneDisposal`, `ArchiveCustodyTransitions`, `RepairArchiveCustody` | **Retire**; surviving properties are ER-9 (B1 L19) and ER-15. |
| Lean `RecoveryCustodyHandoff.lean` (`commit_can_arm_erasure_with_a_clean_replacement`, `all_reachable_states_preserve_recovery_and_erasure`) | **Port** as `destroy_keeps_recovery` (ER-9); retire. |
| Lean `ReferenceDisposalPublication.lean`, `ReferenceReadDisposal.lean`, `RepairArchiveCustody.lean` | **Restate** as ER-15/ER-19 instances or retire with CG rows 4, 8. |
| Lean `multi/compose/ForkCustody.lean` | **Port** to `Forks.lean` (`dependent_publication_is_in_the_source_domain` → `members`; `export_refuses_before_reencryption` → ER-13c export clause); retire. **[Codex]** file location. |
| Lean `History.lean` erase theorems | B3 ports them; `Views.lean` imports. |
| Verus inline `crypt/src/aad.rs` (`associated_prefix`, `journal_binding`) | **Keep and extend** to the key-table and source contexts (area `envelope`, EV-AAD). |
| Verus `read_lease` | **Retire** (B2 DEC-R16); its `now < deadline` law re-links as `fresh_enough` in `erase_kernel`. |
| Verus `replicated_terminal_disposal` | **Rewrite**: keep `confirms_terminal` (LK G8 `End` check); delete `reader_holds_clear` and invert its controls into `dispose_skips_fork`. **[Codex]** |
| Verus `replay_deadline` | **Re-link** to ER-20 (a replacement writer inherits the original deadline). `multi/src/replay_deadline.rs` is **[Codex]**. |
| Verus `temporal_admission` law `exact_cut_excludes_a_later_position_and_applies_erasure` | **Delete** per B3 OD-T1; ER-7 relies on the refusal. |
| Verus `sealed_stage_audit`, `hosted_replay_custody` | **Retire or move** with CG rows 4, 16. |
| `verification/README.adoc` entries for `verus/journal_custody`, `verus/fork_custody`, `lean/JournalCustody.lean` (l.147, l.154) | **Remove**: none of these files exists at the pin (F11). |
| Alloy, Maude, mCRL2, HyperLTL, SMT | No erasure model. FV's OPT-3 hyperproperty is ER-13 as a Lean relation between two histories, so no HyperLTL is needed. |

---

## 4. Rust shape

### 4.1 The verified kernel

| File | Functions | Lean | Verus area |
| --- | --- | --- | --- |
| `reclaim/src/erase.rs` (new) | `tainted`, `arm`, `plan_rotation`, `admit_publish`, `record_rotation`, `clip_plan`, `withheld`, `fresh_enough`, `inherited_for`, `admit_append`, `arm_disposal`, `dispose_plan`, `receipt`, `verify_receipt`, `status` | `Erase.Ledger`, `Views`, `Forks` | `erase_kernel` |
| `format/src/summary.rs` (new) | `summarize`, `summarize_derived` | `Erase.Scope` | `summary` |
| `crypt/src/aad.rs` | contexts `Journal{lsn}`, `Object{name}`, `KeyTable{manifest}`, `Source{position}` | `Erase.Keys` (AAD injectivity) | `envelope` (existing inline laws, extended) |
| `crypt/src/key_state.rs` (new) | `Live \| Destroyed`; `create`, `destroy` transitions shared by `LocalKms` and `keystore-file` | `Erase.Keys` | `key_state` |
| `tx` `apply_erase_to_receipts` | redaction | `Erase.Receipts` | `idempotency_window` (extended) |
| `maintenance` `erase_rewrite` | **not Verus**: B3 trace replay and the differential of §5.2; its merge heap is Verus `compaction_heap` | ER-5 | — |

### 4.2 The shell

| Piece | Replaces | Decision content |
| --- | --- | --- |
| Writer arm step (`replication` default; `db/src/multi` **[Codex]**) | `ErasurePlan::retirement`, `KeyRetirement` control record, `Erasure::Pending` | none: readback, sample, `arm` CAS, ack |
| Eraser (`maintenance/src/eraser.rs`, new) | default survivor builder, `rotate_clean_checkpoint`, R7 SQL staging | none: calls `plan_rotation`, `erase_rewrite`, `admit_publish`, `record_rotation` |
| Collector (B2 loop) | `Retirement::{arm,destroy}`, disposal destroy loops | none: `clip_plan`, B2 `grant`/`settle`, `KeyService::destroy(Condemned)`, `receipt` |
| Serving processes (`storage::IoRegion`, `query`, `node` **[Codex]**) | `DefaultErasureReadFence`, `ReleasePermit` | none: `fresh_enough`, `withheld`, re-admission on `Erased` |
| Child writer (lineage **[Codex]**) | broker projection | none: `admit_append` |
| `keystore-file` (platform adapter) | `FileKms` | qualification only |

Shell obligations, each trace-validated against `RTDB.tla`: (a) `arm` only after readback of the ERASE commit; (b) `KeyService::destroy` only with a `Condemned<Key>` from a committed CAS (type-level); (c) every `put` and journal append takes a sealed value (type-level), and every stored object has a born name (trace check); (d) no read is answered after `fresh_enough` fails; (e) no answer from a root `classify` reports ended; (f) plaintext dropped only at `drop_local` after drain.

### 4.3 Verus laws

`erase_kernel/area.json` includes `rust/crates/reclaim/src/erase.rs` as `crate::production` beside B2's `reclaim_kernel`. Each `laws.rs` item names its Lean theorem (`// LEAN RTDB.Erase.Ledger.publish_clean_after_arm`).

| Law | Function | `ensures` | Lean |
| --- | --- | --- | --- |
| ERASE-TAINT | `tainted` | `== tainted_spec(s, x)`; `Opaque ⇒ true` | ER-3 |
| ERASE-ARM | `arm` | `ok ⇒ armed[x.at] == {x, observed + d, current, current+1, None, None} ∧ current' == current+1 ∧ Key(current+1) ∈ born'`; `d <= lambda + 2*eps ⇒ Err(DeadlineTooShort)`; same `x` ⇒ unchanged; other `x` ⇒ `Err(Conflict)`; checked arithmetic | ER-20 |
| ERASE-PLAN | `plan_rotation` | `rewrite ∪ rewrap == live`, disjoint, `∀ u ∈ live, (∃ unrotated x, tainted_spec(x,u)) ⇒ u ∈ rewrite` | ER-4 |
| ERASE-PUBLISH | `admit_publish` | `ok ⇒ ∀ (u,g) ∈ m, ∀ unrotated x, g >= to_x ⇒ !tainted_spec(x,u)`; rotation ⇒ coverage | ER-4 |
| ERASE-CLIP | `clip_plan` | `ok ⇒ due`; every live root below `r` appears once; `Fork` ⇒ `Retarget`, else `End(Erased)` | ER-11, ER-19 |
| ERASE-GATE | `withheld` | `is_some ⇔ ∃x: touched meets scope ∧ now >= delta ∧ (cut < at ∨ pending ∨ applied < at)` | ER-7, ER-8 |
| ERASE-FRESH | `fresh_enough` | `== now < last + lambda` (checked add) | ER-8 |
| ERASE-INHERIT | `inherited_for`, `admit_append` | `bound == min(x.bound, s+1)`; `ok ⇒ pending.len() == 0 ∨ batch == pending[0]` | ER-14 |
| ERASE-DISPOSE | `dispose_plan` | every non-`Fork` owner ended `Disposed`; no `Fork` root touched | ER-15 |
| ERASE-RECEIPT | `receipt`, `verify_receipt` | `is_some ⇔` every scoped key `∈ dead`; fields equal the spec; digest over the canonical encoding | ER-16 |
| SUMMARY-SOUND | `summarize`, `summarize_derived` | `∀ (t, iid, pos) ∈ input, covers(out, t, iid, pos)`; derived ⊇ union of inputs | ER-3 |
| RECEIPT-REDACT | `apply_erase_to_receipts` | meeting receipts lose digest and payload; `key`, `pos`, `outcome` unchanged; others unchanged | ER-17 |
| KEY-STATE | `key_state` | `Destroyed` is terminal; `create` on `Destroyed` ⇒ `Err` | ER-2 |
| EV-AAD | `aad` | prefixes injective in `(incarnation, generation, context kind, context id)` | ER-1 |

### 4.4 Verus-to-Lean link

As B2 §4.4:
1. **Structural.** `verification/lean/erase_projection.py` (new) reads `RTDB/Erase/Exec.lean` and emits `verification/verus/erase_kernel/spec_gen.rs`; CI fails on drift.
2. **Mapping.** `Finset` ↦ `Set`; `Micros` ↦ `i64` with explicit no-overflow preconditions; `Pos` ↦ `u64`; `IidCover` ↦ sorted `Seq<(u128, u8)>`; the receipt digest is compared on its canonical input, not on SHA-256 output.
3. **Differential.** Lean `#eval` of `Exec` against Rust `reclaim::erase` on 4,096 seeded traces mixing ERASE, arm, rotation, clip, fork and disposal, comparing ledger states after every step (PRG W4's template).

---

## 5. Other evidence

### 5.1 Native replays (crate-scoped `cargo test --locked -p <crate> <filter>`)

| # | Scenario | Must observe | Laws | Lane |
| --- | --- | --- | --- | --- |
| N1 | Default mode, memory and local stores: cursor at `c < e` over entities `k ∈ S` and `j ∉ S`; ERASE `k` | Both answer until `δ`; after `δ`, pages over `k` give `rtdb/erased-under-view`, pages over `j` continue with identical rows; no plaintext of tainted units remains in caches | ER-6, ER-7 | No |
| N2 | Exact token at `c < e` re-admitted before `δ`, then after compaction and `δ` | Before: identical answer from the held cut. After: refusal over `k`, identical answer over `j`; never absence | ER-6, ER-7, B3 OD-T1 | No |
| N3 | ERASE with a client-supplied time leading the observation by 1 h | `δ = w + D`, not `t_e + D` | ER-20 | No |
| N4 | A follower paused before `e` commits and resumed after `δ + ε` | It stops serving at `Λ`, renews, learns `x`, then refuses over `k` and answers over `j`. Control: disable `fresh_enough` and the replay must disclose | ER-8 | No |
| N5 | A merge job admitted before `e` publishes after `arm` | `admit_publish` refuses; the eraser's rotation covers it | ER-4 | No |
| N6 | Sweep for unsealed bytes after writes, ERASE, compaction and checkpoint on memory stores | Every object and log record starts with `RTDBE` (`crypt/src/aad.rs` `HEADER`). **Fails on `79843c049f`** for the source-admission key and source records (F4); crash logs to be checked (F15) | ER-1 | No |
| N7 | Default mode on Kafka: ERASE, rotation checkpoint, trim, settle | The broker still holds old frames; opening them fails; the receipt issues without any broker deletion | ER-10 | No |
| N8 | S3 Object Lock on a tainted object version | Completion still succeeds; the delete failure is a G7 metric, not a G12 failure | ER-10 | No |
| N9 | Retry of an erased keyed batch whose reply was lost | Original outcome and position, no second effect, no conflict check | ER-17 | No |
| N10 | Writer crashes after `arm`, before rotation; collector crashes mid-settle | Successors finish with the original `δ`; byte-identical receipt | ER-16, ER-18, ER-20 | No |
| N11 | Three ERASEs within one second during compaction with concurrent writes | No write waits; one rotation covers all three | §2.4 row 7 | No |
| N12 | `keystore-file` on a snapshotting directory or a versioned S3 vault | Open refuses with `rtdb/key-service-unqualified` | DEC-E17 | No |
| N13 | Sharing fork; the source erases an inherited entity; the child's writer is stopped | The source completes on schedule; child reads over `k` refuse; on restart the child commits `x'` first, after which `k`'s inherited versions are absent and its own later writes of `k` remain | ER-14 | **[Codex]** |
| N14 | Dispose a database with an open cursor and a live sharing fork | The cursor answers until `δ_z`, then `basis-retired{Disposed}`; non-shared keys destroyed; shared keys named in the receipt; the fork unaffected | ER-15 | **[Codex]** |
| N15 | Multi erasure with file-backed data | Today `rtdb/erasure-files`; afterwards succeeds through `rewrite` | §2.4 row 6 | **[Codex]** |

### 5.2 Differential tests

- Lean `Exec` against Rust `reclaim::erase` (§4.4).
- `erase_rewrite` output, capped at every cut, against B3's Lean temporal trace: equals `Ref` for cuts `≥ e`, refuses (T-D2) below.
- `summarize` against a brute-force scan of each file (soundness); dirty-name precision reported, not gated.
- Port conformance: one generated operation sequence on `LocalKms`, `keystore-file` and the Lean `KeyService` machine.
- `provisioned_generations` (vault listing) against `keysOf d`: equal, or the listing is a subset.
- Old default erasure (§2.4 row 4) against the new eraser on recorded fixtures: same surviving answers at every retained cut; the new eraser rewrites only `rewrite`.

### 5.3 Negative controls (each fails the named law)

| Control | Mutation | Fails |
| --- | --- | --- |
| `deadline_from_system_time` | `δ = t_e + D` | ERASE-ARM, ER-20, N3 |
| `arm_before_readback` | sample taken before the commit is read back | ER-8 (timed counterexample) |
| `short_deadline` | `arm` accepts `d ≤ Λ + 2ε` | ERASE-ARM, ER-8 |
| `no_staleness_fence` | `fresh_enough` always true | ER-8, N4 |
| `gate_ignores_unapplied` | `withheld` ignores `applied < at` | ER-8 |
| `per_unit_key_edge` | key edge on the unit, not the reference | ER-L3 (old generation never grantable) |
| `rewrap_tainted` | `rewrap` contains a tainted unit | ERASE-PLAN, ER-4, ER-10 |
| `unsound_summary` / `opaque_clean` / `derived_drops_input` | omit an IID, treat `Opaque` as clean, omit an input | SUMMARY-SOUND, ER-3 |
| `publish_dirty_after_arm` | `admit_publish` always ok | ERASE-PUBLISH, N5 |
| `drop_marker` | `erase_rewrite` drops the marker | ER-5 (absence substituted), N2 |
| `clip_at_e` | clip roots below `e` instead of `r` | ER-11 (root in `[e, r)` keeps the old key), ER-L5 |
| `clip_skips_holds` | `Hold` roots exempt | ER-19, ER-L5 |
| `clip_ends_fork` | `Fork` root ended instead of re-targeted | ER-13c (child loses inherited data) |
| `refuse_all_old_views` | re-admission refuses any read below `e` | ER-7 "only if needed" |
| `substitute_on_readmit` | re-admission serves the head uncapped | ER-7, B3 T-R6 |
| `destroy_reachable` / `forget_key_edge` | `grant` ignores `Key` reachability or the key edge | ER-9 |
| `destroy_before_clean_base` | destroy while the only base is under the old generation | ER-9 (B1 L19) |
| `unbounded_inherited` | `bound = ∞` | ER-14a (child's own writes erased) |
| `skip_fork_propagation` | `admit_append` ignores pending | ER-14b, ER-L4 |
| `share_export_key` | an independent export keeps the source keys | ER-13c |
| `dispose_skips_fork` | disposal ends `Fork` roots | ER-15 |
| `receipt_with_live_key` | receipt with one key undestroyed | ERASE-RECEIPT |
| `keep_digest` | redaction keeps body digests | RECEIPT-REDACT, N9 |
| `key_failure_as_erased` | an unwrap failure under a live root maps to `erased-under-view` | ER-12 |
| `deletion_only_eraser` | completion = "all tainted objects deleted" | ER-10 (P X0), N8 |
| `kms_versioned` (`S3KeyCustody` `ignore_versioning`) | vault keeps historical key versions | A-keys qualification, N12 |
| `source_fixed_key` | source records sealed under a fixed key | ER-1, N6 |

### 5.4 Repository findings (all verified at `79843c049f`)

- **F1. Four deadlines for one guarantee.** Default mode: `garbage_lifetime` (24 h by default), floored at `PLAINTEXT_DELIVERY_WINDOW` for sealed Local (`node/src/database.rs:686-697`: "Default erasure keeps the prior generation readable for the garbage window"). Multi: `grant_micros = lease_micros + drift_micros` (`store/src/erasure.rs:23-35`). Custody groups: the revocation's own time (`node/src/serving/custody.rs`, per M). Docs: PRG "≤ 120 s", R7 "30 days … engineering target is 24 hours" (l.61). SR Coordinates l.49: "Erasure starts at publication of the erasing generation and uses the custody authority's bounded grant clock".
- **F2. Multi physical erasure refuses file-backed data and readers.** `check_erase_storage` returns `rtdb/erasure-files` and "Release drained pins before erasing rows" (`db/src/multi/rotation.rs:31-47`); `finish_pending_erasure` calls `rotate_clean_checkpoint(&[])`. So Multi G12 holds today only when the whole state is in the checkpoint payload.
- **F3. Erasure blocks writes and status.** `require_armed_rotation` (`rotation.rs:240-252`: "Recover the key rotation before admitting writes"); `rtdb/erasure-pending` from `db/src/multi.rs:2043`, `replication/src/serving.rs:1178`; asserted by `node/tests/native.rs:3833,3840`.
- **F4. The source-admission key is plaintext beside the data.** `replication/src/serving/source.rs:63-79` puts a generated 32-byte key at `~rtdb-v1/{incarnation}/source-admission-key` through the plain `ObjectStore`, and never rotates it.
- **F5. Default erasure is an opt-in profile that disables maintenance** (DEI l.36, l.60) and is refused without it (`rtdb/erasure-required`, `replication/src/serving.rs:379`). Kafka frame keys are `Option<Arc<KafkaFrameKeys>>` (`kafka/src/driver.rs:12`), so frames are unsealed by default.
- **F6. Generation keys travel inside every envelope.** `crypt::seal` wraps a random data key under `Generation { database, number }` and writes the wrapped key into the envelope (`crypt/src/lib.rs:126-145`), with one `kms.wrap` per seal. `seal_detached`/`open_detached` already exist for separately held keys.
- **F7. Two parallel key systems** (generation keys in `crypt`; per-publication slots in `storage/src/sealing`), plus custody groups (`crypt/src/custody.rs`) and capture keys (R7).
- **F8. `erased_under_view()` is overloaded** for writer-side conflicts: `LocalKms` (`crypt/src/local.rs:54,85,94`) and `FileKms` (`file.rs:318-339`) return it for create/wrap on retiring generations and abandoned recovery custody.
- **F9. Key destruction depends on a wall clock**: `Kms` doc "Implementations enforce deadlines on each unwrap" (`crypt/src/lib.rs:43-46`), `FileKms::destroy` refusing before its deadline, Multi destroying only once its clock passes `unreadable_by`.
- **F10. Disposal deletes before keys and refuses on readers.** `multi/src/application/disposal.rs:402-415`: `purge_application` (list and delete, or `require_versioned` purge) runs before `retire(generation, 0)` and `destroy`; `db/src/multi/retirement.rs:82` refuses with `rtdb/deployment-held` while `reader_holds_clear` is false, and Verus `replicated_terminal_disposal` certifies that refusal (`allow_a_live_journal_hold` control).
- **F11. Dead references.** R6/R7 link `rust/crates/multi/src/keys*` and `multi/src/reference.rs`; `git ls-tree` of `multi/src` has no `keys` directory. `verification/README.adoc` l.147 and l.154 name `verus/journal_custody`, `verus/fork_custody` and `lean/JournalCustody.lean`, none of which exists.
- **F12. RR README R6 row ("Multi seals under a per-deployment key; classic unsealed; no per-unit keys") is stale** against SR increment 6 and the code (`KafkaFrameKeys`); CG OD-15 already notes the conflict.
- **F13. Today's Multi forks are independent copies.** `db/src/multi/pin.rs:583` `transfer_fork`: "The destination must durably publish its independent backing before returning success". ER-14 has no Multi instance until sharing forks exist (Bijection branch model).
- **F14. "Legal hold" names two things.** The engine uses S3 Object Lock legal holds as retention pins (`s3/src/versions.rs:50,114,138`; callers in `server/src/multi/portable_backup/held_objects/**`), extended after the pin by `observe_held_current`. G22's legal holds are a compliance concept.
- **F15. Crash logs** (`replication/src/crash_log.rs`) write `tx-ops`, `live-table` and query relations under `crashes/<node-id>/…` through `context.storage.object_store()` (`driver.rs:2707`). Whether that store is the sealing wrapper was not established from source: **unverified**. Either way the objects are not B2 names (N6 checks).
- **F16. B2 anchors the ERASE window at `t_e + D`** (DEC-R10, OD-RK6), which a client-led time postpones (G1.4); B2 also clips at `e`, leaving roots in `[e, r)` able to keep the old generation alive. Both are amended here with B2's stated need for "the erasure boundary's agreement" (OD-ER2, OD-ER3).

---

## 6. Implementation steps

> **RTDB README revision 2 (2026-12-02).** This table is a **work list, not ownership**. `README.md` sections G.2, G.2b and G.2c, and section 0, override every file list, path, owner column, Codex-lane mark and toolchain below. G.2b maps each step here to its workstream and records any rewrite.

Rules from RTDB `AGENTS.md` "Fast iteration mode": never run Gradle; only `cargo test --locked -p <crate> <filter>`; no `--workspace`; regression tests in the same commit; Allium specs edited with `allium:tend` in the commit that changes behaviour; format only changed files; anything not run is reported as unverified.
Lean gates: named theorems prove; `#print axioms` standard only; every `Controls.lean` counterexample proves. Verus gates: the area verifies its minimum function count; every control is rejected at its declared function.
**[Codex]** steps are proposals handed to the `codex/funded-recovery-hosted-integration` lane, not edits for this one.

| Step | Work | Files (exclusive during the step) | Gate | Codex lane? |
| --- | --- | --- | --- | --- |
| **E-S0** | Lean `RTDB.Erase` (§3.1); ports of §3.2; request X1 and `restrict_le` from B3 | `verification/lean/RTDB/Erase/*.lean` (new); one theorem in B3's `RTDB/Core/Temporal/Laws.lean` (coordinate) | `lake build RTDB.Erase`; ER-1–ER-22 proved; every control refuted | No (`ForkCustody` is only read) |
| **E-S1** | Kernel module, Verus area, projection, differential. After B2 S2 | `reclaim/src/erase.rs` (new), `reclaim/src/{name,state}.rs` (fields of §2.1), `verification/verus/erase_kernel/**` (new), `verification/lean/erase_projection.py` (new) | `cargo test --locked -p rtdb-reclaim erase`; Verus `erase_kernel`; 4,096-trace differential | No |
| **E-S2** | `KeyService` port and `key_state`; `Kms` kept as a deprecated shim; `erased_under_view` removed from key paths (F8); AAD contexts | `crypt/src/{lib,local,aad,key_state,tests}.rs`, `verification/verus/key_state/**` | `cargo test --locked -p rtdb-crypt`; Verus `key_state`, `envelope`; conformance on `LocalKms` | No (shim removal in `db/src/multi/backup.rs`, `server/src/multi/activation/operator.rs` is **Codex**) |
| **E-S3** | `keystore-file` crate from `FileKms`, without clocks or recovery custody; qualification | `rust/crates/keystore-file/**` (new), `crypt/src/{file,file/replicas}.rs` (moved), workspace `Cargo.toml` member line | `cargo test --locked -p rtdb-keystore-file`; N12; port conformance | No |
| **E-S4** | Summaries at `create`; manifest key tables (DEC-E1, DEC-E2) | `format/src/summary.rs` (new), `format/src/{lib,metadata,catalog}.rs`, `maintenance/src/{merge,publication,artefact}.rs`, `replication/src/blocks.rs` | `-p rtdb-format summary`, `-p rtdb-maintenance merge`; Verus `summary`; controls `unsound_summary`, `derived_drops_input` | No |
| **E-S5** | Logical side: bounded `Erase`, receipt redaction, ack with `(e, δ)`; delete `Erasure::{Pending, Armed}` and `rtdb/erasure-pending` outside Multi | `tx/src/transact.rs`, `tx/src/transact/tests.rs`, `replication/src/serving.rs`, `flight-sql/src/v1/error.rs`, `verification/verus/idempotency_window/**` | `-p rtdb-tx transact::erase`, `-p rtdb-replication serving`; RECEIPT-REDACT; N9 | No (`db/src/multi.rs` path is E-S9) |
| **E-S6** | Seal everything in default mode: frames under the current generation, source log, crash logs if unsealed; delete Kafka/local slot machinery (OD-ER10, CG OD-15(a)) | `kafka/src/{lib,driver,erasure}.rs`, `storage/src/sealing/**`, `storage/src/log/local/erasure.rs`, `replication/src/serving/source.rs`, `crypt/src/source.rs`, `replication/src/crash_log.rs` | `-p rtdb-kafka` (unit, no broker), `-p rtdb-storage sealing`, `-p rtdb-replication source`; N6, N7 | No |
| **E-S7** | Eraser and collector wiring in default mode; delete default-erasure profiles, survivor path, read fence, `classic_retirement.rs`, `local_erasure.rs`; rewrite DBA erasure lines | `maintenance/src/eraser.rs` (new), `maintenance/src/gc.rs` (hook only), `replication/src/{default_erasure.rs,default_erasure/**,driver/default_erasure_runtime.rs}` (delete), `storage/src/{local_erasure,classic_retirement}.rs` (delete), `dev/doc/db.allium` | `-p rtdb-maintenance eraser`, `-p rtdb-replication driver`; N1, N2, N5, N8, N10, N11; controls `drop_marker`, `clip_at_e`, `deletion_only_eraser` | No |
| **E-S8** | Serving side: `fresh_enough`, `withheld`, re-admission on `Erased`, plaintext drop at `drop_local`; delete `sealing/delivery.rs` | `storage/src/{io_region,cache}.rs`, `storage/src/sealing/delivery.rs` (delete), `query/src/{context,scan}.rs`; and `node/src/{database,node}.rs` (`D`, `Λ`, delete the `garbage_lifetime` grant at l.686-697) | `-p rtdb-storage io_region`, `-p rtdb-query erase_gate`; `-p rtdb-node erase` for N3, N4 | **Partly**: the `node` part is **Codex** |
| **E-S9** | Multi: `rotation.rs` becomes the shell; `KeyRotate`/`KeyRetirement` fold; delete `rtdb/erasure-files`, pin refusal, write block, `rtdb/erasure-pending`; migrate `Kms` → `KeyService`; recovery key holds → `Recovery` roots | `db/src/multi/{rotation,backup,multi}.rs`, `db/src/multi.rs`, `store/src/erasure.rs` (border), `server/src/multi/activation/operator.rs` | `-p rtdb-db multi::rotation`, `-p rtdb-store erasure`; N15 | **Yes** |
| **E-S10** | Sharing forks: rule F, `inherited` CAS, `admit_append`, `Fork` re-target | lineage in `db/src/multi/**`, `server/src/multi/**`, `tx` (inherited ERASE submission) | N13; controls `skip_fork_propagation`, `clip_ends_fork` | **Yes** |
| **E-S11** | Disposal: `arm_disposal`, `dispose_plan`, receipt; delete prefix purge-before-keys, `reader_holds_clear`; rewrite Verus `replicated_terminal_disposal` | `multi/src/application/{disposal,disposal/decision}.rs`, `db/src/multi/{retirement,retirement/decision}.rs`, `rtdb_directory` `DisposalReceipt`, `verification/verus/replicated_terminal_disposal/**` | `-p rtdb-multi disposal`; N14; control `dispose_skips_fork` | **Yes** |
| **E-S12** | Move-outs: custody, custody provider, tokens' erasure/custody structs, `receiver_clock`, `store_watch_drain`; S3 Object Lock pins out of the engine; delete the `Kms` shim | `crypt/src/{custody,custody_provider,receiver_clock,store_watch_drain,tokens,lib}.rs`, `tx/src/transact/custody_*`, `index/src/branches/custody*`, `flight-sql/src/v1/{custody.rs,original_family_landing/vault.rs}`, `node/src/serving/custody*`, `server/src/{custody_provider.rs,multi/dependent_custody/**,multi/portable_backup/held_objects/**}`, `s3/src/versions.rs` | `cargo check --locked -p` per caller crate; `-p rtdb-crypt`, `-p rtdb-s3 versions` | **Yes** for `node`, `server/src/multi`; no for `crypt`, `tx`, `index`, `flight-sql`, `s3`, `server/src/custody_provider.rs` |
| **E-S13** | `RTDBErase.tla` fragment instantiated by `RTDB.tla` (arm, rotation, clip, fork pending, destroy) with fairness; trace validation; retire §3.2 models; docs: SR owner decisions 4–5, Coordinates l.49, l.111, increments 6–7; R6, R7 (superseded, dead links); RR R6/R7 rows; PRG "Erasure versus admitted views", "Forks", "Physical erasure"; DEI (rewrite); CAT TIME07/08, GC09/10, STORE12; `verification/README.adoc` l.147, l.154 | `verification/tla/{RTDB,RTDBErase}.tla` + cfgs, retired files, `dev/doc/{structural-redesign.adoc,rtdb-default-erasure-inventory.md,rtdb-engine-proof-properties.md,rtdb-formal-verification-design.adoc}`, `verification/{PROGRAMME.md,README.adoc,redesign/*.md}` | TLC: `NoLateDisclosure`, `KeySafe`, `EventuallyComplete` under WF; every negative config fails; `git grep` finds no retired name | **Partly**: `verification/multi/**` |

Order: E-S0 → E-S1 (after B2 S2) → (E-S2 ∥ E-S4) → E-S3 → E-S5 → E-S6 → E-S7 → E-S8 (storage/query part) → E-S13 (TLA). E-S8's `node` part and E-S9–E-S12's lane parts are handed to Codex once E-S1 and E-S2 land. Until E-S8 lands, default mode runs the conservative disposition "end every root below `r` at `δ` and refuse every read below `e`", which is safe (ER-9) but refuses more than ER-7 allows; PRG records the gap.

---

## 7. Owner decisions

Each item changes an existing guarantee, owner decision or recorded contract. Recommendations argue from the strongest guarantee.

**OD-ER1. Key unit: one key per `(incarnation, generation)`, a random data key per unit, manifest key tables, and erasure rotation by rewriting tainted units and re-wrapping the rest** (settles CG row 18; changes SR l.111 "A publication has a unique key slot", R6 and SR increments 6–7; replaces Multi's and DEI's whole-database rewrite).
- (a) Per-publication slots with a census (R6, status quo in `storage/src/sealing`).
- (b) Per-generation keys with a full rewrite per erasure (today's Multi and default erasure).
- (c) Per-generation keys with re-wrap.
- (d) Per-name vault keys (C, P).
- (e) Per-payload keys in the engine.
**Recommend (c)** (DEC-E1). Its laws equal (d)'s, its cost per erasure is proportional to tainted data, it keeps the key service off the publication path, and it composes with B1 and B2 unchanged. (e) stays available to Bijection as client-side encryption (OD-ER9). **[Codex]** for the Multi migration.

**OD-ER2. The deadline is `δ = w + D`, `w` sampled after the ERASE commit is read back, written once into the ledger, and returned in the ack** (changes CG G11.2 "until `D`", SR Coordinates l.49, B2 DEC-R10/OD-RK6 `t_e + D`, `store/src/erasure.rs` `lease + drift`).
- (a) `t_e + D` (B2). (b) The rotation record (M). (c) A pre-commit observation (C). (d) Post-commit sample (P).
**Recommend (d)** (DEC-E3). It is the only anchor both safe without A-sync and not movable by a client. G11.2 then reads "until `δ`, at most commit + arming latency + `D`", and the ack tells the client `δ`.

**OD-ER3. After `δ`, old views keep every answer that does not need erased material; the clip is at the rotation cut; reads re-admit at the same logical cut** (refines SR owner decision 4 "a read that needs destroyed key material fails"; amends B2 OD-RK6's accepted over-refusal and its clip at `e`).
- (a) Re-admission, refuse only if touching.
- (b) As (a), and also refuse at once any *new* admission below an applied `e` that touches the scope (C OD-E3).
- (c) Refuse every read of every old view at `δ` (today's effect of whole-generation rotation).
**Recommend (a)** (DEC-E4, DEC-E5). (b) is a defensible privacy tightening worth at most `D`; choose it if the product prefers that over paginating clients. **[Codex]** for `node` callers.

**OD-ER4. One `D` (default 120 s), one serving lease `Λ` (default 30 s), `D > Λ + 2ε` enforced by `arm`, and a published physical bound `P` reported as `Overdue` when missed** (confirms CG OD-16, OD-21; deletes `garbage_lifetime` as an erasure grant, `lease + drift`, custody revocation time, R7 Option 2). A side effect to accept: a process that cannot read its ledger for `Λ` stops serving. **[Codex]** for `node`.
**Recommend.**

**OD-ER5. ERASE acknowledges like any batch; writes never wait for erasure; physical progress is a status and a receipt** (changes the `Erasure::{Pending, Armed}` contract and `rtdb/erasure-pending`).
**Recommend.** Blocking adds nothing to G11 (logical at commit) or G12 (arming is idempotent, ER-18) and costs G14. **[Codex]** for the Multi path.

**OD-ER6. Sharing forks: same authority only; rule F; a bounded inherited ERASE committed in the child before its next batch; the parent re-targets the child's `Fork` root and never waits** (refines SR owner decision 5 and PRG "Forks"; replaces SR increment 7's origin projection; needs B3's bounded ERASE).
- (a) Bounded inherited ERASE. (b) Entity-wide ERASE in each sharer (C). (c) No sharing forks at all (today's `transfer_fork`).
**Recommend (a).** (b) erases the child's own later writes; (c) gives up constant-time forks the Bijection branch model wants. **[Codex]** (lineage).

**OD-ER7. Disposal: `End`, then `δ_z`, then every non-fork root ends; keys first; keys a live sharing fork reaches are retained and named in the receipt** (changes G12.2's "all of its material", `rtdb/deployment-held`, the purge-first order of `disposal.rs`, and the Verus law that certifies reader refusal).
**Recommend.** A tenant's deletion must complete regardless of readers; a parent's disposal must not destroy a child's inherited data. **[Codex]**

**OD-ER8. The key service holds keys only: no deadlines, no recovery holds, no census; destruction requires a reclamation grant; a durable database refuses an unqualified key service unless a no-G12 profile is declared** (changes the `Kms` contract "Implementations enforce deadlines on each unwrap", `FileKms` custody, `RecoveryKeyHold`; moves `FileKms` to `keystore-file`).
**Recommend** (DEC-E7, DEC-E16, DEC-E17). **[Codex]** for recovery-hold callers.

**OD-ER9. Custody groups, Original-family custody, custody release, placement, transfer and provider signatures leave the engine; per-subject crypto-shredding is client-side encryption under Bijection's key authority** (elaborates CG OD-13; changes DBA custody lines and `node/src/serving/custody*.rs`).
**Recommend.** No engine guarantee needs a second key hierarchy. **[Codex]** for `node`, `server/src/multi`.

**OD-ER10. Every durable byte derived from `H` is sealed under the current generation, including Kafka frames, the default-mode source log and crash logs carrying rows; physical erasure is always on in default mode** (confirms CG OD-15(a); deletes `defaultLocalErasure`, `defaultKafkaErasure`, their maintenance shut-off, `rtdb/erasure-required`; changes `SourceAdmissionKey`).
- (a) Seal and always on. (b) Exclude the source log and crash logs from G12 and document it. (c) Keep the opt-in profile.
**Recommend (a).** Otherwise the Kafka source topic keeps every erased PUT readable to anyone with storage access, and critical infrastructure lacks G12 in its default mode.

**OD-ER11. Retry receipts of erased units keep `(key, principal, position, outcome)` and drop the body digest; a retry returns the original outcome without the body comparison** (narrows G10.2's conflict detection for erased units only).
**Recommend.** A body digest of low-entropy data is an oracle for the erased value; "exactly one effect" is kept.

**OD-ER12. Fresh-view metadata forgets erased data: inferred schema, statistics, `EXPLAIN` estimates, search corpus statistics** (extends G11.4 beyond PRG's "rows and scores"; timing and ciphertext lengths stay excluded).
**Recommend: adopt.** A column name or a distinct count can itself be personal data; derived artefacts are already tainted and rewritten (DEC-E8), so the cost is in tests, not mechanism.

**OD-ER13. The erase marker keeps the plain IID inside sealed units as declared residue while cuts below `e` are admissible; a retention-floor advance past `e` removes it** (new product statement).
- (a) Declared IID. (b) Keyed digest of the IID (P). (c) Drop markers at completion and refuse every cut below `e` with `basis-retired`.
**Recommend (a)** (DEC-E18). (c) only if the owner wants no residue at the cost of every pre-erase token over the table.

**OD-ER14. In-domain backups and recovery roots below the rotation are clipped; pre-erasure backups become unrestorable and the operator is told; independent exports re-encrypt under new keys** (affects G9 coverage and SR owner decision 5's export sentence).
**Recommend.** Otherwise G12 does not cover backups.

**OD-ER15. Amend G18: "…and, while the record body is retained and its key generation lives, which transaction it encodes"** (CG G18).
**Recommend.** After erasure (as after trim), position, digest and prefix consistency remain verifiable (ER-22).

**OD-ER16. Routine retention uses a retention-floor advance (G6.2), not ERASE** (R7 l.10: "Bijection's routine reclaim currently issues SQL `ERASE` batches").
**Recommend.** ERASE pays for a rotation and a deadline; a floor advance pays only reclamation. Needs Bijection's agreement.

**OD-ER17. Provider ordering leaves erasure and disposal evidence, and the engine places no S3 Object Lock holds** (changes R6/R7 evidence chains, `DisposalReceipt`'s serving inventory, `server/src/multi/portable_backup/held_objects/**`, `s3/src/versions.rs` hold verbs including the post-pin `observe_held_current`).
**Recommend.** Under ER-10 surviving ciphertext is harmless; an engine lock can block disposal; B2 roots are the engine's only retention; the remaining premise is that the key vault's own storage keeps no versions (OD-ER8). **[Codex]** for the callers.

**OD-ER18. The receipt is an unsigned statement of facts, appended to `H_d` as a system batch; signatures, fixed commitments and attestations belong to Bijection** (changes SR increment 7 "signed completion", R7 Option 2).
**Recommend.** In Multi the record is verifiable through G18 with no extra signer.

**OD-ER19. Restate G12.1's bound as "by `δ + P`"** (CG G12.1 "By `D` plus the declared physical bound after an ERASE commits").
**Recommend.** It names the two parameters a DPO can compute from the ack and the SLO.

**Decided 2026-12-03.** The erase scope, the pin bound, erasure verification and the after-M4 roadmap are recorded in §2.0, after the implementation status of DEC-E11.

This boundary depends on, but does not re-decide: CG OD-4 (strict time, client lead), OD-6 (logical tokens), OD-13, OD-14, OD-15, OD-16, OD-21; B1 OD-LF-10; B2 OD-RK2 (ledger object), OD-RK4 (fresh names), OD-RK5 (re-admission on the current representation); B3 OD-T1 (exact-cut refusal).

### Codex-lane map

| Touches the Codex lane | Rows and steps |
| --- | --- |
| **Yes** | E-S8 (`node` part), E-S9, E-S10, E-S11, E-S12 (`node`, `server/src/multi/**`), E-S13 (`verification/multi/**`); §2.4 rows 6, 7, 8 (callers), 10, 12 (`node`), 14, 17, 20, 21; OD-ER1 (Multi migration), OD-ER3–ER9, OD-ER17 |
| **Border** (outside the lane, but its callers are inside) | `store/src/erasure.rs`; E-S2's `Kms` shim; E-S5's `Erasure` enum consumed by `db/src/multi` |
| **No** | E-S0–E-S7, E-S8 (`storage`, `query`), E-S12 (`crypt`, `tx`, `index`, `flight-sql`, `s3`, `server/src/custody_provider.rs`); §2.4 rows 1–5, 9, 11, 13, 15, 16, 18, 19, 22–25; OD-ER2, OD-ER10–ER16, OD-ER18, OD-ER19 |
