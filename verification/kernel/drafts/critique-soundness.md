# Soundness critique of the RTDB kernel design

2026-12-02. Reviewer lens: **soundness**. For each guarantee I looked for one of four things: a fault schedule, interleaving or adversary inside the stated assumptions that breaks it; a law that is false or unprovable as stated; a guarantee that no law covers; or a move-out that silently drops a guarantee.

**What was reviewed.**
- `README.md` (the unified design).
- The boundary files `00-guarantees.md` (CG), `1-logfold.md` (LF), `2-reclamation.md` (RK), `3-temporal.md` (B3), `4-compaction.md` (B4), `5-fencing.md` (B5) and `6-erasure.md` (ER).
- The Logkeeper boundary in `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/`: `README.md`, `2-takeover.md`, `00-guarantees.md` and `DECISIONS.md`.

**Repository snapshot.**
- RTDB was read only through `git show`/`git grep` at `origin/main`.
- `origin/main` is **`3cca8b9d65`**. It is neither the `79843c049f` named in the task nor the `5864491a16` that README l.18 says is current. `79843c049f` is an ancestor of it.
- Nothing was built or run. No repository was modified.

**Severity.**
- **Blocking:** a safety guarantee is violated by an in-model schedule, or a launch-checkpoint law is false. It must be fixed before phase 2 types land.
- **Important:** a guarantee is uncovered or contradicted, or an owner decision conflicts with another one. It must be fixed before the affected switch commit.
- **Minor:** wording, naming or a stale fact that would mislead an implementer or make a CI gate unsatisfiable.

| # | Sev | Guarantee | One line |
| --- | --- | --- | --- |
| S1 | **Blocking** | G11.2, G12, ER-8 | The deadline `δ = w + D` is sampled before the arm CAS that makes it visible. A slow CAS lets a lagging server disclose after `δ`. |
| S2 | **Blocking** | G6.1 (RL-13) | "A new tenure installs its ledger epoch before its first append" (RK) is in no session law, interface or workstream. The turnover race RK names is open again. |
| S3 | Important | G11.2, ER-7 | The U6/X6 restatement drops `withheld`'s `applied < at` and pending-inherited branches. The restated ER-7 is false for lagging or forked servers. |
| S4 | Important | G15, G19 | The `RTDB.Multi.Noninterference` theorem is false as stated: inherited ERASE in sharing forks breaks it. |
| S5 | Important | G22 | Legal holds can be bypassed through inherited ERASE into a held fork. The G22 policy layer cannot see it. |
| S6 | Important | G8.5 vs G12 | U10 (G8.5 backups restore exactly) and U8 (OD-ER14: backups clipped, independent exports re-encrypt) contradict each other. Independent exports escape G12. |
| S7 | Important | G11, G12 | The change feed (`fresh_history_since`/`changes_page`) is an observation surface that no erasure law or gate covers. |
| S8 | Important | G3, G10, G13 | Under OD-ER11, a retry with a *different* body on an erased receipt is told "success at `p`". That is a false acknowledgement. |
| S9 | Important | G9, G3 | "A loss outside `F(mode)` is never silent" cannot be proved in default mode. The tail lost on a Kafka power loss is undetectable, and K3 skips `at < cut` unchecked. |
| S10 | Important | G14, LA-13/18/19 | Logkeeper has *applied* decisions that contradict B.9: U14(d) is custody-only, U2a(d) puts timed originals in RTDB records, and U7(c) puts `replay_from` in the envelope. |
| S11 | Important | G12.1 (ER A-node) | Post-snapshot drift `3cca8b9d65` adds a plaintext `SnapshotCache` that lives outside every root and is invalidated only lazily. |
| S12 | Minor | ER-8 | `D > Λ + 2ε` is too weak once the merged lease runs on a drifting monotonic clock. It needs `Λ/(1−ρ)`. |
| S13 | Minor | A.1, C.2 | The clock-confinement import fence cannot be satisfied by the designed modules. |
| S14 | Minor | G1, G5 | `Pos` and `Time` are confused in TH1, TB1, TD2, B3 `Erased` and TS1, and `Λ` is reused for `lead`. |
| S15 | Minor | G4 | The G4 statement has no refusal disjunct. Under X3, `Ref(Fold H[..c])` for `c < e` is unanswerable over the current representation. |
| S16 | Minor | G11/G12 vs G1.3 | The RTDB chain digests plaintext entries (LF K4), contrary to X22/ER-22's ciphertext argument. |
| S17 | Minor | X5, X6 | X5 cites U11(b) for caps, but (a) is the option that bounds caps. X6 says "at `δ` the clip ends that root", but the clip needs the rotation. |
| S18 | Minor | — | The snapshot and model counts are stale. |

---

## Blocking

### S1. The erasure deadline is anchored before the event that makes it visible (G11.2, G12.1, ER-8, X7, X8)

**Claim under test.**
- README X7 says: "`δ = w + D`, where `w` is sampled after the commit is read back".
- B.6 says: "`arm` (with `δ = w + D` written once, and `D > Λ + 2ε` checked)".
- X8 makes ER-8 an instance of `stale_service_bounded`: "If a process's last lease request was at real time `r`, it answers nothing after `r + Λ/(1−ρ)`".
- ER-8 (`6-erasure.md` l.318) has these hypotheses: "(iii) `arm` samples `w ≥` commit time `− ε` … (v) `D > Λ + 2ε`".
- ER-8's proof sketch: "serving at `T` needs a renewal at `T' ≥ T − Λ − ε ≥ w + D − Λ − ε >` the arm CAS, so the process saw `x`".

**Defect.** The last inequality, `w + D − Λ − ε > t(arm CAS)`, is assumed. No hypothesis gives it.
- ER §2.2 shell step 1 says: "After reading back an ERASE commit, sample the clock and CAS `arm`". So `w` is taken **before** the CAS that publishes `x` and `δ` to the ledger.
- Hypothesis (iii) bounds `w` from below only. Nothing bounds the real time between the sample and the moment the CAS is linearized.
- A-obj gives linearizability, not latency. A-sync is only "eventually".
- So a CAS that lands at `t_cas > δ − Λ/(1−ρ) − ε` is inside the model.

**Fault schedule** (`D = 120 s`, `Λ = 5 s`, the U2 defaults):
1. ERASE `x` commits at position `e`. Follower `F` is lagging below `e` and serves stale reads at its own head (`seen < e`).
2. The writer reads back the commit and samples `w = 0`. Its arm CAS is a PUT, and the PUT is delayed by 118 s (retries, a GC pause, or a throttled object store).
3. `F` renews its lease every 5 s. Each renewal reads the ledger *before* the CAS, so `armed` does not contain `x`.
4. At `T = 121 s`, `F` renews once more, at `T' = 120.5 s`, still before the CAS lands at 118 s + ε of skew. Or the CAS lands at `t = 125 s` instead.
5. `F` answers a touching read from `x`'s rows at `T ≥ δ + ε`.

So G11.2's "No process discloses erased material at true time `≥ δ + ε`" (ER l.53) is violated with every hypothesis of ER-8 satisfied. The same gap breaks G12.1's `δ + P`, because `clip_plan` is `due` on `δ` and destruction follows the clip.

B5's P1 does **not** have this defect, and comparing the two shows the fix. `drain_elapsed(closure_seen, …)` starts the drain at an observation taken **after** the closure is committed and seen. ER starts its clock before its own publication.

**Fix** (any one of these restores ER-8; (a) is the minimal change):
- **(a) Timeliness check with a monotone re-arm.**
  - The writer takes a monotonic stamp `m₀` with `w`.
  - On CAS success at `m₁`, it checks `m₁ − m₀ ≤ D − Λ/(1−ρ) − 2ε − margin`.
  - If the check fails, it CASes `δ' = w' + D` with a fresh sample `w'` *before* acknowledging.
  - Restate ER-20 as "`δ` is set only by the writer tenure, only increases, only under the timeliness rule, and never depends on client input".
  - Add hypothesis (vi) to ER-8 and `stale_service_bounded`: the CAS that fixed the final `δ` linearized within `D − Λ/(1−ρ) − 2ε` of its sample.
  - A server that saw an earlier, smaller `δ` refuses earlier, which is safe.
- **(b) Two-phase arm.**
  - CAS₁ writes `armed[x] = {δ: ⊥}`. The writer samples `w` after CAS₁ returns, then CAS₂ writes `δ = w + D`.
  - CAS₂ needs the same timeliness check as (a), so (b) is strictly more mechanism. Prefer (a).
- **Either way:**
  - Add the timed counterexample "slow arm CAS" to `RTDB/Erase/Timed.lean` controls and to TLC `RTDBErase.tla`, next to `arm_before_readback`.
  - Add the negative control `arm_untimed` (the CAS has no timeliness check), which must refute ER-8.

This changes the ER-20 wording and therefore the G11.2 text in A.2, which is U7. **OWNER DECISION (U7, sub-item):**
- Options: (a) a monotone re-arm on a late CAS; (b) a two-phase arm; (c) keep write-once `δ` and add an explicit assumption "the ledger CAS completes within `D − Λ' − 2ε`" to A-obj.
- **Recommend (a).** Option (c) puts a timing assumption on the object store, which RL-15's argument rejects for retention.

### S2. The ledger-epoch install that RL-13 needs is dropped in the merge (G6.1)

**Claim under test.**
- RK DEC-R13 (`2-reclamation.md` l.114): "A new tenure first CAS-installs its epoch into the ledger object. … This closes the turnover race that a bare CAS leaves open: an old writer granting `x` while the new writer appends a `Hold` on `x`."
- RK l.289: "A new tenure CAS-installs `epoch := own` in the ledger object before its first append or grant."
- RL-13(a) is conditioned on "no durable root appended after `h` (writer lock)".

**Defect.** The ordering *claim → install epoch → first append* is an obligation on the **writer session**, but the merged design leaves it out everywhere the session is defined:
- README X14 and I10 say only that "the writer epoch fences the ledger CAS (RL-13)". I10's Lean target is `Reclaim/Concurrency.lean`, which is the collector side.
- B.7 `session::{step, next_epoch, handoff_ok, after_unavailable}` and the S0–S11 laws have no install step. `5-fencing.md` mentions the ledger only for `Release`/`Hold` (l.132, 370, 732).
- I9 gates `Serve{cover}` only on `readiness = Writable`.
- NC28 ("collector runs under an old epoch") tests the grant side only. RK's own control `no_epoch_fence` is not in D.5.

So W6 (session) can land a correct-by-its-laws session that appends before installing, and W3 cannot detect it.

**Interleaving** (Multi or default mode; old tenure `A` at epoch 4, new tenure `B` at epoch 5):
1. `B` claims epoch 5. `A` does not know yet: in Multi it has no append in flight, and in Kafka it has not consumed `B`'s `NoOp`.
2. `B` reaches `Writable` and appends `Hold{root: Cut c}` for an old cut `c` (a Bijection preservation request, or a `Fork`). It passes RL-4 by reading the ledger at version `v`.
3. `A`'s collector computed `grant(n)` at version `v`, with `n` live only at `c` (`a_n ≤ c < r_n`) and no root in `A`'s view. Its CAS at `v` succeeds, because nothing has changed the version.
4. `n` is settled and deleted. `B`'s `Hold` now names a cut whose object is gone. That violates G6.1 and RL-3 `live_roots_present`.

**Fix.**
- Add a session phase `Install` between `Claimed` and `Writable`: `session::step` emits `LedgerInstall{epoch}`, and `Serve`/`Append` are unreachable until `Installed`.
- Add the law **S12 `append_after_install`**: every append and every durable-root admission of tenure `e` follows a committed ledger CAS with `epoch = e`.
- State I10 as a two-way interface: Tenure → Reclaim supplies the install, and Reclaim → Tenure requires `Installed` before RL-4 admissions.
- Add NC31 `append-before-install`, which must refute S12 and RL-13 jointly in `RTDB.tla`.
- Ownership: W6 owns the phase, and W3 owns the CAS. The Multi wiring is **W8, Codex lane** (`db/src/multi.rs`, `server/src/multi/**`).

---

## Important

### S3. The U6 restatement loses `withheld`'s non-local branches, and the restated ER-7 is false

**Text in the README.**
- X6 says "`answer` is the **one** refusal decision for erasure", and that `withheld` "adds only the deadline gate for views admitted before `e`" (B.3).
- At `δ`, "the view re-admits at the same logical cut with `seen := head`".
- C.3 ER-7 says: "A refusal happens iff the read touches and `c < e ≤ seen`."

**What ER actually specifies** (`6-erasure.md` l.200):

```
Some(x.at) iff ∃ x: touched meets x.scope ∧ now ≥ delta ∧ (cut < x.at ∨ x pending-inherited ∨ applied < x.at)
```

This refuses for servers that have **not applied** `e` (`applied < x.at`) and for children with a pending inherited erasure. ER-8's proof uses exactly this branch: "the process saw `x` [in the ledger] and `withheld` refuses". ER l.261: "a process that has not applied `e` still must not disclose after `δ`".

**Counterexample to the README text.**
- A follower `F` is lagging at local head `h < e`. After `δ`, X6's re-admission sets `seen := head = h < e`, so B3 `Erased` is false and TD3 `fresh_never_refuses` lets the read answer.
- Only ER's `applied < x.at` term (fed by the ledger read) refuses. The restated ER-7 ("iff `c < e ≤ seen`") is therefore **false**: `F` refuses with `seen < e`. If the `withheld` branch is lost, `F` discloses instead.
- The same holds for a forked child whose inherited `x'` is pending (ER-14b).
- X6's argument that the rule "depends only on `(H, c, seen, domain)`" also does not hold for the timed half. A pre-`e` view still flips from rows to refusal at wall-clock `δ`. U6 moves the timing dependence; it does not remove it.

**Fix.**
- Keep two decisions and say so: `answer` (TD1–TD5, clock-free, over `H`) and `withheld` (ER's full predicate, over the ledger's `armed`/`inherited` sets and `applied`).
- Restate ER-7: "after `δ`, a read refuses iff it touches and (`c < e ≤ seen`, or `seen < e`, or `applied < e`, or `x` pending-inherited)".
- Define re-admission as `seen := max(local head, max armed position known from the last lease renewal)`. Then the lagging case is decided by `Erased` with a ledger-informed `seen`, and TD4 is stated over that `seen`.
- Add the control `gate_ignores_unapplied` (ER l.486) to D.5. It is missing there.
- This affects W4 (`temporal`), W7 (`erase_kernel`) and the re-admission wiring in `node`, which is **W8, Codex lane**.

### S4. The G15 noninterference theorem is false as stated

- README A.2 G15 says "`d` is invariant under all of `d'`'s activity". C.3 `RTDB.Multi` says "`noninterference`: `d`'s observable trace is invariant under the actions of `d'`".
- ER itself says otherwise. ER l.65: "Erasure or disposal of `d` changes nothing in `d'` **unless `d'` reaches a key of `d` through a sharing fork**". ER-14 requires a parent ERASE to change the child's answers (`inherited_for`, `admit_append`), and ER shell step 1 has the parent writer "CAS `inherited` into the child's ledger".
- W8 therefore cannot prove the theorem as written. G19 instantiates the same theorem for tenants. If a sharing fork ever crosses tenants ("one authority", ER DEC-E11, is not defined as one tenant), the leak is a cross-tenant one.

**Fix.**
- State `noninterference` relative to the fork relation: "`d`'s trace is invariant under `d'`'s actions, except inherited erasure records of `d'` in `H_d` when `d ∈ members k` for some `k ∈ keysOf d'`". Import ER-13c's `erase_frame` as the lemma.
- Make the cross-ledger CAS an explicit port operation (`inherit(child, x')`) with its own fence. Today it is an undocumented write by one database's writer into another database's ledger, which RL-13's single-writer premise does not cover.
- Require "one authority ⊆ one tenant" (G19) as a precondition on creating a sharing fork. **OWNER DECISION (U8 sub-item):**
  - (a) sharing forks are confined to one tenant;
  - (b) sharing forks may cross tenants, with G19 weakened;
  - **Recommend (a).**

### S5. Legal holds bypassed through inherited erasure (G22 move-out drops a guarantee)

**The guarantee.**
- G22.1 (CG l.372): "Bijection issues no erasure … for data under a legal hold while the hold is in force."
- CG DEC-12 (l.473): "Bijection can defer the ERASE command itself until the hold ends".
- ER-19 makes every engine `Hold` root clippable ("No hold postpones `δ` or the clip").

**The schedule that bypasses it.**
- Bijection places database `f`, a sharing fork of `src`, under legal hold, and holds nothing on `src`.
- It then approves `ERASE x` on `src`, correctly by its own rule.
- The **engine** propagates `x'` into `f`: `inherited_for`, then the forced `admit_append`, then the clip of `f`'s roots below `r`, then key destruction.
- Held data in `f` is destroyed without Bijection ever issuing an erasure for `f`.

The policy layer cannot prevent this, because `members k` (the fork domain) is derived inside the engine (ER l.159), and no port exposes it to Bijection.

**Fix.**
- Make inheritance policy-visible. Either expose `members(k)` and require the ERASE capability check (G19, OD-14) to cover every member database, or make the inherited append a Bijection-gated step (`admit_append` refuses with `rtdb/inherited-erase-held` while a platform flag is set, and `status` reports `Overdue{blocker: Hold}`).
- **OWNER DECISION (U8/U13):**
  - (a) G19 grants cover the whole fork domain;
  - (b) a platform gate on inherited appends;
  - (c) sharing forks are forbidden under legal hold (independent copies only);
  - **Recommend (a).** It keeps the engine free of a hold concept, as OD-14 wants.

### S6. G8.5 backups contradict OD-ER14, and independent exports escape G12

- README A.2 and U10 recommend G8.5: "An exported backup at cut `c` restores exactly `Fold(H_d[..c])` into a fresh incarnation, offline" (LF OD-LF-9, `1-logfold.md` l.673).
- U8 recommends OD-ER14 (`6-erasure.md` l.613): "In-domain backups … are clipped; pre-erasure backups become unrestorable … independent exports re-encrypt under new keys".

Both are recommended, and they contradict each other:
- **In-domain backups.** One ERASE of one entity makes *every* in-domain backup below `r` unrestorable, because the whole generation is destroyed. That breaks G8.5 for all other data.
- **Independent exports.** These are restorable "offline" under their own keys, so they are outside G12.1's inventory ("in-domain backups", ER l.56). Erased material survives there indefinitely.
- Neither A.2 G8.5 nor G12 states the exception.

**Fix.** State G8.5 with both exceptions: "… unless an ERASE committed after `c` has reached `δ + P` (in-domain), in which case the restore refuses with `rtdb/backup-erased{e}`". State G12.1's scope explicitly: "independent exports are outside the erasure contract, like plaintext returned to a client". Alternatively, independent exports could carry an inherited-erase obligation, like forks.

**OWNER DECISION (U8 × U10):**
- (a) G8.5 is weakened by erasure, and independent exports are excluded from G12;
- (b) independent exports are forbidden, and only in-domain backups are allowed;
- (c) exports subscribe to inherited erasures (as forks do).
- **Recommend (a)** for the wording now, with (c) as the path to the strongest form.

### S7. The change feed is an uncovered observation surface (G11, G12)

- `origin/main:rust/crates/db/src/multi.rs` l.1086 `fresh_history_since` builds a `ChangeHistory` from `state.retained_effects()`.
- `node/src/multi_serving.rs` l.1677 `changes_page` serves pages from it.
- The cursor rule is verified by Verus `retained_change_history` (`area.json`: "exposes only the intersection of retained and indexed history").
- README D.3 keeps that area "re-linked … CDC over `H`; links to `Core.Fold`".

The design has no erasure rule for this surface:
- B3 `Erased`/`answer` is defined over table reads with an IID domain `meets` (`3-temporal.md` l.289–296).
- `withheld` is applied only in the `Scan` shell (D.2).
- X3's `Apply` on ERASE does not say whether retained effects are logical state.

**Schedule.** After `δ`, a subscriber with `after < e` (or a new subscriber starting from the retained floor) receives `x`'s change groups. These are decrypted from journal frames that stay readable until key destruction at `δ + P`. That breaks G11.2's no-disclosure clause and G11.1 "as if never" for fresh subscribers.

**Fix.**
- Specify the change feed as `Ref` over `H` with the same basis rule: a page `(after, until]` is a read at cut `until` with `seen = head`.
- Change groups of an erased entity are elided for `until ≥ e`. A page that would contain them with `after < e` refuses `rtdb/erased-under-view` (TD semantics), and `withheld` applies.
- Add the change feed to D.2's shell table with a TF7-style gate.
- Owner: W4 for the semantics. The serving code is **W8, Codex lane** (`db/src/multi.rs`, `node/**`).

### S8. Receipt redaction turns a different-body retry into a false acknowledgement (G3, G10, G13)

- OD-ER11 (`6-erasure.md` l.603) says: "a retry returns the original outcome without the body comparison".
- ER-17 says: "A keyed retry of an erased batch returns the original outcome with no second effect".
- G10.2 (CG l.221) binds a key to a body digest so that key reuse with another body is refused.

**Adversary-free schedule.**
1. A client sends body `B₁` with key `k`. It commits at `p`, and the reply is lost.
2. `p`'s entity is erased, so the receipt is redacted.
3. Within `W`, a buggy or second client reuses `k` with body `B₂`. It gets "success at `p`".

`B₂` was never applied, so the reply is a positive outcome for a request that has no effect. G13 ("one of success, a definite refusal, or `unknown`") is violated in the worst direction. ER and the README record this only as narrowed conflict detection.

**Fix.** Return a distinct definite outcome for redacted receipts: `rtdb/retry-unverifiable{position: p}` ("a batch with this key committed at `p`; its body can no longer be compared"). This gives no digest oracle, which keeps OD-ER11's privacy reason, and makes no false claim.
- Restate `retry_one_effect` and ER-17 accordingly.
- Add the control `redacted_retry_claims_success`.
- **OWNER DECISION (U9):**
  - (a) as ER recommends;
  - (b) a typed unverifiable outcome;
  - **Recommend (b).**

### S9. "Beyond `F(mode)`, never silent" cannot be proved in default mode (G9, G3)

**Text.** CG l.72: "A loss outside `F(mode)` is never silent: it is G9's event."

**Kafka with `acks=all` does not fsync.**
- A-log's enforced settings are `acks=all`, `min.insync ≥ 2`, unclean election off and infinite retention. None of them makes acked data survive a correlated power loss of the ISR.
- `origin/main:rust/crates/kafka/src/lib.rs` l.269–272 has no flush or rack check, and today only warns on `min.insync`/unclean.

**Schedule.**
1. The writer acks positions `101..105`. The whole ISR loses power before any follower or client fetches them.
2. The brokers restart with log end 100. A new term claims and writes `101'..104'`.
3. LF K3 (`1-logfold.md` l.238) says `at < cut: skip` with no chain check. No server has `cut > 100`, so nobody runs the `at = cut` check.
4. Acked data is gone and **no** process can observe it. G9's event never fires, and the loss is silent.

Clients may hold tokens `(d, 105, t)`. That is the only surviving evidence, and the design does not use it.

**Fix.**
- Restate CG l.72 as: "detected whenever any surviving server cursor, announce or client token lies above the surviving head".
- Make token re-admission with `c > head` (after the server's catch-up wait) a G9 detection (`rtdb/journal-regressed`), not a wait.
- Add `rack-diverse ISR` (or `flush.messages`/`flush.ms` bounds) to the open-time checks, and state power-loss correlation in A-log.
- Change K3 to chain-check `at < cut` against a retained digest window. It is cheap, and it turns a skip into detection on the next overlap.
- **OWNER DECISION (U10):**
  - (a) weaken "never silent" to the detection rule above;
  - (b) require fsync-equivalent Kafka settings and keep the claim, with the claim still conditional on (a) for the tail;
  - **Recommend (a)+(b).**

### S10. The Logkeeper contract (B.9) is stale against Logkeeper's applied decisions

`/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/DECISIONS.md` (2026-12-02) says: "The owner asked the coordinator to apply its recommendation on every open decision and to launch the implementation wave". It records the following:
- **U14 (d), custody-only.** The keeper rule is `guard_admits = identical || tenure == Writer || idle_ms >= quiet_ms` (`2-takeover.md` l.210). README LA-13 and U3 recommend a Writer-seal guard as a *joint* decision, but Logkeeper has already launched without it.
  - Safety is unaffected (S0, and the guard only refuses).
  - G14's amended bound "within `q_W` plus seal plus catch-up" (OD-WF-1) and B5 L1/L2/L4 lose their premise. Two candidates can fence a live holder, or each other, without bound.
- **U2a (d).** "Timed originals become RTDB records (effect at c+1, Evidence or Refuse at c+2)." README LA-19 and E24/U13 move the Timed Store *out* of RTDB to Bijection. Logkeeper now assumes the RTDB engine folds these records.
- **U7 (c).** "RTDB carries `replay_from` in its record envelope." README LA-18 says Logkeeper "may choose (b) or (c)" and that RTDB's `replay_from` is the newest `Announce`. That is not an envelope field.

**Fix.**
- Re-open B.9 against `DECISIONS.md`.
- For LA-13, either obtain a Logkeeper amendment now (before Logkeeper's phase 2 types freeze), or adopt B5's fallback: an in-stream holder activity record or option (c), with G14 restated as a liveness bound without `q_W` determinism.
- For LA-19, decide with Bijection who folds timed originals.
- For LA-18, define `replay_from` as an `Announce`-derived envelope field, or ask Logkeeper to revert to (b).

**OWNER DECISION (U3, U13):** the cross-repository decisions conflict as shown above. **Recommend:** settle LA-13 and LA-19 in one joint note before RTDB phase 0 closes.

### S11. Post-snapshot drift adds a plaintext cache outside every root (G12.1)

- `3cca8b9d65` ("perf(node): coalesce concurrent fresh_view refreshes and cache plain snapshots") adds `SnapshotCache` in `node/src/multi_serving/view_cache.rs`. It holds a decrypted branch snapshot keyed by `(branch, cut, layer, generation, erased)`.
- Invalidation is **by key only**. A new erasure changes the key for the *next* build, but the old slot stays until a later `get_or_build` replaces it, or until one of the `clear()` sites runs (`multi_serving.rs` l.751, 826, 844, 862, 871: drain, custody, the mounted-checkpoint paths).
- An idle database therefore keeps pre-erasure plaintext in memory past `δ + P`. ER's A-node premise (l.77) says "holds plaintext of a unit only while a local root reaches it". ER-10 relies on it.
- README l.18–21 says no conclusion depends on the drift, but it predates this commit.

**Fix.** Make the cache a `RootTable` client: each slot holds a session root, and `drop_local` or `classify = Erased` evicts it. Or clear it on lease renewal when `armed` grows. Add an ER shell obligation "(g) no process-local cache outlives its root". This is **W8, Codex lane** (`rust/crates/node/**`). Update the README snapshot paragraph.

---

## Minor

### S12. ER-8's parameter inequality ignores clock drift

- X8 moves the serving lease to a local monotonic clock with drift `ρ`, and `stale_service_bounded` gives `r + Λ/(1−ρ)`.
- `arm` still checks `D > Λ + 2ε` (B.6, ER `DeadlineTooShort`), and ER-8 (v) is the same inequality.
- The proof needs `D > Λ/(1−ρ) + 2ε`, plus the S1 latency margin. ER-8 also mixes A-clock (the `w`, `δ` and `now` compared in `withheld`) with A-rate (the lease).

**Fix.** Change the check to `D > Λ/(1−ρ) + 2ε + margin`, and list both A-clock and A-rate in ER-8's hypotheses (A.1 "used by").

### S13. The clock-confinement fence cannot be satisfied

- C.2 says: "Only `RTDB/Serve/Lease.lean`, `RTDB/Multi/Permit.lean` and `RTDB/Erase/Timed.lean` may mention a clock type".
- A.1 extends ER-21 to `RTDB.Writer` and `RTDB.Reclaim`.
- But several designed modules take a clock value:
  - `clip_plan(s, x, now)`, `arm(…, observed, …)` and `withheld(…, now)` (ER l.180–200) live in `Erase.Ledger`/`Views`;
  - `policy::plan` (B5, with `q_W` and idle times) lives in `Writer/Policy.lean`;
  - `RTDB/Liveness/Takeover.lean` reasons about `q_W` and `Δ`;
  - `assign`'s observation `o` is in `Core/History/Time.lean`.

**Fix.** Either move the timed predicates (`due`, the `now ≥ δ` gate, `plan`'s idle comparison) into the three allowed modules as wrappers over clock-free kernels, or list the modules explicitly in the fence.

### S14. Positions and times are conflated in several laws

- TH1: "`e.pos ≤ c ↔ e.t ≤ H[c].t`". `H[c]` may be an `Announce`, `Publish`, `Claim`, `Hold` or `Receipt` (X2), which has no `t`. Define `t_c` as the time of the last `Batch` at or below `c`.
- TB1: "`cap ≤ cut + 1`" compares a `Time` with a `Pos`.
- TD2 and B3 `Erased` (`b.cut < x.t ∧ x.t ≤ b.seen`, `3-temporal.md` l.290) compare a `Pos` with a `Time`, but B.1 types `cut` and `seen` as `Pos`.
- TS1 is written `assign Λ (some p) r`. That reuses `Λ` (the lease, X8/X9) for `lead`.

**Fix.** Use `t_c` consistently, and rename the TS1 parameter to `lead`.

### S15. G4 has no refusal disjunct

G4 says "An answer at `(d, c)` is `Ref(q, Fold(H[..c]))`". Under X3 (`Apply` on ERASE removes `pre x`), U11(a) (pruning below `historyFloor`) and CL-6 (masked drop), the current representation cannot produce `Ref` at `c < e` for touching reads, or at `c < historyFloor`. CL-16/CL-17 are only provable with that premise.

**Fix.** State G4 as "… or a typed refusal (`erased-under-view`, `basis-retired{cause}`), never another answer". TD5 and RL-12 are already the needed lemmas.

### S16. The RTDB chain digests plaintext entries

- LF K4: `chain := link prev (digest e)` over the logical `Entry` (`1-logfold.md` l.239).
- X22 and ER-22 argue that history digests reveal nothing because leaves digest ciphertext. That is true for Logkeeper leaves, not for RTDB's `prev`/`Announce.chain`.
- Retained adjacent chain values can confirm guesses about a low-entropy erased batch (the same oracle OD-ER11 removes from receipts).

**Fix.** Define `digest e` over the sealed frame bytes, or make it a keyed digest under the frame's generation key. Either way it becomes unverifiable after destruction, as G18 already accepts.

### S17. Two textual inconsistencies in X5 and X6

- **X5.** It says `historyFloor` bounds caps "under U11(b)". In U11, option (a) is the one that bounds cuts **and** caps, and (a) is recommended.
- **X6.** It says "At `δ_e` the clip ends that root". `clip_plan` requires `due x now = now ≥ δ ∧ rotation ≠ none` (ER l.161), so the clip runs at `max(δ, r_x)`. Between those two times, refusal relies on `withheld` (see S3), not on the clip.

### S18. Stale facts

- The snapshot paragraph (README l.17–21) names `5864491a16`, but `origin/main` is `3cca8b9d65` (see S11).
- C.4 counts "10 `.lean.in` projections (13 at `origin/main`)". `git ls-tree` finds 11 at `79843c049f` and 14 at `origin/main`.
- ER §2.2 places `summarize` in a new `format/src/summary.rs`, which X10 overrides to `trie/src/metadata.rs`. W5's ownership list still includes `format/src/{data.rs,summary.rs}`. Drop `summary.rs`.

---

## Guarantees checked and found covered

These were attacked and held:
- **P1 / G16.5 drain arithmetic.** `D_drain = Λ(1+ρ)/(1−ρ)` from an after-the-fact `closure_seen`.
- **The X15 guard rule.** It only refuses, so safety holds by S0.
- **Kafka `prev`/gap handling.** It is correct with sequenced terms (T3, OD-WF-7) inside `F`.
- **RK fresh names.** They hold against stale-snapshot grants (RL-2, N5).
- **B3's `meets`.** It is conservative ("all IIDs of the table" unless normalised IID predicates; `3-temporal.md` l.296), so top-k or secondary-index reads cannot substitute silently.
- **The live index.** At `origin/main` it appends `Erase` events (`index/src/live.rs` l.1578–1582) and does not mutate in place, so pre-`e` views are not corrupted by applying `e`.
