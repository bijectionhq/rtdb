# Boundary 5: writer sessions and activation fencing (joint with Logkeeper takeover), converged

2026-12-02. RTDB snapshot: `79843c049f`, read only through `git show`, `git ls-tree` and `git grep`.
Nothing was built or run.

This document converges three independent drafts of boundary 5:

| Key | Draft | Lens |
| --- | --- | --- |
| **M** | `drafts/5-fencing-minimal.md` (P-F1–P-F7, F/W/K/A/P/V laws, rows 1–18, OD-F1–F9) | fewest primitives |
| **C** | `drafts/5-fencing-consumer.md` (T/Port/W/A/P/L laws, D1–D5, rows 1–14, WF-OD-1–14) | what each consumer observes |
| **P** | `drafts/5-fencing-proof.md` (session `step`, S0–S11, K-R1–4, A1–A5, D1–D15, OD-F1–F10) | one Lean theorem per pure transition function |

Draft items are cited with their key, for example **M·OD-F3**, **C·W6**, **P·S0**.
Where all three agree, the text is adopted without comment. Section 0.4 decides each disagreement (**DEC-WF-n**).
New owner decisions are **OD-WF-n** (section 7). Repository findings are **F-n** (section 0.3).
Every repository claim the decisions rely on was re-checked at `79843c049f`; four draft claims were wrong (section 0.3, F-12 to F-15).

Inputs:
- `00-guarantees.md` (**CG**: G1–G22, DEC-n, OD-n, "row n" of its §6);
- the converged boundaries `1-logfold.md` (**LF**: K1–K14, L-laws, DEC-LF-n, OD-LF-n) and `2-reclamation.md` (**RL**), which fix the package, crate and log-port names this document builds on;
- Logkeeper `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/00-guarantees.md` (**LK Gn**), `2-takeover.md` (**LK-T**: K0–K8, R1–R8, L1–L8, C1–C3, O-R1–O-R3, OD-T1–T12) and `5-contract.md` (**LK-C**). `2-takeover.md` now exists and was read in full.

Abbreviations: **MW** `dev/doc/rtdb-multi-writer-driven.md`, **TOUR** `dev/doc/high-level-tour.adoc`, **LPL** `allium/log-processor-lifecycle.allium`, **RM** `rust/crates/db/src/multi.rs`, **DRV** `rust/crates/replication/src/driver.rs`, **ADM** `rust/crates/replication/src/admission_step.rs`, **ACT** `rust/crates/server/src/multi/activation.rs` and `activation/**`.
Rust paths without a prefix are under `rust/crates/`.

---

## 0. Summary

### 0.1 The design in one paragraph

No client, operator or auditor observes a writer. They observe one history (G1), acknowledgements that survive (G3), decisions taken against the committed predecessor (G2), definite or unknown outcomes (G13), and a name that denotes one incarnation (G16).
So the kernel of this boundary is **one fenced log per stream, one pure tenure fold, and one pure writer session**:
- a **tenure** is an epoch: a Kafka term in default mode, a Logkeeper epoch in Multi. The substrate's `claim` returns a **cover** cut that bounds every earlier tenure's effect (LK G2.1, or the term-claim read-back in Kafka);
- the **tenure fold** decides which raw entries are effective. In Kafka it is today's `TermFence::admit` without `Unsequenced` (it lives in `rtdb-fold::kafka`, LF DEC-LF-12). In Multi every committed entry must already be effective under LK G2, so any other verdict is `rtdb/journal-regressed`;
- the **session** `step` claims an epoch above everything it has seen, catches up through the cover before it serves (LF K11 `readiness`), acknowledges only what is durable, applied and its own (LF K12 `may_acknowledge`), turns `Fenced` into a definite refusal and `Unavailable` into a resolved outcome or `unknown`, and re-appends transparently after a Logkeeper **custody** fence.

Everything else that today looks like fencing only decides **who tries**: RTDB `Lease` records and their drift arithmetic, clock agreement, competing-seal waits, the directory holder epoch, rendezvous, and the 2 s and 3 s grants.
The central theorem, **policy irrelevance** (S0), proves every safety law for a system in which any node may claim any fresh epoch at any time. So no policy needs a safety proof, and none may be cited by one.
The policy itself becomes one pure function, `plan`. Its takeover trigger is a **keeper-enforced quiet guard on Writer seals**, the same atomic rule LK-T built for custody seals. In-stream `Lease` records and every cross-process clock comparison leave takeover, and a held idle database writes nothing (G20.3).
Names are fenced the same way. An activation change is a conditional append on the control stream. A lossless successor is published only after the predecessor stream has **ended** (LK G8), which is clock-free.
Exactly one clock-dependent safety mechanism survives: a rate-bounded **serving permit** that closes the predecessor's acknowledgements at successor publication when a loss declaration turns out to be mistaken. It lies beyond the fault model, and CG row 2 and OD-2 misfile it as liveness (OD-WF-2).

Decision ownership:
- placement (none in default mode, rendezvous in server Multi, the directory in hosted Multi) **decides who should try**;
- the substrate fence **decides who may append**;
- the activation control stream **decides which incarnation a name denotes**;
- Logkeeper never decides who writes. It enforces the fence and evaluates the quiet guard atomically with the promise.

### 0.2 The starting mechanisms, tested

| Mechanism | Today's claimed role | What it is | Fate |
| --- | --- | --- | --- |
| Logkeeper `seal(e)` epochs (LK G2) | Multi's fence (MW §4.2 W1) | **The fence** in Multi | Keep; the Multi instance of the port |
| Default-mode term claims and consume-back (`TermFence::admit`, LPL "the term stamp plus the consume-back check is the whole fence") | Default-mode fence | **The fence** in default mode | Keep. Delete `Unsequenced` (OD-WF-7) and the dead grant path (DEC-WF-12). |
| RTDB `Lease { until }`, renewal at `lease/2` (RM:460-462, :714-736) | MW §4.2 G2 row: "the RTDB lease and serving permit (W3)" | Liveness only (all three drafts) | **Delete**; replaced by the guarded Writer seal (OD-WF-1, DEC-WF-1) |
| `WriterRelease`, `HoldingRelease`, `DeploymentRetirement` (`format/src/journal.rs:211-222`) | Planned handoff and retirement | An exact cut, and an end of incarnation | **Merge** into one `Release { to, retire }`; retirement then LK `end` (OD-WF-5) |
| Activation control stream (MW §4.6) | Decides the incarnation a name resolves to | Another fenced log; `change` is one kernel step | Keep as `change_step` |
| Serving permit (`db/src/serving_authority.rs`; `HOLDER_WINDOW`, `DRAIN_WINDOW`, ACT `clock.rs:10-20`) | W3: every mutation passes `authorize_mutation` | Redundant on lossless paths. **Safety-bearing** beyond the fault model: the only bound on a live predecessor after a mistaken loss declaration. | **Keep, narrowed** to acknowledgement and read admission (OD-WF-2) |
| Writer clock agreement (`db/src/multi/keeper_clock.rs:89-94`; MW §4.2) | Precondition of `seal` and renewal | Accuracy of G1.4 only; MW says time "does not depend on this check" | Leaves takeover; becomes an accuracy check (OD-WF-6) |
| Directory holder epoch, 2 s membership lease, 3 s writer grant (MW §4.2 Failures, line 1233) | "fences routes and attachments" | A preference; `db/src/placement.rs:36-39` already says so | Hints in `WriterAssignment::preferred` (CG OD-2, applied) |
| Five writer-opening paths: `promote`, `claim_handoff_fence` (RM:582), `try_activate_cold_sql` (`cold_sql.rs:206`), `begin_staged_restore` (RM:649), `recover_from_published` → `promote` | Each has its own claim and lease arithmetic | Five copies of "claim, catch up, open" | **Fold** into one `step` |
| Logkeeper repairer seals | Fence a quiet writer; RTDB then waits a full lease (LK-T F7) | A custody tenure that commits only links (LK-T K4) | Align; RTDB re-appends transparently (S9) |
| Post-pin ordered writer grants (RTDB `8db5bf9f38`; Logkeeper `1a2597f3`…`60294046`) | "Acquisition, renewal, and release are conditional at the exact stabilized cut" | A second epoch space plus the lease moved into the signed chain | **Revert** (OD-WF-4) |

### 0.3 Repository findings (at `79843c049f` unless stated)

| # | Finding | Evidence | Consequence |
| --- | --- | --- | --- |
| F-1 | **Idle writers append.** A held writer renews by appending `Lease { until }` whenever `upper + lease/2 ≥ until`. That is every 1.5 s hosted and every 2.5 s in server Multi. | RM:460-462, :714-736; `HOSTED_WRITER_LEASE_MICROS = 3_000_000` (ACT `activation.rs:60`); `WRITER_LEASE_MICROS = 5_000_000` (`server/src/multi.rs:64`) | G20.3 ("no periodic log writes for idleness") is false for every held Multi database. |
| F-2 | **Clock agreement gates takeover.** `promote` calls `confirm_clock` before `writer_attempt` and `seal_attempt`. `claim_handoff_fence` and `begin_staged_restore` call it too, and `renew` calls `confirm_clock_to_renew`. `MultiDatabase::new` refuses `lease ≤ 2·drift`. | RM:251, :534, :610, :661, :716; `keeper_clock.rs:89-94`; MW §4.2 "Clock agreement" | A keeper-clock outage blocks failover (G14.2), although no safety law needs the check (CG §1 A-clock rule). |
| F-3 | **Every `Fenced` costs a full lease.** `seal_attempt` maps `Fenced { current }` to `note_competing_seal`, and `writer_attempt` refuses until that lease lapses. It is seeded from `state().epoch`. | RM:676-712; LK-T F7 | A Logkeeper repair costs one lease of write unavailability. |
| F-4 | **Acknowledgements and fresh reads re-check the local wall-clock lease.** `require_authority(lease)` runs after the commit and before the receipt; `confirm_linearizable` checks `before(lease.until)` around a quorum confirmation that is already exact. | RM:1642; `multi/pipeline.rs:1657`; `multi/read_fence.rs:20-45`; `before` = `upper() < deadline` (RM:1975) | No safety role; a forward clock jump withdraws a healthy writer. |
| F-5 | **The serving permit gates `seal` and acknowledgements.** `Stream::seal` and `confirm_writer_head` call `authorize_mutation`, and `permit.check()` runs again after the commit and before the receipt. The permit starts at the request time and uses `CLOCK_BOOTTIME` on Linux. Today `HOLDER_WINDOW·(1+ρ)/(1−ρ) = DRAIN_WINDOW` exactly. | `db/src/journal.rs:355-370`; RM:1643-1648; `pipeline.rs:1658-1660`; ACT `activation.rs` `renew` (`requested_at` before `grant_state`); `clock.rs:10-20, :66-72` | The permit gates **acknowledgements**, not commits. So on a declared-loss path G16.2's "never commits again" is stronger than the code (OD-WF-2). |
| F-6 | **Activation grant expiry has a quorum-clock path** (`GrantExpiry::after_closure`/`elapsed` over `QuorumClock`) behind `RTDB_ACTIVATION_WRITE_GRANT_EXPIRY`. | `clock.rs:25-40`; MW lines 849-858 | A-clock enters a G16 safety path for a restart-latency optimization. |
| F-7 | **Lossless cuts have two variants.** One permanently closes the source (LK `End`); the other "waits for grant drain before fencing the writer with `seal(e)` at a newer epoch" (W4). | MW §4.2 "Lossless source cut" (lines 505-514) | A seal alone does not stop the predecessor's own policy from re-sealing above `e` and committing. Only `End` gives G16.2 (DEC-WF-4). |
| F-8 | **Default mode: unsequenced terms skip the gap check.** A higher term with no sequence enters `TermPosition::Unsequenced`, and every later same-term record is `Apply`. | ADM `admit` (`None => (term, Unsequenced, Apply)`; `Unsequenced => Apply`); LPL `ATermIsSequencedIffItsClaimIs` | If a record of such a term is lost while later records of the term land, followers apply records resolved against a state that never committed. That is a G2 violation, reachable only from logs written before positions (OD-WF-7). |
| F-9 | **Default mode: the grant-gated promotion path is dead.** `Log::fences_writer_terms` defaults to `false` and `holds_writer_grant` to `true`. Only the test doubles `replication/src/tests.rs:4674` and `driver_trace_tests.rs:21` return `true`. The driver, `promotion.rs` (`should_start_claim`, `initial_term_sequence`) and `recovery_promotion::may_promote` still branch on them. | `storage/src/log/mod.rs:395-400`; DRV:1136-1159, :1169, :1227, :1252 | Dead safety-looking code (LF F-10 makes the same point). |
| F-10 | **Release and retirement checks are faults, not skips.** `Committed::apply` returns `invalid` for a record of a released epoch, for any record after retirement, and for a release that does not close a settled lease. | `db/src/replay.rs:1061-1065, :1121-1150`; cold SQL `cold_sql.rs:171` | Correction to M·F6/P-F1, which model `Closed` as a skip verdict. A skip would hide a write that Logkeeper acknowledged. |
| F-11 | **Retirement key destruction waits on the retired writer's lease:** `destroy_after = lease_until + CLOCK_DRIFT_MICROS`. | `server/src/multi.rs:917-925` | Deleting `Lease` needs a replacement bound: `End` plus the permit drain (OD-WF-5). |
| F-12 | **Correction to C·F10.** `Fenced` and `Unavailable` do map to different codes (`rtdb/writer-fenced`, `rtdb/journal-unavailable`), but both use the category `Unavailable`, and neither says "definite" or "unknown". | `db/src/journal.rs:714-728`; `mutation_failed` RM:1750-1760 | The client contract under-delivers G13.1, but less than C stated (OD-WF-8). |
| F-13 | **Correction to C §1.5.** The permit clock already uses `CLOCK_BOOTTIME` on Linux. macOS uses `CLOCK_MONOTONIC_RAW`, whose behaviour across suspend is untested. | `clock.rs:66-72` | The control `permit-clock-stops` stays, re-aimed at macOS. |
| F-14 | **Correction to M OD-F6.** LK-T rejected OD-T5(a) because the staged-restore writer must keep `head == Lsn(1)` (RM:719-720). Under this design no writer renews at all, so the staged-restore premise disappears either way. LK-T OD-T5(b) stays, as an optional keep-alive. | RM:649-674, :714-722 | No Logkeeper change is requested on OD-T5. |
| F-15 | **Correction to C·A4.** C accepts "an `End` **or** a claim by the activation tenure with cover `s`" for a lossless successor. A claim alone does not stop the predecessor's own policy from re-claiming (F-7). | MW §4.2; LK G8 | `End` is required (DEC-WF-4). |
| F-16 | **`tla/Kernel.tla` models handover as one atomic step** (`Handover`, `term' = term + 1`), with `Fenced == \A i : log[i].epoch = log[i].authority`. It has no concurrent sessions, lost replies or stale appends. | `verification/tla/Kernel.tla` lines 44, 72-75, 167 | It is the right seed (CG DEC-15) but needs per-node sessions for S1–S9. |
| F-17 | **`origin/main` moved to `4c85434948`.** `8db5bf9f38` adds `db/src/multi/ordered_writer.rs` (363 lines) and the invariant `OrderedApplicationWriterGrants` (`allium/rtdb-multi.allium:210-217`). It changes `db/src/{journal,multi,replay}.rs` and `journal-logkeeper`. Logkeeper `origin/main` carries `history/src/grant.rs` (`WriterGrant { generation, holder, expires, release }`, `GrantChange::{Renew, Release, Acquire}`), from `1a2597f3` to `60294046`. | `git show --stat 8db5bf9f38`; Logkeeper `git show origin/main:history/src/grant.rs` | The Codex lane is editing this boundary's Multi call sites now. Every Multi step must re-read them at landing (OD-WF-4). |

### 0.4 Disagreements between the drafts, and the decisions

**DEC-WF-1. Takeover trigger: a keeper-enforced quiet guard on Writer seals (C), not RTDB `Lease` records (M) and not consumer-observed quiet plus periodic confirmations (P).**
- M keeps `Lease` appends as policy input. That breaks G20.3 for every held idle database (F-1), and its only safety-neutral benefit, keeping LK's quiet guard satisfied (LK-T O-R2), is unnecessary once a custody fence is transparent (S9).
- P has every holder confirm with `head(Linearizable)` every `g`, and a candidate claim when `View.quiet_ms ≥ T_takeover`. This is check-then-seal: the race LK-T F1 removed from the repairer. It also costs one quorum round trip per `g` per held database forever, which is not "bounded bookkeeping" (G20.3) for a hosted process holding thousands of idle databases.
- C asks the keeper to evaluate `idle_ms ≥ q_W` atomically with the Writer promise. LK-T K1 and K2 then transfer unchanged with `q_W` for `QUIET`. An idle holder costs nothing.

Decision: C's rule, as a joint change to Logkeeper (OD-WF-1, OD-WF-3). No genesis floor for the guard (against C): the guard can only refuse, so a misconfigured value costs liveness only, and RTDB checks its own configuration at start. If Logkeeper declines, P's design is the fallback (OD-WF-1(c)).

**DEC-WF-2. A held writer sends no periodic traffic (C, against P's mandatory confirmations).**
Writes are fenced by the append itself, and fresh reads confirm per read (S11). A holder therefore confirms only as a side effect of work. An idle holder can be displaced only by a candidate the placement prefers, after `q_W` of quiet. Its next append is then `Fenced`, which reaches the client as a definite, retry-safe refusal. Placement changes that are planned use `Release` and never meet the guard. P's `T_self` self-demotion is not needed for safety or for G20; its one use (in-memory material after retirement, F-11) is covered by the permit drain (DEC-WF-6).

**DEC-WF-3. Custody fences are transparent to clients (C·W6), with P·S10 as the safety lemma; M's "re-take at once" is the weaker special case.**
After `Fenced { tenure: Custody }`, the session claims `seen + 1` unguarded with `expect = applied head`. If the returned cover equals that head, it re-sends the identical in-flight group at the same position under the new epoch. LK-T K4 says a custody epoch committed no record, so the group's resolution basis is still the committed predecessor (S4). The client sees latency only, which is exactly G17. After a **Writer** fence the session withdraws, and in-flight work is refused definitely.

**DEC-WF-4. A lossless successor requires the predecessor's `End` (M, P), not "End or a sealing claim" (C).**
See F-7 and F-15. The activation operator seals the source with a Writer tenure and then calls `end(stream, e, z)`. The successor's base is `Fold(H_src[..z])` (LF `ofLossless`). The "epoch-fenced lossless cut" and W4's drain-before-seal are deleted.

**DEC-WF-5. In Multi, a non-`Apply` verdict on committed data is a fault (C, P), not a `Closed` skip (M).**
See F-10: today's code already fails closed. LK G2 makes every committed RTDB record effective, so a lower epoch, a record after its own epoch's `Release`, or anything after retirement refutes the substrate contract. Each maps to `rtdb/journal-regressed` (T6, T7).

**DEC-WF-6. One serving permit, rate-bounded, narrowed to what clients observe (C's precise scoping, M's and P's placement on the declared-loss path).**
All three drafts keep a rate-only mechanism for a mistaken loss declaration, and all three delete the quorum-clock `GrantExpiry` (F-6). The converged mechanism is the following.
- **Where it is checked.** Before an append (a definite refusal, so nothing commits needlessly); after the journal's `Ok` and before the acknowledgement; and at read admission by name.
- **Where it is not checked.** `seal` and `confirm`, because a seal acknowledges nothing.
- **Renewal.** Lazy: on the next request, by reading the control stream (LK G5 `Acknowledged` covers the acknowledged closure). An idle holder holds no permit.
- **Drain.** The declarer publishes a declared-loss successor only after `drain_elapsed` (`D ≥ W(1+ρ)/(1−ρ)`, which today's constants meet exactly, F-5).
- **Retirement.** Key destruction after retirement waits `End` plus the same drain, replacing `lease_until + drift` (F-11).

P's per-`g_act` incarnation check is this permit renewed eagerly; it is rejected because it costs idle traffic. P's option (a), no defence, is rejected because critical infrastructure must survive an operator's mistaken declaration without split acknowledgements (OD-WF-2).

**DEC-WF-7. The kernel lives in a new sans-IO crate `rtdb-tenure` (`rust/crates/tenure`) (C), not in `replication` (M, P).**
LF DEC-LF-12 already moved the Kafka fence into `rtdb-fold::kafka`, and LF K11/K12 put `readiness` and `may_acknowledge` in `rtdb-fold`. A writer session for both modes would make Multi depend on the default-mode crate (P), and adding it to `rtdb-fold` would mix two boundaries' ownership.
`rtdb-tenure` depends only on `rtdb-types` and `rtdb-fold`. `rtdb-replication` and `rtdb-db` depend on it. It holds the Multi tenancy fold, the session, the policy, the activation step and the permit arithmetic. It is outside the Codex lane, so it can land and be proved first.

**DEC-WF-8. One session `step` (P's shape) that calls LF's gates, plus three small pure helpers; not M's three separate gate functions.**
M's `acknowledges` and `may_open` duplicate LF K12 `may_acknowledge` and LF K11 `readiness`. The session calls those, so each gate exists once. P's `step` already carries what M's helpers lack: `Unavailable` resolution, regression and `seen` absorption. C's `SessionAction` adds custody re-append and typed refusals.

**DEC-WF-9. Typed outcomes resolve `Unavailable` before reporting `unknown` (P's `after_unavailable`), with C's client codes.**
MW §4.2 already requires reading `head()` and either re-sending the identical remainder or withdrawing. Only an unresolved group is `unknown` (G13.1). The codes are OD-WF-8.

**DEC-WF-10. One planned handoff record, `Release { to: Option<Actor>, retire: bool }`, with no token (M's merge; against P's `token` and C's two records).**
The successor's check is `cover == p`, where `p` is the release's position (S10). The position plus LF's chain digest identifies the release uniquely, so a token adds nothing.
`HoldingRelease`'s hold becomes an ordinary ledger `Hold` written in the same batch (RL's `create`/`retain`). The release's existing settledness preconditions (`replay.rs:1121-1127`) stay as `Machine` validation.

**DEC-WF-11. Clock agreement checks accuracy and withdraws on refutation (C), rather than only alarming (M, P).**
G1.4's accuracy clause is a stated guarantee (CG G1.4: "`|t_i − true time at commit| ≤ ε`"). A writer whose clock a keeper majority **refutes** would knowingly violate it, so it withdraws (`rtdb/writer-clock-skewed`). An undecided or unreachable sample only alarms, so a keeper-clock outage never blocks writes or takeover. The check runs after catch-up and then periodically while the writer is active, never while idle, and it never gates a seal (OD-WF-6).

**DEC-WF-12. Delete the default-mode grant path (all three) as a bug fix, not an owner decision.**
No production `Log` implements it (F-9), and no guarantee or owner decision names it. It is deleted together with LF R9.

**DEC-WF-13. `refuse_pending` moves with the Timed Store (M, P; C silent).**
It exists only for pending two-phase timed Store transactions (RM:738-747), which CG OD-11 moves to Bijection. The takeover obligation is then `Fold` alone.

**DEC-WF-14. Model fates: `ServingFailure` (Lean, TLA) and Verus `member_probe` leave the engine package for the hosted layer (C, P), not deletion (M).**
They check gateway probe policy, which is G17/G20 hosted liveness. The hosted layer may re-state them; they do not enter `RTDB`.

**DEC-WF-15. Lean names follow LF.** Package `verification/rtdb`, namespace `RTDB`. LF owns `RTDB/Log/{Port,Kafka,Logkeeper}.lean`. This boundary adds `RTDB/Writer/*`, `RTDB/Multi/{Activation,Permit}.lean` and `RTDB/Liveness/Takeover.lean`.

---

## 1. Guarantees delivered, and assumptions

### 1.1 Consumers

| Consumer | Acts | Observes and relies on | G |
| --- | --- | --- | --- |
| SQL / pgwire / Flight client | commits across failover, planned moves, repairs | an acknowledged commit is never lost; an in-flight commit ends acknowledged, **definitely refused** (safe to resend) or **unknown** (resolve by status); a repair is invisible; tokens keep working | G1, G3, G10, G13, G17 |
| Client by name after a recovery | reconnects to `name` | after publication, no acknowledgement from the old incarnation; the loss is exactly what was declared | G9, G16 |
| Recovery operator | drains, moves, declares loss, retires | honest readiness; a planned handoff starts at exactly the released cut; a mistaken declaration cannot split acknowledgements | G8.4, G9, G16 |
| Platform operator (hosted) | parks, rebalances | idle held databases write nothing; a directory error costs a retry, never history | G17, G20.3 |
| Auditor | walks the chain | which epoch wrote each position; that a custody epoch wrote no record (LK-T K4); lineage | G1, G18 |
| Bijection | Store writers, funded calls | conditional commits against the committed predecessor; Store writer generations are application rows | G2, G21 |

### 1.2 Delivered (owner: engine kernel unless marked)

| G | Part this boundary owns | Laws |
| --- | --- | --- |
| **G1.1–G1.3** | one effective tenure at a time; displaced, voided and duplicate entries never effective; epochs never reused; regression stops service | T1–T7, S1, S6, S8 |
| **G1.4** (strictness across takeover) | the first stamp of a tenure exceeds the stamp at its cover | S5 |
| **G2** (premise) | each effective batch was resolved against exactly its effective predecessor, across tenure changes | S4 |
| **G3.1–G3.2** (takeover half) | every acknowledgement lies at or below every later cover; acknowledge only durable, applied, own | S2, PO1 |
| **G5.3** (premise) | a writer's fresh read confirms its epoch on the substrate | S11 |
| **G8.4** | writable only after the claim conferred and the cover is applied | S3 |
| **G13.1–G13.2** | `Fenced` is a definite refusal; `Unavailable` is resolved or `unknown`; nothing acknowledged after withdrawal | S7 |
| **G14.2** (enabledness; Multi takeover policy) | a preferred candidate takes over within `q_W` plus seal plus catch-up | L1–L4 |
| **G16.1, G16.2, G16.4** (owner Multi) | one binding per control position; a lossless predecessor never commits again; acknowledgements only after the binding is read | A1–A4 |
| **G16.5** (new, OD-WF-2; owner Multi) | after a declared-loss publication, no predecessor acknowledgement or by-name read admission | P1–P3 |
| **G17** (safety half) | takeover, handoff, park, custody repair change nothing observable but latency and retryable errors | S0, S2, S9 |
| **G20.3** (engine hook) | a held idle Multi database issues no periodic log write and no periodic journal round trip | D5 |

Consumed, not delivered: LK G1–G3, G5, G8, G11 and LK-T K0–K8, L2–L4, C1–C3; LF K11, K12, LOG1–LOG3; G10 (an `unknown` is resolved by the receipt index, which survives takeover because receipts are in `Fold`).

### 1.3 Assumptions (CG §1; one weakening is used)

| Assumption | Used by | Notes |
| --- | --- | --- |
| A-node | all | Writers may be stale, paused, concurrent, or restarted at an old epoch. |
| A-log(Multi) = LK G1–G3, G5, G8, G11 and LK-T K4 | T6–T7, PO1–PO5, S-laws, A-laws | A Lean structure `LKContract` until LK's package is imported (LF step 2). |
| A-log(default) = CG A-log plus LPL `OneOrderSeenByEveryReader`, `DeliveryFollowsPositionOrder`, `AcceptedRecordsAreNeverWithdrawn` | T1–T5, PO1–PO3 | Broker-configuration enforcement is LF OD-LF-3/4 and DEC-LF-13. |
| A-det | all | `admit`, `step`, `plan`, `change_step` are pure. |
| **A-rate(ρ)** | **P1–P3 only** | Every holder's permit clock advances at a rate within `[1−ρ, 1+ρ]` of real time, including suspend; the declarer's clock never runs faster than `1+ρ`. Weaker than A-clock: no clock value is compared across processes. |
| A-sync(Δ, ρ), A-mono (LK-T §1.2) | L1–L6 only | |
| A-clock(ε) | the accuracy check of OD-WF-6 only | CG allows it for G1.4 accuracy. |

**Proof rule of this boundary.** T-, PO-, S-, A- and D-laws use no clock. P-laws use A-rate and nothing else, and they matter only beyond `F(mode)`. Within the fault model no safety statement of this boundary depends on time (P3).

### 1.4 Who decides, who enforces

| Question | Decides | Enforces | Safety? |
| --- | --- | --- | --- |
| What the history is | substrate order plus the tenure fold | every reader's fold (`TermFence::admit`; Multi `tenancy::admit_committed`) | yes |
| Who may append now | whoever sealed the highest epoch (Multi); the earliest conferring term claim (default) | keepers on append (LK G2); every reader on consume-back | yes |
| Who should try to write | placement, through `plan`: `may_lead` (default), rendezvous (`db/src/placement.rs`), the directory (`DirectoryAssignment`) | nothing; advice | **no** (S0) |
| Whether the holder is gone | Multi: each keeper, atomically with the Writer promise (guarded seal); default: an empty poll with randomised read length (LPL `ConcurrentClaimantsConverge`) | keeper `Active` refusal; a losing claim is discarded by `admit` | no |
| A planned handoff | the outgoing holder (`Release { to }` at `p`) | the successor requires `cover = p` (S10) | yes (exactness) |
| Which incarnation a name denotes | activation control stream | `change_step` (A1, A2); predecessor `End` (A3); permit plus drain beyond the model (P1) | yes |
| When to replace a keeper | Logkeeper (live writer, else repairer under a custody tenure) | keepers (LK-T K4, K8) | not for RTDB (LK-T K0) |
| Whether system time is accurate | the writer's accuracy check against LK G12 `stamp` | the writer withdraws on refutation | accuracy only |

**Rule.** Decide anywhere; enforce in exactly two places, the per-stream substrate fence and the per-name activation fence. Every other decider may be wrong, stale or adversarial without breaking a safety law (S0).

---

## 2. The minimal kernel

### 2.1 Objects

```text
Epoch      := ℕ                                   -- Kafka term | Logkeeper epoch
TenureKind := writer | custody                    -- LK-T §2.3; default mode has writer only
Entry      := { epoch : Epoch, seq : Option ℕ, kind : Claim | Batch | Release (to : Option Actor) (retire : Bool) | Other }
L          := List Entry                          -- raw log: Kafka replica topic | LK C(s) records
eff L      := entries whose fold verdict is apply -- H_d of CG §2 (with LF's `foreign` for non-batches)
Cover      := Pos                                 -- what a conferred claim returns
Session    := { seen : Epoch, applied acked : Pos, phase : Phase, inflight : Option Inflight }
Phase      := follower | claiming (e, expect : Option Pos) | catchingUp (e, cover)
            | writer (e, cover) | withdrawn Withdraw | ended (z : Pos)
Withdraw   := writerChanged (current : Epoch) | unknown | released | regressed
```

`seq` is the `TermSequence` in Kafka: the claim is 0, then 1, 2, …. In Multi, LK G3 (`at = head + 1`) makes positions contiguous, so `seq` is absent.
Nothing in `Session` carries a lease end, a drift or a competing-seal deadline.

### 2.2 The tenure fold (two instances of one Lean definition)

- **Kafka:** `rtdb_fold::kafka::TermFence::admit` (moved by LF step 4), with verdicts `Apply | Fenced | Discarded | Voided`. **Change:** delete `TermPosition::Unsequenced` (OD-WF-7). A higher term arriving without a sequence, or with a sequence other than 0, is `Voided` from its first record. A node that finds the live term unsequenced at startup claims a new sequenced term before leading.
- **Multi** (`rtdb-tenure::tenancy`, new):

```rust
pub struct Tenancy { pub highest: Epoch, pub released: Option<Epoch>, pub retired: bool }
pub enum WriterKind { Batch, Release { to: Option<Actor>, retire: bool }, Other }
/// Committed data only. Ok iff epoch >= highest, epoch != released (unless epoch > released),
/// and !retired. Every Err is `rtdb/journal-regressed` (DEC-WF-5).
pub fn admit_committed(t: &Tenancy, epoch: Epoch, kind: &WriterKind) -> Result<Tenancy, Regressed>;
```

It replaces the epoch half of `replay_order::admits_entry` (`position == next && current_epoch <= entry_epoch`; LF F-4 keeps the position half in K3) and the `released`/`retired` checks at `replay.rs:1061-1065` and `cold_sql.rs:171`.

### 2.3 The log port (extends LF `RTDB.Log.Port`; CG P1 made exact)

```rust
pub enum Guard { None, Quiet { ms: u64 } }
pub enum ClaimRefusal { Fenced { current: Epoch, tenure: TenureKind }, Active, Ended }
pub enum AppendError { Fenced { current: Epoch, tenure: TenureKind }, Conflict, Full, Ended, Unavailable }

#[async_trait]
pub trait FencedLog {
    /// Multi: LK `seal(stream, epoch, guard)` (Writer tenure; guard per OD-WF-3) → sealed head.
    /// Kafka: append `NoOp { term: e, seq: 0 }`; Ok(position − 1) iff its read-back `opens_term`
    /// (`Admission::opens_term`, ADM). The guard is ignored: the empty poll is Kafka's guard.
    async fn claim(&self, e: Epoch, guard: Guard) -> Result<Cover, ClaimRefusal>;
    /// Multi: LK `append(stream, e, at, records)`. Kafka: enqueue with (term, seq); Ok only on
    /// own-term read-back with matching identity (LPL `ExactlyOneConfirmedLeaderPerDatabase`).
    async fn append(&self, e: Epoch, at: Pos, batch: Vec<Bytes>) -> Result<Pos, AppendError>;
    /// G5.3 premise. Multi: LK `head(Linearizable)` with own (epoch, proposal) → `mine`.
    /// Kafka: owned by the read boundary (CG OD-3); the port only names the obligation.
    async fn confirm(&self, e: Epoch) -> Result<Pos, ClaimRefusal>;
    /// Multi only: LK `End { size: z }` under the caller's sealed epoch (LK G8).
    async fn end(&self, e: Epoch, z: Pos) -> Result<(), AppendError>;
}
```

### 2.4 The session (pure, sans-IO; `rtdb-tenure::session`)

```rust
pub struct Inflight { pub e: Epoch, pub at: Pos, pub last: Pos, pub digest: [u8; 32], pub basis: Pos }
pub enum Event {
    Plan(Plan),
    Claimed { e: Epoch, cover: Pos },
    ClaimRefused { e: Epoch, refusal: ClaimRefusal },
    Applied { through: Pos, stamp: i64 },
    Submitted(Inflight),                                     // a resolved group, basis = applied
    Committed { e: Epoch, at: Pos, last: Pos },
    AppendFailed { e: Epoch, at: Pos, error: AppendError },
    Viewed { head: Pos, epoch: Epoch, tenure: Option<TenureKind>, mine: bool,
             linearizable: bool, ended: Option<Pos> },
}
pub enum Effect {
    Claim { e: Epoch, guard: Guard }, ReadThrough { through: Pos }, Serve { cover: Pos },
    Append { e: Epoch, at: Pos }, Resend { e: Epoch, at: Pos }, Confirm { e: Epoch },
    Ack { through: Pos }, Refuse { from: Pos, through: Pos, code: Refusal },
    ReportUnknown { from: Pos, through: Pos }, Release { to: Option<Actor>, retire: bool },
    End { z: Pos }, Demote, Stop(Regressed),
}
pub fn step(s: Session, ev: Event) -> (Session, Vec<Effect>);

pub fn next_epoch(seen: Epoch) -> Option<Epoch>;                 // seen + 1; None on overflow
pub fn handoff_ok(expect: Option<Pos>, cover: Pos) -> bool;      // expect.map_or(true, |p| p == cover)
pub enum Retry { Committed, Resend { at: Pos }, Unknown }
pub fn after_unavailable(f: &Inflight, head: Pos) -> Retry;     // head ≥ last: Committed;
                                                                 // f.at ≤ head+1 ≤ f.last: Resend{head+1}; else Unknown
```

`step`, in the order of laws S1–S11:
1. `Plan(Claim { guard, expect })` in `follower`/`withdrawn`: `e := next_epoch(seen)`, `seen := e`, phase `claiming (e, expect)`, emit `Claim { e, guard }`.
2. `Claimed { e, cover }` in `claiming (e, expect)`: if `¬handoff_ok(expect, cover)`, withdraw (`rtdb/handoff-fenced`, as RM:582-628 does today); else phase `catchingUp (e, cover)` and emit `ReadThrough(cover)`.
3. `Applied { through ≥ cover }` in `catchingUp`: phase `writer (e, cover)`. The first stamp is `tx::system_time` over `max(obs, stamp(cover) + 1)`. Emit `Serve { cover }` only when LF K11 `readiness` returns `writable cover`. If an in-flight group survives a custody re-take (rule 6) and `basis = cover`, emit `Resend { e, at }`.
4. `Committed { e, at, last }` in `writer (e, _)`: emit `Ack { through: last }` only when LF K12 `may_acknowledge(last, durable = last, applied, readback = true)` holds, that is after `Applied { through ≥ last }`.
5. `AppendFailed { Fenced { current, Writer } }`, `ClaimRefused { Fenced { current, Writer } }` or `Viewed { mine = false }` while writing: `seen := max(seen, current)`, phase `withdrawn (writerChanged current)`, emit `Refuse { code: WriterChanged }` for the in-flight range and `Demote`.
6. `AppendFailed { Fenced { current, Custody } }` in `writer`: `seen := max(seen, current)`, keep `inflight`, phase `claiming (next_epoch(seen), expect = Some(applied))`, emit `Claim { guard: None }`. The re-take continues at rules 2–3 (S9).
7. `AppendFailed { Unavailable }`: emit `Confirm`. On the next `Viewed`, `after_unavailable` gives `Committed` (then rule 4), `Resend` of the identical remainder (LK G3), or `Unknown`, which emits `ReportUnknown` and phase `withdrawn unknown`.
8. `AppendFailed { Conflict | Full | Ended }` or `ClaimRefused { Active | Ended }`: definite. `Refuse` the range; `Active` returns to `follower`; `Ended` gives phase `ended`.
9. `Viewed { linearizable, head < applied }`, or `tenancy::admit_committed = Err`: phase `withdrawn regressed`, emit `Stop(Regressed)` (`rtdb/journal-regressed`). An `Acknowledged` view never triggers this (LF DEC-LF-19).
10. `Plan(Release { to, retire })` in `writer`: drain the pipeline; emit `Release { to, retire }`; on its `Committed`, emit `End { z }` if `retire`; phase `withdrawn released`.

### 2.5 Policy: who should try (liveness only; `rtdb-tenure::policy`)

```rust
pub struct Observation {
    pub preferred: Option<bool>,                 // WriterAssignment::preferred == me (None = unknown)
    pub active: bool,                            // control stream names this incarnation serving
    pub holding: bool,                           // this node is `writer`
    pub view_tenure: Option<TenureKind>,         // LK View.tenure (LK-T OD-T4)
    pub released: Option<(Pos, Option<Actor>)>, // last writer record is Release{to} at p
    pub retiring: bool,                          // operator asked for retirement
    pub me: Actor,
}
pub enum Plan { Stay, Claim { guard: Guard, expect: Option<Pos> }, Release { to: Option<Actor>, retire: bool } }
pub fn plan(o: &Observation, q_w_ms: u64) -> Plan;
```

`plan`, in order:
1. `¬active` → `Stay`.
2. `holding`: if `retiring` → `Release { None, true }`; if `preferred = Some(false)` → `Release { None, false }`; else `Stay`.
3. `preferred ≠ Some(true)` → `Stay`.
4. `released = Some((p, to))` with `to ∈ {None, Some(me)}` → `Claim { None, Some(p) }`.
5. `view_tenure = Some(Custody)` → `Claim { None, None }` (LK-T C2).
6. otherwise → `Claim { Quiet { ms: q_w_ms }, None }`.

`plan` is event-driven: it runs on a placement change, a control-stream change, a refusal, or a client request that finds no writer. No input yields a periodic action.
Default mode instantiates `plan` with `preferred = may_lead` and `active = true`. The driver calls it only after an empty read (LPL `ClaimFollowsObservation`), so step 6's guard is the empty poll.

### 2.6 Activation and incarnation fence (Multi; `rtdb-tenure::activation`, `::permit`)

```rust
pub enum ChangeStep<S> { Done, Append { e: Epoch, at: Pos, next: S }, Reread }
/// `inspected` = (h, state at h) read before sealing; `sealed` = claim(e, None) on the control stream.
pub fn change_step<S, F: Fn(&S) -> Option<S>>(inspected: (Pos, &S), e: Epoch,
                                               sealed: Result<Pos, ClaimRefusal>, f: F) -> ChangeStep<S>;
pub enum Predecessor { Ended { z: Pos }, DeclaredLoss { s: Pos, drained: bool } }
pub fn may_publish(p: &Predecessor, successor_base: Pos) -> bool;
// Ended: successor_base == z.  DeclaredLoss: successor_base == s ∧ drained (OD-WF-2).

pub struct Permit { pub requested_at: Duration, pub window: Duration }  // holder's boot-time clock
pub fn permit_valid(p: &Permit, now: Duration) -> bool;                // now − requested_at < window
pub fn drain_elapsed(closure_seen: Duration, now: Duration, window: Duration, rho_ppm: u32) -> bool;
// (now − closure_seen)·(1 − ρ) ≥ window·(1 + ρ), integer ppm arithmetic
```

`change_step` is `ActivationAuthority::change` (MW §4.6) with its decision extracted: `Append` only when `sealed = Ok(h)` with `h` the inspected head; `Fenced` or `Conflict` gives `Reread`; `f = None` gives `Done`. The root-stream binding protocol (MW §3) uses the same function.
Permit acquisition reads the control stream and requires the binding to name this incarnation serving. Its `requested_at` is taken before the read (as ACT `renew` already does).

### 2.7 Delete, merge, move (this boundary)

**[Codex]** marks rows inside `codex/funded-recovery-hosted-integration` (`server/src/multi/**`, `db/src/multi/**` and `db/src/multi.rs`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement). `db/src/journal.rs`, `db/src/serving_authority.rs`, `db/src/replay.rs` and `format/src/journal.rs` are outside the globs, but only Multi uses these parts: **coordinate**.

| # | Item (where) | Verdict | Reason / destination |
| --- | --- | --- | --- |
| W1 | `Record::Lease`, renewal, `Writer.lease`, `observed_lapse`, `observed_deadline`, `before`, `upper`/`lower`, `lease_end`, `MultiOptions.{lease_micros, drift_micros}`, `rtdb/invalid-writer-lease` (RM:115-136, :251, :460, :523-575, :714-736, :1924-1993; `replay.rs` `Lease` arm; wire tag) | **Delete** (OD-WF-1) | Liveness only; F-1, F-4. **[Codex]** |
| W2 | `competing_seal`, `note_competing_seal`, `candidate`, `last_allocated` waits (RM:229, :676-712, :1753) | **Delete** | F-3. A fence makes the node a follower; `plan` decides the next try. **[Codex]** |
| W3 | `WriterRelease`, `HoldingRelease`, `DeploymentRetirement` (`format/src/journal.rs:211-222`; `replay.rs:1121-1150`; `multi/handoff.rs:25,86`) | **Merge** into `Release { to, retire }`; the hold becomes a ledger `Hold` in the same batch (DEC-WF-10) | **[Codex]** (record set) |
| W4 | `confirm_clock`, `confirm_clock_to_renew` as seal and renewal preconditions; `WriterClockAgreesWithKeepers` (`allium/rtdb-multi.allium:210`) | **Move** to the accuracy check (OD-WF-6) | **[Codex]** |
| W5 | `GrantExpiry` quorum path, `QUORUM_CLOCK_TIMEOUT`, `RTDB_ACTIVATION_WRITE_GRANT_EXPIRY` (`clock.rs:21-40`; MW lines 849-858) | **Delete** | F-6; drains use the declarer's elapsed clock. **[Codex]** |
| W6 | `authorize_mutation` on `seal` and `confirm_writer_head` (`db/src/journal.rs:360-370`) | **Delete** from those two; keep the permit before append, after `Ok`, and at read admission (DEC-WF-6) | coordinate |
| W7 | `require_authority(lease)` after commit; lease checks in `confirm_linearizable` (RM:1642; `pipeline.rs:1657`; `read_fence.rs:27-41`) | **Delete** | F-4. **[Codex]** |
| W8 | `claim_handoff_fence`, `HandoffFence`, `startup_only`; `try_activate_cold_sql` and the cold writer's lease; `begin_staged_restore`'s own seal; `recover_from_published` → `promote` (RM:401-736; `cold_sql.rs:206-299`) | **Fold** into one shell over `step` and `plan` | One open rule; F-14. **[Codex]** |
| W9 | Lossless "epoch-fenced" cut and W4 drain-before-seal (MW §4.2) | **Delete**; `End` only (DEC-WF-4) | **[Codex]** |
| W10 | Retirement `destroy_after = lease_until + CLOCK_DRIFT_MICROS` (`server/src/multi.rs:917-925`) | **Replace** with `End` plus `drain_elapsed` | F-11, OD-WF-5. **[Codex]** |
| W11 | `refuse_pending` (RM:738-747) | **Move** with the Timed Store (CG OD-11) | DEC-WF-13. **[Codex]** |
| W12 | Directory holder epoch "fences routes and attachments", 2 s membership lease, 3 s writer grant (MW §4.2 Failures, line 1233) | **Restate** as `preferred` inputs | CG row 2, OD-2. **[Codex]**; `directory` doc: coordinate |
| W13 | Four hosted handoffs (MW §4.12); Store `ClaimWriter`/`FenceWriter`/`HandoffWriter` | **Fold** into `Release { to }` plus `Claim { expect }`; Store generations become adapter rows | CG row 15, OD-18. **[Codex]**; `flight-sql`: coordinate |
| W14 | `Log::fences_writer_terms`, `holds_writer_grant`, the grant branch of `lead_after_empty_read`, `may_promote.holds_grant`, `initial_term_sequence(fenced)`, `writer_activation(fenced)`, test doubles (F-9) | **Delete** (DEC-WF-12) | Not Codex |
| W15 | `TermPosition::Unsequenced` (ADM) | **Delete** (OD-WF-7) | Not Codex; the file is LF's after its step 4 |
| W16 | Replay epoch and release checks (`replay_order::admits_entry` epoch half; `replay.rs:1061-1065`; `cold_sql.rs:171`) | **Merge** into `tenancy::admit_committed` | DEC-WF-5; coordinate with LF step 12 |
| W17 | Post-pin ordered writer grants (RTDB `db/src/multi/ordered_writer.rs` and the `8db5bf9f38` hunks; Logkeeper `history/src/grant.rs`, `LinkKind::Grant`, `Stabilize`, `src/stream/writer/grants.rs`) | **Revert** (OD-WF-4) | **[Codex]** and Logkeeper |
| W18 | MW §4.2 G2 row "fence plus lease plus permit"; §2.2 A7 and §4.10 "may fence a quiet live writer (D10)" | **Restate** | Docs; coordinate |

Nothing moves from RTDB into Logkeeper except one request input, the Writer-seal guard (OD-WF-3). That is one conjunct in LK-T's existing `guard_admits`.

---

## 3. Core laws, Lean structure, and existing models

### 3.1 Notation

`L : List Entry`; `eff L` is the effective subsequence; `H = eff L`. `acks v` is the set of `H`-indices acknowledged by tenure `v`. `Claimed w c` means the claim of `w` returned cover `c`. `res i` is the index after which the writer of `H[i]` resolved it.
`Sys P = Log ∥ Session₁ ∥ … ∥ Sessionₖ ∥ P`, where `P` is a policy; `⊤` lets any session claim at any time with any guard.

### 3.2 Tenure fold (pure; A-det only)

- **T1 `eff_prefix_mono`**: `eff (L.take k)` is a prefix of `eff (L.take (k+1))` (G1.1, G1.3).
- **T2 `eff_epochs_sorted`**: epochs along `H` are non-decreasing.
- **T3 `tenure_contiguous_gapfree`**: for each epoch `e`, the effective entries of `e` form one contiguous block of `H`, with `seq` exactly `0, 1, …, k` (Kafka). It fails if `Unsequenced` is restored (control `unsequenced-allowed`).
- **T4 `displaced_never_effective`**: an entry below the running highest epoch is `Fenced`; after `Voided` no entry of that epoch is effective; a `seq` below the expected one is `Discarded`.
- **T5 `claim_confers_iff`**: a claim of epoch `w` at raw position `q` is effective iff no effective entry before `q` has epoch `≥ w` (LPL `PositionDecidesTheClaim`); of two claims at one epoch only the first confers. `claim_fresh`: `next_epoch s = some e → e > s`.
- **T6 `committed_all_apply`** (Multi, under `LKContract`): every committed entry satisfies `admit_committed = Ok`; hence `Err` refutes `LKContract` and maps to `rtdb/journal-regressed`.
- **T7 `release_closes`**: if `Release` at epoch `e` is at index `i` of `H`, no entry of epoch `e` follows `i`; after `retire` no entry follows.

### 3.3 Port obligations (one Lean structure; two instances)

- **PO1 `cover_bounds_earlier`**: `Claimed w c` ⇒ (a) every `i ∈ acks v` with `v < w` has `i ≤ c`; (b) no entry of epoch `< w` is effective at an index `> c`. Multi: LK G2.1–G2.2. Kafka: T4, T5, and the own-term read-back rule.
- **PO2 `definite_fence`**: `append` returning `Fenced` ⇒ the batch is never effective. Multi: LK G2.5. Kafka: T4.
- **PO3 `epochs_unique`**: no two sessions both have effective entries at one epoch. Multi: LK G2.4. Kafka: T5.
- **PO4 `seal_exact`** (Multi): with no lower-epoch issue past `S`, `claim` returns `S` (LK-T K4 corollary for custody epochs).
- **PO5 `end_terminal`** (Multi): after `end(e, z)` commits, nothing is effective above `z` and no claim succeeds (LK G8).

### 3.4 Session safety (over `Sys ⊤`; A-node, A-log)

- **S0 `policy_irrelevance`**: for every `P`, `Reach (Sys P)` projected on `(L, acks, replies)` ⊆ `Reach (Sys ⊤)`. `P` only adds a conjunct to the `Plan → Claim` transition, and a guarded `claim` only adds an `Active` refusal (a stutter, LK-T K0). **Every other S-, A- and PO-law is proved for `⊤`.** Corollary: leases, assignments, directory epochs, guards, quiet thresholds and clock checks can change or disappear without touching a safety proof.
- **S1 `one_effective_tenure`**: for `v < w`, every `i ∈ acks v` precedes every effective index of `w`. This is "at most one writer", stated over the history.
- **S2 `acks_survive_takeover`** (G3.1): `i ∈ acks v`, `Claimed w c`, `v < w` ⇒ `i ≤ c`, and when `w` emits `Serve { cover = c }` its state is `Fold(H[..c])`, which contains `H[i]`.
- **S3 `serve_after_catch_up`** (G8.4): `Serve { c }` only after `Claimed w c` and `Applied (≥ c)`; `Ack { through }` only with `through ≤ applied` and every position in `(acked, through]` of the session's own epoch.
- **S4 `resolve_basis`** (G2 premise): for every effective batch at index `i`, `res i = i − 1`. It follows from T3, S3, PO1(b), and the fact that a batch is effective only if its same-epoch predecessor is. Control: `serve-before-catchup`.
- **S5 `stamp_across_takeover`** (G1.4): the first stamp of epoch `w` exceeds the stamp of `H[c]`; within an epoch stamps strictly increase. No clock premise.
- **S6 `epoch_fresh`**: every `Claim { e }` has `e > seen` at emission; `seen` is monotone and absorbs every `View.epoch` and `Fenced.current`. With PO3, a restarted process never reuses an epoch.
- **S7 `definite_or_unknown`** (G13.1–2): every submitted group ends in exactly one of `Ack`, `Refuse` (only after `Fenced`, `Conflict`, `Full`, `Ended`, each definite), or `ReportUnknown` (only after an `Unavailable` that `after_unavailable` did not resolve). No `Ack` follows `withdrawn` in the same epoch.
- **S8 `regression_stops`**: a linearizable view with `head < applied`, or an `admit_committed` error, moves the session to `withdrawn regressed` forever.
- **S9 `custody_transparent`** (G17; LK-T K4, C2): if `append` returns `Fenced { Custody }` and the re-claim returns `cover = basis` of the in-flight group, then re-sending the identical group at the same `at` under the new epoch preserves S4, and the client receives `Ack` with no refusal. Control: `reappend-after-writer-fence` breaks S4.
- **S10 `handoff_exact`**: if `expect = Some p` and the session serves, then `cover = p`, `H[p]` is the incumbent's `Release`, and the successor's base is `Fold(H[..p])`. With PO4, a clean handoff never refuses.
- **S11 `fresh_read_confirms`** (G5.3 premise): a writer answers a fresh read at `acked` only after a `confirm` with `mine` and `head = acked`, requested after the read was admitted.

### 3.5 Activation, incarnations and the permit (Multi)

- **A1 `change_linearizes`** (MW A1'–A3'): each effective control record at `h + 1` was appended under a claim whose cover was `h`, and equals `f(state h)`. This is S4 on the control stream.
- **A2 `one_active_incarnation`** (G16.1): if every `f` preserves "each name maps to at most one active incarnation", every control position does.
- **A3 `lossless_superseded_silent`** (G16.2, clock-free): if `may_publish (Ended z)` holds when the successor is published, no entry of the predecessor commits after its `End` (PO5), and the successor's base is `Fold(H_src[..z])`.
- **A4 `ack_after_binding`** (G16.4, clock-free): every acknowledgement of incarnation `d` follows a control read showing `d` bound, which is the permit's acquisition, so `d`'s lineage record precedes its first acknowledged commit.
- **A5 `successor_starts_exact`** (G16.3): delegated to LF's `ofLossless` and `genesis` (K14).
- **P1 `declared_successor_closes_acks`** (G16.5; A-rate only). Hypotheses:
  - closure is acknowledged at real time `t_c`;
  - every permit starts at its request time `r`, before the read linearizes;
  - `permit_valid` is checked after `Ok` and before `Ack`, and at read admission;
  - the declarer publishes at `t_pub` only after `drain_elapsed` from its observation of the closure.

  Conclusion: every predecessor `Ack` and every by-name read admission happens before `t_pub`.
  Proof sketch: a permit read requested after `t_c` sees the closure (LK G5 `Acknowledged`), so every valid permit has `r < t_c`. It expires by `r + W/(1−ρ) < t_c + D/(1+ρ) ≤ t_pub`.
- **P2 `restart_never_extends`**: a holder restart drops its permit (volatile), and a declarer restart re-observes the committed closure, so P1 holds across crashes. Control: `persist-permit`.
- **P3 `permit_unneeded_within_model`**: within `F(mode)`, a declared-loss predecessor cannot commit (LK G11.1), and a lossless one is ended (A3). So P1 adds nothing inside the model; it is the only clock-dependent safety law, and only beyond it.

### 3.6 Policy laws (pure; `simp`/`omega`)

- **D1 `claims_only_when_preferred_and_active`**: `plan = Claim _ → active ∧ preferred = some true`.
- **D2 `unguarded_only_with_cause`**: `Claim { guard = None }` only with a release naming `me` or nobody, or `view_tenure = Custody`.
- **D3 `expect_iff_released`**: `expect = some p ↔ released = some (p, _)` on a claim.
- **D4 `release_when_displaced`**: a holder with `preferred = some false` or `retiring` gets `Release`.
- **D5 `no_periodic_action`** (G20.3): `plan` is constant in time, since `Observation` has no clock field. A held, preferred, active database with no event yields `Stay`.
- **D6 `custody_retake_immediate`**: `view_tenure = Custody ∧ preferred = some true ∧ active` gives an unguarded claim (LK-T C2).

### 3.7 Liveness (bounded response `∀ t ≥ GST, Pre t → ∃ t' ≤ t + B, Post t'`; A-sync(Δ, ρ))

- **L1 `preferred_takes_over`** (G14.2): if the holder's last activity is at `t₀` and some candidate is continuously preferred and active from `t₁`, it serves by `max(t₀ + q_W/(1−ρ), t₁) + T_event + T_seal + T_catchup`. `T_seal` comes from LK-T L2.
- **L2 `live_holder_not_displaced`**: a holder acting on every responsive member at gaps `g` with `(g + Δ)(1 + ρ) < q_W` is never fenced by a guarded claim. This is LK-T L4 with the request's guard; with LK-T C1, it is not fenced by custody either.
- **L3 `planned_handoff_bound`**: after `Release { to = c }` commits at `t`, `c` serves by `t + T_event + T_seal + T_catchup(0)`.
- **L4 `bounded_fences_under_disagreement`**: with `k` nodes simultaneously preferred, guarded grants are `q_W` apart (LK-T K2's argument), so fences over a horizon `h` number at most `1 + h/q_W`.
- **L5 `custody_retake_bound`**: after a custody fence, the preferred holder serves again within `T_seal + T_catchup(0)` (S9, D6).
- **L6 `default_converges`** (Kafka): LPL `ConcurrentClaimantsConverge` is probabilistic; it is checked by TLC with fairness, not proved, and its bound is an OD-21 parameter.

### 3.8 Lean module structure (package `verification/rtdb`, namespace `RTDB`, LF DEC-LF-10)

| Module | Contents | Laws | Imports |
| --- | --- | --- | --- |
| `RTDB/Writer/Tenure.lean` | `Entry`, abstract `admit`, `eff`; the Kafka fold (`RTDB.Log.Kafka.admit`, LF) and `tenancyAdmit` as instances | T1–T7 | `RTDB.Log.Kafka` |
| `RTDB/Writer/Port.lean` | `structure FencedLog` (claim, append, confirm, end as relations) and obligations; instances from `RTDB.Log.Kafka` and `RTDB.Log.Logkeeper` (`LKContract`, then LK `Takeover.Tenure`) | PO1–PO5 | `RTDB.Log.Port` |
| `RTDB/Writer/Session.lean` | `Session`, `Phase`, `Event`, `Effect`, `step`, `nextEpoch`, `handoffOk`, `afterUnavailable` | — (link target) | `RTDB.Read.Ack`, LF `readiness` |
| `RTDB/Writer/Safety.lean` | `Sys P`, `Reach` | S0–S11 | `Session`, `Port` |
| `RTDB/Writer/Policy.lean` | `Observation`, `Plan`, `plan` | D1–D6 | `Session` (not imported by `Safety`) |
| `RTDB/Multi/Activation.lean` | `changeStep`, `mayPublish`, `Bindings` | A1–A5 | `Safety`, `Port` |
| `RTDB/Multi/Permit.lean` | timed runs, rate-bounded clocks, `permitValid`, `drainElapsed` | P1–P3 | `Activation` |
| `RTDB/Liveness/Takeover.lean` | bounded response over `Sys plan` and the keeper guard | L1–L5 | LK `Logkeeper.Liveness.{PartialSync,Progress,Consumer}`, `Takeover.Guard` |

S0 is enforced structurally: `Safety.lean` and `Activation.lean` must not import `Policy.lean`. An import-graph check and `#print axioms` run in CI.
**Negative-model counterexamples** (Lean `example`s that must close as counterexamples):
- `unsequenced-allowed` (T3);
- `serve-before-catchup` (S3, S4);
- `ack-before-apply` (S3);
- `claim-at-seen` (S6);
- `reappend-after-writer-fence` (S9);
- `publish-without-end` (A3);
- `drain-no-rate-margin` (P1).

### 3.9 Existing models: keep, port, retire (this boundary's share)

| Model | Verdict | Reason |
| --- | --- | --- |
| Lean `verification/multi/lean/FencedTermAdmission.lean` | **Port** the reader half to `RTDB.Log.Kafka` (LF F-13, step 2); **discard** `fenced_promotion`, `holdsGrant` | W14 |
| Lean `verification/multi/compose/NativeAcknowledgement.lean` | Ported by LF (K12) | LF DEC-LF-6 |
| TLA `verification/tla/Kernel.tla` | **Keep**, rewritten into `RTDB.tla`'s takeover fragment: per-node sessions, a per-keeper promise with the guard, lost replies, stale appends, a custody step, both substrates (F-16) | CG DEC-15 |
| TLA `verification/tla/WriterClockLease.tla` (+ `_control_fence_last_stamp`, `_witness`) | **Retire** | Its premise, that the clock wait protects hidden predecessor commits, is covered by PO1; S5 is clock-free |
| TLA `verification/tla/LeaseAdmission.tla` | **Retire** (also RL) | Leases deleted |
| TLA `verification/tla/PlacedServingAuthority.tla`; multi `RTDBServingPrefixRetirement*` | **Retire**; restate their surviving property as P1 | Permit narrowed |
| TLA multi `RTDBServingFailure*`, Lean `verification/multi/lean/ServingFailure.lean`, Verus `member_probe` | **Move** to the hosted layer (DEC-WF-14) | Probe policy |
| TLA multi `RTDBReplayPermit*` | **Retire** with the replay broker (CG row 4) | |
| TLA multi `RTDBPlacedOpen*`, `RTDBJournalReplacement*` | **Restate** as A2–A4, then retire (`RTDBRecoveryIdentity` per LF DEC-LF-20) | G16 properties |
| TLA `verification/tla/AudienceWriterHandoff.tla` | **Move** to Bijection (CG §7) | |
| Verus `replica_admission` | **Keep**, re-pointed by LF; this boundary drops `promote_without_grant` and adds `unsequenced-allowed` | W14, W15 |
| Verus `recovered_writer_activation`, `native_acknowledgement` | Merged into LF's `fold` area | LF §4.2 |
| Verus `holder_handoff` | **Retire** | Directory read-back is a hint (W12) |
| Verus `receiver_clock`, `guarded_append_sample` | Not this boundary (Timed Store, CG row 5) | |
| Allium `rtdb-multi.allium` `WriterClockAgreesWithKeepers`, `OrderedApplicationWriterGrants` (post-pin) | **Restate** per OD-WF-6 and **delete** per OD-WF-4 | **[Codex]** |
| Allium `log-processor-lifecycle.allium` | **Keep** as narrative; restate `ATermIsSequencedIffItsClaimIs` (OD-WF-7) and the grant-holder exemption in `LiveLeadershipIsVisibleOnTheLog` | |

---

## 4. Rust shape, Verus laws, Verus-to-Lean link

### 4.1 Verified kernel versus shell

| Function | File | Verus area | Codex? |
| --- | --- | --- | --- |
| `tenancy::admit_committed` | `tenure/src/tenancy.rs` (new crate `rtdb-tenure`) | `writer_session` | No |
| `session::{step, next_epoch, handoff_ok, after_unavailable}` | `tenure/src/session.rs` | `writer_session` | No |
| `policy::plan` | `tenure/src/policy.rs` | `takeover_policy` | No |
| `activation::{change_step, may_publish}`, `permit::{permit_valid, drain_elapsed}` | `tenure/src/{activation,permit}.rs` | `activation` | No (callers are Codex) |
| `TermFence::admit`, `classify_sequence`, `claim_term` | `fold/src/kafka.rs` (LF) | `replica_admission` (LF) | No |
| `readiness`, `may_acknowledge` | `fold/src/{readiness,ack}.rs` (LF) | `fold` (LF) | No |
| Kafka shell: claim by `NoOp { seq: 0 }`, own-term read-back, feed `step` | `replication/src/{driver,appender,promotion}.rs` | trace validation | No |
| Multi port: `Stream::{claim(e, guard), append, confirm, end}` | `db/src/journal.rs`; `journal-logkeeper` | trace validation | coordinate / **[Codex]** |
| Multi session shell: `tick` = observe → `plan` → `step` → execute `Effect`s | `db/src/multi.rs` (`tick` … `renew`, `mutation_failed`), `db/src/multi/{cold_sql,handoff,read_fence}.rs` | trace validation | **[Codex]** |
| Activation shell: read, `claim`, `change_step`, append; permit acquisition; drains | `server/src/multi/activation.rs`, `activation/{clock,recovery}.rs` | trace validation | **[Codex]** |

`rtdb-tenure` uses no async, no `tokio` and no clock reads; `Epoch`, `Pos`, `Actor` and `Duration` are plain values.
**Shell gate:** `git grep -nE 'lease|until|competing_seal|before\(|observed_lapse' rust/crates/db/src/multi.rs rust/crates/db/src/multi/` returns nothing. The only epoch comparisons outside `rtdb-tenure` and `rtdb-fold` are in `journal-logkeeper` wire mapping.
Target: RM:421-736 plus `cold_sql.rs:206-299` shrink to a shell of under 250 lines.

### 4.2 Verus laws

`verification/verus/writer_session/laws.rs`. Each law names its Lean theorem (`// lean: RTDB.Writer.Safety.S3`).
- `admit_committed_refuses_lower_released_retired` (T6, T7);
- `serve_only_after_cover_applied` (S3);
- `ack_only_committed_applied_own` (S3; calls `rtdb_fold::may_acknowledge`);
- `claim_epoch_fresh` and `seen_monotone` (S6);
- `writer_fence_is_definite_and_terminal` and `unavailable_resends_identical_or_unknown` (S7);
- `regressed_is_permanent` (S8);
- `custody_reappend_requires_cover_equals_basis` and `writer_fence_never_reappends` (S9);
- `handoff_requires_exact_cover` (S10).

Controls, each failing at its declared function: `serve-during-catch-up`, `ack-before-apply`, `ack-other-epoch`, `append-after-fenced`, `resend-from-own-counter`, `claim-at-seen`, `forget-fenced-current`, `regress-continue`, `reappend-after-writer-fence`, `handoff-ignore-cut`, `unknown-as-refusal`, `release-not-closing`.

`verification/verus/takeover_policy/laws.rs`: D1–D6 as `ensures` on `plan`. Controls: `nonpreferred-claims`, `inactive-claims`, `unguarded-default`, `custody-waits`, `no-release-when-displaced`.
**S0's executable negative:** every policy control must leave `writer_session` and every Lean S-law green. Only `unguarded-default` may fail anything, and only TLC L2.

`verification/verus/activation/laws.rs`:
- `append_only_at_sealed_inspected_head` (A1);
- `none_is_done`;
- `publish_requires_end_or_drained_declaration` (A3, P1);
- `permit_expires_within_window`;
- `drain_covers_rate_margin` (integer ppm, no overflow);
- `permit_starts_at_request`.

Controls: `append-when-head-moved`, `publish-without-end`, `permit-from-response-time`, `drain-no-rate-margin`, `rate-ppm-overflow`.

### 4.3 Verus-to-Lean link (`verification/rtdb/link/`, LF §4.3 mechanism)

| Rust spec | Lean definition |
| --- | --- |
| `tenancy::admit_committed` | `RTDB.Writer.Tenure.tenancyAdmit` |
| `session::step` (split per arm if the translator needs it: `step_claim`, `step_claimed`, `step_applied`, `step_committed`, `step_fenced`, `step_unavailable`, `step_viewed`, `step_release`) | `RTDB.Writer.Session.step` (same split) |
| `session::next_epoch`, `handoff_ok`, `after_unavailable` | `RTDB.Writer.Session.nextEpoch`, `handoffOk`, `afterUnavailable` |
| `policy::plan` | `RTDB.Writer.Policy.plan` |
| `activation::change_step`, `may_publish` | `RTDB.Multi.Activation.changeStep`, `mayPublish` |
| `permit::permit_valid`, `drain_elapsed` | `RTDB.Multi.Permit.permitValid`, `drainElapsed` |
| LK `keeper/rules.rs::guard_admits` (extended, OD-WF-3) | LK `Takeover.Tenure.GuardAdmits`, referenced by `RTDB.Writer.Port` |

`Phase`, `Event`, `Effect`, `Plan` and `ChangeStep` are enum-valued specs; they need the projections LK-T §4.3 asks for (`mappings.py`, `Bridge.lean`). Each link has one control per side.

---

## 5. Evidence besides proofs

### 5.1 Native replays (crate-scoped `cargo test --locked -p <crate> <filter>`)

1. **Kafka:** record `(position, term, term_sequence, kind, verdict, ack)` from `replication/src/driver_trace_tests.rs` and conformance runs. Replay through Lean `RTDB.Log.Kafka.admit` and `RTDB.Writer.Tenure.eff`; require identical verdicts, every ack in `eff`, S1 and S2.
2. **Multi** (`db/src/multi/tests/dst/**`, **[Codex]**): record `(epoch, lsn, kind)` and the `(Event, Effect)` pairs at the shell boundary. Replay through `tenancyAdmit` (zero `Err` on a correct run) and require the effects to equal Lean `step`. This catches a shell that bypasses the kernel.
3. **Policy:** record `(Observation, Plan)` and require equality with Lean `plan`.

### 5.2 Differential and scenario tests

Differential: Rust `step`, `plan`, `admit_committed` and `change_step` against Lean `#eval` over 4,096 seeded traces each, including adversarial events (a foreign-epoch `Committed`, a linearizable view below `applied`, a duplicated `Claimed`). The template is PRG W4.

| # | Scenario | Expected | Law | Crate | Codex? |
| --- | --- | --- | --- | --- | --- |
| 1 | Holder crash mid-group; preferred candidate | serves within L1; acked prefix present; un-acked group `unknown`, resolved by receipt lookup | S2, S7, L1 | both | Multi: yes |
| 2 | Paused zombie (both modes) | resumes; in-flight appends `Fenced`/`Displaced`; clients get `writer-changed` or `outcome-unknown`; no acked index missing | S1, S2, S7 | both | Multi: yes |
| 3 | Planned handoff; a third node seals in between | successor serves at exactly `p`, or withdraws with `handoff-fenced`; nothing lost | S10, L3 | `rtdb-db` | yes |
| 4 | Idle custody fence | idle holder, a lost member, a repair; the next write succeeds with no client-visible refusal and one extra seal | S9, L5 | `rtdb-db` | yes |
| 5 | Split preference for `10·q_W` | at most 11 guarded grants; one history | L4, S1 | `rtdb-db` | yes |
| 6 | Declared loss with a live predecessor (asymmetric partition) | no predecessor ack names a commit after `t_pub` | P1 | `rtdb-server` | yes |
| 7 | macOS suspend of a holder | with a non-continuous clock the scenario **must violate** P1 (documented counter-run); with the continuous clock it passes | P1, F-13 | `rtdb-server` | yes |
| 8 | Kafka mid-term loss | rest of the term `Voided`, never applied or acknowledged | T3, T4 | `rtdb-replication` | no |
| 9 | Kafka legacy unsequenced live term at startup | node claims a new sequenced term before leading | OD-WF-7 | `rtdb-replication` | no |
| 10 | Held idle Multi database for 1 h | **zero** journal appends and zero journal RPCs | D5, G20.3 | `rtdb-db` | yes |
| 11 | Lossless move: predecessor appends after `End` | `Ended`; never acknowledged | A3 | `rtdb-server` | yes |
| 12 | Two activation operators race | exactly one `h + 1` commits | A1 | `rtdb-server` | yes |
| 13 | New writer's clock 10 s behind | stamps strictly increase; accuracy check refutes and withdraws; takeover not blocked | S5, OD-WF-6 | `rtdb-db` | yes |
| 14 | Injected head regression | `rtdb/journal-regressed`, session stops | S8 | `rtdb-db` | yes |

TLC (`RTDB.tla` takeover fragment): two RTDB candidates with arbitrary clocks and policy, guard on and off, one LK repairer with a custody tenure, crash and restart, both substrates. Invariants `OneEffectiveTenure` (S1), `AcksCovered` (S2), `ResolveBasis` (S4), `CustodyNoRecords` (LK-T K4). Liveness `<>Serving` under `WF` on keeper steps and on the preferred node (L1).

### 5.3 Negative controls (each must fail its named law)

| Control | Mutation | Must fail |
| --- | --- | --- |
| `unsequenced-allowed` | restore `Unsequenced` | T3; Verus `replica_admission`; scenario 8 |
| `admit-stale` | drop the stale-term branch | T4, S1; scenario 2 |
| `ignore-gap` | drop `Voided` | T3, S4; scenario 8 |
| `multi-skip-lower` | `admit_committed` skips instead of `Err` | T6; trace replay 2 |
| `serve-before-catchup` | `Serve` before `Applied(cover)` | S3, S4 |
| `ack-before-apply` | `Ack` on `Committed` | S3; scenario 1 |
| `claim-at-seen` | `next_epoch = seen` | S6, T5 |
| `forget-fenced-current` | `seen` ignores `current` | S6; livelock in scenario 2 |
| `resend-different` | resend a recomputed batch | S7 (`Conflict`) |
| `unknown-as-refusal` | `Unavailable` → `writer-changed` | S7; G10 status test |
| `reappend-after-writer-fence` | re-send after a Writer fence | S9, S4 |
| `handoff-ignore-cut` | `handoff_ok = true` | S10; scenario 3 |
| `append-when-head-moved` | `change_step` appends with `sealed ≠ h` | A1; scenario 12 |
| `publish-without-end` | `may_publish` true without `End` | A3; scenario 11 |
| `permit-from-response-time` | permit starts at the response | P1; scenario 6 |
| `permit-check-before-ok-only` | drop the after-`Ok` check | P1 |
| `drain-no-rate-margin` | `D = W` | P1 |
| `persist-permit` | permit survives restart | P2 |
| `unguarded-default` | `plan` always `Guard::None` | **passes** every S-, A- and PO-law (S0); **fails** L2 in TLC |
| `periodic-renewal` | re-add a timed `Lease` append | D5; scenario 10 |
| `seal-gated-by-clock` | re-add `confirm_clock` before `claim` | scenario 13 (takeover blocked) |

---

## 6. Implementation steps

> **RTDB README revision 2 (2026-12-02).** This table is a **work list, not ownership**. `README.md` sections G.2, G.2b and G.2c, and section 0, override every file list, path, owner column, Codex-lane mark and toolchain below. G.2b maps each step here to its workstream and records any rewrite.

Every gate includes:
- crate-scoped `cargo test --locked -p <crate> <filter>` only; never Gradle; no workspace builds;
- format only changed files (no workspace `cargo fmt`);
- Lean with no `sorry` and `#print axioms` standard only;
- every Verus area meets `min_verified_functions`, and every listed control fails.

**[Codex]** steps are proposals to the lane `codex/funded-recovery-hosted-integration`, sequenced after its current work. Each must re-read F-17's files at landing time. **[LK]** marks steps in the Logkeeper repository (separate owner; LK-T numbering).

| # | Step | Files owned | Gate | Lane |
| --- | --- | --- | --- | --- |
| WF0 | Spec text and owner decisions | this file; MW §2.2 A7, §4.1, §4.2, §4.6 (grant expiry), §4.10, §4.12, §5 R-G2; TOUR "Leader election and handover"; `allium/log-processor-lifecycle.allium`; `allium/rtdb-multi.allium`; CG G14.2, G16.5, G17 text, row 2 | Owner rules on OD-WF-1…10. No text names a lease, grant, directory epoch or clock as a precondition of a commit, except P1's permit. | Docs; MW and `rtdb-multi.allium` describe Codex code: **coordinate** |
| WF1 | Lean tenure, port, session, policy | `verification/rtdb/RTDB/Writer/{Tenure,Port,Session,Safety,Policy}.lean` | T1–T7, PO1–PO5, S0–S11, D1–D6 proved; import-graph check for S0; counterexamples of 3.8 | No (after LF step 2) |
| WF2 | Lean activation and permit | `RTDB/Multi/{Activation,Permit}.lean` | A1–A5, P1–P3 proved; `drain-no-rate-margin` counter-run | No |
| WF3 | `rtdb-tenure` crate and Verus | `rust/crates/tenure/**` (new); `rust/Cargo.toml` member line; `verification/verus/{writer_session,takeover_policy,activation}/*` | `cargo test --locked -p rtdb-tenure`; three areas green; all controls fail; policy controls leave `writer_session` green | No |
| WF4 | Kafka fence and dead path | `fold/src/kafka.rs` (`Unsequenced`, with LF step 4); `replication/src/{driver,promotion,recovery_promotion,logs,tests,driver_trace_tests}.rs`; `storage/src/log/mod.rs`; Verus `replica_admission` controls | `cargo test --locked -p rtdb-replication promotion driver_trace`; `-p rtdb-storage log`; scenarios 8, 9; `git grep fences_writer_terms` empty | No |
| WF5 | Kafka shell on `step` | `replication/src/{driver,appender}.rs` (claim, ack and withdrawal paths) | `-p rtdb-replication driver`; Kafka trace replay equals Lean | No |
| WF6 | Links | `verification/rtdb/link/**` rows of 4.3 | link runner green; one control per side fails; 4,096-trace differentials equal | No |
| WF7 | Logkeeper guarded Writer seal | LK `src/stream/{wire.rs, keeper/rules.rs}` (`guard_admits` takes the request's guard), `contract/src/lib.rs` (`seal(stream, epoch, guard)`; `Fenced { current, tenure }`, `View.tenure` from LK-T T10); Verus `stream_keeper` laws `writer_guard_admits_only_quiet`, `unguarded_writer_seal_is_today_rule` | LK-T T3, T10 gates plus the two laws and their controls | **[LK]** (extends LK-T T3, T10) |
| WF8 | Revert ordered writer grants | RTDB `db/src/multi/ordered_writer.rs` and the `db/src/{journal,multi,replay}.rs`, `journal-logkeeper/src/{lib,history}.rs`, `allium/rtdb-multi.allium` hunks of `8db5bf9f38` (and dependants `79cf0b7105`, `4c85434948`); Logkeeper `history/src/grant.rs`, `LinkKind::Grant`/`Stabilize`, `src/stream/writer/grants.rs` | After OD-WF-4. `git grep -n 'WriterGrant\|GrantChange\|OrderedWriterCut'` empty in both repositories; the RTDB pin moves to a pushed Logkeeper `main` SHA | **[Codex]** + **[LK]** |
| WF9 | Multi port and typed outcomes | `db/src/journal.rs` (`Stream::claim(e, guard)`, `confirm`, `end`; `authorize_mutation` off `seal`/`confirm_writer_head`; `journal_error` categories); `journal-logkeeper`; `rtdb-types` codes | `-p rtdb-db journal`; `Fenced` → definite `rtdb/writer-fenced`, unresolved `Unavailable` → `rtdb/outcome-unknown` | **[Codex]** (`journal-logkeeper`); `db/src/journal.rs` coordinate |
| WF10 | Multi session shell; records | `db/src/multi.rs` (`tick` … `renew`, `mutation_failed`, `authority`, `before`, `lease_end`, `refuse_pending` move), `db/src/multi/{cold_sql,handoff,read_fence,keeper_clock}.rs`; `db/src/replay.rs` (writer arms → `tenancy::admit_committed`; `Release`); `format/src/journal.rs`, `format/src/journal/wire.rs` (delete `Lease`; merge releases) | `-p rtdb-db --features dst multi::tests` filtered to scenarios 1–5, 10, 13, 14; Multi trace replay equals Lean; shell grep gate (4.1) | **[Codex]**; `replay.rs`/`format` with LF step 12: coordinate |
| WF11 | Activation, publication, permit, retirement | `server/src/multi/activation.rs`, `activation/{clock,recovery,recovery_work,operator}.rs` (`change_step`; `may_publish` with `End`; permit check points and lazy renewal; delete `GrantExpiry` path and rollout flag); `db/src/serving_authority.rs`; `server/src/multi.rs` (`destroy_after`) | `-p rtdb-server multi::activation`; scenarios 6, 7, 11, 12 | **[Codex]** |
| WF12 | Hosted handoffs and placement hints | `rust/crates/multi/src/{admin/holder_handoff.rs, application.rs}`, `server/src/multi/**` handoff commands, `server/src/multi.rs` (`WRITER_LEASE_MICROS` → `q_W`); `directory` doc; `flight-sql` Store adapter (with CG OD-18) | `-p rtdb-multi handoff`; scenario 3; Verus `holder_handoff` retired | **[Codex]**; `directory`, `flight-sql`: coordinate |
| WF13 | Lean liveness | `RTDB/Liveness/Takeover.lean` | L1–L5 proved over LK `PartialSync` | No |
| WF14 | TLC | `verification/tla/RTDB.tla` takeover fragment, cfgs | invariants hold; `<>Serving` under `WF`; each TLC control fails | No |
| WF15 | Retire models | files of 3.9 marked retire or move; `verification/README.adoc`, `PROGRAMME.md` rows | nothing references a deleted file; each retired property has a traceability row | Partly (**[Codex]** for `verification/multi` hosted models) |

**Dependencies.**
- WF0 first.
- WF1 → WF2. WF1 → WF3 → WF4 → WF5. WF3 → WF6.
- WF7 → WF9 → WF10 → WF11 → WF12.
- WF8 gates WF9: it decides which mechanism WF10 builds on.
- WF13 after WF1 and LK-T T11. WF14 after WF5 and WF10. WF15 last.

**What lands outside the Codex lane.** WF1–WF6, WF13 and WF14 land without touching the Codex lane and change no Multi behaviour. WF4 and WF5 do change default-mode behaviour (OD-WF-7).

### Codex-lane map

| Step | Touches | In the Codex lane? |
| --- | --- | --- |
| WF1, WF2, WF6, WF13, WF14 | `verification/rtdb/**`, `verification/tla` | No |
| WF3, WF4, WF5 | `rust/crates/tenure`, `fold`, `replication`, `storage/src/log` | No |
| WF7 | Logkeeper repository | No (LK owner) |
| WF8 | `db/src/multi/ordered_writer.rs`, `db/src/multi.rs`, `journal-logkeeper`, allium; Logkeeper | **Yes**, and the LK owner |
| WF9 | `journal-logkeeper`, `db/src/journal.rs` | **Yes** (`journal-logkeeper` is Multi-only); `journal.rs`: coordinate |
| WF10 | `db/src/multi.rs`, `db/src/multi/**`, `db/src/replay.rs`, `format/src/journal*` | **Yes**; `replay.rs` and `format`: coordinate |
| WF11 | `server/src/multi/activation/**`, `server/src/multi.rs`, `db/src/serving_authority.rs` | **Yes** (recovery, lineage) |
| WF12 | `rust/crates/multi/**`, `server/src/multi/**`, `directory`, `flight-sql` | **Yes**, except `directory` and `flight-sql` |
| WF0 (MW, `rtdb-multi.allium`), WF15 (`verification/multi`) | docs and models of Codex code | **Coordinate** |

Until OD-WF-1, OD-WF-2 and OD-WF-4 are decided, the Codex lane should add no new writer-opening path, lease constant, permit use or grant type. WF3 gives the lane a verified `step`, `plan` and `change_step` to build on.

---

## 7. Owner decisions

Each changes an existing product guarantee, owner decision, contract or spec text. Recommendations argue from the strongest guarantee and the ideal design, not effort.

**OD-WF-1. Delete RTDB's in-stream `Lease` and replace the takeover trigger** (changes MW §4.1 `Lease`, §4.2 Takeover steps 1 and 6 and "Failures"; CG G14.2 "within the lease bound plus catch-up" and G17 "within lease expiry plus replay" become "within `q_W` plus seal plus catch-up"; LK-T O-R1, O-R2, OD-T11.1; LK G13.2's "Preventing dueling seals is the consumer's lease").
- (a) Keep `Lease` records as liveness input (M). G20.3 stays false for held databases (F-1), and drift arithmetic stays.
- (b) A keeper-enforced quiet guard on Writer seals (`seal(stream, epoch, Guard::Quiet { q_W })`), with no idle traffic (C).
- (c) Holders confirm every `g`; candidates claim when a majority reports `quiet_ms ≥ T_takeover` (P). It has a check-then-seal race and idle network cost.

**Recommend (b).** It deletes a clock domain from takeover, makes G20.3 true, removes the full-lease wait after any fence, and changes no safety law (S0). The guard is atomic, so RTDB inherits LK-T K1 and K2 instead of re-deriving them with synchronized clocks. Joint with OD-WF-3. **[Codex]**

**OD-WF-2. The serving permit is a safety mechanism beyond the fault model; add G16.5** (corrects CG row 2 and OD-2, which list "serving permit `authorize_mutation` (W3)" as liveness; changes MW W3, W4, §4.6 grant expiry).
- (a) Delete it as liveness. A mistaken or asymmetric loss declaration then lets the predecessor acknowledge into a dead incarnation indefinitely, so clients by name see two histories.
- (b) Keep one permit as in DEC-WF-6: rate-only, from request time, checked before append, after `Ok` and at read admission, lazily renewed, not on `seal`. Add G16.5: "After a declared-loss successor is published, no predecessor acknowledgement or by-name read admission occurs, even if the declaration was mistaken." Retirement key destruction waits `End` plus the drain.
- (c) Clock-free: confirm the control head on every commit. This adds a quorum round trip per commit and couples write availability to the control shard.
- (d) No defence; treat a mistaken declaration as outside the model (P·OD-F3(a)).

**Recommend (b).** It is the strongest observable guarantee at no per-commit or idle cost. A-rate is weaker than A-clock, and the exception is confined to one law (P1). Lossless paths are clock-free (A3, P3). **[Codex]**

**OD-WF-3. Logkeeper: a Writer seal may carry a quiet guard** (extends LK-T OD-T1 and OD-T3; joint with the Logkeeper owner).
- (a) LK-T as written: the guard applies to custody seals only.
- (b) Writer seals carry `guard: None | Quiet { ms }`. `guard_admits(identical, tenure, guard, idle_ms) = identical ∨ (tenure = Writer ∧ guard = None) ∨ idle_ms ≥ guard_ms`, where a custody seal forces `guard_ms = genesis.quiet_ms`.

**Recommend (b).** One keeper rule then serves both consumers of "is the holder gone". K0 is unchanged, because the guard only refuses. K1 and K2 hold for guarded Writer grants with the same proof. No genesis floor is needed (DEC-WF-1). Adopt LK-T OD-T1–T6, T9 and T12 from the RTDB side. OD-T11.1 becomes moot (there is no competing-seal wait), and OD-T11.2 is law S6. **[LK]**

**OD-WF-4. Revert the post-pin ordered writer grants** (RTDB `8db5bf9f38`, `79cf0b7105`, `4c85434948`; Logkeeper `1a2597f3` … `60294046`; `OrderedApplicationWriterGrants`).
- (a) Revert or park them; implement LK-T tenures plus OD-WF-3.
- (b) Keep grants as the logical writer authority and drop LK-T's custody tenure.
- (c) Keep both.

**Recommend (a).** The grants have four costs:
- they put wall-clock `expires` values into the signed chain, against LK-T §2.1 ("The journal never decides who should write") and §2.4 ("Never add" a journal lease);
- every renewal is a link, and LK G6 never discards links, so a held stream's authority grows without bound and G18 verification lengthens;
- they add a second counter where LK-T K4's one bit suffices;
- they reinstate the predecessor-deadline wait that F-2 and F-3 remove.

(c) is worst, with two fences to prove. Logkeeper was never deployed, so a hard cutover costs nothing in compatibility. This needs both repository owners and the Codex lane. **[Codex]** **[LK]**

**OD-WF-5. One release record; retirement is LK `End`** (changes `WriterRelease`, `HoldingRelease`, `DeploymentRetirement`; MW §4.12 disposal "seals the application journal at its authenticated retirement cut"; refines CG OD-18's `handoff(d, from_epoch)`).
- (a) Keep three records with `lease_until`, and retirement as a record plus a seal.
- (b) `Release { to, retire }`, the hold as a ledger `Hold`, `End(z)` after a retiring release, and key destruction after `End` plus the drain.

**Recommend (b).** The substrate then forbids later commits instead of RTDB replay refusing them, and the lease field disappears with OD-WF-1. **[Codex]**

**OD-WF-6. Clock agreement leaves takeover ordering** (changes MW §4.2 "Clock agreement" bullets 1–2, `WriterClockAgreesWithKeepers`; consistent with CG OD-2).
- (a) Keep it as a seal and renewal precondition.
- (b) Check via LK G12 `stamp` after catch-up and periodically while active. A refuting majority withdraws the writer (`rtdb/writer-clock-skewed`); undecided or unreachable only alarms; it never gates a seal.
- (c) Monitor only.

**Recommend (b)** (DEC-WF-11). G1.4's accuracy clause is a stated guarantee, so a known-skewed writer must not stamp, but a clock outage must cost neither takeover nor writes. **[Codex]**

**OD-WF-7. Default mode: every term is sequenced** (changes LPL `ATermIsSequencedIffItsClaimIs`; XTDB compatibility is not a constraint).
- (a) Keep unsequenced terms for claims written before positions.
- (b) Delete `Unsequenced`. A node that finds the live term unsequenced claims a new sequenced term before leading; historical unsequenced terms remain readable as history.

**Recommend (b).** It closes a G2 hole (F-8, T3) with no migration: the next claim repairs the log.

**OD-WF-8. Typed takeover outcomes for clients** (new contract text under G13.1; changes the category of `rtdb/writer-fenced` and adds `rtdb/outcome-unknown`).
- `Fenced` becomes `rtdb/writer-fenced`, a definite refusal (SQLSTATE class 40001, retry-safe without a key).
- An unresolved `Unavailable` or lost reply becomes `rtdb/outcome-unknown` (SQLSTATE 08007), resolved by G10.
- Custody fences are invisible (S9).

**Recommend adopt.** Clients can then retry safely without guessing, which is what G13.1 promises. The `pgwire` and `flight-sql` frontends map the codes; the Multi writer shell is **[Codex]**.

**OD-WF-9. Parameters** (CG OD-21; LK-T OD-T12).
- `q_W`: the takeover quiet. Default 3 s hosted and 5 s server, replacing today's three lease constants and the 2 s membership lease.
- `QUIET ≥ 4·q_W` in every genesis RTDB builds, checked at start (LK-T O-R3).
- Permit window `W = 5 s`, `ρ = 1,000 ppm` (today's `CLOCK_RATE_BOUND_PPM`), and `D = W(1+ρ)/(1−ρ)`.
- Kafka read length and heartbeat as today.

**Recommend** publishing them as SLO inputs measured in qualification. None appears in a T-, PO-, S-, A- or D-law; only `W`, `ρ` and `D` appear in P1.

**OD-WF-10. Writer identity is status, not contract** (completes CG OD-1).
Expose `epoch`, `cover`, `since` and the last refusal in operator status and `SHOW` output; no law or SLA refers to them.
**Recommend adopt.**

Not owner decisions (bug fixes or applications of decisions already made): DEC-WF-5, DEC-WF-12, DEC-WF-13, W7, W12 (CG OD-2), and the model retirements of 3.9.

### 7.1 Repository and design-text conflicts

- **MW §4.2 G2 row** maps G2 to "the Logkeeper fence (W1) plus the RTDB lease and serving permit (W3)", against CG OD-2 and S0.
- **MW §4.2 "Clock agreement"** gates `seal` on a keeper-majority attestation, while the same section says "System time across a takeover does not depend on this check".
- **MW §2.2 A7 and §4.10** say the repairer "may fence a quiet live writer (D10)", while LK-T restates D10 (OD-T1) and proves C1.
- **CG G16.2** ("never commits again") holds within the model by LK G11.1 and A3. Beyond it the code gates acknowledgements, not commits (F-5). OD-WF-2 adds G16.5 rather than weakening G16.2.
- **CG row 2 / OD-2** list the serving permit as liveness; it carries beyond-model safety (OD-WF-2).
- **CG §7** files `FencedTermAdmission.lean` under "LK owns the law" (already corrected by LF F-13).
- **G16 uses A-clock today** through `GrantExpiry::elapsed` (F-6), against CG §1's A-clock rule.
- **LK-T §2.1 and O-R1, O-R2, OD-T11** assume RTDB leases; they are restated by OD-WF-1 and OD-WF-3. LK-T OD-T5's premise (staged restore needs `head == Lsn(1)`) becomes moot (F-14).
- **Post-pin grants** in both repositories contradict LK-T §2.1 and CG OD-2 (F-17, OD-WF-4).
- **LPL `LiveLeadershipIsVisibleOnTheLog`** exempts a directory-placed holder because "its liveness is its member lease". That is placement acting as a fence inside the default driver (`placed_transfer`, DRV:1141, :1163). Under S0 it is only a claim inhibitor, so it is harmless, but the text should say so.
- **Kafka durability** is only warned about (LF F-5); this boundary's A-log(default) depends on LF OD-LF-3/4.
- **Lease constants**: 3 s hosted (ACT `activation.rs:60`), 5 s server (`server/src/multi.rs:64`), 2 s directory membership (MW §4.2), and `MAX_GRANT_MICROS = 5 s` for permits (`clock.rs:10`).

### 7.2 Traceability (old → new)

| Old | New |
| --- | --- |
| MW W1 | LK G2 (consumed); PO1–PO3 |
| MW W2; `replay_order::admits_entry` (epoch half); cold SQL epoch filter | T6, T7 (`tenancy::admit_committed`) |
| MW W3 | DEC-WF-6, P1 (narrowed; off `seal`) |
| MW W4, W5; "Lossless source cut" | A3 (`End`), DEC-WF-4 |
| MW Takeover steps 1–6 | `plan` (1), `Viewed` (2), S6 (3), `Claim` (4), S3 (5); step 6 deleted (OD-WF-1) |
| MW §4.6 `change`, A1'–A3' | A1, A2 |
| MW §4.2 "Clock agreement" | OD-WF-6; S5 for strictness |
| R-G2 (writer column) | S0–S2, S9 under G1, G3, G17 |
| R-G2 (activation column) | A1–A5, P1 (G16) |
| REC S5 ("writable only after … epoch confirmation") | S3 with LF K11 |
| TOUR "Leader election and handover"; LPL claim invariants | T3–T5, PO1–PO3, L6 |
| LK-T O-R1, O-R2, O-R3; C1, C2, C3 | D2, L2 (optional confirmations), OD-WF-9; L2, S9/D6, S10 |
| `WriterClockLease.tla` StartIndependent | PO1 (vacuous once no clock wait exists) |
| `PlacedServingAuthority.tla` `outageCommit` | P1 |
| `RTDBPlacedOpen`, `RTDBJournalReplacement` | A2–A4 |
