# Boundary 5 (minimal lens): writer sessions and activation fencing, joint with Logkeeper takeover

2026-12-02. Lens: **minimalist**.
RTDB snapshot: `79843c049f`, read only through `git show`, `git ls-tree` and `git grep`.
Nothing was built or run.

`origin/main` has since moved to `4c85434948`.
One of the new commits is inside this boundary: `8db5bf9f38` "feat(multi): use ordered writer grants for managed journal streams" adds `rust/crates/db/src/multi/ordered_writer.rs` and an `OrderedApplicationWriterGrants` invariant in `allium/rtdb-multi.allium`.
It consumes Logkeeper's "managed writer grants" (`history/src/grant.rs`, `src/stream/writer/grants.rs`, `Stabilize` and `Grant` links, `verification/target-journal.md` "Managed writer grants").
Those landed on Logkeeper `origin/main` in `1a2597f3` … `60294046`, after the LK kernel snapshot `521ad12d`.
Section 8 records the conflict, and OD-F1 decides it.

Inputs:
- `/Users/sachaichbiah/code/rtdb-kernel-design/00-guarantees.md`, cited as **CG**, with its G-ids, DEC-n, OD-n and §6 rows.
- Logkeeper `verification/kernel/00-guarantees.md` (**LK G-n**) and `verification/kernel/2-takeover.md` (**LKT**, with its K-, R-, L-, C-laws and OD-T-n).
- Logkeeper `verification/kernel/1-authority.md` (**LKA**).

All RTDB paths are at `79843c049f` and relative to the repository root.
Abbreviations follow CG: **MW** `dev/doc/rtdb-multi-writer-driven.md`, **TOUR** `dev/doc/high-level-tour.adoc`, **SR** `dev/doc/structural-redesign.adoc`.

---

## 0. Verdict on the starting hypotheses

The task named six mechanisms that decide who may write a database.
Under the minimal lens, **exactly one of them is a safety mechanism: an epoch fence on the ordered log.**
Every other one only chooses *who tries*, or is dead code, or belongs to another layer.
The one exception is a successor published after **declared** loss, where the predecessor's quorum may still be alive but unreachable (OD-F3).

| Mechanism | Safety role today, per its own text | What it actually is | Fate |
| --- | --- | --- | --- |
| Logkeeper `seal(e)` epochs (LK G2) | Multi's fence: "Only an epoch sealed by this process's `Writer` appends or trims, and Logkeeper enforces it" (MW §4.2 W1) | **The fence** in Multi | **Keep** as the substrate instance of the kernel |
| Default-mode term claims in the replica log | "Leaders are *fenced* by term (a Raft-ReadIndex-style check)" (TOUR "Leader election and handover"); `replication/src/admission_step.rs` `TermFence::admit` | **The fence** in default mode, enforced by every reader | **Keep**; it becomes the shared reader fence for both modes |
| RTDB in-stream `Lease { until }`, `WriterRelease`, `HoldingRelease`, `DeploymentRetirement` (`format/src/journal.rs:211-222`) | MW §4.2 G2 row: "The Logkeeper fence (W1) plus the RTDB lease and serving permit (W3)" | `Lease` is **liveness** (who tries, and when). `Release` is a planned handoff and a **cut** (replay refuses later records of a released epoch, `db/src/replay.rs` `Committed::apply`). `DeploymentRetirement` is an end of incarnation. | `Lease` stays as policy input. `WriterRelease`/`HoldingRelease` fold into one `Release`. Retirement becomes LK `end` (OD-F4). |
| Activation control stream (MW §4.6) | Decides which incarnation a name resolves to | Not a writer fence: it is **another fenced log**, whose `change` is the same kernel step (`seal`, compare sealed head, append at `h + 1`) | **Keep**, re-expressed as an instance of the kernel |
| Serving permits (`db/src/serving_authority.rs`; `HOLDER_WINDOW`, `DRAIN_WINDOW` in `server/src/multi/activation/clock.rs`; W3 `authorize_mutation`) | "Every mutation passes `authorize_mutation` (a live serving permit) before reaching the journal" (W3) | A rate-bounded lease. It is needed **only** for G16.2 under declared loss (§2.6). On every lossless path the journal fence (`end` or `seal` of the source) already stops the predecessor. | **Delete** from lossless paths. Keep **only** for declared loss, rate-only (OD-F3) **[Codex]** |
| Writer clock agreement (`db/src/multi/keeper_clock.rs` `confirm_clock`, `confirm_clock_to_renew`; MW §4.2 "Clock agreement") | "A candidate needs a majority to attest before it picks an epoch and seals" | Liveness quality and G1.4 accuracy. MW itself says "System time across a takeover does not depend on this check". | **Demote** to a health monitor (CG OD-2) **[Codex]** |
| Hosted placement: directory membership lease (2 s), application writer grant (3 s), directory holder epoch that "fences routes and attachments" (MW §4.2 "Failures", §4.12) | Named as fences | A preference input (`WriterAssignment::preferred`, `db/src/multi.rs:421-470`) and routing | **Move** to the hosted layer as hints, with no safety role (CG OD-2, row 2) **[Codex]** |
| Certified handoff fence (`MultiDatabase::claim_handoff_fence`, `db/src/multi.rs:582`), cold SQL writer (`multi/cold_sql.rs:206` `try_activate_cold_sql`), staged-restore writer (`begin_staged_restore`, `multi.rs:649`), the four hosted handoffs (MW §4.12) | Each has its own claim path | Five copies of one step: read the cut, claim `e`, open after applying through `end` | **Fold** into one `promote(Action)` (CG row 15, OD-18) **[Codex]** |
| Logkeeper repairer seals (LKT) | Fences a quiet stream; RTDB then waits a full lease (LKT F7) | A `Custody` tenure that commits only links (LKT K4) | **Align** with LKT. RTDB re-takes at once after a custody fence (LKT C2, OD-T11). |
| Ordered writer grants (post-pin, both repositories) | "Acquisition, renewal, and release are conditional at the exact stabilized cut" | A **second** epoch space, plus RTDB's lease moved into the journal chain | **Do not adopt; revert** (OD-F1) **[Codex]** and LK |
| `Log::fences_writer_terms` / `holds_writer_grant` and `Driver::lead_after_empty_read`'s fenced branch (`storage/src/log/mod.rs:395-400`; `replication/src/driver.rs:1137-1158`) | "The journal admits appends only under its current writer grant" | **Dead in production.** In `rust/crates` only test doubles return `true` (`replication/src/tests.rs:4674`, `driver_trace_tests.rs:21`). | **Delete** (OD-F5) |
| Store `ClaimWriter`/`FenceWriter`/`HandoffWriter` generations (MW §4.12 "Logical Store writer handoff") | A writer fence inside a database | An application-level writer of Bijection's data, expressible as G2 conditional commits on a row | **Move** to the Store adapter or Bijection (CG row 15, OD-18) |

**The one-sentence kernel.**
A database's history is the *effective* subsequence of one ordered log under one pure reader fence.
A writer claims an epoch above every one it has seen, opens only after applying through its claim, and acknowledges only what it has read back as effective at its own epoch.
Who claims, and when, is a free parameter, and no safety theorem may depend on it.

---

## 1. Guarantees delivered, and assumptions

### 1.1 Delivered

| G (CG) | Part this boundary owns |
| --- | --- |
| **G1.1–G1.3** | One history across every writer change. A takeover never rewinds, forks or reuses a position. A Fenced verdict on committed data is a regression and stops serving (`rtdb/journal-regressed`). |
| **G2** (premise only) | A committed batch was resolved against exactly its effective predecessor state. This is the "`p − 1` is really the predecessor" premise that CG G2 delegates to G1 (law W6). |
| **G3.1–G3.2** across takeover | No acknowledged write is lost when the writer changes (law W4). |
| **G5.3** (premise) | A fresh read by the writer confirms its epoch on the substrate: LK `head(Linearizable)` with own `(epoch, proposal)` (LK G5), or a read barrier in default mode (OD-F8). |
| **G13.1–G13.2** (fence part) | `Fenced` is definite. A fenced writer withdraws without acknowledging. |
| **G14.2** | After loss of the writer, some node becomes writer within the lease bound plus catch-up. |
| **G16.1–G16.2** | One active incarnation per name; a superseded incarnation never acknowledges again. This holds clock-free on lossless paths, and under OD-F3 for declared loss. |
| **G17** (safety half) | Takeover, holder moves, park and unpark, and keeper repair change nothing observable. |

The boundary consumes LK G1–G3, G5, G8, G13, G14 and LKT K4, C1–C3; the Kafka A-log; and G8 (catch-up is exact).

### 1.2 Who decides, who enforces

| Question | Owner | Mechanism | Safety role |
| --- | --- | --- | --- |
| Which incarnation a name means | **Multi** (activation) | Control stream `change` (MW §4.6), an instance of the kernel | Safety for G16, through the control stream's own fence |
| Which node *should* write an incarnation | **RTDB writer policy**, a pure function | `Lease`/`Release` records, plus a preference supplied by the host | **None** (law P7) |
| Which node the host *prefers* | **Hosted layer** (directory) or server Multi (rendezvous) | `WriterAssignment::preferred` | None |
| Which epoch *may* commit now | **Substrate**: LK keepers (Multi); every reader's `admit` (default) | LK G2; `Fence::admit` | **The only fence** |
| When to replace a keeper | **Logkeeper** | LKT `due`, `decide`, custody tenure | None for RTDB history (LKT K0, K4) |
| What a fenced node does | RTDB writer policy | Custody fence: re-take at once. Writer fence: wait out the lease. | None |

The journal never decides who should write, as LKT §2.1 says, and **RTDB's own decision is not a safety input either**.
This boundary goes one step further than LKT: LKT keeps "who should write" as RTDB's job, and this design proves that the choice does not matter for safety (P7).

### 1.3 Assumptions

| Assumption | Used by | Notes |
| --- | --- | --- |
| A-node | all | Writers may be stale, paused or concurrent, and may restart at an old epoch. |
| A-log(Multi) = LK G1–G3, G5, G8 under LK's fault model | W-laws through K1–K3, A-laws | Consumed as a Lean structure `LKContract` (§3.2) |
| A-log(default): one durable, single-partition, totally ordered replica topic; `acks=all` (`kafka/src/config.rs:116`); no unclean leader election; sufficient minimum ISR | W-laws | Today a weak minimum ISR or unclean election is only *reported* (`kafka/README.adoc:21`). OD-F5 makes it a refusal. |
| A-det | W6 | `admit`, `Fold` and `Resolve` are pure. |
| A-sync(Δ, ρ) | liveness only (V-laws) | As LKT §1.2. |
| A-clock(ε) | lease interpretation (liveness) and G1.4 accuracy only | **In no safety law** (CG §1 rule) |
| **A-rate(ρ)**: every local monotonic clock runs within `[1 − ρ, 1 + ρ]` of real time | **only** A5, the declared-loss clause of G16.2 | Weaker than A-clock. Its use in a G16 safety law is OD-F3. |

---

## 2. The minimal kernel

### 2.1 The reference object

```text
Epoch  = Nat
Kind   = Claim | Data | Release
Entry  = { epoch : Epoch, seq : Option Nat, kind : Kind, author : Node, id : Id, body : Batch? }
Log    = List Entry                      -- append-only; the substrate's committed order

Fence  = { highest : Epoch,
           pos     : Unsequenced | Expecting Nat | Voided,   -- per-epoch contiguity (default mode)
           closed  : Option Epoch }                          -- epoch ended by a Release
Verdict = Apply | Fenced | Discarded | Voided | Closed

admit : Fence → Entry → Fence × Verdict
eff L = the entries of L with verdict Apply, folding admit from Fence.init
H_d   = the Data batches of eff L_d       -- CG §2's history
```

`admit` is today's `TermFence::admit` (`replication/src/admission_step.rs`) plus a `Closed` verdict.
`Closed` is the replay rule MW §4.2 W2 states and `Committed::apply` implements (`db/src/replay.rs:1123-1137`): after a `Release` at epoch `e`, a later `Data` entry at `e` is refused.

The two modes differ only in how `L` is produced:

| | Default (Kafka) | Multi (Logkeeper) |
| --- | --- | --- |
| `L` | The replica topic, which can contain stale-term records | The committed stream. LK G2 already removes stale records, so `admit` never says `Fenced` on committed data (K1). |
| Claim | A `NoOp` at `term = highest + 1`, `seq = 0` (`driver.rs` `start_claim`) | LK `seal(e)`, a link with no position. RTDB's first `Lease` at `e` is its first entry. |
| Contiguity | `seq` per term; a gap voids the term (`classify_sequence`) | `at = head + 1` (LK G3), so `seq = None` (Unsequenced) |
| End of incarnation | none (default mode has no incarnations; G16 is Multi only) | LK `end(stream, epoch)` (LK G8) |

### 2.2 Primitives (exact signatures)

**P-F1. Reader fence** (shared by both modes).
It lives in `rust/crates/replication/src/fence.rs`, renamed and extended from `admission_step.rs`.
That crate is outside the Codex lane, and `rtdb-db` already depends on `rtdb-replication`.

```rust
pub enum Kind { Claim, Data, Release }
pub struct Stamp { pub epoch: Epoch, pub seq: Option<TermSequence> }
pub enum Verdict { Apply, Fenced, Discarded, Voided, Closed }
pub struct Admission { pub verdict: Verdict, pub previous: Epoch, pub highest: Epoch }

impl Fence {
    pub fn from_boundary(epoch: Epoch, seq: Option<TermSequence>, closed: Option<Epoch>) -> Result<Self>;
    /// Total and pure. Only `Apply` lets the caller change applied state.
    pub fn admit(&mut self, stamp: Stamp, kind: Kind) -> Result<Admission>;
    /// `max(highest, witnessed) + 1`; `Err` on overflow (today `claim_term`).
    pub fn claim(&self, witnessed: Epoch) -> Result<Epoch>;
    pub fn highest(&self) -> Epoch;
}
```

**P-F2. Acknowledgement gate** (merges `readback_identity` and the `native_acknowledgement` rule).

```rust
/// A writer at `own` may acknowledge the entry at `at` iff it read the entry back
/// with `Apply` at its own epoch and applied through `at`.
pub fn acknowledges(own: Epoch, read_back: Admission, read_epoch: Epoch, applied_through: u64, at: u64) -> bool;
```

In Multi, the LK `append` acknowledgement is the read-back.
K1 makes it equivalent: a committed record at `e` admits `Apply` at every reader.

**P-F3. Writer opening** (merges `recovery_promotion::may_promote` and `WriterActivation::installed`).

```rust
/// Open as writer at `claimed` only if the claim conferred (default: own claim admitted `Apply`;
/// Multi: `seal` returned `end`) and every entry through `end` is recognised and applied.
pub fn may_open(conferred: bool, recognized_prefix: bool, applied_through: u64, end: u64) -> bool;
```

**P-F4. Writer policy** (liveness only, pure). Multi: `rust/crates/db/src/multi/writer_policy.rs` (new, **[Codex]**).

```rust
pub enum Tenure { Writer, Custody }                          // LKT OD-T4
pub struct WriterView {
    pub lower: i64, pub upper: i64,                          // local clock bounds (µs); no keeper sample
    pub lease_micros: i64, pub drift_micros: i64,
    pub lease: Option<(Epoch, i64)>,                         // latest effective Lease
    pub released: Option<Epoch>, pub retired: bool,
    pub highest: Epoch,                                      // max(Fence::highest, View.epoch, Fenced.current)
    pub own: Option<(Epoch, i64)>,                           // this node's open writer and its lease end
    pub preferred: Option<bool>,                             // None = host preference unknown
    pub last_fence: Option<(Epoch, Tenure)>,
}
pub enum Action { Idle, Claim(Epoch), Renew { until: i64 }, Release, StepDown }
pub fn next(view: &WriterView) -> Action;
```

Default mode keeps its policy as it is: a claim after an empty poll with a randomised timeout (`driver.rs` `start_claim`, `election_seed`).
It has no lease and no release.

**P-F5. Substrate port.** This is CG P1, made exact.
In Multi it is the existing `rtdb-journal-logkeeper` contract (`seal`, `append`, `head`, `read`, `end`).
In default mode it is `PartitionLogs` plus the claim entry.

```rust
trait FencedLog {
    async fn claim(&self, e: Epoch) -> Result<u64 /*end*/, Fenced { current: Epoch, tenure: Tenure }>;
    async fn append(&self, e: Epoch, at: u64, batch: Vec<Bytes>) -> Result<u64, AppendError>;
    async fn confirm(&self, e: Epoch) -> Result<u64 /*head*/, Fenced>;   // G5.3 premise
    async fn end(&self, e: Epoch) -> Result<u64, Fenced>;               // Multi only
}
```

**P-F6. Activation change** (one pure step). `rust/crates/server/src/multi/activation/change.rs` (new, **[Codex]**).

```rust
pub enum ChangeStep { Done(State), Append { epoch: Epoch, at: Lsn, next: State }, Reread { epoch_hint: Epoch } }
/// `observed` is (h, state at h) read before sealing; `sealed` is the result of seal(e).
pub fn change_step<F: Fn(&State) -> Option<State>>(observed: (Lsn, &State), e: Epoch,
                                                   sealed: Result<Lsn, Fenced>, f: F) -> ChangeStep;
```

This is the existing `ActivationAuthority::change` loop (MW §4.6) with its decision pulled out.
`Append` is returned only when `sealed == Ok(h)`.

**P-F7. Lossless source cut** (G16.2, clock-free).
`end(src, e)` under a sealed epoch, then `successor base = Fold(H_src[..c])` with `c` the returned cut.
This needs no new code: it is MW §4.2 "Lossless source cut" restated as LK `end`.

That is the whole kernel: **one fence state, one `admit`, one claim rule, one open rule, one ack rule, one change step**.
The policy (P-F4) is outside the safety kernel by construction.

### 2.3 What leases, grants and clocks become

- **`Lease { until }`**: data that P-F4 reads. It decides who tries, and it keeps the stream active for LK's quiet guard (LKT O-R2). It appears in no safety law.
- **`Release`**: one record kind with the meaning "epoch `e` is closed at this cut; the named successor, if any, may claim without waiting". `Closed` makes the cut exact. `WriterRelease` and `HoldingRelease` fold into it; `HoldingRelease`'s hold moves to the reclamation boundary's `Root`.
- **Serving permit**: deleted on lossless paths. For declared loss it is the A5 mechanism (OD-F3).
- **Clock agreement**: a monitor that feeds G1.4 accuracy and alerts. `rtdb/writer-clock-skewed` becomes a health signal, not a gate.
- **Directory epochs and grants**: hints in `WriterAssignment`.
- **Ordered writer grants**: not part of the kernel (OD-F1).

### 2.4 How each existing mechanism maps

| Today | Kernel image |
| --- | --- |
| `TermFence::admit`, `classify_sequence`, `is_stale_term` (`admission_step.rs`) | `Fence::admit` (P-F1), unchanged except for `Closed` |
| `Committed::apply` epoch and release checks (`db/src/replay.rs:1112-1137`); MW W2 | `Fence::admit` in Unsequenced mode. On LK data a `Fenced` verdict is a G13 fault. |
| `readback_identity`, Verus `native_acknowledgement` | `acknowledges` (P-F2) |
| `recovery_promotion::{may_promote, installed}`; `promotion::should_start_claim` | `may_open` (P-F3) plus the default policy |
| `MultiDatabase::{tick, promote, writer_attempt, seal_attempt, note_competing_seal, renew}` (`multi.rs:421-736`) | Shell around `writer_policy::next` + `FencedLog::claim` + `may_open` |
| `claim_handoff_fence`, `try_activate_cold_sql`, `begin_staged_restore` | `promote(Action::Claim(e))` with `e` from the policy; a handoff is `Release { successor }` followed by the successor's claim |
| `ActivationAuthority::change` (MW §4.6) | `change_step` (P-F6) |
| MW §4.2 "Lossless source cut"; W4, W5 | P-F7 |

### 2.5 Deleted, merged, moved

Rows tagged **[Codex]** touch the Codex lane (`server/src/multi/**`, `db/src/multi/**` including `db/src/multi.rs`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement).

| # | Item | Where | Verdict | Destination / reason |
| --- | --- | --- | --- | --- |
| 1 | Writer exclusivity as a guarantee; MW §4.2 G2 row "fence plus lease plus permit" | MW §4.2, §5 R-G2 | **Restate** | Lemma W2 under G1 (CG OD-1). The G2 row cites the fence only. |
| 2 | `confirm_clock` as a precondition of `seal` and renewal | `db/src/multi/keeper_clock.rs:89-94`; `multi.rs:534,610,661,716` | **Demote** to a monitor | CG OD-2. **[Codex]** |
| 3 | Serving permit on lossless paths: `authorize_mutation` before `seal`/`append`/`confirm_writer_head`, and the post-commit `permit.check()` | `db/src/journal.rs:355-366,496,512`; `multi.rs:1644`; `multi/pipeline.rs:1659`; `multi/cold_sql.rs:290` | **Delete**; keep only for declared loss | P-F7 already stops the predecessor. OD-F3. **[Codex]** |
| 4 | Quorum-clock grant expiry (`GrantExpiry`, `RTDB_ACTIVATION_WRITE_GRANT_EXPIRY`, `QUORUM_CLOCK_TIMEOUT`) | `server/src/multi/activation/clock.rs`; MW §4.6 | **Delete** | A restarted coordinator waits a full `DRAIN_WINDOW` again (rate-only). This removes the only A-clock use from G16. OD-F3. **[Codex]** |
| 5 | Directory membership lease 2 s, application writer grant 3 s, holder epoch that "fences routes and attachments" | MW §4.2 "Failures", §4.12 | **Move** to the hosted layer as `preferred` hints | CG row 2, OD-2. **[Codex]** |
| 6 | `claim_handoff_fence`, `HandoffFence`, `startup_only` | `multi.rs:401,582-628` | **Fold** into `Release { successor }` + claim | One handoff verb (CG row 15, OD-18). **[Codex]** |
| 7 | `cold_sql` writer role and its own lease check | `multi/cold_sql.rs`; `multi.rs:412-414` | **Fold** into `promote` | One open rule. **[Codex]** |
| 8 | Staged restore renewing by `confirm_writer_head` with `head == Lsn(1)` | `multi.rs:649-674,718-722` | **Change**: append `Lease` like any writer; replace "head is 1" with "no `Data` entry after `Commissioned`" | This removes LKT F8, so LK can drop OD-T5 (OD-F6). **[Codex]** |
| 9 | Full-lease wait after any `Fenced` (`note_competing_seal`); `writer_attempt` seeded from `state().epoch` | `multi.rs:676-712` | **Change** per LKT OD-T11 | P3: a custody fence re-takes at once; seed from `View.epoch`. **[Codex]** |
| 10 | `WriterRelease`, `HoldingRelease` | `format/src/journal.rs:211-218`; `replay.rs:1123` | **Merge** into `Release { successor: Option<[u8;32]> }` | The hold moves to the reclamation `Root`. |
| 11 | `DeploymentRetirement` | `format/src/journal.rs:220`; `replay.rs:988,1138` | **Fold** into a final `Release { retire: true }` followed by LK `end(stream, e)` | LK G8 then forbids any later commit (OD-F4). **[Codex]** |
| 12 | `refuse_pending` on takeover (the `Settle`/`Refuse` two-record pattern) | `multi.rs:738-747` | **Move** with the Timed Store | Only CG OD-11's funded path needs it. Without it, the takeover obligation is `Fold` alone. **[Codex]** |
| 13 | `Log::fences_writer_terms`, `holds_writer_grant`, the fenced branch of `lead_after_empty_read`, `initial_term_sequence(true)` | `storage/src/log/mod.rs:395-400`; `replication/src/driver.rs:1137-1158`; `promotion.rs`; test doubles | **Delete** | No production implementor in `rust/crates` (OD-F5). |
| 14 | Ordered writer grants (post-pin) | RTDB `db/src/multi/ordered_writer.rs`, `db/src/journal.rs`, `db/src/replay.rs`, `journal-logkeeper/src/{lib,history}.rs`, `allium/rtdb-multi.allium` `OrderedApplicationWriterGrants`; Logkeeper `history/src/grant.rs`, `src/stream/writer/grants.rs`, `Stabilize`/`Grant` links | **Revert** | OD-F1. **[Codex]** and LK |
| 15 | Four hosted handoff protocols; standalone writer retirement role stream; Store writer generations | MW §4.12 | **Move** to hosted, Bijection or the Store adapter over `Release` + claim | CG row 15, OD-18. **[Codex]** |
| 16 | Activation route queue and operation index | MW §4.6 "History" | **Move** | CG row 20, OD-19. **[Codex]** |
| 17 | `Writer::sample_clock` / `WriterClockAgreesWithKeepers` as an invariant | `allium/rtdb-multi.allium`; MW §4.2 | **Restate** as a monitor via LK G12 `stamp` | CG OD-2. **[Codex]** |
| 18 | MW §4.10 "it may fence a quiet live writer (D10)" | MW §2.2 A7, §4.2 "Failures", §4.10 | **Restate** per LKT OD-T1, OD-T11 | Live leaseholders are never fenced (LKT C1). |

Nothing moves from RTDB into Logkeeper, and nothing moves from Logkeeper into RTDB.

### 2.6 Why declared loss is the one exception

On a lossless move, P-F7 ends the source stream.
After LK `end` commits, no append at any epoch commits (LK G8), so the predecessor cannot acknowledge.

On a **declared** loss (CG G9; MW §4.8 `LossPolicy::AcceptUnknownTail`) the operator cannot reach a source majority, so it cannot `end` it.
If the source majority is alive behind a partition, the old writer can keep committing and acknowledging on the superseded incarnation while the name now resolves to the successor.
No journal fence can stop it, because the operator has no quorum to fence with.

There are three ways to bound this:
- an expiring permit, which is today's `ServingPermit` and needs A-rate;
- a check of the control stream on every commit, which is clock-free but puts a second quorum round trip on each commit;
- accepting post-declaration acknowledgements as declared loss, which CG G9 makes visible but which lets the dead branch take writes for an unbounded time.

Today's code already gates **acknowledgements** rather than commits.
The permit is checked again after the append and before the receipt is returned (`multi.rs:1644`, `pipeline.rs:1659`).
So the true guarantee is "never *acknowledges* after closure plus drain", and CG G16.2's "never commits again" is too strong for the declared-loss path (§8).

---

## 3. Core laws (ready to become Lean theorems)

### 3.1 Fence laws (pure; `RTDB.Log.Fence`)

- **F1 `admit_highest_mono`**: `(admit f x).1.highest = max f.highest x.epoch`.
- **F2 `stale_fenced_inert`**: `x.epoch < f.highest → admit f x = (f, Fenced)`. Verus already proves the Rust half (`admission_step.rs` `admit` ensures).
- **F3 `eff_snoc`**: `eff (L ++ [x]) = eff L ∨ eff (L ++ [x]) = eff L ++ [x]`. The effective history of an append-only log is append-only. This gives G1.3.
- **F4 `eff_epochs_sorted`**: `List.Sorted (· ≤ ·) ((eff L).map Entry.epoch)`.
- **F5 `eff_seq_contiguous`**: for every epoch `e`, the `seq` values of sequenced entries of `eff L` at `e` are exactly `0, 1, …, k − 1`. A gap voids every later entry of that epoch.
- **F6 `release_closes`**: if a `Release` at `e` is at index `i` of `eff L`, then no `Data` entry at `e` occurs after `i` in `eff L`.
- **F7 `claim_fresh`**: `claim f w = some e → e > f.highest ∧ e > w`.

### 3.2 Protocol laws (`RTDB.Log.Writer`, over a multi-node step relation)

The model has nodes `n`, a shared log `L`, and per-node `(Fence, applied state, own epoch, pending)`.
Its steps are `Claim n e`, `Append n x`, `Read n`, `Ack n x`, `Crash n` and `Restart n`.

The protocol rules are the kernel's and nothing else:
- `Append n x` at epoch `e` needs `may_open` for `n` at `e`;
- `Ack n x` needs `acknowledges`;
- **`Claim n e` is enabled for every node at every time with any `e` that satisfies F7**. The policy is a free parameter.

- **W1 `conferred_unique`**: for each epoch `e`, at most one node's claim at `e` is `Apply` in `eff L`.
  Default mode: a second `seq = 0` at `e` is `Discarded`. Multi: LK G2.4.
- **W2 `one_author_per_epoch`**: every `Data` entry of `eff L` at epoch `e` was appended by the node whose claim at `e` conferred. *This is "at most one effective writer".*
- **W3 `ack_stable`** (G3.1): if `Ack n x` happened in a run, then `x ∈ eff L'` for every later log `L'`. By F3 and append-only `L`.
- **W4 `takeover_includes_acks`** (G1 + G3 across takeover): if node `m` opens at `e'` with its claim at log index `c`, then every acknowledged `x` with `x.epoch < e'` has index `< c` and lies in `m`'s base `Fold (eff L)[..c]`.
  Proof: `x` is acknowledged, so `x ∈ eff L` (W3). Every entry after the `Apply` claim of `e'` with an epoch below `e'` is `Fenced` (F2, F4). So `x` precedes `c`.
- **W5 `single_history`** (G1.1): every node's applied state is `Fold (eff L)[..p]` for its own `p`.
- **W6 `resolved_base_exact`** (G2 premise): if `x ∈ eff L` at index `i`, written by `n` at `e`, then `n` resolved `x` against `Fold (eff L)[..i]`.
  Proof: W2 says only `n` writes at `e`. W4 gives `n`'s base at open. F5 says any voided predecessor in `n`'s pipeline also voids `x`.
  This is why `TermSequence` voiding exists, and the law makes that reason explicit.
- **W7 `fenced_withdraws`** (G13): a node whose read shows a higher epoch than its own never acknowledges again at its own epoch.

### 3.3 Substrate refinements

- **`RTDB.Log.Kafka`, K0 `kafka_refines`**: the default driver's claim (`NoOp`, `seq 0`), append (term-stamped records) and read-back are exactly the `Writer` steps over a Kafka log under A-log(default).
- **`RTDB.Log.Logkeeper`**: `structure LKContract` holds as fields exactly LK G1 (one committed sequence), G2.1–G2.5, G3 (`at = head + 1`), G5 (Linearizable own-epoch confirmation), G8 (`End`) and LKT K4 (a custody epoch commits only links).
  Until the Logkeeper Lean package can be imported, these are hypotheses; afterwards they are instantiated by LK's theorems (`StreamJournal.lean` `Reachable` lemmas, LKT `Takeover/Tenure.lean`).
  - **K1 `lk_committed_admits_apply`**: under `LKContract`, every committed RTDB record admits `Apply` under RTDB's `Fence` in Unsequenced mode. Hence a `Fenced` or `Closed` verdict on read data refutes `LKContract` and maps to `rtdb/journal-regressed`.
  - **K2 `seal_end_is_takeover_base`**: LK G2.1 gives W4 in Multi, with `c` equal to `seal`'s returned `end`.
  - **K3 `custody_epoch_is_noop`** (from LKT K4): a custody epoch adds no entry to `eff L`, so `Fold` is unchanged across a repair seal and an immediate re-take is equivalent to no repair (LKT C2).

### 3.4 Activation and incarnation laws (`RTDB.Multi.Activation`)

- **A1 `change_one_per_position`**: two `change` calls that both reach `Append` at `h + 1` cannot both commit (LK G2 + G3).
- **A2 `change_reads_sealed_state`**: a committed change at `h + 1` equals `f(state h)` where `h` is the sealed end. `change_step` returns `Append` only when `sealed = Ok h`.
- **A3 `binding_unique`** (G16.1): if every `f` preserves "each name maps to at most one active incarnation", every control position does.
- **A4 `lossless_superseded_silent`** (G16.2, clock-free): if the successor's base is `Fold(H_src[..c])` with `c = end(src, e)`, then no entry of `src` beyond `c` is committed, and no `Ack` on `src` follows the `end`.
- **A5 `declared_superseded_silent`** (G16.2 for declared loss, **assumes A-rate(ρ)**): if the operator closes grants at control position `g`, observes the closure, and publishes the successor only after `DRAIN_WINDOW = W(1 + ρ)/(1 − ρ)` of its own monotonic time, and the predecessor acknowledges only within `HOLDER_WINDOW = W(1 − ρ)` of its own time after a permit granted before `g`, then no predecessor `Ack` is issued after publication.
  This law is stated only if OD-F3(a) is chosen.

### 3.5 Policy laws (pure; `RTDB.Log.Policy`)

- **P1 `claim_above_witnessed`**: `next v = Claim e → e > v.highest`.
- **P2 `respects_live_lease`**: `next v = Claim e` implies that the lease is absent, released or lapsed (`v.lower > until + drift`), or that this node is the fenced holder and `last_fence = (_, Custody)`.
- **P3 `custody_retake_immediate`**: a holder fenced with `Custody` and still preferred gets `Claim (highest + 1)` with no wait (LKT C2).
- **P4 `renew_gap`**: a holder renews when `until − upper ≤ lease/2`. So successive `Lease` appends are at most `lease/2 + append latency` apart, which discharges LKT O-R2 when `quiet_ms > 2·lease` (OD-F9).
- **P5 `step_down_on_higher`**: `v.highest > own.epoch → StepDown`.
- **P6 `release_when_not_preferred`**: `preferred = Some false` with an open writer gives `Release`.
- **P7 `safety_is_policy_free`** (meta-theorem): W1–W7, K1–K3 and A1–A4 are proved for the protocol in which `Claim` is unconstrained (§3.2). Any policy, including a wrong directory, skewed clocks, a missing lease or duelling candidates, therefore preserves G1, G3 and G16.
  This is RTDB's analogue of LKT K0: the guard can only refuse, so every guarded step is an unguarded step.

### 3.6 Liveness (enabledness in Lean, fairness in TLC)

- **V1 `writer_eventually`** (G14.2): under A-sync, a live preferred node, a responsive substrate and policy P2–P5, some node is writer by `t₀ + lease + drift + T_claim + T_catchup`.
- **V2 `leaseholder_not_fenced_by_logkeeper`**: P4 together with LKT L4/C1. Stated in LKT; instantiated here with `g = lease/2 + append latency`.
- **V3 `no_duel`**: with P1, P2 and P5, two preferred nodes under one stable preference claim at most once each per lease period. With an unstable preference there is no bound, and that is the hosted layer's G20 SLO, not a theorem.
- **V4 (default mode)**: with randomised claim timeouts, a run in which eventually only one node claims within any window of length `assertion_interval × 5` elects a leader. This is a TLC fairness check, not a probability law.

### 3.7 Lean module structure (inside CG §7's `RTDB` package)

```
RTDB.Log.Fence        Entry, Fence, admit, eff; F1–F7               (ports FencedTermAdmission's reader half)
RTDB.Log.Writer       nodes, steps, may_open, acknowledges; W1–W7, P7
RTDB.Log.Kafka        K0
RTDB.Log.Logkeeper    LKContract; K1–K3
RTDB.Log.Policy       WriterView, Action, next; P1–P6               (Verus link target)
RTDB.Multi.Activation change_step; A1–A5
RTDB.Log.Liveness     enabledness lemmas for V1–V4 (bounded response, LKT §3.4 style)
```

Every safety theorem imports `RTDB.Log.Fence` and `RTDB.Log.Writer` and nothing from `Policy`.
A CI check (`#print axioms` plus an import-graph test) enforces P7 structurally.

### 3.8 Existing models: keep, port, retire

| Model | Verdict | Reason |
| --- | --- | --- |
| `verification/multi/lean/FencedTermAdmission.lean` | **Port** the reader half (`fences_superseded`, `highest_after_admission`, `Reaches`, `a_superseded_record_is_fenced`) into `RTDB.Log.Fence`; **retire** `fenced_promotion`, `fenced_driver_never_starts_a_claim` and `initial_term_sequence true` with row 13 | **Correction to CG §7**, which lists it under "discard where LK's Lean owns the law". The default-mode reader fence is not an LK law. |
| `verification/lean/ReadBackIdentity.lean`, `ReadBackInterleaving.lean`, `QueuedReadBack.lean`, `ReplicaPrefix.lean` | **Port** into `RTDB.Log.Writer` as the lemmas behind W3, W6 | Already the read-back and prefix laws |
| `verification/tla/Kernel.tla` (`Fenced == \A i : log[i].epoch = log[i].authority`) | **Keep** as the takeover part of `RTDB.tla` (CG DEC-15). Add policy-free `Claim` and a custody step. | Composed model |
| `verification/tla/WriterClockLease.tla` (+ `_control_fence_last_stamp`, `_witness`) | **Retire** | It proves the clock wait matters for "hidden predecessor commits". W4 shows `seal`'s `end` already covers them, and MW §4.2 says system time does not depend on the check. |
| `verification/tla/PlacedServingAuthority.tla`, `verification/multi/tla/RTDBServingFailure*.tla`, `RTDBServingPrefixRetirement*.tla`, `verification/multi/lean/ServingFailure.lean` | **Retire** with rows 3 and 5. Fold the one surviving property (A5) into `RTDB.Multi.Activation`. | CG §7 already retires `RTDBServing*` |
| `verification/tla/AudienceWriterHandoff.tla` | **Move** to Bijection | CG §7 |
| `verification/multi/tla/RTDBJournalReplacement*.tla` | **Retire** | Replacement is LK G14 (LKT L5–L8) |
| Verus `replica_admission`, `recovered_writer_activation`, `native_acknowledgement`, `readback_identity` | **Merge** into one area `writer_fence` linked to `RTDB.Log.Fence` and `RTDB.Log.Writer`; keep every existing control | Same functions, one area |
| Verus `holder_handoff` (`multi/src/admin/holder_handoff.rs`) | **Retire** with rows 5 and 15 | Directory readback is routing |
| Verus `receiver_clock`, `guarded_append_sample` | **Retire or move** with the Timed Store (CG §7) | Outside this boundary's kernel |
| SMT `residence-clock-margin.smt2` | **Delete** (CG §7) | |

---

## 4. Rust shape

### 4.1 The verified kernel (pure, sans-IO)

| Function | File | Verus area | Lean link |
| --- | --- | --- | --- |
| `Fence::{admit, claim, highest, from_boundary}`, `classify_sequence`, `is_stale_term` | `replication/src/fence.rs` (from `admission_step.rs`) | `writer_fence` | `RTDB.Log.Fence.admit`, `.claim` |
| `acknowledges` | `replication/src/fence.rs` (from `readback_identity.rs`) | `writer_fence` | `RTDB.Log.Writer.acknowledges` |
| `may_open` | `replication/src/fence.rs` (from `recovery_promotion.rs`) | `writer_fence` | `RTDB.Log.Writer.mayOpen` |
| `writer_policy::next` | `db/src/multi/writer_policy.rs` **[Codex]** | `writer_policy` (new) | `RTDB.Log.Policy.next` |
| `change_step` | `server/src/multi/activation/change.rs` **[Codex]** | `activation_change` (new) | `RTDB.Multi.Activation.changeStep` |

### 4.2 The shell

- **Default driver** (`replication/src/driver.rs`): it already calls `TermFence::admit` for every delivered record and acknowledges through read-back. The only change is deleting row 13's branch.
- **Multi residence** (`db/src/multi.rs` `tick`): `view → writer_policy::next → { claim | append Lease | append Release | withdraw }`. Then `may_open` after `catch_up(end)`. No branch on epochs, leases or clocks remains outside `next`.
  Target: `tick` + `promote` + `renew` under 150 lines. Today they span `multi.rs:421-736` plus `cold_sql.rs` and `handoff.rs`.
- **Replay** (`db/src/replay.rs` `Committed::apply`): it calls `Fence::admit(Stamp { epoch, seq: None }, kind)`. `Fenced` or `Closed` returns `rtdb/journal-regressed` (K1).
- **Activation** (`server/src/multi/activation.rs` `change`): read, seal, `change_step`, append, with retries bounded by `ATTEMPTS` and `CONTENTION_BACKOFF` (`activation.rs:65`).

### 4.3 Verus laws

`verification/verus/writer_fence/laws.rs`:
- `stale_is_fenced_and_inert` (F2), `highest_is_max` (F1);
- `gap_voids_rest_of_epoch` (F5, kept from `replica_admission`);
- `release_closes_epoch` (F6);
- `claim_is_fresh` (F7);
- `ack_requires_own_epoch_apply_and_applied` (P-F2);
- `enqueued_does_not_acknowledge` (kept from `native_acknowledgement`);
- `open_requires_conferred_and_applied` (P-F3, kept from `recovered_writer_activation`).

Controls, each of which must fail:
- `ignore_sequence_gap` (existing);
- `admit_equal_lower` (`<` becomes `<=` in `is_stale_term`, which fences the current epoch);
- `admit_stale` (drop the stale branch);
- `release_not_closing`;
- `claim_no_increment`;
- `acknowledge_on_enqueue` (existing);
- `promote_after_unknown_frame`, `promote_with_unapplied_prefix` (existing).

`verification/verus/writer_policy/laws.rs`: P1–P6 as `ensures` on `next`.
Controls: `claim_at_highest`, `claim_inside_lease` (drop `+ drift`), `custody_waits_lease`, `renew_at_full_lease`, `ignore_higher_epoch`.
A policy control must **not** make any `writer_fence` or Lean W-law fail. That check is P7's executable negative: it shows that the policy is not load-bearing for safety.

`verification/verus/activation_change/laws.rs`: `append_only_at_sealed_head`, `fenced_rereads_above_current`, `none_is_done`.
Controls: `append_when_head_moved`, `epoch_hint_not_raised`.

### 4.4 Verus to Lean links

| Rust spec | Lean definition | Equivalence |
| --- | --- | --- |
| `Fence::admit` spec (`observed_highest`, `observed_position`) | `RTDB.Log.Fence.admit` | Extensional over `(highest, pos, closed, stamp, kind)`, with `i64` bounded by the overflow branch |
| `acknowledges` | `RTDB.Log.Writer.acknowledges` | Boolean equality |
| `may_open` | `RTDB.Log.Writer.mayOpen` | Boolean equality |
| `writer_policy::next` | `RTDB.Log.Policy.next` | Per-arm specs (`next_claims`, `next_renews`, `next_releases`) if the projector cannot emit enums |
| `change_step` | `RTDB.Multi.Activation.changeStep` | Per-arm |

The link uses CG §7's mechanism: a source projection in the pattern of `verification/lean/*.py`, plus a differential `#eval`.
The `#eval` runs 4,096 random `(Fence, Stamp, Kind)` sequences through Lean `admit` and Rust `Fence::admit` and requires identical verdicts and states (PRG W4 template).

---

## 5. Other evidence

**Native replays** (trace validation against Lean):
1. Default driver: `driver_trace_tests.rs` and the `replication` tests record `(node, stamp, kind, verdict, ack)`. Replay through Lean `eff` and check that every ack is in `eff`, W2 and W4.
2. Multi DST (`db/src/multi/tests/dst.rs`, **[Codex]**): record `(node, Action, seal result, end, applied, acked)`. Replay through `RTDB.Log.Writer` and K1, and check equality of `next` with Lean `Policy.next`.

**Differential tests** (crate-scoped):
- `cargo test --locked -p rtdb-replication fence_differential`: Rust `Fence::admit` against a reference fold implementing §3.1 over 4,096 seeded sequences.
- `cargo test --locked -p rtdb-db writer_policy`: table tests for P1–P6.

**Scenario tests** (crate-scoped; one per law):

| Test | Crate | Law |
| --- | --- | --- |
| Two nodes claim the same term; the loser never writes data | `rtdb-replication` | W1, W2 |
| Old leader's records land after the new claim and are fenced, never acknowledged | `rtdb-replication` | W4, W7 |
| A gap in a term voids the rest of the term; the pipelined successor of the gap is not acknowledged | `rtdb-replication` | F5, W6 |
| A skewed clock (+10 s) candidate claims early: one wasted seal, and no acknowledged write is lost | `rtdb-db` **[Codex]** | P7, W4 |
| Custody seal on a parked database, then activation: one seal round trip, no competing-seal wait (LKT T15) | `rtdb-db` **[Codex]** | P3, K3 |
| A staged restore idle for `2·quiet_ms` with `Lease` appends is not custody-fenced | `rtdb-db` **[Codex]** | P4, OD-F6 |
| A lossless move: the predecessor's append after `end` gets `Fenced` and its receipt is never returned | `rtdb-server` **[Codex]** | A4 |
| Two activation operators race; exactly one `h + 1` commits | `rtdb-server` **[Codex]** | A1, A2 |
| Release, then a late append at the same epoch: replay refuses it | `rtdb-db` | F6 |

**Negative controls (mutations that must fail a named law):**

| Mutation | Must fail |
| --- | --- |
| `admit` accepts `epoch < highest` | F2, W2, W4; Verus `stale_is_fenced_and_inert`; scenario 2 |
| `classify_sequence` drops the `Void` arm | F5, W6; Verus `ignore_sequence_gap`; scenario 3 |
| Acknowledge on enqueue | W3; Verus `acknowledge_on_enqueue` |
| `may_open` without `prefix_applied` | W4; Verus `promote_with_unapplied_prefix` |
| `claim` returns `highest` | F7, W1; Verus `claim_no_increment` |
| `Release` does not close | F6; Verus `release_not_closing`; scenario 9 |
| `change_step` appends when `sealed ≠ h` | A2; Verus `append_when_head_moved`; scenario 8 |
| Lossless move without `end` | A4; scenario 7 |
| Policy claims inside a live lease | P2 fails; **W1–W7 must still pass** (P7) |
| Policy renews at full lease (gap > `quiet_ms`) | V2 in TLC (a custody fence of a live writer becomes reachable) |
| Multi replay ignores `Fenced` on committed data | K1 (the replay must refuse); trace replay |

TLC (`RTDB.tla`, takeover section): two RTDB candidates with arbitrary clocks and an arbitrary policy, one LK repairer with custody tenure, crash and restart.
Invariants: `NoAckLost` (W4), `OneAuthorPerEpoch` (W2), `CustodyNoRecords` (K3).
Liveness: `<>Writer` under `WF` on the preferred node and the substrate (V1).
Control: drop `WF`, and `<>Writer` fails.

---

## 6. Implementation steps

Every gate includes: crate-scoped tests only (`cargo test --locked -p <crate> <filter>`); no Gradle; no workspace builds; format only changed files; for Lean, no `sorry` and `#print axioms` showing only `propext`, `Classical.choice` and `Quot.sound`.

| # | Step | Files owned | Codex lane? | Gate |
| --- | --- | --- | --- | --- |
| S0 | Owner decisions OD-F1…F9 | this draft | — | Owner records each choice |
| S1 | Lean fence and protocol | `verification/lean/RTDB/Log/{Fence,Writer,Kafka}.lean` (port from `multi/lean/FencedTermAdmission.lean`, `lean/ReadBack*.lean`, `lean/ReplicaPrefix.lean`) | No | F1–F7, W1–W7, K0 proved. Counter-`example`s for `admit_stale`, `claim_no_increment`, `ignore_gap`. P7 import check passes. |
| S2 | Shared Rust fence | `replication/src/fence.rs` (from `admission_step.rs`, `readback_identity.rs`, `recovery_promotion.rs`, `promotion.rs`); `replication/src/lib.rs` re-exports; `verification/verus/writer_fence/*`; delete `replica_admission`, `recovered_writer_activation`, `native_acknowledgement` areas after moving their controls | No | `writer_fence` green with `min_verified_functions` ≥ the sum of the three old areas; every control fails; `cargo test --locked -p rtdb-replication fence` passes |
| S3 | Delete the dead substrate-fence path | `storage/src/log/mod.rs` (`fences_writer_terms`, `holds_writer_grant`); `replication/src/{driver,logs,promotion}.rs`; test doubles in `replication/src/{tests,driver_trace_tests}.rs` | No | `git grep fences_writer_terms` is empty; `cargo test --locked -p rtdb-replication driver` passes |
| S4 | Lean Logkeeper refinement and activation | `verification/lean/RTDB/Log/Logkeeper.lean`, `RTDB/Multi/Activation.lean` | No (proofs only) | K1–K3, A1–A4 proved over `LKContract`; A5 proved under an explicit `ARate` hypothesis if OD-F3(a) |
| S5 | Multi replay on the shared fence | `db/src/replay.rs` (`Committed::apply` epoch and release checks); `format/src/journal.rs` (`Release` merge, row 10) | **Yes** (Multi replay, recovery) | `cargo test --locked -p rtdb-db replay` passes; a test that feeds a lower-epoch committed record gets `rtdb/journal-regressed` |
| S6 | Writer policy and one `promote` | `db/src/multi/writer_policy.rs` (new); `db/src/multi.rs` (`tick`, `promote`, `writer_attempt`, `seal_attempt`, `note_competing_seal`, `renew`, `begin_staged_restore`, `claim_handoff_fence`); `db/src/multi/{cold_sql,handoff,keeper_clock}.rs`; `verification/verus/writer_policy/*` | **Yes** | `writer_policy` green, and its controls fail without failing `writer_fence`; `cargo test --locked -p rtdb-db multi::writer_policy` and the custody-retake and staged-restore DST cases pass |
| S7 | Activation change step; permit scope | `server/src/multi/activation/change.rs` (new), `server/src/multi/activation.rs`, `activation/clock.rs`; `db/src/journal.rs` (`authorize_mutation`); `db/src/serving_authority.rs`; `verification/verus/activation_change/*` | **Yes** | Lossless-move test (A4) passes with permits disabled; with OD-F3(a), permits apply only to declared-loss operations; `cargo test --locked -p rtdb-server activation` filtered |
| S8 | Retirement as `end` | `db/src/multi/retirement*.rs`, `server/src/multi/activation/retirement*.rs`, `format/src/journal.rs` (remove `DeploymentRetirement`) | **Yes** | An append after retirement gets LK `Fenced`/`Ended`; `cargo test --locked -p rtdb-db retirement` |
| S9 | Revert ordered writer grants | RTDB `db/src/multi/ordered_writer.rs`, `db/src/{journal,replay,multi}.rs` hunks of `8db5bf9f38`, `journal-logkeeper/src/{lib,history}.rs`, `allium/rtdb-multi.allium`; Logkeeper `history/src/grant.rs`, `src/stream/writer/grants.rs`, keeper `Stabilize`/`Grant` handling | **Yes** (and the LK owner) | Only after OD-F1. `git grep OrderedWriterCut` is empty in both repositories; LKT T3–T10 own the LK side. |
| S10 | Hosted handoff fold | `rust/crates/multi/src/admin/holder_handoff.rs`, `server/src/multi/activation/writer_retirement.rs`, MW §4.12 text | **Yes** | After CG OD-18; one `Release { successor }` path; retire Verus `holder_handoff` |
| S11 | Kafka fail-closed config | `kafka/src/config.rs`, `kafka/README.adoc`; writer start in `replication/src/driver.rs` | No | OD-F5; a test that starts a leader on a topic with unclean election reports a definite refusal (`cargo test --locked -p rtdb-kafka config`) |
| S12 | TLC and retirements | `verification/tla/Kernel.tla` → `RTDB.tla` takeover section; delete `WriterClockLease*`, `PlacedServingAuthority*`, multi `RTDBServing*`, `RTDBJournalReplacement*`; move `AudienceWriterHandoff` | Partly (`verification/multi`) | `NoAckLost`, `OneAuthorPerEpoch`, `CustodyNoRecords`, `<>Writer` pass; the `no-WF` control fails |
| S13 | Links | `verification/lean/` projection scripts; `verification/verus/{writer_fence,writer_policy,activation_change}/laws.rs` headers naming Lean definitions | Partly | Projection compares equal; the 4,096-case `#eval` differential passes |
| S14 | Docs | MW §2.2 A7, §4.1, §4.2, §4.6, §4.10, §4.12; TOUR "Leader election and handover" (release, closed epochs); `allium/rtdb-multi.allium` | **Yes** for MW and allium | No text names a lease, grant, permit or clock as a safety precondition, except A5 |

Dependencies: S1 → S2 → S3. S1 → S4. S2 → S5 → S6 → S7 → S8. S9 waits for OD-F1, and S6 waits for S9 if (b) is chosen. S10 waits for CG OD-18. S12 after S6–S8. S13 after S2, S6, S7. S14 last.
S1–S4 and S11 are outside the Codex lane and can start now.

---

## 7. Owner decisions

**OD-F1. Ordered writer grants (post-pin) versus Logkeeper takeover tenures.** This is joint with the Logkeeper owner.
It changes `allium/rtdb-multi.allium` `OrderedApplicationWriterGrants`, Logkeeper `target-journal.md` "Managed writer grants", and RTDB `8db5bf9f38`.
- (a) Adopt grants. Two epoch spaces (a physical ballot and a logical generation), `Stabilize` and `Grant` links, and RTDB's lease moved into the journal chain as `Renew { expires }`. Repair never changes the logical writer.
- (b) LKT's converged design. One epoch space and a one-bit `Custody` tenure confined to links (K4). RTDB's lease stays an RTDB record. A custody fence costs a parked database one seal round trip (C2), and a live leaseholder is never fenced (C1).

**Recommend (b).**
Both give "repair never disturbs a live writer", and (b) does it with one bit instead of a second epoch space.
(a) contradicts LKT §2.1 ("The journal never decides who should write"; "Nothing moves from RTDB into Logkeeper") and CG OD-2, because it puts a consumer lease, with an `expires` clock value, into the journal's signed chain.
(a)'s other benefit, a timed original carrying its logical generation across recovery, serves only the Timed Store, which CG OD-11 moves to Bijection.
Cost of (b): revert `1a2597f3` … `60294046` in Logkeeper and `8db5bf9f38` in RTDB. **[Codex]**

**OD-F2. The fence is the only safety mechanism, in both modes and in activation.**
This extends CG OD-2 to default mode and the control stream, and changes MW §4.2's G2 row, W3 and the "Clock agreement" bullets.
- (a) Keep leases, permits, directory epochs and clock agreement as safety preconditions.
- (b) Prove W1–W7 for an unconstrained claim rule (P7). Every other mechanism is policy.

**Recommend (b).** A wrong directory, a skewed clock or a duel then costs a retry, never a split or a lost acknowledgement, and the proof shows it. **[Codex]**

**OD-F3. Superseded incarnations after declared loss** (CG G16.2; CG §1's rule that no G16 safety theorem uses a clock).
- (a) Keep an expiring serving permit **only** on declared-loss paths, **rate-only** (A-rate). Delete the quorum-clock `GrantExpiry`; a restarted coordinator waits a full `DRAIN_WINDOW`. Restate G16.2 as "never **acknowledges** after the successor is published", which is what the code does today.
- (b) Clock-free: confirm the control head on every commit. This adds a quorum round trip per commit and makes the control shard's availability part of write availability.
- (c) No bound: acknowledgements on the dead branch after declaration are reported as declared loss through tokens (CG G9, OD-9).

**Recommend (a).**
It is the strongest observable guarantee at no per-commit cost, and A-rate is strictly weaker than A-clock.
The exception is named and confined to one clause of one law (A5).
Lossless paths become clock-free (A4).
(c) lets a partitioned writer take acknowledged writes for an unbounded time, which critical infrastructure should not allow.
**[Codex]**

**OD-F4. Retirement is LK `end`.** This changes the `DeploymentRetirement` record and MW §4.12 disposal "seals the application journal at its authenticated retirement cut".
- (a) Keep the record and seal.
- (b) A final `Release { retire: true }`, then `end(stream, e)` (LK G8).

**Recommend (b).** The substrate then forbids later commits, rather than RTDB replay refusing them. **[Codex]**

**OD-F5. Default mode: one claim path, and fail closed on a weak log.**
- Delete `fences_writer_terms` and `holds_writer_grant` (no production implementor).
- Refuse to lead on a replica topic whose configuration violates A-log(default), such as unclean leader election or minimum ISR below the configured bound, instead of only reporting it (`kafka/README.adoc:21`).

**Recommend both.** The second turns a silent G3 violation into G9's declared, visible state.

**OD-F6. Staged restore appends `Lease`; Logkeeper drops OD-T5** (joint).
LKT OD-T5 rejected option (a) because "the staged-restore writer requires `head == Lsn(1)`". That premise is an RTDB choice (`multi.rs:661-674,718-722`), not a constraint.
- (a) LKT OD-T5(b): holder `Check` resets the keeper's `touched`.
- (b) RTDB replaces "head is 1" with "no `Data` after `Commissioned`" and renews by appending `Lease`.

**Recommend (b).**
The keeper rule loses a volatile, identity-matched activity path, LKT K3 disappears, and every writer renews the same way. **[Codex]**

**OD-F7. Hosted placement has no safety role** (CG OD-2 row 2, restated for MW §4.12).
The directory's holder epoch, membership lease and application writer grant become `preferred` hints.
One lease constant per database replaces `HOSTED_WRITER_LEASE_MICROS = 3 s`, `WRITER_LEASE_MICROS = 5 s` and the 2 s membership lease.
**Recommend yes.** **[Codex]**

**OD-F8. Fresh reads in default mode use a read barrier** (premise of CG G5.3 under CG OD-3(b)).
- (a) Leader-lease reads, which need A-clock.
- (b) ReadIndex: append a term-stamped `NoOp` and serve after reading it back `Apply`.

**Recommend (b).** It is clock-free and reuses P-F2.
I did not verify what default mode's `waiting_strict_source` (`driver.rs:497-582`) does for reads today; step 1 of the read boundary must confirm it.

**OD-F9. Parameters** (joint with LKT OD-T12).
RTDB builds each genesis with `quiet_ms ≥ max(QUIET_MIN_MS, 4 · lease)` and checks it at start (LKT O-R3).
The renewal gap stays `lease/2` (P4).
**Recommend yes.** It discharges LKT O-R2 by construction, with a factor-of-8 margin at a 2.5 s gap against a 20 s quiet period for a 5 s lease.

---

## 8. Repository facts found (conflicts and gaps)

- **Post-pin conflict in both repositories.** RTDB `8db5bf9f38` and Logkeeper `1a2597f3` … `60294046` add managed writer grants on the same day as LKT and CG, which neither saw. They contradict LKT §2.1 and CG OD-2 (OD-F1).
- **G16.2's wording is stronger than the code.** Permits gate acknowledgements, not commits: `authorize_mutation` before the append (`db/src/journal.rs:355-366`) and `permit.check()` after the commit, before the receipt (`multi.rs:1644`, `multi/pipeline.rs:1659`). Under declared loss a superseded incarnation can still *commit*; it cannot *acknowledge* (OD-F3).
- **G16 uses A-clock today.** `GrantExpiry::elapsed` compares keeper `lower_micros` with a deadline (`server/src/multi/activation/clock.rs`), against CG §1's rule (OD-F3(a) removes it).
- **MW §4.2's G2 row** cites "the RTDB lease and serving permit (W3)" as part of the fence, against CG OD-2.
- **MW §4.2 "Clock agreement"** gates `seal` on a keeper-majority attestation (`confirm_clock`, `multi.rs:534,610,661`), while the same section says system time does not depend on it.
- **MW §2.2 A7 and §4.10** still say the repairer "may fence a quiet live writer (D10)", while LKT restates D10 (OD-T1) and proves C1.
- **Dead default-mode path.** `fences_writer_terms` is `false` for every production `Log` in `rust/crates`, but the driver, a Verus area (`replica_admission` "Direct promotion needs an empty read and the writer grant") and a Lean model (`FencedTermAdmission.fenced_promotion`) maintain it.
- **CG §7 misfiles `FencedTermAdmission`** under "LK owns the law". Its reader half is the default-mode fence and must be ported.
- **LKT OD-T5's premise** ("(a) is not available") rests on an RTDB check that RTDB can change (OD-F6).
- **Five writer-opening paths in Multi** (`promote`, `claim_handoff_fence`, `try_activate_cold_sql`, `begin_staged_restore`, `recover_from_published` → `promote`), each with its own lease and epoch arithmetic.
- **Kafka weak durability is only reported** (`kafka/README.adoc:21`) while G3 assumes it (OD-F5).
- **Three lease constants**: hosted 3 s (`server/src/multi/activation.rs:60`), server 5 s (`server/src/multi.rs:64`), directory membership 2 s (MW §4.2), plus `MAX_GRANT_MICROS = 5 s` for permits (`activation/clock.rs`).

---

## 9. Codex-lane map

| Step | Touches | In the Codex lane? |
| --- | --- | --- |
| S1, S4, S12 (`verification/tla`), S13 (Lean side) | `verification/lean`, `verification/tla` | No |
| S2, S3, S11 | `replication`, `storage/src/log`, `kafka` | No |
| S5 | `db/src/replay.rs`, `format/src/journal.rs` | **Yes** (Multi replay and recovery); `format` is shared |
| S6 | `db/src/multi.rs`, `db/src/multi/**` | **Yes** |
| S7, S8 | `server/src/multi/activation/**`, `db/src/journal.rs`, `db/src/serving_authority.rs`, `db/src/multi/retirement*` | **Yes** |
| S9 | `db/src/multi/ordered_writer.rs`, `journal-logkeeper`, allium; Logkeeper repository | **Yes**, and the LK owner |
| S10 | `rust/crates/multi/src/admin/**`, `server/src/multi/activation/writer_retirement.rs` | **Yes** |
| S12 (`verification/multi/tla`), S14 (MW, allium) | Multi models and docs | **Yes** |

The Codex lane should not add any new writer-opening path, lease constant, permit use or grant type until OD-F1, OD-F2 and OD-F3 are decided.
S1–S4 and S11 give the lane a verified `Fence`, `acknowledges` and `may_open` to build on.
