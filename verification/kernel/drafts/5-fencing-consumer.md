# Boundary 5: writer sessions and activation fencing (joint with Logkeeper takeover), consumer lens

2026-12-02. RTDB snapshot: `79843c049f` (the pinned `origin/main`), read only through `git show`, `git ls-tree` and `git grep`.
Logkeeper inputs: `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/00-guarantees.md` (**LK G*n***) and `2-takeover.md` (**LT**, laws **LT·K*n***, **LT·L*n***, **LT·C*n***, decisions **LT·OD-T*n***), plus `1-authority.md` (**LA**) where cited.
Nothing was built or run. RTDB's converged guarantee list is `../00-guarantees.md` (**G1–G22**, **OD-*n***, table rows **row *n***, **DEC-*n***).
Short names for RTDB sources follow that file (**MW** = `dev/doc/rtdb-multi-writer-driven.md`, **TOUR** = `dev/doc/high-level-tour.adoc`, **LPL** = `allium/log-processor-lifecycle.allium`, **RM** = `rust/crates/db/src/multi.rs`).

**Drift notice.** While this draft was written, `origin/main` moved to `4c85434948`, seven commits past the pin.
Three of them are in this boundary: `8db5bf9f38` "use ordered writer grants for managed journal streams" (new `rust/crates/db/src/multi/ordered_writer.rs`, `allium/rtdb-multi.allium` invariant `OrderedApplicationWriterGrants`), `79cf0b7105` and `4c85434948`.
They bump the Logkeeper pin from `521ad12d` to `3d0509120e`, whose commits `1a2597f3` ("separate recovery ballots from ordered writer grants") … `3d050912` add a `LinkKind::Grant` (`history/src/chain.rs:40`) carrying `WriterGrant { generation, holder, expires, release }` (`history/src/grant.rs`).
LT was written at `521ad12d` and does not know about them. This draft designs against the pin, and section 2.7 and WF-OD-4 decide between the two designs.

---

## 0. Summary

### 0.1 The design in one paragraph

No client, operator or auditor observes a *writer*. They observe one history (G1), acknowledgements that survive (G3), decisions taken against the committed predecessor (G2), definite or unknown outcomes (G13), and a name that denotes one incarnation (G16).
So the kernel of this boundary is not "one writer"; it is **one effective tenure at a time over one ordered log, and every acknowledgement covered by every later tenure's starting cut**.
Both modes already have that shape. A **tenure** is a `(tag, proposal)` pair: a Kafka term in default mode, a Logkeeper epoch in Multi.
A pure fold `admit` decides which raw log entries are effective; a substrate-specific `claim` returns a **cover** cut that bounds every earlier tenure's effect; a writer acknowledges only what its own tenure made effective, and serves only after applying through its cover.
Default mode enforces this on consume-back (a term claim in the replica log; LPL "the term stamp plus the consume-back check is the whole fence"), Multi on append (Logkeeper `seal`, LK G2).
Everything else that today looks like fencing is **advice about who should try**: RTDB `Lease` records and their drift arithmetic, clock agreement, competing-seal waits, the directory holder epoch, rendezvous, the 2 s and 3 s grants.
None of it is needed for safety, and the in-stream `Lease` costs a log write every `lease/2` on an idle database.
I replace it with the keeper-side **quiet guard** that LT already introduces for the repairer, extended to Writer seals, so "is the holder alive" is decided atomically by keepers with no clock comparison across processes.
Exactly **one** clock-dependent safety mechanism survives, and it is not where the converged list put it: the activation **serving permit** is the only thing that stops a still-alive predecessor from acknowledging after an operator declares its quorum lost (G9 + G16.2). Converged row 2 / OD-2 file it under liveness; WF-OD-1 corrects that and narrows it to a rate-bounded elapsed clock.
Decision ownership is therefore: placement (rendezvous, directory, or nobody in default mode) **decides who should try**; the substrate fence **decides who may write**; the activation control stream **decides which incarnation a name denotes**; Logkeeper **never** decides who writes and only enforces the fence and the guard.

### 0.2 The starting hypotheses, tested

| # | Hypothesis | Verdict | Evidence |
| --- | --- | --- | --- |
| H1 | RTDB in-stream `Lease`/`WriterRelease` records decide who may write | **Refuted for `Lease`; kept for `WriterRelease`.** `Lease` is liveness only, and costly. | Safety in MW is "Only an epoch sealed by this process's `Writer` appends or trims, and Logkeeper enforces it" (W1, MW §4.2). Fresh reads confirm on a quorum, not a lease (MW §4.5). Renewal appends `Lease { until }` whenever `upper + lease/2 ≥ until` (RM:460, :714-736), so an idle writer appends every 1.5 s hosted (`HOSTED_WRITER_LEASE_MICROS = 3_000_000`, `server/src/multi/activation.rs:60`). `WriterRelease` gives a planned handoff an exact cut (RM:1700; `claim_handoff_fence` RM:582). |
| H2 | The activation control stream (MW §4.6) fences incarnations | **Confirmed, with a gap.** Seal-plus-conditional-append serializes name bindings clock-free (A1'–A3'). It fences the *predecessor stream* only when that stream is reachable (lossless move: seal or `End`). After a declared loss nothing but the serving permit stops the predecessor. | MW §4.6 "Change"; `ServingPermit::bounded(requested_at, HOLDER_WINDOW, …)` (`server/src/multi/activation.rs:1065`); `HOLDER_WINDOW`/`DRAIN_WINDOW` with a 1,000 ppm rate margin (`server/src/multi/activation/clock.rs:10-20`); every `seal` and mutation passes `authorize_mutation` (`db/src/journal.rs:355-366`). |
| H3 | Hosted placement (directory holder epoch) fences writers | **Refuted.** It is a preference. The code already says so. | `db/src/placement.rs:36-39`: "The journal (seal and lease records) still decides who actually writes: an assignment only picks the candidate". `DirectoryAssignment` returns only `preferred` (`multi/src/application.rs:505-513`). MW §4.12's "holder epoch fences routes and attachments" describes routing, not history. |
| H4 | Logkeeper seals (epochs) and its repairer are the fence | **Confirmed for seals; the repairer must never decide writers** (LT §2.1). With LT·K4 (custody confined to links) a repair fence is invisible to clients if RTDB re-appends transparently (W6). | LK G2; LT §2.1, §3.5 C2. |
| H5 | Default mode's single-writer story is a separate mechanism | **Refuted: same kernel, different substrate.** The term fence is a pure admission fold already verified in Verus (`replication/src/admission_step.rs`, area `replica_admission`). Two defects: unsequenced terms (G2 hole) and a dead grant-gated promotion path. | TOUR 118-132; LPL 40-44, 161-163; `storage/src/log/mod.rs:395-400` (`fences_writer_terms` defaults to `false` and no production `Log` overrides it). |

### 0.3 Repository findings (at `79843c049f` unless marked)

| # | Finding | Evidence | Consumer harm |
| --- | --- | --- | --- |
| F1 | **Idle lease renewal is a periodic log write.** | RM:460 renews at half-lease; RM:727 appends `Record::Lease`. | G20.3 ("no periodic log writes for idleness") is false for any held Multi database; each idle day is ~57,600 records, which also drives `JOURNAL_CHECKPOINT_RECORDS = 131_072` checkpoint pressure (RM:144). |
| F2 | **Clock agreement gates the seal.** A candidate calls `confirm_clock` before choosing an epoch (RM:534, :610, :661) and before each renewal (RM:716). | MW §4.2 "A candidate needs a majority to attest before it picks an epoch and seals". | A keeper-clock outage blocks takeover (G14.2) although no safety law needs it (00-guarantees A-clock rule). |
| F3 | **Competing-seal wait after any `Fenced`.** | `note_competing_seal` (RM:705-712) records a full lease; `writer_attempt` refuses until it lapses (RM:681-683); seeded from `state().epoch` (RM:535). LT F7. | Every repair fence costs one full lease of write unavailability (LT F7). |
| F4 | **Acks are gated on the local wall clock** (`authority()`: `upper() < lease.until`, RM:1924-1940, :1975). | RM:1960-1993. | No safety role (the seal fences); a forward clock jump withdraws a healthy writer (spurious G14 outage). |
| F5 | **The serving permit has real safety content but is documented as part of "G2 = fence plus lease plus permit"** (MW §4.2 table, W3). | `db/src/journal.rs:355-366`; MW §4.6 "Recovery publication requires … recorded exclusion of the old serving assignment". | Converged OD-2 would delete it as liveness, reopening split-brain-by-name after a mistaken loss declaration (section 1.3). |
| F6 | **Activation grant expiry has two clocks.** Elapsed local clocks with a rate margin, plus an optional quorum-time path (`GrantExpiry::after_closure`/`elapsed` over `QuorumClock`, `activation/clock.rs`), behind `RTDB_ACTIVATION_WRITE_GRANT_EXPIRY` (MW §4.6). | as cited | A-clock enters a safety path for a restart-latency optimization. |
| F7 | **Five writer-handoff paths.** `claim_handoff_fence` (RM:582-627), `begin_staged_restore` (RM:649-674), cold SQL's own lease and `WriterRelease` (`db/src/multi/cold_sql.rs:299`, `:572`), `HoldingRelease` (`db/src/multi/handoff.rs`), plus MW §4.12's four hosted protocols and Store `ClaimWriter`/`FenceWriter`/`HandoffWriter`. | as cited | Each restates "release, seal the next epoch, check the cut"; only one is needed (W5). |
| F8 | **Default mode: unsequenced terms skip the gap check.** | LPL 161-163 ("A claim written by a node predating positions carries none, and the term it wins is unsequenced: nothing in it is checked"); `TermPosition::Unsequenced` admits every same-term record (`admission_step.rs`). | A record lost mid-term with later same-term records landing lets followers apply records resolved against a state that never committed: a G2 violation (section 3.2, T3). |
| F9 | **Default mode: the grant-gated promotion path is dead.** `may_promote` requires `holds_grant` (`replication/src/recovery_promotion.rs:6-13`); `lead_after_empty_read` branches on `fences_writer_terms()` (`driver.rs:1137-1160`). Only test logs return `true` (`driver_trace_tests.rs:21`, `tests.rs:4674`). Lean `verification/multi/lean/FencedTermAdmission.lean` models it. | as cited | Dead safety-looking code that the logfold draft (its F-8) reads as "a lease is a safety conjunct of promotion". |
| F10 | **Fenced and unknown look alike to clients.** `mutation_failed` withdraws the writer on both `Fenced` (definite: never committed, LK G2.5) and `Unavailable` (prefix may have committed, LK G3) (RM:1750-1760); the writer-refusal surface is one `Unavailable` code `rtdb/no-writer` (RM:2020). I found no client code that separates them on this path. | as cited | A client cannot tell "safe to resend" from "must look up status" (G13.1 under-delivered). |
| F11 | **Default mode keeps an idle leader visible by heartbeats** (`with_heartbeat(idle_heartbeat …)`, `driver.rs:1246`; LPL `LiveLeadershipIsVisibleOnTheLog`). | as cited | Acceptable: default mode is not hosted (G20 does not apply). Recorded as the Kafka instance's liveness evidence. |
| D1 | **(post-pin) Ordered writer grants** in both repos: a second counter (`generation`) beside the Logkeeper ballot, `expires` wall-clock micros in chain links, renewals as `LinkKind::Grant` links. | RTDB `8db5bf9f38`; Logkeeper `history/src/grant.rs`, `history/src/chain.rs:37-40,373-376` at `3d0509120e`. | Links are never discarded (LK G6), so periodic renewals grow the authority chain without bound; LT's "never add a journal lease" (LT §2.4) is contradicted (WF-OD-4). |

---

## 1. Consumers, delivered guarantees, assumptions, ownership

### 1.1 What each consumer observes across a writer change

| Consumer | Acts | Observes and relies on | G-ids |
| --- | --- | --- | --- |
| SQL/pgwire/Flight client | commits during failover, planned moves, repairs | an acknowledged commit is never lost; an in-flight commit ends **definitely refused** (safe to resend) or **unknown** (look up status); a repair is invisible; reads keep their cut; tokens keep working | G1, G3, G5.2, G10, G13, G17 |
| Client by name after a recovery | reconnects to `name` | after the successor is published, no write to the old incarnation is ever acknowledged again, and the loss is exactly what was declared | G9.3, G16.1–2 |
| Recovery operator | restarts, drains, moves, declares loss | readiness is honest; a planned handoff loses nothing and starts exactly at the released cut; a loss declaration cannot be undermined by a zombie writer | G8.4, G9, G16, G14.2 |
| Platform operator (hosted) | parks idle databases, rebalances | idle databases cost no log writes; misplacement or directory lag costs retries, never history | G17, G20.3 |
| Auditor | walks history | which tenure wrote each position; that no lower tenure wrote after a higher one began; that a repair epoch wrote no records (LT·K4) | G1, G18 |
| Bijection | funded calls, Store writers | conditional commits decided against the committed predecessor; its own Store writer generations are application data, fenced by G2 | G2, G21 |

### 1.2 Guarantees nobody relies on (delete or demote)

1. **"At most one writer" as a product guarantee** (R-G2): clients test G1/G3/G16 (converged OD-1). It becomes law W1, stated over the history.
2. **Writer identity, lease durations, holder epochs** as contract: status fields for operators (WF-OD-13), no law.
3. **Writer clock agreement as a takeover precondition** (MW §4.2): accuracy of G1.4 only (WF-OD-5).
4. **`WriterClockLease` "StartIndependent"** (`verification/tla/WriterClockLease.tla`: the successor's start time does not depend on hidden predecessor commits): no consumer and no G-id; it exists because takeover waits on clocks. With no clock wait it is vacuous. Retire.
5. **Quorum-time grant expiry** (F6): restart-latency optimization; WF-OD-6.
6. **Lease-based reads**: none exist (MW §4.5 confirms on a quorum); WF-OD-12 keeps it so.

### 1.3 Needs the 22 guarantees under-specify (proposed clauses)

- **U1. Takeover outcomes are typed** (G13.1 refinement, F10). An append refused with `Fenced` returns `rtdb/writer-changed`, a definite refusal (SQLSTATE class 40001, retry-safe without a key); a lost or `Unavailable` append returns `rtdb/outcome-unknown` (SQLSTATE 08007 `transaction_resolution_unknown`), resolved by G10. An interactive transaction whose backend lost the writer role before `COMMIT` reaches the journal ends with `rtdb/writer-changed`. WF-OD-9.
- **U2. A loss declaration closes the loss set** (G9.3 + G16.2). Today G9 promises that acknowledgements above the declared cut `s` "report unknown", but says nothing about a predecessor that is still alive (asymmetric partition, an operator mistake). Without a fence it keeps acknowledging into a dead incarnation indefinitely, and clients by name see two histories. Proposed clause **G16.5**: "Every acknowledgement issued by a predecessor incarnation names a commit made before its successor's publication; the declared loss set is closed at publication." Law P1 delivers it under a rate bound (section 3.4). WF-OD-1.
- **U3. Repairs are invisible to clients** (G17 "moves visible only as latency"). Today a repairer seal surfaces as `Fenced` plus a full-lease wait (F3). With LT·K4 the writer can re-append the same resolved batch (law W6).
- **U4. Idle cost** (G20.3) must hold for held databases too (F1).
- **U5. The takeover bound decomposes** into named parameters: `q_W` (takeover quiet), seal time, catch-up; no drift term (WF-OD-14).

### 1.4 Guarantees this boundary delivers

| G | Part owned here | Laws |
| --- | --- | --- |
| **G1.1–1.3** | one effective tenure at a time; displaced and voided entries never effective; tags never reused; regression stops service | T1–T5, W1 |
| **G1.4** | system time strictly increases across tenure changes; the first stamp of a tenure is computed after catch-up | W4 |
| **G2** | each effective batch was resolved against exactly the effective predecessor, across tenure changes | T3, W3 |
| **G3** (takeover half) | every acknowledgement lies at or below every later tenure's cover | Port-1, W2 |
| **G8.4** | writable only after claim confirmed and cover applied | W8 |
| **G9** (fence half), **G16.2**, new **G16.5** | lossless successors fence the predecessor clock-free; declared successors close the loss set at publication | A4, P1–P3 |
| **G13** (U1) | `Fenced` is a definite refusal; custody fences are transparent | W6, W7 |
| **G14.2**, **G17** (liveness) | a preferred candidate takes over within `q_W` plus seal plus catch-up; a live holder is never displaced by a guarded claim | L1–L4 |
| **G16.1** | one binding per control position, serialized clock-free | A1–A3 |
| **G20.3** | no periodic log write for a held idle database | structural (no `Lease`), D5 |

Consumed: LK G1–G3, G5, G8, LA G2.6 (own re-seal) and G2.8 (seal exactness), LT·K1–K8; Kafka's `DurableTotalOrder` contract (LPL `contract DurableTotalOrder`).

### 1.5 Assumptions

| ID | Statement | Used by |
| --- | --- | --- |
| A-node, A-log(mode) | as in 00-guarantees §1; Kafka instance additionally LPL `OneOrderSeenByEveryReader`, `DeliveryFollowsPositionOrder`, `AcceptedRecordsAreNeverWithdrawn` | all safety |
| **A-mono** | each process has a monotonic local clock; a restart resets volatile timers to "now" (LT §1.2) | guard laws (inherited LT·K1–K3), used here only for liveness |
| **A-rate(ρ)** | every holder's permit clock advances at a rate in `[1−ρ, 1+ρ]` of real time **including suspended intervals**; the declarer's clock never runs faster than `1+ρ` | **P1 only** |
| A-sync(Δ, ρ) | after GST, bounded delay and rate | L1–L5 |

**Proof rule of this boundary.** T*, W*, A1–A4 use no clock at all. P1–P3 use A-rate and nothing else, and they are needed only beyond `F(mode)` (a declared loss). Within the fault model, no safety statement of this boundary depends on time.
**Engineering note for A-rate.** Rust's `std::time::Instant` is documented as `CLOCK_MONOTONIC` on Linux, which does not advance during system suspend. A holder's permit clock must use a boot-time clock (`CLOCK_BOOTTIME`); the declarer may use either. Negative control `permit-clock-stops` (section 5.3).

### 1.6 Ownership: who decides, who enforces

| Question | Decides (owner) | Enforces | Safety-relevant? |
| --- | --- | --- | --- |
| What the database's history is | the substrate's order plus `admit` (engine kernel) | every reader's `admit` fold | yes |
| Who **may** append now | the substrate fence: a Logkeeper ballot (Multi), the earliest conferring term claim (default) | Logkeeper keepers on append (LK G2); every reader on consume-back (default) | yes |
| Who **should** try to write | placement policy, outside the kernel: nobody in default mode (any `may_lead` node, TOUR), rendezvous in server Multi (`db/src/placement.rs`), directory holder in hosted Multi (`DirectoryAssignment`) | nobody: advice only | **no** (W9) |
| Whether the current holder is gone | Multi: keepers, atomically with the promise (quiet guard, LT·K1 extended, WF-OD-3); default: an empty poll plus randomized read length (LPL `ConcurrentClaimantsConverge`) | the keeper refuses with `Active`; default: a losing claim is discarded by `admit` | no |
| A planned handoff | the outgoing holder (`WriterRelease` at a cut) | successor checks `cover = cut` (W5) | yes (exactness) |
| Which incarnation a name denotes | activation control stream (operator, hosted control plane) | seal-plus-conditional-append on the control stream (A1–A3); predecessor `End`/seal for lossless moves (A4); permit plus drain for declared loss (P1) | yes |
| When a keeper is replaced | Logkeeper (live writer, or repairer in a Custody tenure) | keepers (LT·K4, K8) | no for RTDB (LT·K0) |
| Whether system time is accurate | the writer's health check against LK G12 `stamp` | the writer withdraws | accuracy only |

**Rule.** *Decide anywhere, enforce in exactly two places*: the per-stream substrate fence and the per-name activation fence. Every other decider may be wrong, stale or adversarial without breaking any safety law (W9).

---

## 2. The minimal kernel

### 2.1 Abstract objects

```text
Tag        := u64                              -- Kafka term | Logkeeper epoch
Tenure     := { tag: Tag, proposal: u128 }     -- Multi: LK ballot (epoch, proposal); default: (term, node nonce)
Entry      := { tag: Tag, seq: Option<u64>, kind: Claim | Data(Batch) | Release | Retire }
Substrate  := Ordered     -- Kafka: anyone may append; fence on consume-back
            | Fenced      -- Logkeeper: only the newest sealed ballot may append
L          := raw log, a sequence of Entry by position     -- Kafka replica topic | LK C(s) records
H          := effective(L) = the entries whose admit verdict is Effective    -- G1's H_d
Cover      := Pos         -- the cut a claim guarantees covers every earlier tenure's effect
```

In Multi, `seq` is the LK position: LK G3 (`at = head + 1`) makes it contiguous by construction, and RTDB's envelope carries the tag (MW §4.1 "Its plaintext envelope carries the writer epoch").
In default mode, `seq` is `TermSequence` (claim = 0, then 1, 2, …), as LPL lines 43-44 already specify.

### 2.2 State

```text
Tenancy  := { highest: Tag, next: Expecting(u64) | Voided, released: Option<Tag>, retired: bool }
Session  := Follower
          | Claiming   { tenure, guard: Guard, expect: Option<Cut> }
          | CatchingUp { tenure, cover: Pos, applied: Pos }
          | Writing    { tenure, cover: Pos, head: Pos, last_stamp: Time }
          | Withdrawn  { reason: WriterChanged | Unknown | Retired | Regressed }
Permit   := { binding: (Name, Incarnation), from_local: BootInstant, window: Duration }  -- Multi activation only
```

`Unsequenced` is deleted from `TermPosition` (WF-OD-7). Nothing in `Session` carries a lease end, a drift or a competing-seal deadline.

### 2.3 Primitives (exact signatures)

**Port: the fenced log, two instances** (`rtdb-tenure::port`, trait; I/O lives in the instances):

```rust
pub enum Guard { None, Quiet { ms: u64 } }
pub enum ClaimRefusal { Fenced { current: Tag, tenure: TenureKind }, Active { quiet_ms: u64 } }
pub enum TenureKind { Writer, Custody }                    // LT §2.3

#[async_trait]
pub trait FencedLog {
    /// Multi: LK `seal(stream, epoch)` with guard (WF-OD-3). Default: append Claim{tag, seq: 0}
    /// and read back; returns its position − 1 iff the claim conferred (LPL PositionDecidesTheClaim).
    async fn claim(&self, tag: Tag, guard: Guard) -> Result<Cover, ClaimOutcome>;
    /// Multi: LK `append(stream, epoch, at, records)`. Default: enqueue with (tag, seq), then
    /// Ok only after reading the entry back as Effective at its own tag (LPL ExactlyOneConfirmedLeader).
    async fn append(&self, tenure: Tenure, at: Seq, batch: Vec<Bytes>) -> AppendOutcome;
    /// Holder confirmation. Multi: LK `head(Linearizable)` with own ballot (LK G5) / `Check{epoch}`
    /// (LT OD-T5). Default: read the tip and admit; Ok iff no higher tag observed.
    async fn confirm(&self, tenure: Tenure) -> Result<Pos, ClaimRefusal>;
    /// Multi only: LK `End { size }` under the caller's ballot (LK G8).
    async fn end(&self, tenure: Tenure, size: Pos) -> Result<(), AppendRefusal>;
}
pub enum ClaimOutcome { Refused(ClaimRefusal), Unknown }
pub enum AppendOutcome { Ok(Pos), Fenced { current: Tag, tenure: TenureKind }, Conflict, Unknown }
```

**Pure kernel** (`rust/crates/tenure`, new sans-IO crate `rtdb-tenure`; no tokio, no clock reads):

```rust
/// One step of the effective-history fold (moved from replication/src/admission_step.rs, Unsequenced removed).
pub fn admit(sub: Substrate, t: &Tenancy, e: &EntryHead) -> (Tenancy, Verdict);
pub enum Verdict { Effective, Displaced, Duplicate, Voided, Fault(FaultCode) }
// Fenced substrate: Displaced | Duplicate | Voided  ==> Fault(JournalRegressed | OutOfOrder).

/// Whether a claim entry at this point confers (default) — `admit` verdict Effective with tag > previous.
pub fn confers(t: &Tenancy, claim_tag: Tag) -> bool;

/// The writer session as a state machine. Pure: inputs are observations, outputs are requests.
pub fn step(s: &Session, input: SessionInput) -> (Session, Vec<SessionAction>);
pub enum SessionInput {
    Plan(TakeoverPlan),
    Claimed(Result<Cover, ClaimOutcome>),
    Applied(Pos),
    Appended { at: Seq, outcome: AppendOutcome, resolved_against: Pos },
    Released { cut: Cut },
}
pub enum SessionAction {
    Claim { tag: Tag, guard: Guard }, ReadThrough(Pos), Stamp { floor: Time }, Serve { cover: Pos },
    Ack { pos: Pos }, Refuse { code: RefusalCode }, Reappend { at: Seq }, Withdraw,
}

/// May this append outcome be acknowledged to the client? (W2, W7)
pub fn ack_allowed(s: &Session, at: Seq, outcome: &AppendOutcome) -> AckDecision;  // Ack | Refuse(WriterChanged) | Unknown

/// First system time of a tenure (W4): strictly above the stamp at the cover.
pub fn first_stamp(cover_stamp: Time, observed: Time, tick: Time) -> Option<Time>; // max(observed, cover_stamp + tick)

/// Planned handoff check (W5).
pub fn handoff_ok(expect: &Cut, cover: Pos) -> bool;                     // cover == expect.through
```

**Policy, outside the kernel** (`rtdb-tenure::policy`, pure, liveness only):

```rust
pub struct TakeoverObs {
    pub preferred: bool,                    // WriterAssignment::preferred == self (or may_lead in default mode)
    pub view_tag: Tag,                      // LK View.epoch / highest term read (LT OD-T11.2)
    pub view_tenure: TenureKind,            // LK View.tenure (LT OD-T4)
    pub released: Option<Cut>,              // a WriterRelease of view_tag
    pub was_holder: bool,                   // this process held view_tag's predecessor
    pub fenced_by: Option<(Tag, TenureKind)>,
}
pub enum TakeoverPlan { Stay, Claim { tag: Tag, guard: Guard, expect: Option<Cut> } }
pub fn plan(obs: &TakeoverObs, q_w_ms: u64) -> TakeoverPlan;
```

`plan` in order: not preferred → `Stay`; `released = Some(c)` → `Claim { view_tag+1, None, Some(c) }`; `view_tenure = Custody ∧ was_holder` → `Claim { view_tag+1, None, None }`; otherwise → `Claim { view_tag+1, Quiet{q_w_ms}, None }`.
Default mode instantiates `plan` as today's `should_start_claim` after an empty read (`replication/src/promotion.rs`); its guard is the substrate's empty poll, not a keeper rule.

**Activation** (`rtdb-tenure::activation`, pure; the control stream uses the *same* port):

```rust
/// One control-stream change: claim (unguarded), require cover == observed head, append next at head+1.
pub fn change_ok(observed_head: Pos, cover: Pos) -> bool;                         // A1
pub fn bind(state: &Bindings, record: &ActivationRecord) -> Result<Bindings, Fault>; // A2, A3 fold

/// Serving permit (Multi; P1). Times are the holder's boot-time clock.
pub fn permit_valid(p: &Permit, now: BootInstant) -> bool;                           // now < from + window
/// Declarer side: may the successor be published? `closure_seen` is the local time the closure ack arrived.
pub fn drain_elapsed(closure_seen: Instant, now: Instant, window: Duration, rho_ppm: u32) -> bool;
// requires (now − closure_seen) ≥ window·(1+ρ)/(1−ρ)
```

Permit acquisition reads the control stream with `head(Acknowledged)` (LK G5): closure is an acknowledged append, so any read *requested* after the closure ack sees it, and the mode does not block on a crashed operator. The permit's `from` is the **request** time (as `ServingPermit::bounded(requested_at, …)` already does).
`permit_valid` is checked **after** the journal's `Ok` and **before** the acknowledgement is sent, and at read admission.
Renewal is lazy: an idle holder holds no permit and renews on the next request (G20.3).

### 2.4 The one takeover sequence (both modes)

1. `plan(obs)` returns `Claim { tag, guard, expect }` (advice).
2. `claim(tag, guard)` → `cover` (default: the claim's position − 1; Multi: the sealed head). A refusal returns the session to `Follower`; `Active` means "the holder is alive", so wait.
3. If `expect = Some(cut)`, require `handoff_ok(cut, cover)`, else withdraw (`rtdb/handoff-fenced`, as RM:582-627 does today).
4. Read through `cover` and apply (catch-up). Readiness stays `replaying(applied, cover)`.
5. `first_stamp(t(cover), now, tick)`; optionally check clock accuracy (WF-OD-5); then `Serve { cover }`.
6. Every resolved batch is appended at the next `seq`; `ack_allowed` decides ack, definite refusal or unknown.
7. On `Fenced { tenure: Custody }` with unchanged cover (Multi): `claim(view_tag+1, None)` and `Reappend` the same resolved batches (W6). On `Fenced { tenure: Writer }`: withdraw and refuse in-flight work with `rtdb/writer-changed`.
8. Planned release: drain, append `WriterRelease` (no `lease_until`), withdraw. Retirement: `DeploymentRetirement` then LK `End`.

### 2.5 Deleted, merged, moved

| # | Item | Where | Verdict | Reason |
| --- | --- | --- | --- | --- |
| 1 | `Record::Lease { until }`, renewal, `Writer.lease.until`, `observed_lapse`, `observed_deadline`, `before`, `upper`/`lower`, `lease_end`, `MultiOptions.lease_micros/drift_micros`, `rtdb/invalid-writer-lease` | RM:133-136, :460, :523-575, :714-736, :1924-1993; `db/src/replay.rs` `Lease` arm; `format/src/journal/wire.rs` tag | **Delete** (WF-OD-2). **[Codex]** | Liveness only (H1); F1, F4. Replaced by the keeper quiet guard. |
| 2 | `competing_seal`, `note_competing_seal`, `candidate`/`last_allocated` waits | RM:229, :676-712, :1753 | **Delete** | F3; LT·K2 separates guarded grants by `q_W`, so duels cannot be faster than the guard. **[Codex]** |
| 3 | `WriterRelease { lease_until }`, `HoldingRelease { hold, lease_until }`, `DeploymentRetirement { lease_until }` | MW §4.1; `db/src/replay.rs:1123-1150` | **Merge**: `WriterRelease {}` and `DeploymentRetirement {}`; the hold of `HoldingRelease` becomes an ordinary `Hold` (reclamation boundary) | The lease field only re-checked the deleted lease. **[Codex]** |
| 4 | `confirm_clock`, `confirm_clock_to_renew`, `keeper_clock` as a seal precondition; MW §4.2 "Clock agreement" bullets 1–2 | RM:534, :610, :661, :716; `db/src/multi/keeper_clock.rs` | **Move** to a post-catch-up accuracy check (WF-OD-5) | G1.4 accuracy only; F2. **[Codex]** |
| 5 | `GrantExpiry` quorum-time path, `RTDB_ACTIVATION_WRITE_GRANT_EXPIRY` | `server/src/multi/activation/clock.rs`; MW §4.6 | **Delete** (WF-OD-6) | F6. **[Codex]** |
| 6 | `ServingPermit` / `authorize_mutation` | `db/src/journal.rs:337-366`; `server/src/multi/activation.rs:1065` | **Keep, re-scoped** as P1's mechanism: boot-time clock, checked after `Ok` and before ack, lazy renewal via `head(Acknowledged)`; removed from `seal` (a seal acknowledges nothing) | WF-OD-1. **[Codex]** |
| 7 | `claim_handoff_fence`, `begin_staged_restore`, cold SQL lease, four hosted handoffs, Store `ClaimWriter`/`FenceWriter`/`HandoffWriter` | F7 | **Fold** into `plan`/`step` with `expect: Some(cut)`; staged restore = `Claim` + confirmations (LT OD-T5); Store writer generations **move** to the Store adapter as conditional rows (G2; converged OD-18) | WF-OD-10. **[Codex]** except `flight-sql` Store files |
| 8 | Directory holder epoch "fences routes and attachments", 2 s membership lease, 3 s application writer grant | MW §4.12, §4.2 Failures | **Restate** as `preferred` inputs | H3; WF-OD-11. **[Codex]** (`server/src/multi`, `multi/src`), `directory` crate: coordinate |
| 9 | `fences_writer_terms`, `holds_writer_grant`, grant branch of `lead_after_empty_read`, `may_promote.holds_grant`, `initial_term_sequence(fenced)`, `writer_activation(fenced)` | `storage/src/log/mod.rs:395-400`; `replication/src/{driver.rs:1137-1160, recovery_promotion.rs, promotion.rs}` | **Delete** (WF-OD-8) | F9; Multi does not run through the replication driver. |
| 10 | `TermPosition::Unsequenced` | `replication/src/admission_step.rs` | **Delete** (WF-OD-7) | F8 |
| 11 | `TermFence::admit`, `classify_sequence`, `is_stale_term` | `replication/src/admission_step.rs` | **Move** to `rtdb-tenure::admit`; `db/src/journal/replay_order.rs::admits_entry` epoch half and `replay.rs:1058-1066` released/retired checks become `admit` with `Substrate::Fenced` | One fold for G1.2 in both modes |
| 12 | `Stream::seal(epoch)` | `db/src/journal.rs:359-362` | **Change** to `claim(tag, guard)` via the port | WF-OD-3. **[Codex]** |
| 13 | MW §4.2 table rows "G2 = fence + lease + permit", §4.10 "A repair that fences the writer leads to a normal takeover" | MW | **Restate**: G2 by the fence; repairs transparent (W6) | docs |
| 14 | LK ordered writer grants (post-pin D1) | see drift notice | **Do not adopt**; revert or park (WF-OD-4) | section 2.7 |

Nothing moves from RTDB into Logkeeper except the *request* for a guarded Writer seal (WF-OD-3), which is one conjunct in LT's existing `guard_admits`.

### 2.6 Why the guard, not leases (consumer argument)

A takeover policy must answer "is the holder alive?" without letting a wrong answer cost anything but a retry.
A lease answers it with synchronized clocks and periodic log writes: F1 (idle writes), F2 (clock outage blocks failover), F3 (full-lease wait after any fence), F4 (clock jump withdraws a healthy writer).
The quiet guard answers it at the keeper, **atomically with the promise** (LT §0.1), using only the keeper's own monotonic clock: a guarded claim is granted only by keepers that saw no activity for `q_W`, and by quorum intersection some keeper of every commit quorum the holder used is in the promise quorum (LT·K1 proof).
A live holder therefore cannot be displaced by a guarded claim while it acts every `g` with `(g + Δ)(1 + ρ) < q_W` (LT·L4); two guarded takeovers are at least `q_W` apart (LT·K2); an idle holder writes nothing, and if a misdirected candidate takes over, the holder's next append gets a definite `Fenced` and the client a retry-safe refusal.
Safety does not depend on any of this (W9).

### 2.7 Joint position with Logkeeper `2-takeover.md`

| LT item | Position | Note |
| --- | --- | --- |
| §2.1 "the journal never decides who should write"; no writer-replacement timeout (LK G13) | **Align** | This draft's ownership table is the RTDB half of LT §2.1. |
| LT·K0 (guards only refuse, so G1–G9 are clock-free) | **Align**, and rely on it for W9 | |
| Custody tenure confined to links (LT·K4), exposed (OD-T4) | **Align**; RTDB uses it for W6 (transparent repair) | Stronger than LT·C2 ("re-take at once"): the client sees nothing. |
| OD-T5 holder confirmations count as activity | **Align**; staged restore and idle-but-busy holders use `confirm` | |
| OD-T3 "writers may seal only Writer; only repairers use the guard" | **Extend** (WF-OD-3): a Writer seal may carry `Guard::Quiet { ms ≥ takeover_floor }`; `guard_admits(identical, guard, idle_ms) = identical ∨ guard = None ∨ idle_ms ≥ guard.ms`; Custody forces `guard = Quiet { genesis.quiet_ms }` | Same keeper rule, one more input; LT·K1/K2 proofs unchanged with `quiet_ms` replaced by the request's floor-checked value. |
| O-R1 "a candidate seals only after the lease lapses or is released" | **Restate**: "a candidate's Writer seal is guarded unless it names a release or re-takes after a Custody fence of its own tenure" | `plan` (section 2.3). |
| O-R2 (leaseholder activity gap) | **Becomes optional**: a holder that wants never to be fenced confirms at gap `g`; an idle holder accepts at most one transparent custody fence per move | G20.3 over G14 latency, by choice. |
| O-R3, OD-T2 `quiet_ms` in genesis | **Align, plus** `takeover_floor_ms` in the genesis (WF-OD-3) | |
| OD-T11.1 skip competing-seal wait on Custody | **Superseded**: no competing-seal wait exists | |
| OD-T11.2 seed from `View.epoch` | **Align** (`plan` uses `view_tag`) | |
| Post-pin ordered grants (D1) | **Challenge** (WF-OD-4) | (1) `expires` puts wall-clock micros into chain state, against LK G1–G9's clock-free statement and LT §2.4 "Never add" a journal lease; (2) renewals are links, and LK G6 never discards links, so a held stream's authority chain grows forever and third-party verification (G18) walks it; (3) a second counter (`generation`) beside the ballot duplicates what one Custody bit (LT·K4) already gives: "repair does not change the logical writer"; (4) "RTDB waits for the recorded predecessor deadline before admitting the successor" (`OrderedApplicationWriterGrants`) reintroduces the clock wait F2/F3 remove. |

---

## 3. Core laws (ready to become Lean theorems)

### 3.1 Notation

`L : List Entry`; `eff L : List (Pos × Entry)` is the effective subsequence; `H = (eff L).map snd`.
`tagOf i` is the tag of `H[i]`. `acks w` is the set of H-indices acknowledged by tenure `w`.
`Claimed w c` means `claim` by tenure `w` returned cover `c` (an H-index).
`res(i)` is the H-index the writer of `H[i]` resolved it after (its speculative predecessor).

### 3.2 Tenure fold (pure; no assumption beyond A-det)

- **T1 `eff_prefix_mono`.** `eff (L.take k)` is a prefix of `eff (L.take (k+1))`. Every node computes the same `H`, and its served prefix only grows (G1.1).
- **T2 `eff_tags_mono`.** Along `H`, tags are non-decreasing.
- **T3 `tenure_contiguous_gapfree`.** For each tag `w`, the effective entries of `w` form one contiguous block of `H`, and their `seq` values are exactly `0, 1, …, k` (default) or consecutive positions (Multi). **With `Unsequenced` (control `unsequenced-allowed`) this law fails**: a lost `seq = j` with `seq = j+1` landing makes `j+1` effective after a predecessor it was resolved against that is not in `H`.
- **T4 `displaced_never_effective`.** An entry whose tag is below the highest tag effective before it is `Displaced`; an entry after a `Voided` point of its tenure is not effective; a `Duplicate` (seq below expected) is not effective.
- **T5 `claim_confers_iff`.** A claim entry of tag `w` at raw position `q` is effective iff every effective entry before `q` has tag `< w` (LPL `PositionDecidesTheClaim`). Two claims at one tag: only the first can confer.
- **T6 `fenced_substrate_no_displacement`.** For `Substrate::Fenced`, under LK G1–G2, `admit` never returns `Displaced`, `Duplicate` or `Voided` on `C(s)`'s records; hence each is a `Fault` (`rtdb/journal-regressed`, today RM `regressed`). Proved as a refinement lemma in `RTDB.Log.Logkeeper` from LK G2.2–G2.3.

### 3.3 Port obligations and the writer session (A-node, A-log(mode))

- **Port-1 `cover_bounds_earlier`.** `Claimed w c` ⇒ (a) every `i ∈ acks v` with `v < w` satisfies `i ≤ c`; (b) no entry of tag `< w` is at an H-index `> c`. Kafka: from T4, T5 and the ack rule (ack only on read-back at own tag with no higher tag ahead, LPL 178-182). Logkeeper: LK G2.1–G2.2.
- **Port-2 `definite_fence`.** `append` returning `Fenced` ⇒ the batch is never effective. Kafka: by T4 the entry is `Displaced` forever. Logkeeper: LK G2.5.
- **Port-3 `tags_unique`.** No two tenures with the same tag both have effective entries. Kafka: T5; Logkeeper: LK G2.4 (same-epoch restart fenced) plus LA G2.6.
- **Port-4 `seal_exact`.** Logkeeper only: if no lower ballot issued past `S`, `claim` returns `records(S)` (LA G2.8).
- **W1 `one_effective_tenure`.** For tags `v < w`: every `i ∈ acks v` is below every effective index of `w`. (The observable form of "at most one writer".)
- **W2 `acks_survive_takeover` (G3).** `i ∈ acks v`, `Claimed w c`, `v < w` ⇒ `i ≤ c`, and when `w` reports `Serve { cover = c }` its state is `Fold(H[..c])`, which contains `H[i]`.
- **W3 `resolve_basis` (G2).** For every effective data entry at index `i`: `res(i) = i − 1`. Proof: T3 (contiguity within a tenure), step 4 (a tenure's first batch is resolved after applying through its cover, and the cover is the index right before its first effective entry by Port-1(b)), and the `seq`/`at` condition (a batch is effective only if its predecessor in the same tenure is). Control: `serve-before-catchup`.
- **W4 `stamp_strict_across_tenures` (G1.4).** The first stamp of tenure `w` exceeds the stamp of `H[c]` where `c` is its cover; within a tenure stamps strictly increase. No clock hypothesis. Control: `stamp-from-clock-only`.
- **W5 `handoff_exact`.** If `expect = Some(cut)` and the session serves, then `cover = cut.through`; with Port-4, a release at `cut` followed by no lower-ballot issue makes the check pass (no false refusals on a clean handoff).
- **W6 `custody_transparent` (Multi, LT·K4).** If `append` returns `Fenced { tenure: Custody }` and the new claim's cover equals the old head, then re-appending the same resolved batch at the same `at` under the new tenure preserves W3, and the client observes no refusal. Control: `reappend-after-writer-fence` (re-append after a **Writer** fence) breaks W3.
- **W7 `refusals_are_typed`.** `ack_allowed` returns `Ack` only for `AppendOutcome::Ok` with the session `Writing` at the appended tenure; `Refuse(WriterChanged)` only for `Fenced` (definite by Port-2); `Unknown` otherwise.
- **W8 `ready_honest` (G8.4).** `Serve { cover = c }` is emitted only after `Claimed w c` and `Applied(c)`.
- **W9 `policy_irrelevant_to_safety`.** T1–T6, Port-1–4 and W1–W8 hold for **every** sequence of `plan` outputs, including adversarial ones (two nodes both preferred, a stale directory, `Guard::None` everywhere). The theorems quantify over the policy; no hypothesis mentions placement, leases, guards or clocks.

### 3.4 Activation and incarnation fence

- **A1 `one_change_per_position`.** Each effective control record at `h + 1` was appended by a change whose claim returned cover `h` (MW A1').
- **A2 `change_serializable`.** The record at `h + 1` equals `f(state(h))` for the change's `f` (MW A2'): an instance of W3 on the control stream.
- **A3 `name_resolves_once` (G16.1).** For every control position and name, `bind` yields at most one active incarnation.
- **A4 `lossless_successor_fenced` (G16.2, clock-free).** If a successor is published lossless at source cut `s`, then the predecessor stream has an `End { size = s }` (LK G8) or a claim by the activation tenure with cover `s` that precedes publication, and nothing of a lower tenure is effective on the predecessor after `s` (Port-1).
- **P1 `declared_successor_closes_loss` (G16.5; A-rate(ρ) only).** Hypotheses: closure committed and acknowledged at real time `t_c`; every holder's permit starts at its control-read **request** time `r ≤` (the time its read linearized) and expires after `W` local; `permit_valid` is checked after the journal's `Ok` and before the ack; the declarer publishes only after `drain_elapsed` (local `D ≥ W(1+ρ)/(1−ρ)` since it observed the closure ack). Conclusion: every predecessor acknowledgement names a commit made at real time `< t_pub`; every predecessor read admitted by name was admitted before `t_pub`. Proof sketch: a permit read requested after `t_c` sees the closure (LK G5 Acknowledged) and is refused, so every valid permit has `r < t_c`; it expires by real time `r + W/(1−ρ) < t_c + W/(1−ρ) ≤ t_c + D/(1+ρ) ≤ t_pub`; the `Ok` preceded the check.
- **P2 `restart_never_extends`.** A holder restart drops its permit (volatile); a declarer restart restarts `drain_elapsed` from a fresh observation of the committed closure. Hence P1 holds across crashes. Control: `persist-permit`.
- **P3 `permit_unneeded_within_model`.** Within `F(mode)`, A4 alone gives G16.2: P1 adds nothing for lossless successors. (This is the formal reason P1 is the *only* clock-dependent safety law, and only for G9.)

### 3.5 Liveness (A-sync(Δ, ρ), a responsive majority; bounded-response form `∀ t ≥ GST, Pre t → ∃ t' ≤ t + B, Post t'`)

- **L1 `preferred_takes_over` (G14.2).** If the holder's last activity is at `t₀` and some candidate is continuously preferred from `t₁`, it reaches `Serve` by `max(t₀ + q_W/(1−ρ), t₁) + T_claim + T_catchup`. (LT·L2 for `T_claim`.)
- **L2 `live_holder_not_displaced`.** A holder acting every `g` with `(g + Δ)(1 + ρ) < q_W` is never fenced by a guarded claim (instance of LT·L4 with the request's guard).
- **L3 `planned_handoff_bound`.** Release at `t₀`: the named successor serves by `t₀ + T_read + T_claim + T_catchup` with no `Active` refusal and W5.
- **L4 `bounded_fences_under_disagreement`.** With `k` nodes simultaneously preferred, at most one guarded claim succeeds per `q_W` (LT·K2), so fences are at most `1 + horizon/q_W`.
- **L5 `default_converges`** (Kafka): not a Lean theorem. LPL `ConcurrentClaimantsConverge` is probabilistic (randomized read lengths); it is checked by TLC with fairness on a bounded scenario (section 5.2). Stated honestly as a qualification parameter (converged OD-21).

### 3.6 Lean module structure (inside the converged `RTDB` package, 00-guarantees §7)

| Module | Contents | Laws |
| --- | --- | --- |
| `RTDB/Log/Tenure.lean` | `Tag`, `Entry`, `Tenancy`, `Verdict`, `admit`, `eff`, `confers` | T1–T5 |
| `RTDB/Log/Port.lean` | `structure FencedLog` with `claim`, `append`, `confirm`, `end` as relations and obligations Port-1–Port-4 | interface |
| `RTDB/Log/Kafka.lean` | instance from `DurableTotalOrder` axioms (LPL) plus `Tenure` | Port-1–3 proved |
| `RTDB/Log/Logkeeper.lean` | instance from LK G2.1–G2.5, LA G2.6, G2.8, LT·K4 as hypotheses (imports `Logkeeper.Takeover.Tenure` once LK's package is consumable) | Port-1–4, T6 |
| `RTDB/Writer/Session.lean` | `Session`, `step`, `ack_allowed`, `first_stamp`, `handoff_ok` | W1–W8 |
| `RTDB/Writer/Policy.lean` | `TakeoverObs`, `plan` | D1–D5 below; W9 as a theorem over all policies |
| `RTDB/Multi/Activation.lean` | `Bindings`, `bind`, `change_ok` | A1–A4 |
| `RTDB/Multi/Permit.lean` | timed runs, rate-bounded local clocks, `permit_valid`, `drain_elapsed` | P1–P3 |
| `RTDB/Liveness/Takeover.lean` | bounded response over `Session` and the guard | L1–L4 |

Policy laws (pure, `simp`/`omega`): **D1** `plan` never returns a tag `≤ view_tag`; **D2** `Guard::None` only with a release, or a Custody fence of one's own tenure; **D3** not preferred ⇒ `Stay`; **D4** `expect = Some` iff `released = Some`; **D5** no input yields a periodic action (G20.3: `plan` is event-driven, so a held idle database produces no `Claim` and no append).

### 3.7 Existing models: keep, port, retire

| Model | Verdict |
| --- | --- |
| Verus `replica_admission` (`TermFence::admit`, `classify_sequence`, `is_stale_term`; laws RTDB-TX-01..03) | **Keep, rename `tenure`, re-link** to `RTDB.Log.Tenure.admit`; drop `promote_without_grant` and the grant law (F9) |
| Verus `recovered_writer_activation` | **Merge** into `writer_session` (W8) |
| Verus `holder_handoff` ("exact successor epoch returned by the authenticated activation request") | **Fold** into `writer_session` W5 |
| Lean `verification/multi/lean/FencedTermAdmission.lean` | **Port** the admission half to `RTDB.Log.Tenure`; **discard** `may_promote`/`holdsGrant` and `fenced_promotion` (F9) |
| TLA `verification/tla/Kernel.tla` (global `term`, `DurableAppend` requires `pending.epoch = term`, mutation `stale_term`) | **Keep** as the seed of `RTDB.tla` (DEC-15); add two claimants, the consume-back variant (Kafka) and the fenced variant (LK), and the `Takeover` scenario |
| TLA `WriterClockLease` (+ controls, witness) | **Retire** (section 1.2 item 4) |
| TLA `LeaseAdmission` | **Retire** with read leases (converged row 11; not this boundary) |
| TLA `AudienceWriterHandoff` | **Move** to Bijection (converged §7) |
| multi TLA `RTDBServingFailure`, Lean `ServingFailure.lean`, Verus `member_probe` | **Move** to the hosted gateway layer (routing liveness, G17); not kernel |
| multi TLA `RTDBReplayPermit`, Lean `ReplayPermit.lean` | **Retire** with the replay broker (converged row 4) |
| multi TLA `RTDBPlacedOpen`, `RTDBJournalReplacement`, `RTDBRecoveryIdentity` | **Restate** as A3/A4 properties in `RTDB.Multi.Activation`, then retire |
| Verus `guarded_append_sample` (staging sample cutoff) | Not this boundary (Timed Store, converged row 5); listed because its name suggests fencing |
| Allium `log-processor-lifecycle.allium` | **Keep** as narrative; restate `ATermIsSequencedIffItsClaimIs` (WF-OD-7) and the grant-holder exemption in `LiveLeadershipIsVisibleOnTheLog` |
| Allium `rtdb-multi.allium` `WriterClockAgreesWithKeepers` (pin) and `OrderedApplicationWriterGrants` (post-pin) | **Restate** per WF-OD-5 and WF-OD-4 |

---

## 4. Rust shape

### 4.1 Verified kernel versus shell

| Function | File | Verus area |
| --- | --- | --- |
| `admit`, `confers` (moved from `replication/src/admission_step.rs`) | `rust/crates/tenure/src/admit.rs` | `tenure` |
| `step`, `ack_allowed`, `first_stamp`, `handoff_ok` | `rust/crates/tenure/src/session.rs` | `writer_session` (new) |
| `plan` | `rust/crates/tenure/src/policy.rs` | `takeover_policy` (new) |
| `change_ok`, `bind` (decision half only) | `rust/crates/tenure/src/activation.rs` | `activation_change` (new) |
| `permit_valid`, `drain_elapsed` | `rust/crates/tenure/src/permit.rs` | `serving_permit` (new) |
| Kafka port: `claim` = enqueue claim + read-back; `append` = enqueue + read-back confirmation | `rust/crates/replication/src/{driver.rs, appender.rs}` (shell) | trace validation |
| Logkeeper port: `claim` = LK `seal(stream, epoch, guard)`; `append`; `confirm`; `end` | `rust/crates/db/src/journal.rs` (`Stream`), `rust/crates/journal-logkeeper` (shell) **[Codex]** | trace validation |
| Session shell: feed observations to `step`, execute actions | `rust/crates/db/src/multi.rs` (`tick`, `promote`, `transact_serial`) **[Codex]**; `replication/src/driver.rs` (promotion) | none (shell) |

The shell branches on no tag, cover, deadline or guard: it executes `SessionAction`s. Target: `MultiDatabase`'s writer-role code (today `tick` through `renew`, RM:421-736, ~315 lines plus `mutation_failed`) shrinks to an executor of `step`.
`rtdb-tenure` depends only on `rtdb-types`; both `rtdb-replication` and `rtdb-db` depend on it, which is how "both modes, one implementation" (G1) becomes literal.

### 4.2 Verus laws

`verification/verus/tenure/laws.rs` (renamed area): RTDB-TX-01..03 kept; new `admit_tags_monotone`, `admit_contiguous_seq`, `fenced_substrate_stale_is_fault`, `claim_confers_iff_no_higher_before`.
Controls: `stale-applies`, `gap-applies`, `unsequenced-allowed` (re-adding `Unsequenced` must fail `admit_contiguous_seq`), `void-resumes`, `fenced-displaced-skipped` (Multi skips instead of faulting).

`writer_session/laws.rs`: `ack_only_ok_at_own_tenure`, `fenced_is_writer_changed`, `unavailable_is_unknown`, `serve_after_applied_cover`, `first_stamp_strict`, `handoff_requires_exact_cut`, `custody_reappend_requires_same_cover`, `writer_fence_never_reappends`.
Controls: `ack-before-readback`, `serve-before-catchup`, `stamp-from-clock-only`, `handoff-ignore-cut`, `reappend-after-writer-fence`, `unknown-as-refusal`.

`takeover_policy/laws.rs`: D1–D5 as `ensures` on `plan`. Controls: `same-tag-claim` (D1), `unguarded-default` (D2; **must still pass every safety law**, and must fail L2 in TLC), `nonpreferred-claims` (D3).

`activation_change/laws.rs`: `change_requires_unchanged_head`, `bind_one_active`. Control: `append-without-head-check`.

`serving_permit/laws.rs`: `permit_expires_within_window`, `drain_covers_rate_margin` (`D·(1−ρ) ≥ W·(1+ρ)` in integer ppm arithmetic), `permit_starts_at_request`. Controls: `permit-from-response-time`, `drain-no-rate-margin`, `rate-ppm-overflow`.

### 4.3 Verus-to-Lean links (`verification/link`, following LT §4.3)

| Rust spec | Lean definition |
| --- | --- |
| `tenure::admit` | `RTDB.Log.Tenure.admit` |
| `tenure::confers` | `RTDB.Log.Tenure.confers` |
| `session::step` (split per arm if the translator cannot emit enums whole: `step_claimed`, `step_appended`, `step_applied`) | `RTDB.Writer.Session.step` |
| `session::ack_allowed` | `RTDB.Writer.Session.ackAllowed` |
| `session::first_stamp` | `RTDB.Writer.Session.firstStamp` |
| `session::handoff_ok` | `RTDB.Writer.Session.handoffOk` |
| `policy::plan` | `RTDB.Writer.Policy.plan` |
| `activation::change_ok` | `RTDB.Multi.Activation.changeOk` |
| `permit::permit_valid`, `permit::drain_elapsed` | `RTDB.Multi.Permit.permitValid`, `.drainElapsed` |
| LK `keeper/rules.rs::guard_admits` (extended) | LK `Takeover.Tenure.GuardAdmits` (LT §4.3), referenced by `RTDB.Log.Logkeeper` |

Each link has one control per side. `Verdict`, `Session`, `TakeoverPlan`, `AppendOutcome` are enum-valued specs; they need the same projections LT §4.3 asks for (`mappings.py`, `Bridge.lean`).

---

## 5. Other evidence

### 5.1 Native replays (both modes)

- **Kafka.** Record, per replica-log entry, `(position, term, term_sequence, kind, verdict)` from the replication crate's existing trace tests (`replication/src/driver_trace_tests.rs`) and from conformance runs; replay in Lean with `#eval` over `RTDB.Log.Tenure.admit` and require identical verdicts and identical `eff`.
- **Logkeeper.** Record RTDB envelopes `(lsn, epoch, kind)` plus LK seal/append outcomes from Multi DST (`db` feature `dst`); replay through `admit` with `Substrate::Fenced` and require zero `Fault` verdicts on a correct run.
- **Sessions.** Record `(SessionInput, SessionAction)` pairs in both shells and require equality with Lean `step` (the `(Observation, Decision)` replay pattern of LT §5).

### 5.2 Differential and scenario tests

Differential: Rust `admit`, `step`, `plan` against Lean `#eval` over 4,096 generated cases each (PRG W4's comparison as template).

DST scenarios (each is one test; Multi in `rtdb-db` with `--features dst`, Kafka in `rtdb-replication`):
1. **Holder crash**: a preferred candidate serves within L1's bound; zero acknowledged loss.
2. **Paused zombie** (both modes): the holder pauses mid-pipeline; a successor takes over; on resume every in-flight append is `Fenced`/`Displaced` and every client receives `rtdb/writer-changed` or `rtdb/outcome-unknown`; no acknowledged index is missing from the successor (W1, W2).
3. **Planned handoff**: release, successor serves at exactly the released cut (W5); a write slipped in after release makes the successor refuse.
4. **Idle custody fence** (Multi): an idle holder, a lost member, a repair; the next client write succeeds with no client-visible refusal (W6).
5. **Split preference**: two nodes preferred for 10·`q_W`; at most 11 successful claims (L4); history is one sequence (W1).
6. **Declared loss with a live predecessor** (asymmetric partition): the predecessor keeps a quorum but loses the operator; after publication no predecessor ack names a commit made after `t_pub` (P1).
7. **Suspended holder**: the holder's permit clock stops during suspend; with `CLOCK_MONOTONIC` the scenario must **violate** P1 (documented counter-run), with a boot-time clock it passes.
8. **Kafka idle leader**: heartbeats keep followers from claiming; dropping heartbeats yields one claim within the configured read length (LPL).
9. **Kafka mid-term loss**: drop one record of a term while later records of that term land: all later records are `Voided`, never applied, never acknowledged (T3).
10. **Idle cost**: a held Multi database idle for 1 h appends zero records (G20.3, D5).

TLC: rewrite `Kernel.tla` into `RTDB.tla` with a `Takeover` scenario: two claimants, guard on/off, Kafka and fenced variants; invariants `OneEffectiveTenure`, `AcksCovered`, `ResolveBasis`; liveness `<>Serving` under `WF` on keeper steps (the first fairness property in RTDB's composed model).

### 5.3 Negative controls (each must fail the named law)

| Control | Mutation | Must fail |
| --- | --- | --- |
| `unsequenced-allowed` | restore `TermPosition::Unsequenced` | T3, scenario 9 |
| `stale-applies` | `is_stale_term` returns `false` | T4, W1, scenario 2 |
| `gap-applies` | `classify_sequence` applies `received > expected` | T3, W3 |
| `fenced-displaced-skipped` | Multi `admit` skips a lower epoch instead of faulting | T6 |
| `ack-before-readback` | Kafka port acks at enqueue | Port-1, W2, scenario 2 |
| `serve-before-catchup` | `Serve` before `Applied(cover)` | W3, W8 |
| `stamp-from-clock-only` | `first_stamp` ignores the cover stamp | W4 |
| `handoff-ignore-cut` | `handoff_ok` returns `true` | W5, scenario 3 |
| `reappend-after-writer-fence` | re-append on `Fenced { Writer }` | W3, W7 |
| `unknown-as-refusal` | `Unavailable` mapped to `writer-changed` | W7 (and G10 status test) |
| `append-without-head-check` | activation appends without `change_ok` | A1, A2 |
| `permit-from-response-time` | permit starts at read response | P1, scenario 6 |
| `permit-check-before-ok` | permit checked before the journal `Ok` | P1 |
| `drain-no-rate-margin` | `D = W` | P1 |
| `persist-permit` | permit survives restart | P2 |
| `permit-clock-stops` | holder clock stops during suspend | P1, scenario 7 |
| `unguarded-default` | `plan` always `Guard::None` | **passes** W1–W9 (proves W9); **fails** L2 and TLC `<>Serving` stability |
| `periodic-renewal` | re-add a timed `Lease` append | D5, scenario 10 |

---

## 6. Implementation steps

Rules for every gate: no Gradle; crate-scoped `cargo test --locked -p <crate> <filter>` only; no workspace `cargo fmt` (format changed files only); Lean `#print axioms` standard only (`propext`, `Classical.choice`, `Quot.sound`), no `sorry`; every new Verus area meets `min_verified_functions` and every listed control fails.
**[Codex]** marks steps inside the Codex lane `codex/funded-recovery-hosted-integration` (`server/src/multi/**`, `db/src/multi/**` and the Multi module root `db/src/multi.rs`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement). They are proposals for that lane, sequenced after its current work, not edits for this one.
**[LK]** marks steps in the Logkeeper repository (separate owner; LT §6 numbering).

| # | Step | Files owned | Gate | Lane |
| --- | --- | --- | --- | --- |
| F0 | Spec text and owner decisions | this draft → converged boundary file; `dev/doc/rtdb-multi-writer-driven.md` §4.1, §4.2, §4.6 (permits, grant expiry), §4.10, §4.12, §5 rows R-G2/R-G7; `allium/log-processor-lifecycle.allium`; `allium/rtdb-multi.allium` (`WriterClockAgreesWithKeepers`; post-pin `OrderedApplicationWriterGrants`) | Owner rules on WF-OD-1…14. No doc says a lease, directory epoch or clock agreement fences writes; G16.5 text added to 00-guarantees. | docs (describe Codex code: coordinate) |
| F1 | Lean tenure and ports | `verification/lean/RTDB/Log/{Tenure,Port,Kafka,Logkeeper}.lean` | T1–T6, Port-1–4 proved; counter-`example`s for `unsequenced-allowed`, `stale-applies`, `ack-before-readback` | — |
| F2 | Lean session and policy | `verification/lean/RTDB/Writer/{Session,Policy}.lean` | W1–W9, D1–D5 proved; W9 stated with the policy universally quantified | — |
| F3 | `rtdb-tenure` crate, `admit` moved | `rust/crates/tenure/**` (new), `rust/Cargo.toml` members; `replication/src/{admission_step.rs, admission.rs}` become re-exports then are deleted; `verification/verus/replica_admission` → `verification/verus/tenure` | `cargo test --locked -p rtdb-tenure`; `cargo test --locked -p rtdb-replication admission`; Verus `tenure` green, controls fail | — |
| F4 | Default mode: delete `Unsequenced` and the grant path | `replication/src/{driver.rs, promotion.rs, recovery_promotion.rs}`, `storage/src/log/mod.rs` (`fences_writer_terms`, `holds_writer_grant`), `replication/src/{tests.rs, driver_trace_tests.rs}`; retire `verification/multi/lean/FencedTermAdmission.lean` (ported in F1) | `cargo test --locked -p rtdb-replication promotion`; new tests for scenario 9 and "a live unsequenced term is superseded by a sequenced claim at startup"; `cargo test --locked -p rtdb-storage log` | — (`replication`/`storage` are outside the lane) |
| F5 | Session and policy in Rust | `rust/crates/tenure/src/{session,policy,activation,permit}.rs`; Verus `writer_session`, `takeover_policy`, `activation_change`, `serving_permit` | `cargo test --locked -p rtdb-tenure`; four areas green, controls fail | — |
| F6 | Links | `verification/link/**` entries of section 4.3 | link runner green; one control per side fails | — |
| F7 | Kafka shell adopts `step` | `replication/src/driver.rs` (promotion, ack path), `replication/src/appender.rs` | `cargo test --locked -p rtdb-replication driver`; session replay equals Lean on recorded traces (5.1) | — |
| F8 | LK guarded Writer seal, tenure exposure | LK `src/stream/{wire.rs, keeper/rules.rs, writer/*}`, `contract/src/lib.rs` (`seal(stream, epoch, guard)`, `Fenced { current, tenure }`, `View.tenure`), genesis `takeover_floor_ms`; Verus `stream_keeper` laws `writer_guard_admits_only_quiet`, `unguarded_writer_seal_is_today_rule` | LT T3/T4/T10 gates plus the two new laws and their controls | **[LK]** (extends LT T3, T4, T10) |
| F9 | Multi port: guarded claim, typed outcomes | `db/src/journal.rs` (`Stream::claim`, `authorize_mutation` off `seal`), `rust/crates/journal-logkeeper` (guard, tenure plumb), new error codes `rtdb/writer-changed`, `rtdb/outcome-unknown` in `rtdb-types` | `cargo test --locked -p rtdb-db journal`; unit test: `Fenced` → `writer-changed`, `Unavailable` → `outcome-unknown` | **[Codex]** (`journal-logkeeper`, Multi `Stream`) |
| F10 | Multi session adopts `step`; delete `Lease` | `db/src/multi.rs` (tick/promote/renew/claim_handoff_fence/begin_staged_restore/mutation_failed/authority), `db/src/multi/{handoff.rs, cold_sql.rs, keeper_clock.rs, retirement.rs}`, `db/src/replay.rs` (`Lease`, `WriterRelease`, `HoldingRelease`, `DeploymentRetirement` arms → `admit`), `format/src/journal/wire.rs` (retire `Lease` tag, `lease_until` fields) | `cargo test --locked -p rtdb-db --features dst multi::tests` filtered to scenarios 1–5, 10; session replay equals Lean | **[Codex]** (`format` and `db/src/replay.rs` are outside the lane's globs but only Multi uses these records: coordinate) |
| F11 | Activation permits and drains | `server/src/multi/activation.rs` (`ServingPermit` boot-time clock, check-after-`Ok`, lazy renewal, `head(Acknowledged)`), `server/src/multi/activation/clock.rs` (delete `GrantExpiry` quorum path, `RTDB_ACTIVATION_WRITE_GRANT_EXPIRY`), recovery publication uses `drain_elapsed` | `cargo test --locked -p rtdb-server multi::activation`; scenario 6 and 7 tests; Verus `serving_permit` linked | **[Codex]** |
| F12 | Hosted handoffs fold; placement is advice | `server/src/multi/**` (four handoff commands → `release` + `Claim { expect }`), `multi/src/application.rs` (`DirectoryAssignment` unchanged; constants), `server/src/multi.rs` (`WRITER_LEASE_MICROS` → `q_W`), `rust/crates/directory/src/lib.rs` (doc only); Store writer generations → Store adapter rows (with converged OD-18) | `cargo test --locked -p rtdb-server multi::` handoff filters; `cargo test --locked -p rtdb-multi` placement filters; DST scenario 3 | **[Codex]**; `directory` and `flight-sql` coordinate |
| F13 | Lean activation, permit, liveness | `verification/lean/RTDB/Multi/{Activation,Permit}.lean`, `verification/lean/RTDB/Liveness/Takeover.lean` | A1–A4, P1–P3, L1–L4 proved; counter-`example` runs for `permit-clock-stops`, `drain-no-rate-margin` | — |
| F14 | TLC | `verification/tla/RTDB.tla` (from `Kernel.tla`), `Takeover` cfgs | invariants pass; each TLC control fails its property; `<>Serving` under `WF` | — |
| F15 | Retire models | files in section 3.7 marked retire/move | `verification/README.adoc` and `PROGRAMME.md` rows updated; nothing references a deleted file | — |
| F16 | Resolve the post-pin ordered grants | RTDB `db/src/multi/ordered_writer.rs` and its `multi.rs`/`replay.rs`/`journal.rs` hooks; Logkeeper `history/src/grant.rs`, `LinkKind::Grant`, `src/stream/writer/grants.rs` | per WF-OD-4: under (a), no `LinkKind::Grant` in either repo and DST scenario 4 passes with tenures instead | **[Codex]** + **[LK]**; blocked on WF-OD-4 |

Dependencies: F0 first. F1 → F2 → F5 → F6. F3 → F4, F7. F8 → F9 → F10. F5 → F10, F11. F11 → F12. F13 after F2. F14 after F7 and F10. F16 before F10 (it decides which mechanism F10 builds on). F15 last.
Non-Codex steps (F1–F7, F13–F15) can land now; they change no Multi behaviour.

---

## 7. Owner decisions

Each item changes an existing product guarantee, owner decision, contract or converged recommendation. Recommendations argue from the strongest guarantee and the ideal design, not effort.

**WF-OD-1. Serving permits are a safety mechanism for declared successors** (corrects converged row 2 and OD-2, which list "serving permit `authorize_mutation` (W3)" as liveness; adds G16.5).
- (a) Treat permits as liveness and delete them: a mistaken or asymmetric loss declaration lets the predecessor acknowledge indefinitely into a dead incarnation, and clients by name see two histories.
- (b) Keep one permit, scoped exactly: rate-bounded boot-time elapsed clock; start at read request; check after journal `Ok` and before ack; lazy renewal through `head(Acknowledged)`; removed from `seal`; drain `D = W(1+ρ)/(1−ρ)`.
- (c) Make declaration require operator attestation that the lost keepers are destroyed (no clock), with no permit.
**Recommend (b).** It is the only option under which G16.2 and the closed loss set (P1) hold for a declaration made with partial information, and it confines clock assumptions to the one place where fencing an unreachable party is impossible without time (P3). (c) moves the risk to a human assertion. **[Codex]**

**WF-OD-2. Delete RTDB's in-stream `Lease` record and lease renewal** (changes MW §4.1 `Lease`, §4.2 takeover steps 1 and 6 and "Failures", RTDB `S07` policy, `WriterRelease`/`DeploymentRetirement` fields).
- (a) Keep leases (status quo: F1–F4).
- (b) Takeover liveness from the keeper quiet guard (WF-OD-3); `WriterRelease {}` for planned handoffs.
- (c) Ordered grants in the journal (post-pin; WF-OD-4).
**Recommend (b).** It deletes a clock domain from takeover, makes G20.3 true for held databases, removes the full-lease wait after any fence, and changes no safety law (W9). **[Codex]**

**WF-OD-3. Logkeeper: a Writer seal may carry a quiet guard** (extends LT OD-T1/OD-T3; joint with the Logkeeper owner).
- (a) LT as written: guard only for Custody/repairers; RTDB keeps leases.
- (b) `seal(stream, epoch, guard: None | Quiet { ms })` for writers, `ms ≥ genesis.takeover_floor_ms`; Custody keeps `genesis.quiet_ms`; same `guard_admits`, same proofs.
**Recommend (b).** One keeper rule serves both consumers of "is the holder alive"; it is atomic, so RTDB inherits LT·K1/K2 instead of re-deriving them with synchronized clocks. **[LK]**

**WF-OD-4. The post-pin ordered writer grants** (RTDB `8db5bf9f38`, `79cf0b7105`, `4c85434948`; Logkeeper `1a2597f3` … `3d050912`).
- (a) Revert or park them; implement LT tenures (OD-T1, OD-T4) plus WF-OD-3.
- (b) Keep grants as the logical writer authority and drop LT's Custody tenure.
- (c) Keep both.
**Recommend (a).** Grants store wall-clock expiries in the chain (against LK's clock-free kernel and LT §2.4), make every renewal a never-discarded link (unbounded authority growth under LK G6, longer G18 verification), add a second counter where one bit suffices (LT·K4), and reinstate the predecessor-deadline wait. (c) is the worst: two fences to prove. Needs both repository owners and the Codex lane. **[Codex]** **[LK]**

**WF-OD-5. Clock agreement leaves takeover ordering** (changes MW §4.2 "Clock agreement" bullets 1–2, `WriterClockAgreesWithKeepers`).
- (a) Keep as a seal and renewal precondition.
- (b) Check once after catch-up and periodically while writing, via LK G12 `stamp`; failure withdraws (`rtdb/writer-clock-skewed`); never gates a seal.
- (c) Delete entirely.
**Recommend (b).** System-time accuracy is client-visible (G1.4 accuracy; `FOR SYSTEM_TIME AS OF now()` misses records stamped in the future), so keep a guard; but a clock outage then costs serving, never takeover ordering. **[Codex]**

**WF-OD-6. Delete quorum-time grant expiry** (changes MW §4.6 "All serving grants use one elapsed-clock contract" paragraph and `RTDB_ACTIVATION_WRITE_GRANT_EXPIRY`).
**Recommend delete.** Drains use only the declarer's elapsed clock (P1). Cost: a restarted declarer re-waits `D`. Gain: no A-clock in any safety path, one code path, no rollout flag. **[Codex]**

**WF-OD-7. Default mode: every term is sequenced** (changes LPL `ATermIsSequencedIffItsClaimIs`; XTDB compatibility is not a constraint).
- (a) Keep unsequenced terms for pre-position claims.
- (b) Delete `Unsequenced`; on startup a node that finds the live term unsequenced must claim a new (sequenced) term before leading; historical unsequenced terms stay readable as history.
**Recommend (b).** It closes a G2 hole (T3) with no migration: the next claim fixes the log.

**WF-OD-8. Default mode: delete the grant-gated promotion path** (F9; changes the `Log` trait and Verus `replica_admission`'s grant control).
**Recommend delete.** No production log implements it; it belongs to the installed-journal mode converged OD-10 deletes; it makes a lease look like a safety conjunct.

**WF-OD-9. Typed takeover outcomes for clients** (new contract text under G13; U1).
`rtdb/writer-changed` (definite, SQLSTATE 40001 class, retry-safe without a key) for `Fenced`; `rtdb/outcome-unknown` (SQLSTATE 08007) for `Unavailable` and lost replies; custody fences transparent (W6).
**Recommend adopt.** Clients can then retry safely without guessing, and repairs disappear from the client's view (G17). The frontends (`pgwire`, `flight-sql`) map them; Multi's writer shell is **[Codex]**.

**WF-OD-10. One handoff verb pair** (refines converged row 15 / OD-18's `handoff(d, from_epoch)`; changes MW §4.12's four protocols, `HoldingRelease`, cold SQL's lease, Store writer generations).
`release(d) → Released { tenure, cut }` on the source; `Claim { expect: Some(cut) }` on the target (W5). Store writer generations become Store-adapter conditional rows (G2).
**Recommend adopt.** Source and target are different processes, so the verb splits; everything else is placement bookkeeping for the hosted operator. **[Codex]**

**WF-OD-11. Directory holder epoch and membership lease are preferences** (changes MW §4.12 "The directory's holder epoch fences routes and attachments", §4.2 "Failures" bullet 1).
**Recommend restate.** The code already treats them as preferences (`db/src/placement.rs:36-39`); the text should not claim a fence the history does not depend on. **[Codex]** for `server/src/multi`; `directory` doc: coordinate.

**WF-OD-12. No lease-based reads, ever.** Fresh reads confirm on a quorum (MW §4.5; G5.3).
**Recommend confirm.** Strict serializability (converged OD-3) then never depends on clocks. Cost: one quorum round trip per batch of fresh reads.

**WF-OD-13. Writer identity is status, not contract** (completes converged OD-1).
Expose `tenure`, `cover`, `since` and the last refusal in operator status and `SHOW` output; no law or SLA refers to them.
**Recommend adopt.**

**WF-OD-14. Parameters** (converged OD-21, LT OD-T12): `q_W` (takeover quiet, default 3 s, floor in genesis), `QUIET` (custody, 60 s), permit window `W` (5 s), `ρ` (1,000 ppm, as `CLOCK_RATE_BOUND_PPM` today), `D = W(1+ρ)/(1−ρ)`; Kafka read length and heartbeat as today.
**Recommend** publishing them as SLO inputs measured in qualification; none appears in T*, W* or A* laws, and only `W`, `ρ`, `D` appear in P1.

---

## Appendix: paths read

RTDB at `79843c049f`: `AGENTS.md`; `dev/doc/rtdb-multi-writer-driven.md` (§0–2, §4.1, §4.2, §4.5, §4.6, §4.10, §4.12 first part); `dev/doc/high-level-tour.adoc` (lines 1-185); `allium/log-processor-lifecycle.allium`; `rust/crates/db/src/multi.rs` (lines 120-300, 380-780, 1695-1760, 1920-2030); `rust/crates/db/src/journal.rs` (330-375); `rust/crates/db/src/journal/replay_order.rs`; `rust/crates/db/src/replay.rs` (1010-1160); `rust/crates/db/src/placement.rs`; `rust/crates/db/src/multi/handoff.rs` (head); `rust/crates/replication/src/{admission_step.rs, promotion.rs, recovery_promotion.rs}`, `driver.rs` (1130-1260); `rust/crates/storage/src/log/mod.rs` (370-430); `rust/crates/multi/src/application.rs` (370-530); `rust/crates/server/src/multi/activation/clock.rs` (head); `rust/crates/directory/src/lib.rs` (280-320); `verification/multi/lean/FencedTermAdmission.lean`, `ServingFailure.lean` (heads); `verification/tla/{Kernel,WriterClockLease,LeaseAdmission}.tla` (heads); `verification/multi/tla/{RTDBServingFailure,RTDBReplayPermit,RTDBPlacedOpen,RTDBJournalReplacement}.tla` (heads); `verification/verus/{replica_admission/laws.rs, recovered_writer_activation/README.md, holder_handoff/README.md, guarded_append_sample/area.json, member_probe/area.json, replay_admission/laws.rs}`; `verification/run.py` (CLI).
RTDB post-pin: `git log 79843c049f..origin/main`; `8db5bf9f38` (`db/src/multi/ordered_writer.rs` head, `allium/rtdb-multi.allium` diff, `journal-logkeeper/src/lib.rs` diff, `rust/Cargo.toml` diff).
Logkeeper repository at `3d0509120e`: `history/src/grant.rs` (head), `history/src/chain.rs` (grant lines); `git log` for `1a2597f3`.
Design files: `/Users/sachaichbiah/code/rtdb-kernel-design/00-guarantees.md`, `drafts/1-logfold-consumer.md` (sections 0–2); `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/{00-guarantees.md (G1–G14), 2-takeover.md, 1-authority.md (grep)}`.
