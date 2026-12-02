# Boundary 5: writer sessions and activation fencing (proof-first draft)

2026-12-02. Lens: **proof-first**. The kernel is designed so that its laws are short Lean theorems over pure transition functions, and its Rust is the same functions under Verus, with thin async shells.

**Snapshots.**
- RTDB `origin/main` as pinned by the task, `79843c049f`, read only through `git show`, `git ls-tree` and `git grep`. Cited as `path:line` at that commit. Nothing was built or run.
- RTDB `origin/main` has since moved to `4c85434948`. Four of the five new commits are in the Codex lane, and one changes this boundary directly: `8db5bf9f38 feat(multi): use ordered writer grants for managed journal streams` adds `rust/crates/db/src/multi/ordered_writer.rs` and moves the Logkeeper pin from `521ad12d` to `3d050912`. Section 8.1 deals with it.
- Logkeeper converged design files: `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/00-guarantees.md` (**LK G-n**, **LK OD-n**) and `2-takeover.md` (**LK-T**: laws K0–K8, R1–R8, L1–L8, C1–C3, OD-T1–T12). `5-contract.md` (**LK-C**) was read for `View` and `Fenced`. LK-T is pinned at Logkeeper `521ad12d`. Logkeeper `main` now also carries `1a2597f3 feat(journal): separate recovery ballots from ordered writer grants`, `history/src/grant.rs`, read through `git show` in the Logkeeper repository.
- RTDB step 0: `/Users/sachaichbiah/code/rtdb-kernel-design/00-guarantees.md` (**G1–G22**, **DEC-n**, **OD-n**, delete table **row n**).

Short names, all at `79843c049f`:

| Short | Path |
| --- | --- |
| **MW** | `dev/doc/rtdb-multi-writer-driven.md` |
| **RM** | `rust/crates/db/src/multi.rs` |
| **TOUR** | `dev/doc/high-level-tour.adoc` |
| **ADM** | `rust/crates/replication/src/admission_step.rs` |
| **DRV** | `rust/crates/replication/src/driver.rs` |
| **ACT** | `rust/crates/server/src/multi/activation.rs` and `activation/**` |

---

## 0. Summary

### 0.1 The design in one paragraph

There is **one fence and no other safety mechanism**. Each stream (a database incarnation, an activation control stream, a root stream) is a fenced log: a sequence of records, each stamped with the epoch of the session that wrote it, in which epochs never decrease. A session **claims** an epoch, **catches up** to the head it sealed, and only then **serves**. It **acknowledges** a position only after the log has committed it under its own epoch and the session has applied it. In Multi, Logkeeper's keepers enforce the fence at write time (LK G2). In the default Kafka mode, every reader enforces it at read time with one pure filter, `TermFence::admit` (ADM). Both are refinements of one Lean object, `RTDB.Log.Fence`. Everything else that today decides who writes is **policy**: the lease, the writer assignment, the directory holder, serving permits, clock agreement, named handoffs. Policy decides only *who tries*. The central theorem, **policy irrelevance** (law S0, the RTDB analogue of LK K0), says that every reachable committed history under any policy is reachable with no policy at all. So no policy needs a safety proof, and none may be cited by a safety theorem. Names are fenced the same way. An activation change is a conditional append on the control stream. A successor incarnation is published only after its predecessor's stream has **ended** (LK G8), or, after declared loss, only under LK G11's "no operation changes the stream again".

### 0.2 What changes

1. **One session kernel** for three writer paths that exist today: the Multi writer (`RM` `promote`, `renew`, `claim_handoff_fence`), the Multi cold SQL writer (`db/src/multi/cold_sql.rs:206-241`), and the default-mode leader (DRV `start_claim`, `lead_after_empty_read`). It is a pure `step` function in `rust/crates/replication/src/session/`, outside the Codex lane.
2. **Takeover is triggered by observed quiet, not by wall-clock leases** (OD-F1). The holder keeps its epoch alive by confirmations that write nothing durable (LK OD-T5). A candidate tries when a keeper majority reports the stream quiet for `T_takeover`. This deletes `Record::Lease`, `drift_micros`, `keeper_clock.rs`, `WriterClockAgreesWithKeepers` and the competing-seal lease wait. It also makes G20.3 ("no periodic log writes for idleness") true in Multi, which today's lease renewal at `lease/2` (RM:460) breaks.
3. **Successor publication requires the predecessor's `End`** (OD-F2). This replaces the serving permit, `HOLDER_WINDOW`, `DRAIN_WINDOW`, `GrantExpiry` and the grant-drain wait (MW W3, W4) on the lossless path.
4. **The custody tenure from LK-T is adopted**, and RTDB re-takes at once after `Fenced { tenure: Custody }` (LK C2). With OD-F1 there is no competing-seal wait left to skip.
5. **One handoff**: `WriterRelease { to }` plus an exact claim at `epoch + 1`. It replaces the four hosted handoff protocols (MW §4.12) and Store writer generations (row 15, OD-18).
6. **Default mode** keeps log-resident term claims and readback fencing (TOUR "Leader election and handover"). The dormant second path, `Log::fences_writer_terms` / `holds_writer_grant`, which only test doubles implement, is deleted.
7. **Challenge to the post-pin ordered writer grants** (OD-F4). They put consumer writer policy and clock values into Logkeeper's signed chain, contrary to LK-T §2.1. Their one real property, that voter replacement does not revoke the writer, is LK-T's custody tenure.

### 0.3 Repository findings (all at `79843c049f` unless marked)

| # | Finding | Evidence | Consequence |
| --- | --- | --- | --- |
| F1 | **Three writer state machines.** The Multi writer, the cold SQL writer and the default leader each implement claim, catch-up, serve and withdraw separately. The cold writer has its own lease handling and its own epoch filter (`entry.epoch < prefix.epoch || prefix.released == Some(entry.epoch)`). | RM:421-736; `db/src/multi/cold_sql.rs:171`, `:206-241`, `:299`; DRV:1138-1175, :1464 | Three proofs, or none. Today: none for the Multi writer's control flow. |
| F2 | **The lease is used as a safety argument where none is needed.** `role()` and `authority()` require `self.before(lease.until)` (RM:411-419, :1924-1938), and `read_fence::confirm_linearizable` re-checks the lease around a quorum confirmation that is already exact. MW §4.2 lists the lease and serving permit under "G2" beside the fence. | RM:1975-1977 (`before`: `upper() < deadline`); `db/src/multi/read_fence.rs:23-45`; MW §4.2 table row G2 | No guarantee needs it (section 3.1, S0). The lease's only real job is liveness. |
| F3 | **Idle writers append.** A writer renews by appending `Lease { until }` whenever `upper + lease/2 ≥ until` (RM:460-462, :714-736), that is every 1.5 s hosted and 2.5 s in server Multi. | `ACT` `HOSTED_WRITER_LEASE_MICROS = 3_000_000` (activation.rs:60); `server/src/multi.rs:64` (`5_000_000`) | Breaks G20.3 for every idle Multi database. It also satisfies LK O-R2 only by writing. |
| F4 | **Takeover safety depends on writer clock agreement.** A candidate must get a keeper majority to attest its clock within 250 ms before sealing (MW §4.2 "Clock agreement"; `db/src/multi/keeper_clock.rs:89-110`), and `MultiDatabase::new` refuses `lease ≤ 2·drift` (RM:250-256). | MW §4.2; RM:523-535 (`observed_lapse`, then `confirm_clock`) | Contradicts OD-2 (no clock in G1–G9). With strict system time `max(obs, prev + 1)` (G1.4) the check buys only accuracy. |
| F5 | **A fence after a repair waits a full lease.** `seal_attempt` maps any `Fenced { current }` to `note_competing_seal`, and `writer_attempt` waits until that lease would lapse (RM:676-712). | RM:693-712; LK-T F7 | Latency only; fixed by LK OD-T4 plus OD-F1. |
| F6 | **The staged-restore writer renews by `confirm_writer_head`** and requires the head to stay `Lsn(1)` (RM:714-722). | RM:649-674, :714-722; LK-T F8 | It looks idle to keepers. Under OD-F1 every writer renews this way, so LK OD-T5 is required, not optional. |
| F7 | **Serving permits are a clock-bounded second fence.** `Stream::seal` and `confirm_writer_head` call `authorize_mutation` first (`db/src/journal.rs:355-370`). The permit is an elapsed-clock window (`db/src/serving_authority.rs:19-50`; `ACT` clock.rs: `HOLDER_WINDOW = MAX_GRANT − rate margin`, `CLOCK_RATE_BOUND_PPM = 1_000`). Recovery waits a quorum-clock deadline (`GrantExpiry::after_closure`, `elapsed`). | `db/src/journal.rs:330-370`; `server/src/multi/activation/clock.rs:10-40`; ACT:669 `close_grants`, :979-1078 | On the lossless path `End` (LK G8) already fences. On the declared-loss path it is the only defence against a *mistaken* declaration (OD-F3). |
| F8 | **Default mode has a dormant second fencing path.** `Log::fences_writer_terms()` defaults to `false` and `holds_writer_grant()` to `true` (`storage/src/log/mod.rs:395-400`). Only `replication/src/tests.rs:4674` and `driver_trace_tests.rs:21` return `true`. `may_promote` threads `holds_grant` through a Verus area (`recovered_writer_activation`). | `git grep fences_writer_terms` at `79843c049f` | A second fence with no production instance. Delete (OD-F7). |
| F9 | **Retirement waits on the retired writer's lease.** Key destruction waits `lease_until + CLOCK_DRIFT_MICROS` (`server/src/multi.rs:917-925`) so that the old writer has stopped serving. | `server/src/multi.rs:917-990` | A deadline property (G12, which may use A-clock), not a fence. Restated as the serving-staleness bound `T_self` (section 2.5). |
| F10 | **`tla/Kernel.tla` models the fence as one atomic `Handover`** (`term' = term + 1`) with `Fenced == log[i].epoch = log[i].authority`. Two concurrent sessions, a lost reply and a stale append are not modelled. | `verification/tla/Kernel.tla` lines 43-49, 138 | It is the right seed (DEC-15) but needs a session per node and a per-keeper promise to check S1–S6. |
| F11 | **Post-pin: ordered writer grants in the journal.** Logkeeper `history/src/grant.rs` (commit `1a2597f3`) adds `WriterGrant { generation, holder, expires, release }`, `GrantChange::{Renew, Release, Acquire { elapsed, expires, handoff }}` and `Grant`/`Stabilize` links. RTDB `8db5bf9f38` uses them for "managed" streams (`db/src/multi/ordered_writer.rs`). | Logkeeper `git show 1a2597f3:history/src/grant.rs`; RTDB `git show 8db5bf9f38:rust/crates/db/src/multi/ordered_writer.rs`; `allium/rtdb-multi.allium` `@invariant OrderedApplicationWriterGrants` | Contradicts LK-T §2.1 ("The journal never decides who should write") and "Nothing moves from RTDB into Logkeeper". OD-F4. |

### 0.4 Alignment with Logkeeper's converged takeover (LK-T)

I align with LK-T on: the ownership split (§2.1); the custody tenure, confined to links (K4) and exposed (OD-T4); the keeper quiet guard (K1–K3); holder confirmation as activity (OD-T5); `QUIET` in the genesis with RTDB choosing it (OD-T2, O-R3); no journal writer timeout (LK G13); and the bounded-response liveness style (OD-T10).

I challenge three points:
1. **LK O-R2 should be met by confirmations, not writes.** LK-T assumes "An RTDB writer with a lease appends `Lease` while idle" (LK G14.3) and computes O-R2 from `g ≈ lease/2` appends. I propose that RTDB stop appending for idleness (G20.3) and renew only with `head(Linearizable)` confirmations, which OD-T5 already counts. LK's laws are unchanged. The LK G14.3 corollary text changes from "appends `Lease`" to "confirms".
2. **The contract should expose keeper quiet to the consumer** (OD-F1, a request to LK-C). LK-T keeps `idle_ms` advisory, on the wire only, for the repairer. RTDB needs the same observation for its own takeover trigger, reduced over a majority: `View.quiet_ms`. Then RTDB's takeover rule and LK's custody guard are one predicate at two thresholds, `T_takeover ≪ QUIET`.
3. **OD-T11.1–2 become unnecessary.** OD-T11.1 skips the competing-seal wait after a custody fence. Under OD-F1 there is no competing-seal wait at all: a fenced node becomes a follower and the next takeover is decided by observed quiet. OD-T11.2 (seed the epoch from `View.epoch`) is kept as law S6.

---

## 1. Guarantees delivered, assumptions, and who decides what

### 1.1 Guarantees

| G | Part this boundary delivers | How |
| --- | --- | --- |
| **G1.1–1.3** | One committed sequence per stream; displaced-epoch records never change a served prefix; no rewind; regression stops serving. | Fence laws S1, S2; Kafka refinement K-R1; regression check stays a fail-closed assertion (S9). |
| **G1.4** | System time strictly increases **across takeover**, with no clock premise. | S7: the successor's first stamp is `max(obs, t_head + 1)` after catch-up. |
| **G3** | No acknowledged write is lost across takeover, handoff, custody seal or restart. An async receipt is not an ack. | S3 (`ack ⇒` in every later sealed prefix), S4 (ack only after commit under own epoch **and** apply). |
| **G5.3** | A writer's fresh read confirms its epoch on a majority; a follower's reads through a linearizable head. | S5 (`confirm` returns `mine`, LK G5); no lease in the argument. |
| **G8.4** | A session reports writable at cut `c` only after it sealed, read through the sealed head and applied it. | S4 (phase order). |
| **G9.1** | Fail closed: `Fenced`, `Unavailable` past retries, `Ended` or a regressed head withdraws the session, never acknowledges early. | S8. |
| **G13** | Every session outcome is success, definite refusal (`Fenced` is definite, LK G2.5) or `unknown` (an `Unavailable` append). | S8. |
| **G14.2** | After loss of the writer, some eligible node writes within `T_takeover` plus one seal plus catch-up. | L1–L3 (section 3.3), consuming LK L2–L4. |
| **G16.1, 16.2, 16.4** | A name resolves to one incarnation per control position; a superseded incarnation never commits again; lineage is committed before the successor serves. | A1–A5 (activation laws). |
| **G17** (safety half) | Moves, takeovers and keeper repair are visible only as latency and retryable errors. Safety comes only from the fence. | S0 (policy irrelevance) plus S3. |
| **G20.3** | An idle Multi database causes no journal writes. | OD-F1: confirmations write nothing durable. |

Consumed, not delivered: LK G1–G5, G8, G11, G13 and LK-T K0–K8, L2–L4, C1–C3; G10 (an `unknown` from a lost reply is resolved by the receipt index, which survives takeover because receipts are in `Fold`).

### 1.2 Assumptions

| ID | Statement | Used by |
| --- | --- | --- |
| A-node | Compute nodes crash, restart, pause, run stale and concurrently; messages may be lost, duplicated, reordered. No Byzantine compute (00-guarantees §1). | all |
| A-log(Multi) | LK G1–G5, G8, G11 and LK-T K0–K8. | S1–S9, A1–A5 |
| A-log(Kafka) | One partition, total order, durable under configured replication; producer records of one session arrive in send order or are missing (idempotent producer). | K-R1–K-R4 |
| A-det | `step`, `admit`, `decide` and codecs are deterministic. | all |
| A-sync(Δ, ρ) | After an unknown GST, delay ≤ Δ and every local monotonic clock runs at a rate in `[1−ρ, 1+ρ]` (LK-T 1.2, OD-T6). | L1–L4 and only those |
| A-mono | Each keeper and each RTDB node has a monotonic local clock; a restart never moves it backwards relative to state it kept. | `T_self` and quiet evidence |

**No A-clock.** No law in this boundary compares clocks across processes. System-time *accuracy* (G1.4's quality clause) is monitored, not enforced (OD-F8).

### 1.3 Who decides, who enforces

| Question | Decides | Enforces | Safety-relevant? |
| --- | --- | --- | --- |
| Which stream is database `name` now | RTDB Multi activation (control stream) | Control-stream fence: one record at `h + 1` (LK G2, G3); predecessor `End` (LK G8) or LK G11.1 | **Yes** (G16) |
| Which session may append to stream `s` now | Nobody decides; whoever sealed the highest epoch | Multi: keepers (LK G2). Default: every reader's `admit` | **Yes** (G1, G3) |
| Which node should *try* to write `s` | RTDB policy: assignment (rendezvous or hosted directory) plus takeover trigger | Nothing: it is advice | No (S0) |
| When to replace a writer | RTDB policy only. Logkeeper never (LK G13) | — | No |
| Which keepers hold `s` | Logkeeper: the live writer, else the repairer | Keepers (`Reconfigure` admission, LK G4) | LK's |
| Whether a custody seal may happen now | Each keeper, atomically with the promise | Keeper quiet guard (LK-T K1) | LK's |
| Where compute runs, how clients are routed | Hosted directory and gateway | Nothing in the engine; a node refuses requests for an incarnation it does not serve (G19.2) | No |
| Default-mode leader | Any `may_lead` node that observes an empty poll | Log order plus `admit` at every reader | Fence yes, choice no |

The one-line answer to the scope question: **RTDB decides *which incarnation* (a safety decision, fenced by the control stream and by `End`) and *who should try* (policy). Logkeeper decides nothing about writers and only enforces epochs. The hosted platform only advises.**

---

## 2. The minimal kernel

### 2.1 The abstract fenced log (`RTDB.Log.Fence`)

One object per stream. This is the consumer view of P1 (00-guarantees §4), restricted to what sessions use.

```text
Entry   := rec (e : Epoch) (bytes : Bytes) | seal (e : Epoch) (τ : Tenure) | end (z : Lsn)
Tenure  := writer | custody
Log     := { C : List Entry,            -- committed, prefix-closed
             promised : Epoch,           -- highest granted promise
             holder : Option (Epoch × SessionId × Tenure) }
```

Primitives (exact consumer signatures; Multi names follow LK-C, Kafka names in brackets):

```rust
/// Seal epoch `e` with the caller's session. Writer tenure only from RTDB.
/// [Kafka: append NoOp{term=e, seq=0}; result decided by `admit` on readback]
fn claim(s: StreamId, e: Epoch) -> Result<Lsn /* sealed head */, ClaimError>;
enum ClaimError { Fenced { current: Epoch, tenure: Tenure }, Unavailable, Ended }

/// Append `rs` at `at` under `e`. [Kafka: send with (term=e, seq); ack by readback]
fn append(s: StreamId, e: Epoch, at: Lsn, rs: Vec<Bytes>) -> Result<Lsn, AppendError>;
enum AppendError { Fenced { current: Epoch, tenure: Tenure }, Conflict, Full, Ended,
                   Unavailable /* some prefix may have committed */ }

/// LK-C `head(mode) -> View`. `mine` = the caller held its epoch at the linearization point.
fn head(s: StreamId, mode: Mode) -> Result<View, Unavailable>;
struct View { head: Lsn, floor: Lsn, epoch: Epoch, tenure: Option<Tenure>, mine: bool,
              ended: Option<Lsn>, quiet_ms: Option<u64> /* new, OD-F1 */ }

/// LK G8: terminal; nothing commits above `z` afterwards.
fn end(s: StreamId, e: Epoch, z: Lsn) -> Result<(), AppendError>;
```

`quiet_ms` is `min` over the answering majority `Q` of each keeper's `idle_ms`, where `idle_ms` is LK-T's "time since `touched`" (LK-T §2.2: reset by every admitted WAL entry, every granted promise, and every holder confirmation). `None` if no majority answered. Kafka has no keepers, so there it is `None` and the default-mode trigger is the empty poll (section 2.4).

### 2.2 The session kernel (pure, sans-IO)

**State** (`rust/crates/replication/src/session/mod.rs`):

```rust
pub struct Session {
    pub me: Actor,                 // stable per process residence, not per epoch
    pub phase: Phase,
    pub seen: Epoch,               // highest epoch ever observed (View.epoch, Fenced.current, own claims)
    pub applied: Lsn,              // highest position applied to local state
    pub acked: Lsn,                // highest position acknowledged to any client
    pub inflight: Option<Inflight>,// at most one append group outstanding (group commit)
    pub last_confirm_sent: Option<Mono>,  // send time of the last confirmation that returned mine
    pub last_stamp: Option<SystemTime>,   // t of the head record, for G1.4
}
pub enum Phase {
    Follower,
    Claiming { e: Epoch },
    CatchingUp { e: Epoch, end: Lsn },
    Writer { e: Epoch },
    Withdrawn { why: Withdraw },   // terminal for this epoch; next claim needs a new epoch
    Ended { z: Lsn },              // the stream ended; terminal for the stream
}
pub struct Inflight { pub e: Epoch, pub at: Lsn, pub last: Lsn, pub digest: [u8; 32] }
pub enum Withdraw { Fenced { current: Epoch, tenure: Tenure }, Unknown, Regressed, Stale }
```

**Events and effects:**

```rust
pub enum Event {
    Tick { now: Mono, policy: PolicyInput },
    Claimed { e: Epoch, end: Lsn },
    Refused { e: Epoch, error: ClaimError },
    Applied { through: Lsn, stamp: SystemTime },
    Committed { e: Epoch, at: Lsn, last: Lsn },          // append Ok
    AppendFailed { e: Epoch, at: Lsn, error: AppendError },
    Confirmed { sent: Mono, view: View },                 // head(Linearizable) reply
    Observed { view: View },                              // any other head reply
    Submit { n: u32, digest: [u8; 32] },                  // a group ready to append
}
pub enum Effect {
    Claim { e: Epoch },
    ReadThrough { from: Lsn, through: Lsn },
    Append { e: Epoch, at: Lsn, n: u32 },
    Resend { e: Epoch, at: Lsn },                         // identical remainder after Unavailable
    Confirm { e: Epoch },
    Ack { through: Lsn },                                 // clients up to `through` may be answered
    ReportUnknown { from: Lsn, through: Lsn },            // G13: unknown, resolve by status lookup
    Refuse { from: Lsn, through: Lsn },                   // definite: not committed
    Demote,                                               // stop serving writes; follower reads continue
}
pub fn step(s: &Session, ev: Event) -> (Session, Vec<Effect>);
```

**Pure helpers** (each a separately linked Verus function):

```rust
pub fn next_epoch(seen: Epoch) -> Option<Epoch>;                       // seen + 1, None on overflow
pub fn may_serve(phase: &Phase, applied: Lsn) -> bool;                 // Writer only; CatchingUp never
pub fn may_ack(phase: &Phase, e: Epoch, last: Lsn, applied: Lsn) -> bool; // Writer{e} ∧ last ≤ applied
pub fn after_unavailable(inflight: &Inflight, head: Lsn) -> Retry;     // Resend{at = head+1} | Done | Withdraw
pub fn stamp(observation: i64, previous: Option<i64>) -> Option<i64>;  // max(obs, prev + 1); exists as tx::system_time
pub fn writer_live(now: Mono, last_confirm_sent: Option<Mono>, t_self: Duration) -> bool;
```

`step` in prose (the order is the order of laws S1–S9):
1. `Refused { Fenced { current, τ } }` or `AppendFailed { Fenced }`: `seen := max(seen, current)`, phase `Withdrawn { Fenced }`, emit `Refuse` for the in-flight range (definite, LK G2.5) and `Demote`.
2. `AppendFailed { Unavailable }`: keep phase; emit `Confirm`. On the following `Confirmed`/`Observed` view, `after_unavailable` decides: committed through `last` gives `Ack` (after apply); `head` inside the group gives `Resend` of the identical remainder (LK G3); anything else gives `Withdrawn { Unknown }` and `ReportUnknown` for the group.
3. `Claimed { e, end }` with `phase = Claiming { e }`: phase `CatchingUp { e, end }`, emit `ReadThrough(applied + 1, end)`.
4. `Applied { through ≥ end }` in `CatchingUp { e, end }`: phase `Writer { e }`; `last_stamp := stamp of end`. Only now does `may_serve` hold (G8.4).
5. `Committed { e, at, last }` in `Writer { e }`: no `Ack` until `Applied { through ≥ last }`; then `Ack { through: last }` (G3.2).
6. `Tick { now }` in `Writer`: if `!writer_live(now, last_confirm_sent, T_self)` emit `Demote` and phase `Withdrawn { Stale }`; if the confirmation period elapsed emit `Confirm { e }`.
7. `Confirmed { view }` in `Writer { e }`: `view.mine` refreshes `last_confirm_sent := sent`; `!view.mine` is a fence (rule 1, with `view.epoch`, `view.tenure`).
8. `Tick { policy }` in `Follower` or `Withdrawn`: if `should_claim(policy)` then `e := next_epoch(seen)`, phase `Claiming { e }`, emit `Claim { e }`.
9. Any view or page with `head < applied`: phase `Withdrawn { Regressed }` and stop (`rtdb/journal-regressed`, MW §4.8).

### 2.3 Policy: who should try (liveness only)

```rust
pub struct PolicyInput {
    pub preferred: bool,                   // assignment names this node (rendezvous or directory)
    pub assignment_known: bool,
    pub released_to: Option<Option<Actor>>,// last record is WriterRelease{to}; None = no release
    pub quiet_ms: Option<u64>,             // View.quiet_ms (Multi) or empty-poll duration (Kafka)
    pub last_fence: Option<Tenure>,
    pub active_incarnation: bool,          // control stream names this incarnation (A4)
    pub t_takeover_ms: u64,
}
pub fn should_claim(p: &PolicyInput, me: Actor) -> bool {
    p.active_incarnation && p.preferred && match p.released_to {
        Some(Some(to)) => to == me,                                  // named handoff
        Some(None) => true,                                          // open release
        None => p.quiet_ms.is_some_and(|q| q >= p.t_takeover_ms),   // incumbent quiet
    }
}
```

`last_fence = Some(Custody)` is informational: a custody epoch committed no record (LK-T K4), so the next tick may claim at once because a quiet stream stays quiet. No waiting rule refers to it.

**Parameters**, none in a safety law: `T_takeover` (proposed 3 s hosted, 5 s server, matching today's lease lengths), confirmation period `g`, `T_self`, LK's `QUIET` (60 s default). Liveness constraints (L-laws): `(g + Δ)(1 + ρ) < T_takeover (1 − ρ)`, `T_self (1 + ρ) ≤ T_takeover (1 − ρ) − Δ`, `T_takeover ≤ QUIET / 4` (mirrors LK OD-T12).

### 2.4 The two log instantiations

**Multi (Logkeeper).** `claim = seal(s, e)` (Writer tenure); `append`, `head`, `end` as LK-C. `confirm = head(Linearizable)` with `mine`. Keepers count it as activity (LK OD-T5). The session never sees a promise or a keeper.

**Default (Kafka replica log).** Fencing is a pure fold over the raw partition:

```rust
// exists: rust/crates/replication/src/admission_step.rs
impl TermFence { pub fn admit(&mut self, term: Term, seq: Option<TermSequence>) -> Result<Admission>; }
// verdicts Apply | Fenced | Discarded | Voided
```

- `committed(raw) = [r ∈ raw | admit(r).verdict = Apply]` defines `C`.
- `claim(e)`: append `NoOp { term: e, seq: 0 }`; it confers iff `admit` at its position `opens_term` (DRV:1464). That is "nothing at or above its term precedes it" (TOUR line 125).
- `append(e, at, rs)`: send with `(term = e, seq = k..)`; `Committed` is emitted only when the readback at own term matches the sent identity with no higher term ahead (`readback_identity::own_readback_term`, `readback_matches_transaction`; TOUR lines 129-132).
- A sequence gap voids the rest of the term (`TermPosition::Voided`). That is LK G3's "prefix committed" in read-side form.
- `quiet_ms`: the duration of an empty poll of `claim_wait` or the randomized election wait (DRV:1118-1128). `should_claim` is unchanged; `preferred = may_lead`.

### 2.5 Writer self-demotion (`T_self`), and what it is for

A writer that has not received a `mine` confirmation sent within `T_self` (own monotonic clock) demotes itself. **No guarantee's safety uses this.** Commits are fenced by the log, and fresh reads confirm per read (S5). It exists for two deadline properties that may use timing:
- G11.2/G12 in-memory material: a partitioned former writer stops serving within `T_self`. This replaces `destroy_after = lease_until + drift` (F9) with "destroy after `End`, then `T_self(1+ρ)/(1−ρ)`".
- G14.2 hygiene: a cut-off writer stops admitting commits that can only fail.

This is a rate-only (A-sync ρ) argument, the same assumption `HOLDER_WINDOW` already makes (`CLOCK_RATE_BOUND_PPM`, F7). Lemma T1 (section 3.3).

### 2.6 Activation and incarnation fencing (Multi)

**Control change** (kept from MW §4.6; one kernel function):

```rust
pub enum ChangeStep { Done(State), Claim { e: Epoch }, Append { e: Epoch, at: Lsn, next: State }, Reread }
/// Pure: given the inspected head and state, the sealed head after `claim`, and `f`.
pub fn change_step(inspected: (Lsn, State), sealed: Option<(Epoch, Lsn)>, seen: Epoch,
                   f: impl Fn(&State) -> Option<State>) -> ChangeStep;
```

`claim` then require `sealed_head == inspected_head`, then `append(e, h + 1)`. A `Conflict` or `Fenced` reply means re-read. The same function serves root-stream bindings (MW §3 "Binding protocol").

**Incarnation fence.** A successor or a fork for `name` is published at control position `c` only if `may_publish` holds:

```rust
pub enum PredecessorEvidence {
    Ended { stream: StreamId, z: Lsn, cut: AuthenticatedCut },          // lossless: LK G8
    DeclaredLoss { stream: StreamId, s: AuthenticatedCut,               // LK G11
                   survivors: Vec<KeeperId>, lost: Vec<KeeperId>, closed_at: ControlPos },
}
pub fn may_publish(pred: &PredecessorEvidence, successor_start: Lsn, n: usize) -> bool;
// Ended: successor_start == z.
// DeclaredLoss: successor_start == s.head, and |lost| ≥ n − f (no majority can form under A-store),
//               plus the OD-F3 clause if adopted.
```

A session for incarnation `d` claims only if the control stream names `d` active (`PolicyInput.active_incarnation`). This one read at claim time is the A4 premise. It is not renewed: once `d` is superseded through `End`, `d`'s session is fenced by `End` itself.

### 2.7 Handoff

One planned move, replacing the four hosted handoffs and Store writer generations (row 15, OD-18):

1. The incumbent drains, then appends `WriterRelease { to: Option<Actor>, token: u128 }` at `p` under its epoch `e`, and demotes.
2. The target, with `released_to = Some(Some(me))`, claims exactly `e + 1` (`claim_exact`): it requires `sealed_head == p` and the record at `p` to be that release. Any other outcome means another session sealed in between, and the target falls back to the general rule.

`claim_exact` exists today as `claim_handoff_fence` (RM:582-628), which already seals `fence.epoch + 1` against a verified cut. It becomes a 20-line shell over `step` with `released_to`.

### 2.8 Deleted, merged, moved

**[Codex]** marks rows whose code lies in `server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage or settlement.

| # | Item | Where | Verdict | Destination / reason |
| --- | --- | --- | --- | --- |
| D1 | Three writer state machines | RM `tick`, `promote`, `renew`, `writer_attempt`, `seal_attempt`, `note_competing_seal`, `claim_handoff_fence`, `begin_staged_restore` (RM:421-736); `cold_sql.rs:206-299`; DRV `start_claim`, `lead_after_empty_read`, claim adjudication (DRV:1138-1175, :1464) | **Merge** into `session::step` | One proof. **[Codex]** for RM and `cold_sql.rs` shells; DRV is not Codex |
| D2 | `Record::Lease { until }`, lease renewal by append, `WriterRelease { lease_until }`, `HoldingRelease { lease_until }` | `format/src/journal`; RM:460, :714-736; `db/src/replay.rs:1113-1135` | **Delete** (OD-F1); `WriterRelease { to, token }` | Renewal is a confirmation (no write); G20.3. **[Codex]** for writers; `format` and `replay.rs` coordinate |
| D3 | `drift_micros`, `lease_micros`, `upper`/`lower`/`before`/`observed_lapse`/`observed_deadline`, `lease > 2·drift` check | RM:115-123, :250-256, :1960-1993 | **Delete** | Replaced by `T_takeover`, `T_self` on monotonic clocks. **[Codex]** |
| D4 | Writer clock agreement: `keeper_clock.rs`, `confirm_clock`, `confirm_clock_to_renew`, `rtdb/writer-clock-skewed`, `rtdb/writer-clock-unconfirmed`, `WriterClockAgreesWithKeepers` | `db/src/multi/keeper_clock.rs`; MW §4.2; `allium/rtdb-multi.allium` | **Delete** as a precondition; LK G12 `stamp` stays an optional health metric | OD-2, OD-F8. **[Codex]** |
| D5 | Competing-seal lease wait | RM:229, :676-712, :1750-1760 | **Delete** | A fence makes the node a follower; quiet evidence decides the next try. **[Codex]** |
| D6 | Serving permits on the mutation path: `ServingAuthority::acquire` in `authorize_mutation` before `seal`/`confirm`/`append`; `HOLDER_WINDOW`, `DRAIN_WINDOW`, `GrantExpiry`, `RTDB_ACTIVATION_WRITE_GRANT_EXPIRY`, `close_grants` drain wait (MW W3, W4) | `db/src/journal.rs:330-370`; `db/src/serving_authority.rs`; ACT:669, :979-1078; `activation/clock.rs` | **Delete** on the lossless path; predecessor `End` instead (OD-F2). On the declared-loss path: OD-F3 | **[Codex]** (`journal.rs` and `serving_authority.rs` are `db/src` outside `multi/`, but only Multi uses them: coordinate) |
| D7 | Directory holder epoch as a fence ("fences routes and attachments", MW §4.12) | `rust/crates/multi/**`, directory | **Move** to the hosted platform as a routing hint | G17: liveness only. **[Codex]** |
| D8 | Four hosted handoff protocols; Store `ClaimWriter`/`FenceWriter`/`HandoffWriter` generations | MW §4.12; `dev/doc/ordered-bytes-store.adoc`; `server/src/multi/**`; `rust/crates/multi/src/admin/holder_handoff.rs` | **Fold** into `WriterRelease { to }` + `claim_exact` (section 2.7) | Row 15, OD-18. **[Codex]** |
| D9 | `Log::fences_writer_terms`, `Log::holds_writer_grant`, `holds_grant` in `may_promote`, the "journal that fences writer terms" branch of `lead_after_empty_read` | `storage/src/log/mod.rs:395-400`; `replication/src/logs.rs:197-201`; `replication/src/recovery_promotion.rs:5-13`; DRV:1136-1157 | **Delete** (OD-F7) | No production `Log` returns `true` (F8). Not Codex |
| D10 | Hosted placed-holder hooks in the default driver: `placed_slot`, `placed_transfer`, "A placed holder needs none: only it may claim, and its liveness is its member lease" | DRV:86-91, :1130, :1141-1145 | **Delete** with the default engine leaving the hosted cell (MW §1 "One journal, one engine") | Confirm no remaining caller in step D-S5. Not Codex |
| D11 | Post-pin ordered writer grants: `Grant`/`Stabilize` links, `WriterGrant`, `GrantChange`, `stabilize_writer_grant`, `change_writer_grant`; RTDB `ordered_writer.rs` | Logkeeper `history/src/grant.rs`, `src/stream/writer/grants.rs` (`1a2597f3`); RTDB `8db5bf9f38` | **Retire** (OD-F4) | Custody tenure (LK-T K4, C2) gives "voter replacement keeps the writer". **[Codex]** + Logkeeper |
| D12 | `refuse_pending` (terminal `Refuse` for pending two-phase timed Store transactions on takeover) | RM:738-747 | **Move** with G21 to Bijection | OD-11. **[Codex]** |
| D13 | Replay epoch check W2 ("refuses a record whose envelope epoch is below the applied epoch, or that follows a `WriterRelease` of its epoch") | `db/src/replay.rs`; `cold_sql.rs:171` | **Merge** into one `admit` shared with Kafka. In Multi a hit is impossible under LK G2, so it becomes a fail-closed fault, never a skip | S9. Codex for `cold_sql.rs` |
| D14 | Special staged-restore renewal (`confirm_writer_head` with `head == Lsn(1)`) | RM:714-722 | **Fold**: every writer renews by confirmation | F6. **[Codex]** |
| D15 | `epoch_hint` per activation authority, `writer_attempt` seeded from `state().epoch` | MW §4.6; RM:535 | **Fold** into `Session.seen`, fed by `View.epoch` and `Fenced.current` | S6; LK OD-T11.2 |

Kept unchanged in substance: `TermFence::admit`, readback acknowledgement, `confirm_linearizable` minus its lease checks, `change_step` (MW §4.6 loop), root binding protocol (MW §3), `tx::system_time` (G1.4).

---

## 3. Laws, the Lean model, and the fate of existing models

### 3.1 Safety laws (Lean theorems; no timing)

Notation: a run is a sequence of steps of the system `Sys(P) = Log ∥ Session_1 ∥ … ∥ Session_k ∥ Policy P`. `C_t` is the committed list at step `t`. `ack_i(p)` means session `i` emitted `Ack { through ≥ p }`. `epoch(C[p])` is the epoch of the record at `p`.

- **S0 `policy_irrelevance`.** For every policy `P`, `Reach(Sys(P))` projected onto `(C, acks, replies)` is a subset of `Reach(Sys(⊤))`, where `⊤` lets any session claim any epoch at any time. Proof: `P` only adds a conjunct to the `Tick → Claim` transition (`should_claim`), so every `P`-step is a `⊤`-step or a stutter. **Every other S-law is proved for `⊤`.** Corollary: leases, assignments, directory epochs, permits, quiet evidence and clock checks can be changed or deleted without touching a safety proof.
- **S1 `epochs_monotone`** (G1.2–1.3). `∀ p < q, epoch(C[p]) ≤ epoch(C[q])`, and for each `e`, the positions with epoch `e` are contiguous. Multi: from LK G2.2–2.3. Kafka: from K-R1.
- **S2 `one_effective_writer`.** If sessions `i ≠ j` both emit `Ack` for positions with epochs `e_i`, `e_j`, then `e_i ≠ e_j`, and if `e_i < e_j` then every position `i` acknowledged precedes every position `j` acknowledged. This is "at most one effective writer", stated over the history, not over processes.
- **S3 `ack_survives_takeover`** (G3.1). If `ack_i(p)` at step `t`, then for every `t' ≥ t`, `|C_{t'}| ≥ p` and `C_{t'}[..p] = C_t[..p]`; and every later `Claimed { end }` has `end ≥ p`. Multi: LK G2.1 + G1. Kafka: K-R2.
- **S4 `serve_after_catch_up`** (G3.2, G8.4). `may_serve(phase, applied)` implies `phase = Writer { e }` with `applied ≥ end` of that epoch's `Claimed`. `Ack { through }` implies `through ≤ applied` and every position in `(acked, through]` has epoch `e`.
- **S5 `fresh_read_confirms`** (G5.3). A writer-served fresh read is answered at `applied` only after a `Confirmed { view }` with `view.mine` and `view.head = acked`, whose request was sent after the read was admitted. (Today `read_fence.rs:23-45`, minus its lease clauses.)
- **S6 `epoch_fresh`**. Every `Claim { e }` has `e > seen` at emission, and `seen` is monotone and absorbs every observed `View.epoch` and `Fenced.current`. Corollary with LK G2.4: a restarted process never reuses an epoch's authority.
- **S7 `stamp_across_takeover`** (G1.4). The first `stamp` of epoch `e` is `> t(C[end])`. Proof: `stamp = max(obs, prev + 1)` and phase order (S4). No clock premise.
- **S8 `definite_or_unknown`** (G9.1, G13). Every submitted group ends in exactly one of `Ack`, `Refuse` (only after `Fenced`, `Conflict`, `Full` or `Ended`, each definite by LK G2.5/G3) or `ReportUnknown` (only after `Unavailable` not resolved by a later view). No `Ack` follows `Withdrawn` in the same epoch.
- **S9 `regression_stops`**. A view or page with `head < applied`, or a committed record whose epoch is below an already applied epoch, moves the session to `Withdrawn { Regressed }` permanently. In Multi this branch is unreachable under LK G1–G2; the law states it is fail-closed if reached.
- **S10 `custody_retake_safe`** (consumes LK-T C2). If `Fenced { tenure: Custody }` and the custody epoch `e'` is followed by a successful `Claim { e'' > e' }` returning `end`, then `C[..end]` has no record of epoch `e'`, so the claimant's catch-up applies exactly the records the previous writer committed. Immediate re-take is safe.
- **S11 `handoff_exact`**. If `claim_exact(p)` succeeds at `e + 1`, the successor's first applied state is `Fold(C[..p])` and `C[p]` is the incumbent's `WriterRelease { to = me }`; otherwise the claim is `Fenced` or the claimant aborts with no effect.

**Kafka refinement (`RTDB.Log.Kafka`):**
- **K-R1 `admit_defines_fenced_log`.** `committed(raw) := filter Apply (scan admit raw)` satisfies S1's premise: epochs non-decreasing; each term's applied records are a contiguous prefix of its sent sequence; a record with a term below the running maximum is `Fenced`.
- **K-R2 `readback_ack_is_committed`.** If the leader of term `e` observes its record at position `q` with own term, matching identity, and no higher term earlier in `raw`, then that record is in `committed(raw')` for every extension `raw'` of `raw`.
- **K-R3 `claim_confers_iff_opens`.** A claim at position `q` confers iff `admit` at `q` returns `opens_term`; every node computes the same answer from the same prefix (TOUR line 125, `ADM` `Admission::opens_term`).
- **K-R4 `void_is_prefix`.** After a `Voided` verdict in term `e`, no later record of term `e` is applied.

**Activation and incarnation (`RTDB.Multi.Activation`):**
- **A1 `change_linearizes`** (MW A1'–A3'). Each successful change appends exactly one record at `h + 1` under a claim whose sealed head was `h`, and `f` was evaluated on the record at `h`. Concurrent changes serialize; a reader sees a prefix of changes.
- **A2 `one_active_incarnation`** (G16.1). The state at every control position names at most one active incarnation per name.
- **A3 `superseded_never_commits`** (G16.2). If `may_publish(Ended { z })` holds at control position `c`, then no record of the predecessor commits after `c`'s append (LK G8). If `may_publish(DeclaredLoss)` holds with `|lost| ≥ n − f` and the lost members are lost in the LK A-store sense, then no record of the predecessor ever commits again (LK G11.1).
- **A4 `serve_after_publication`** (G16.4). A session for incarnation `d` emits `Claim` only after observing a control state naming `d` active, so `d`'s lineage record precedes its first commit.
- **A5 `successor_starts_exact`** (G16.3). The successor's first state equals `Fold(H_pred[..z])` (or `[..s]` after declared loss).

**Negative-model counterexamples** (Lean `example`s that must close as counterexamples): drop the `applied ≥ end` conjunct from S4; ack on `Committed` without apply; `next_epoch` without `+1`; resend different bytes after `Unavailable`; `admit` without the stale-term branch; publish a successor with `Ended` absent.

### 3.2 Why this is the minimal fence

The laws need exactly: an epoch-monotone committed list (S1), a claim that covers acknowledged appends (S3), a confirmation with `mine` (S5), a definite `Fenced` (S8), and `end` (A3). These are LK G1, G2, G3, G5 and G8, or `admit` plus readback in Kafka. Nothing in S1–S11 or A1–A5 mentions a lease, an assignment, a permit, a directory epoch or a clock. Every mechanism in D2–D8 and D11 is therefore outside the kernel by S0.

### 3.3 Liveness and timing (Lean bounded response, A-sync(Δ, ρ))

Same form as LK-T 3.4: `∀ t ≥ GST, Pre t → ∃ t' ≤ t + B, Post t'`. `T_seal`, `T_conf` are LK's seal and linearizable-head bounds (LK-T L2, L3). `T_cu(n)` is catch-up of `n` records.

- **L1 `takeover_bounded`** (G14.2). If the writer stops at `t₀ ≥ GST`, the assignment stably prefers a live node `c` with the incarnation active, and a keeper majority is responsive, then `c` is `Writer` by `t₀ + T_takeover(1+ρ)/(1−ρ) + Δ + P_tick + T_seal + T_cu`.
- **L2 `live_writer_not_taken_over`.** If the holder's confirmations reach a majority at real gaps `g` with `(g + Δ)(1 + ρ) < T_takeover(1 − ρ)`, no policy-conforming candidate claims. Proof: `View.quiet_ms ≥ T_takeover` on a majority `Q` would need some `k ∈ Q ∩ Q_conf` idle for `T_takeover` local time, contradicting the gap bound (same shape as LK-T K1). With LK-T C1 (`QUIET ≫ T_takeover`), no custody fence either.
- **L3 `handoff_bounded`**. After `WriterRelease { to = c }` commits at `t`, `c` is `Writer` by `t + P_tick + T_seal + T_cu(0)`.
- **L4 `no_duel_under_stable_assignment`**. With one preferred node and fair ticks, the number of epochs claimed between `t₀` and `t₀ + B` is at most 1 + the number of assignment changes.
- **T1 `self_demotion_precedes_takeover`**. With `T_self(1 + ρ) ≤ T_takeover(1 − ρ) − Δ`, a holder that stops receiving confirmations demotes before any candidate's claim can complete. This is the timing lemma behind section 2.5 and F9's replacement. No safety law imports it.
- **K-L1 (Kafka)**. With heartbeats every `assertion_interval` and randomized `claim_wait`, a live leader's followers never observe an empty poll; after leader loss some `may_lead` node claims within `max wait + claim round trip`. Bound is a parameter (OD-21).

### 3.4 Lean module structure

All under the one Lake package `RTDB` proposed in 00-guarantees §7. New files under `verification/rtdb/RTDB/`:

| Module | Contents | Imports |
| --- | --- | --- |
| `RTDB/Log/Fence.lean` | `Entry`, `Tenure`, `Log`, abstract `claim`/`append`/`head`/`end` relations; S1 statement as `FencedLog` structure (axioms the instances must prove) | `RTDB.Core.History` |
| `RTDB/Log/Logkeeper.lean` | Instance of `FencedLog` from LK's `StreamJournal.Reachable` and `Takeover.Tenure` (LK-T 3.6); LK G2.1 → S3 premise; K4 → S10 premise | LK `Logkeeper.StreamJournal`, `Logkeeper.Takeover.Tenure` (as a Lake dependency, pinned) |
| `RTDB/Log/Kafka.lean` | `TermFence`, `admit`, `committed`; K-R1–K-R4; instance of `FencedLog` | `Fence` |
| `RTDB/Session/State.lean` | `Session`, `Phase`, `Event`, `Effect`, `step`, `nextEpoch`, `mayServe`, `mayAck`, `afterUnavailable`, `stamp`, `writerLive` | `Fence`, `Core.History` |
| `RTDB/Session/Safety.lean` | `Sys P`, S0–S11 | `State`, `Fence` |
| `RTDB/Session/Policy.lean` | `PolicyInput`, `shouldClaim`, quiet-evidence lemma | `State` |
| `RTDB/Multi/Activation.lean` | `changeStep`, `mayPublish`, A1–A5 | `Session`, `Log.Logkeeper` |
| `RTDB/Liveness/Takeover.lean` | L1–L4, T1, K-L1 | LK `Logkeeper.Liveness.{PartialSync,Progress}` (LK-T 3.6), `Session` |

Proof style: S-laws are invariants of `Sys ⊤` by induction on `Reachable`; A-laws by induction on control-stream positions; liveness by measure induction, first-order, no LTL (LK-T 0.3 row 16).

### 3.5 Existing models: keep, port, retire

| Model | Verdict | Reason |
| --- | --- | --- |
| Lean `verification/multi/lean/FencedTermAdmission.lean` | **Port** into `RTDB/Log/Kafka.lean` (its `fences_superseded`, `Reaches`, `fenced_promotion_after_empty_read` become K-R1/K-R3 lemmas); drop `holdsGrant` (D9) | Same functions, now the Kafka instance of `FencedLog` |
| Lean multi `Quorum.lean` (`majorities_intersect`, `a_seal_quorum_excludes_a_later_stale_append_quorum`) | **Discard**; use LK `JournalRefinement.majorities_overlap` | LK owns the quorum law (00-guarantees §7 row) |
| Lean multi `OrderedJournal`, `OrderedQuorum`, `TerminalJournal`, `RetainedJournal` | **Discard** for this boundary; consumer-side facts restated in `RTDB/Log/Logkeeper.lean` | LK G1–G8 own them |
| Lean multi `ServingFailure.lean` | **Move** to the hosted platform (gateway probe policy) | Liveness of routing only |
| Lean `ExplicitSession.lean` | **Keep** (client SQL session, not a writer session); no change | Different concept; note the name clash in docs |
| Lean multi `compose/NativeAcknowledgement.lean` | **Port** into `Session/Safety.lean` as the Multi half of S4 | Same claim as G3.2 |
| TLA `tla/Kernel.tla` | **Keep and rewrite** as `RTDB.tla` with per-node sessions, a per-keeper promise, lost replies and stale appends (F10); add `WF` on keeper steps and ticks for L1 | DEC-15 |
| TLA `tla/WriterClockLease.tla` (+ cfgs) | **Retire** | Its premise (lease clocks gate system time) is deleted by D3/D4; S7 is a 3-line Lean proof |
| TLA `tla/LeaseAdmission.tla` | **Retire** | Lease generations are deleted |
| TLA `tla/PlacedServingAuthority.tla` | **Retire**; its `outageCommit` property becomes A3 | Permits deleted (D6) |
| TLA `tla/AudienceWriterHandoff.tla` | **Move** to Bijection (00-guarantees §7) | Funded handoff |
| TLA multi `RTDBPlacedOpen*`, `RTDBJournalReplacement*` | **Restate** as properties of A1–A5, then retire | Mechanisms changed |
| TLA multi `RTDBServingFailure*`, `RTDBReplayPermitLegacyWriter` | **Retire** (hosted liveness; permits deleted) | |
| Verus `replica_admission` (ADM `TermFence::admit`, `promotion.rs`) | **Keep and re-link** to `RTDB.Log.Kafka.admit`; drop the `holds_grant` conjunct | D9 |
| Verus `readback_identity`, `native_acknowledgement` | **Keep and re-link** to `Kafka.ackAllowed` and `Session.mayAck` | K-R2, S4 |
| Verus `recovered_writer_activation` | **Restate** around `Session.step` arm 4 (`CatchingUp → Writer`); its four controls carry over | S4 |
| Verus `system_time` | **Keep**, link to `Session.stamp` (S7) | |
| Verus `holder_handoff` | **Retire** (directory readback of holder epoch is a hint, D7) | **[Codex]** |
| Verus `receiver_clock`, `guarded_append_sample` | **Retire or move** with G21 (00-guarantees row 10) | Not writer fencing |
| Verus `member_probe` | **Move** to hosted (probe policy) | |
| Allium `rtdb-multi.allium` `WriterClockAgreesWithKeepers`, `OrderedApplicationWriterGrants` (post-pin) | **Delete** with D4 and D11 | |

---

## 4. Rust shape

### 4.1 Verified kernel versus shell

| Function | File (new unless noted) | Verus area | Codex? |
| --- | --- | --- | --- |
| `Session`, `step`, `next_epoch`, `may_serve`, `may_ack`, `after_unavailable`, `writer_live` | `rust/crates/replication/src/session/mod.rs`, `session/step.rs` | `writer_session` (new) | No |
| `should_claim`, `PolicyInput` | `rust/crates/replication/src/session/policy.rs` | `writer_session` | No |
| `TermFence::admit`, `claim_term` | `rust/crates/replication/src/admission_step.rs` (exists) | `replica_admission` | No |
| `own_readback_term`, `readback_matches_transaction` | `rust/crates/replication/src/readback_identity.rs` (exists) | `readback_identity`, `native_acknowledgement` | No |
| `stamp` | `rust/crates/tx/src/system_time.rs` (exists) | `system_time` | No |
| `change_step`, `may_publish` | `rust/crates/replication/src/session/activation.rs` | `writer_session` | No (kernel); callers are Codex |
| Multi shell: drive `step`, map effects to `Stream::{seal, append, head, end}` | `rust/crates/db/src/multi/session_shell.rs` replacing RM:421-736 and `cold_sql.rs:206-299` | trace validation (section 5) | **Yes** |
| Default shell: drive `step` from the replica poll loop | `rust/crates/replication/src/driver.rs` (exists) | trace validation | No |
| Activation shell | `rust/crates/server/src/multi/activation.rs` `change` loop | trace validation | **Yes** |

Placing the kernel in `rtdb-replication` lets both modes share it with no new crate: `db` already depends on `rtdb-replication` (`rust/crates/db/Cargo.toml`). The kernel imports nothing async, no `tokio`, no journal types: `Epoch`, `Lsn`, `Actor`, `Mono` are plain integers in the kernel and mapped in the shell.

**Shell budget.** The Multi shell is a loop: wait for the earliest of (`Tick` deadline from `step`, I/O completion), feed the event, run the effects. Target: under 250 lines replacing roughly 600 lines of RM writer control flow. No branch in the shell may test an epoch, a phase or a time; that is checked by a grep gate in step D-S8 (`grep -nE "epoch|Phase::|until|before\(" session_shell.rs` returns only effect dispatch).

### 4.2 Verus laws (`verification/verus/writer_session/laws.rs`)

Each law names its Lean theorem in a comment `// lean: RTDB.Session.Safety.S4`.
- `step_serves_only_after_catch_up` (S4): `ensures may_serve(out.phase, out.applied) ==> out.phase is Writer && out.applied >= end_of(out.phase)`.
- `ack_only_committed_and_applied` (S4): every `Ack { through }` in the output has `through <= out.applied`, `through <= committed_last`, and phase `Writer { e }` with matching `e`.
- `fenced_is_terminal_for_epoch` (S8): after `Fenced`, no `Append`, `Resend` or `Ack` is emitted until a new `Claim`.
- `unavailable_resends_identical_or_withdraws` (S8): `Resend { at }` only with `at == view.head + 1` inside the in-flight group and the same digest.
- `claim_epoch_fresh` (S6): `Claim { e }` implies `e == old.seen + 1` and `out.seen == e`.
- `seen_monotone` (S6).
- `regressed_is_permanent` (S9).
- `stamp_strict` (S7), already in `system_time`; re-stated as a link.
- `should_claim_requires_active_and_preferred` (A4 premise).
- `change_step_appends_at_inspected_plus_one` (A1).
- `may_publish_requires_end_or_lost_majority` (A3).

**Controls** (each must fail its named law): `serve-during-catch-up`; `ack-before-apply`; `ack-other-epoch`; `append-after-fenced`; `resend-from-own-counter` (ignores `view.head`); `claim-at-seen` (no `+1`); `forget-fenced-current` (does not absorb `current` into `seen`); `regress-continue`; `publish-without-end`; `change-without-head-check`; `claim-inactive-incarnation`.

Existing areas keep their controls: `replica_admission` `ignore_sequence_gap` and the stale-term control; `recovered_writer_activation`'s four controls re-pointed at `step`.

### 4.3 Verus-to-Lean links

Each Rust `spec fn` mirrors one Lean definition in a first-order subset; a generated check compares them (00-guarantees §7 "Verus link"), and `#eval` differential tests back the structural link (section 5).

| Rust spec | Lean definition |
| --- | --- |
| `session::step` (split per arm if the translator needs it: `step_fence`, `step_unavailable`, `step_claimed`, `step_applied`, `step_committed`, `step_tick`, `step_confirmed`) | `RTDB.Session.State.step` (same split) |
| `session::next_epoch` | `RTDB.Session.State.nextEpoch` |
| `session::may_serve`, `may_ack` | `RTDB.Session.State.mayServe`, `mayAck` |
| `session::after_unavailable` | `RTDB.Session.State.afterUnavailable` |
| `session::writer_live` | `RTDB.Session.State.writerLive` |
| `policy::should_claim` | `RTDB.Session.Policy.shouldClaim` |
| `activation::change_step`, `may_publish` | `RTDB.Multi.Activation.changeStep`, `mayPublish` |
| `TermFence::admit`, `claim_term` | `RTDB.Log.Kafka.admit`, `claimTerm` |
| `readback_identity::own_readback_term` | `RTDB.Log.Kafka.ownReadback` |
| `tx::system_time` resolve | `RTDB.Session.State.stamp` |

`Phase`, `Event`, `Effect` and `ChangeStep` are enum-valued specs, like LK-T's `Decision`; they need the same projection support LK-T 4.3 asks for. RTDB has no link directory today; the step creates `verification/rtdb/link/` on LK's pattern (`specs.json`, `Equivalences.lean`, one control per side).

---

## 5. Other evidence

### 5.1 Differential and trace replay

1. **Lean `#eval` versus Rust `step`.** A seeded generator (4,096 traces, the PRG W4 template cited in 00-guarantees §7) produces event sequences, including adversarial ones (`Committed` for a foreign epoch, a view with `head < applied`, duplicated `Claimed`). Both implementations must emit identical `(Session, Vec<Effect>)` sequences. Runner: `cargo test --locked -p rtdb-replication session_differential` writes JSON; `lake env lean --run RTDB/Session/Replay.lean` compares.
2. **Shell trace validation.** The Multi DST (`db/src/multi/tests/dst/**`, **[Codex]**) and the default driver traces (`replication/src/driver_trace_tests.rs`, not Codex) record `(event, effects)` at the shell boundary. The recorded effects must equal Lean `step` on the recorded events. This catches a shell that bypasses the kernel.
3. **Log replay.** For Kafka-mode DST runs, record the raw replica partition and check K-R1–K-R4 against `RTDB.Log.Kafka.committed`. For Multi, LK-T's keeper trace replay (LK-T §5) already checks K1–K4; RTDB adds an S3 check that every acked position is in the final `C`.

### 5.2 DST scenarios (both modes where meaningful)

| # | Scenario | Expected | Law |
| --- | --- | --- | --- |
| 1 | Writer crash mid-group; candidate takes over | Acked prefix present; un-acked group `unknown` to clients, resolved by receipt lookup | S3, S8, G10 |
| 2 | Writer partitioned from keepers, still reachable by clients | Its appends fail `Unavailable`; it demotes by `T_self`; successor claims after `T_takeover`; no client sees an ack from both | S2, T1 |
| 3 | LK custody seal on a parked stream, then activation | Successor claims at once, one seal round trip, no wait | S10, LK-T C2 |
| 4 | Two preferred candidates (assignment flap) | At most one `Writer` per epoch; the loser `Fenced`, follower | S2, L4 |
| 5 | Restarted process with stale local epoch | First claim uses `View.epoch + 1`; never `Fenced` at the same epoch twice | S6 |
| 6 | `Unavailable` append that committed a prefix | `Resend` of the identical remainder, single ack | S8 |
| 7 | Named handoff; a third node seals between release and claim | Target falls back; no state is lost | S11 |
| 8 | **Idle database for 10 minutes** | **Zero journal appends**; keepers see confirmations; no LK custody fence | G20.3, L2 |
| 9 | Staged-restore writer idle for `2·QUIET` | Not fenced (confirmations count) | LK-T K3, F6 |
| 10 | Successor publication with predecessor not `End`ed | Refused (`rtdb/activation-conflict`) | A3 |
| 11 | Kafka: zombie leader appends after a higher claim | Its records `Fenced` at every reader; it never acks | K-R1, K-R2 |
| 12 | Kafka: lost record in a term (sequence gap) | Rest of term `Voided`; leader resigns | K-R4 |
| 13 | Clock of the new writer 10 s behind the old | System time still strictly increases; accuracy metric alarms | S7, OD-F8 |
| 14 | Journal head regresses (fault injection) | Session stops with `rtdb/journal-regressed` | S9 |

Rust test filters live in the crate that owns the scenario: Kafka-mode and kernel scenarios in `rtdb-replication` (not Codex); Multi scenarios in `rtdb-db` `multi::tests::dst` (**[Codex]**).

### 5.3 Negative controls (mutation → law that must fail)

| Control | Mutation | Must fail |
| --- | --- | --- |
| `serve-during-catch-up` | `may_serve` true in `CatchingUp` | Verus S4; Lean counterexample; DST 1 |
| `ack-before-apply` | `Ack` on `Committed` | Verus `ack_only_committed_and_applied`; DST 1 (a fresh read misses an acked write) |
| `claim-at-seen` | `next_epoch = seen` | Verus S6; DST 5 |
| `forget-fenced-current` | `seen` ignores `Fenced.current` | Verus `seen_monotone`; DST 5 (livelock of `Fenced` replies) |
| `resend-different` | resend from a recomputed batch | Verus S8; DST 6 (`Conflict`) |
| `regress-continue` | ignore `head < applied` | Verus S9; DST 14 |
| `custody-is-competitor` | treat `Fenced { Custody }` as a quiet-wait | L-bound in DST 3 (latency gate), TLC liveness |
| `quiet-from-minority` | `quiet_ms` from fewer than `f + 1` keepers | Lean quiet lemma; DST 2 variant: live writer taken over |
| `silent-is-quiet` | non-answer counted as quiet | Same |
| `publish-without-end` | `may_publish` true for `Ended` absent | Verus A3; DST 10 |
| `change-without-head-check` | append without `sealed_head == inspected` | Verus A1; activation race test |
| `admit-stale` | drop stale-term branch in `admit` | Verus `replica_admission`; DST 11 |
| `ignore-gap` | drop `Voided` | Verus `replica_admission` `ignore_sequence_gap`; DST 12 |
| `stamp-no-tick` | `stamp = max(obs, prev)` | Verus `system_time`; DST 13 (tie) |
| `renew-by-append` | reintroduce idle `Lease` appends | DST 8 (append count > 0) |

---

## 6. Implementation steps

Gates follow RTDB `AGENTS.md`: crate-scoped `cargo test --locked -p <crate> <filter>` only, never Gradle, no workspace builds; format changed files only (no workspace `cargo fmt`). Lean gates: no `sorry`, `#print axioms` standard only. Verus gates: area green with `min_verified_functions` set and every control failing at its declared function.

| # | Step | Files owned | Gate | Codex lane? |
| --- | --- | --- | --- | --- |
| D-S0 | Spec text | `dev/doc/rtdb-multi-writer-driven.md` §1 "Writers", §2.2 A7, §4.1 records, §4.2, §4.6 (grant expiry text), §4.10, §4.12, §5; `dev/doc/structural-redesign.adoc` Coordinates (strict time, OD-4); `allium/rtdb-multi.allium` (delete D4, D11 invariants) | Owner approves OD-F1–F10. No remaining sentence makes a lease, permit or clock a precondition of a commit | Doc only, but describes Codex code: **coordinate** |
| D-S1 | Lean fence and session safety | `verification/rtdb/{lakefile.lean,lean-toolchain}`, `RTDB/Log/Fence.lean`, `RTDB/Session/{State,Safety,Policy}.lean` | S0–S11 proved for `Sys ⊤`; counterexamples of 3.1 close | No |
| D-S2 | Lean Kafka instance | `RTDB/Log/Kafka.lean`; delete `verification/multi/lean/FencedTermAdmission.lean` after port | K-R1–K-R4 proved; `FencedLog` instance compiles | No |
| D-S3 | Lean Logkeeper instance and activation | `RTDB/Log/Logkeeper.lean` (Lake dependency on LK `lean/` at a pinned **main** SHA), `RTDB/Multi/Activation.lean` | A1–A5 proved; LK theorems imported, not restated | No (Lean only) |
| D-S4 | Rust kernel | `rust/crates/replication/src/session/{mod,step,policy,activation}.rs`, `rust/crates/replication/src/lib.rs` (module), `verification/verus/writer_session/{area.json,laws.rs,proof.rs}` | `cargo test --locked -p rtdb-replication session`; Verus `writer_session` green, all 11 controls fail | No |
| D-S5 | Default-mode shell and D9/D10 deletions | `rust/crates/replication/src/{driver.rs,promotion.rs,recovery_promotion.rs,logs.rs,tests.rs,driver_trace_tests.rs}`, `rust/crates/storage/src/log/mod.rs`; `verification/verus/{replica_admission,recovered_writer_activation}/area.json` | `cargo test --locked -p rtdb-replication driver`; `cargo test --locked -p rtdb-storage log`; both Verus areas green with controls re-pointed; `git grep fences_writer_terms` empty | No |
| D-S6 | Links | `verification/rtdb/link/{specs.json,Equivalences.lean,controls.json}`; `RTDB/Session/Replay.lean`; differential test in `rtdb-replication` | All rows of 4.3 linked, one control per side fails; 4,096-trace differential equal | No |
| D-S7 | Logkeeper contract (Logkeeper repository, LK boundary 5 owner) | LK `contract/src/lib.rs` `View.quiet_ms`, `Fenced { current, tenure }` (LK OD-T4), holder confirmation as activity (LK OD-T5) | LK `journal_contract::conformance` passes; LK-T T3, T10 done | Not RTDB |
| D-S8 | Multi writer shell | `rust/crates/db/src/multi/session_shell.rs` (new), `rust/crates/db/src/multi.rs` (delete RM:421-736 control flow, `Lease`, `competing_seal`, `candidate`, `last_allocated`), `db/src/multi/{cold_sql.rs,read_fence.rs,handoff.rs}`, delete `db/src/multi/keeper_clock.rs`; `rust/crates/format/src/journal` (`Record::Lease` removed, `WriterRelease { to, token }`); `rust/crates/db/src/replay.rs` lease arms | `cargo test --locked -p rtdb-db multi::` scenarios 1–10, 13, 14; DST 8 shows zero idle appends; shell grep gate (4.1); trace validation equals Lean `step` | **Yes** (`db/src/multi/**`); `format` and `replay.rs` outside the lane but on its wire: **coordinate** |
| D-S9 | Activation: `End` before publish, permits off the mutation path | `rust/crates/server/src/multi/activation.rs`, `activation/{clock.rs,recovery.rs,recovery_work.rs,operator.rs}`; `rust/crates/db/src/{journal.rs,serving_authority.rs}` | `cargo test --locked -p rtdb-server multi::activation`; DST 10; `HOLDER_WINDOW` and `GrantExpiry` absent unless OD-F3(b) | **Yes** |
| D-S10 | Hosted handoffs and directory epoch | `rust/crates/multi/**` (`admin/holder_handoff.rs`, `application.rs`), `server/src/multi/**` handoff commands; `flight-sql` Store handoff adapter | `cargo test --locked -p rtdb-multi handoff`; DST 7; Verus `holder_handoff` retired | **Yes** (except `flight-sql`) |
| D-S11 | Retire ordered writer grants (if OD-F4(b)) | RTDB `db/src/multi/ordered_writer.rs`, `journal-logkeeper/src/{lib.rs,history.rs}`; Logkeeper `history/src/grant.rs`, `src/stream/writer/grants.rs`, `Grant`/`Stabilize` link kinds | RTDB pin moves to a Logkeeper **main** commit without grants; `git grep -n "WriterGrant\|GrantChange"` empty in both repositories | **Yes** + Logkeeper |
| D-S12 | `RTDB.tla` takeover | `verification/tla/RTDB.tla` (from `Kernel.tla`), `RTDB_takeover.cfg`, control cfgs | Invariants S1–S3, S8 hold; `<>Writer` under `WF`; `custody-is-competitor`, `no-fairness` controls fail | No |
| D-S13 | Lean liveness | `RTDB/Liveness/Takeover.lean` | L1–L4, T1, K-L1 proved over LK `PartialSync` | No |
| D-S14 | Retire models | `verification/tla/{WriterClockLease*,LeaseAdmission*,PlacedServingAuthority*}`, `verification/multi/tla/RTDBServingFailure*`, `RTDBReplayPermitLegacyWriter.cfg`, `verification/multi/lean/{Quorum,ServingFailure}.lean`, Verus `holder_handoff`, `member_probe` (move) | Each retired property has a row in the traceability table pointing to its new law | Partly (**Yes** for multi TLA tied to hosted code) |

Order: D-S0 → D-S1 → (D-S2 ∥ D-S3) → D-S4 → D-S5 and D-S6 → D-S12, D-S13 (no Codex dependency). D-S7 (Logkeeper) gates D-S8. D-S8 → D-S9 → D-S10. D-S11 needs OD-F4 and both repositories. D-S14 last. Everything up to D-S7 lands without touching the Codex lane; D-S8–D-S11 are proposals for that lane.

---

## 7. Owner decisions

**OD-F1. The takeover trigger is keeper-observed quiet, and holders renew by confirmation** (changes MW §4.1 `Lease`, §4.2 Takeover steps 1 and 6, `WriterRelease` fields; LK-C `View`; LK G14.3 corollary text).
- (a) Today: durable `Lease { until }` appended every `lease/2`, candidate waits `until + drift` on its own clock after keeper clock attestation.
- (b) `View.quiet_ms` (majority-min of keeper `idle_ms`) from LK; holders confirm with `head(Linearizable)`; candidates claim when `quiet_ms ≥ T_takeover`. No durable writes for idleness.
- (c) (a), but park every idle database so leases run only while active.
**Recommend (b).** It removes the only cross-process clock comparison in takeover, makes G20.3 true, and turns RTDB's takeover rule and LK's custody guard into one observation with two thresholds. (c) still writes for read-only traffic and keeps the drift parameter. Needs LK agreement (D-S7).

**OD-F2. Successor publication requires the predecessor's `End`; serving permits leave the mutation path** (changes MW W3, W4, §4.6 "All serving grants use one elapsed-clock contract", `RTDB_ACTIVATION_WRITE_GRANT_EXPIRY`). **Recommend yes.** `End` is a log fact any verifier reads (LK G8, G10); a permit is a clock window. **[Codex]**

**OD-F3. Defence against a mistaken loss declaration** (operator declares loss while a majority is only partitioned).
- (a) None beyond A3's premise: the declaration must name `≥ n − f` members lost in the LK A-store sense; a mistaken declaration is outside the fault model.
- (b) Keep one rate-bounded incarnation check on the declared-loss path only: a writer confirms "incarnation still active" on the control stream every `g_act` and demotes after `T_act`; the declaration publishes only `T_act(1+ρ)/(1−ρ) + Δ` after recording closure. A Lean timing lemma states it under A-sync(ρ); no theorem of S/A depends on it.
- (c) (b) on every path.
**Recommend (b).** The theorems stay clock-free, critical infrastructure gets defence in depth exactly where an operator judgement enters, and the cost is one control read per `g_act` per process (batched per shard), not per mutation. (c) re-creates today's permits.

**OD-F4. Retire the journal-level ordered writer grants** (Logkeeper `1a2597f3`…`3d050912`; RTDB `8db5bf9f38`, post-pin).
- (a) Keep them: the journal orders and validates writer grants with `expires`/`elapsed` values that RTDB judges.
- (b) Retire them: writer policy stays in RTDB records (`WriterRelease { to, token }`), and "voter replacement keeps the writer" comes from the custody tenure (LK-T K4, C2).
**Recommend (b).** (a) contradicts LK-T §2.1 and LK G13 in spirit, puts clock values in the signed chain, and duplicates RTDB policy in a second repository. Logkeeper was never deployed, so a hard cutover costs nothing in compatibility. **[Codex]** + Logkeeper owner.

**OD-F5. One session kernel for the Multi writer, the cold SQL writer and the default leader, in `rtdb-replication`.** **Recommend yes.** Placement keeps the kernel outside the Codex lane so it can land and be proved first.

**OD-F6. One handoff: `WriterRelease { to, token }` plus `claim_exact`** (confirms OD-18's `handoff(d, from_epoch) → { cut, last_writer }`; replaces MW §4.12's four protocols and Store writer generations). **Recommend yes.** **[Codex]**

**OD-F7. Delete `Log::fences_writer_terms` / `holds_writer_grant` and the placed-holder hooks of the default driver.** **Recommend yes**; no production `Log` implements them (F8).

**OD-F8. System-time accuracy across takeover becomes a monitored quality** (changes MW §4.2 "Clock agreement": "A candidate needs a majority to attest before it picks an epoch and seals"). Strictness stays a theorem (S7). LK G12 `stamp` remains available as a health metric and alarm. **Recommend yes**, per OD-2.

**OD-F9. Adopt LK OD-T1–T6, T9, T12 from the RTDB side; replace OD-T11.1 by OD-F1; keep OD-T11.2 as S6; set `QUIET ≥ 4·T_takeover` in every genesis RTDB builds and check it at start (LK O-R3).** **Recommend yes.**

**OD-F10. Liveness assurance: Lean bounded-response L1–L4 and T1, with `RTDB.tla` as TLC cross-check.** **Recommend yes**, matching LK OD-T10.

Not owner decisions (no product guarantee changes): S9 turning the W2 replay check into a fail-closed fault in Multi; the shell grep gate; model retirements in 3.5.

---

## 8. Conflicts and cross-repository notes

### 8.1 Post-pin ordered writer grants (OD-F4)

At RTDB `79843c049f` and Logkeeper `521ad12d` (LK-T's snapshot) there is no journal grant. Both `main` branches now carry one. Its stated invariant (`allium/rtdb-multi.allium`, `8db5bf9f38`): "A managed journal stream persists a recovery ballot separately from the logical writer generation… Acquisition, renewal, and release are conditional at the exact stabilized cut and share one order with application writes… RTDB waits for the recorded predecessor deadline before admitting the successor." The first sentence is the custody tenure's purpose. The second is what RTDB's own records already give, since they are in the stream's single order. The third is the wall-clock lease this draft deletes. This draft and LK-T agree on the target; the implementation has diverged, so OD-F4 must be settled before D-S8.

### 8.2 Text conflicts found

- MW §4.2's guarantee table maps G2 to "The Logkeeper fence (W1) plus the RTDB lease and serving permit (W3)". Under S0, only W1 is a fence.
- MW §2.2 A7 and §4.2 Failures say the repairer "may fence a quiet live writer (D10)". Under LK-T K1 and L4 plus O-R2 met by confirmations, a policy-conforming RTDB writer is never fenced by Logkeeper (LK-T C1).
- MW §1 "Placement" says "the repairer handles streams idle for 60 s"; with OD-F1 RTDB chooses `QUIET` per genesis (LK OD-T2).
- `MultiDatabase::new` refuses `lease ≤ 2·drift` (RM:250-256): a configuration rule for a mechanism this draft deletes.
- TOUR line 24 calls XTDB "strictly serializable"; in default mode that needs G5.3's fresh mode (OD-3), which this boundary supplies only for the writer-side confirmation and the follower `head` read.

### 8.3 Traceability (old → new)

| Old | New |
| --- | --- |
| MW W1 | LK G2 (consumed); S1 |
| MW W2 | S9 (Multi), K-R1 (Kafka) |
| MW W3 | Deleted from the mutation path (OD-F2); OD-F3(b) on declared loss |
| MW W4, W5 | A3 (`End`) |
| MW Takeover steps 1–6 | `should_claim` (1), `Observed` (2), S6 (3), `Claim` (4), S4 (5); step 6 deleted (OD-F1) |
| MW A1'–A3' | A1 |
| MW §4.2 "Clock agreement" | OD-F8; T1 for serving staleness |
| TOUR "Leader election and handover" | K-R1–K-R3, K-L1 |
| R-G2 (writer column) | S0–S3 (mechanism laws under G1, G3, G17) |
| R-G2 (activation column) | A1–A5 (G16) |
| REC S5 ("writable only after … epoch confirmation") | S4 |
| LK-T O-R1, O-R2, O-R3 | `should_claim`; confirmations at period `g`; OD-F9 |
| LK-T C1, C2, C3 | L2, S10, S11 |
