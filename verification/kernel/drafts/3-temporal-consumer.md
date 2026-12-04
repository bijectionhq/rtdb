# Boundary 3: the temporal resolver (consumer-first draft)

2026-12-02. Lens: **consumer-first**.
RTDB snapshot: `origin/main` `79843c049f`, read only through `git show`, `git ls-tree` and `git grep`.
`origin/main` has since moved to `4c85434948`; `git diff --stat 79843c049f origin/main` touches none of the files this draft cites (`rust/crates/{temporal,types/src/time.rs,query/src/scan.rs,query/src/accelerate.rs,tx/src/system_time.rs,tx/src/resolver.rs,node/src/session.rs,search,maintenance}` and `verification/**`), so every citation holds at both commits.
Nothing was built or run.

Inputs: the converged guarantee list `/Users/sachaichbiah/code/rtdb-kernel-design/00-guarantees.md` (cited as **00**, with its G-, OD-, DEC- and row numbers) and its source abbreviations (**SR**, **FV**, **CAT**, **PRG**, **VR**, **TOUR**, **MW**, **RR**).
Logkeeper's `00-guarantees.md` and `2-takeover.md` were checked for time clauses; the only one that touches this boundary is LK G12 `stamp` (physical time lives outside stream state), which confirms that RTDB system time is a history coordinate, not a physical clock.

---

## 0. The answer in one paragraph

Consumers observe the temporal resolver through five things: the rows a `FOR SYSTEM_TIME` / `FOR VALID_TIME` query returns, the four period columns (`_valid_from`, `_valid_to`, `_system_from`, `_system_to`), the default "now" view, the system time recorded for their writes, and the effect of `ERASE`.
Every one of them is a function of three pure kernels: **`assign`** (the system time of the next batch), **`select`** (the read basis from the statement and the admitted cut) and **`resolve`** (the visible history of each entity under that basis).
The repository already has the right core (a verified ceiling algorithm in `rust/crates/temporal`, verified system-time smoothing in `rust/crates/tx/src/system_time.rs`), but it carries **five resolver implementations, four independent references** and positional machinery that exists only because owned publications could tie in system time.
Under 00 OD-4 (strict system time) the positional cut and the system-time cut coincide, so the resolver needs no event positions and the owned and archive paths can go.
Taking the consumer view also exposes three needs no current document states: **read-your-writes under the default valid time fails in default mode** when the reader's clock is behind the cut, **an unbounded client-supplied system time can push a database's clock into the future for everyone** (breaking default reads and the G10 retry window), and the **row decomposition of range answers is unspecified** even though clients count and read those rows.

---

## 1. Guarantees this boundary delivers, and its assumptions

### 1.1 Who observes what (consumer table)

| Observer | What they observe | What they rely on | Source |
| --- | --- | --- | --- |
| SQL client (pgwire, Flight SQL, ADBC, embedded) | Rows of a temporal query; `_valid_*`/`_system_*` columns; `NULL` for open ends | One bitemporal semantics on every node and tier; open end = `NULL` | `query/src/scan.rs` `resolved_text` (`_valid_to`/`_system_to` at `Timestamp::MAX` → missing); TOUR "Bitemporal resolution"; CAT TIME01–TIME03 |
| Same client, default query | "Current" rows at the default valid time (the query clock) and the cut's system time | Reads its own writes (G5.2) | `query/src/scan.rs` `bounds` (Default valid → point at `current_time`; Default system → point at the cut); `tx/src/resolver.rs:1549` (default `valid_from` = the batch's system time) |
| Writing client | The system time of its batch (receipt, `_system_from`) | Strictly increasing per database; a supplied time is admitted or the batch aborts | SR owner decisions 1–2; Verus `system_time`; Lean `SystemTime.lean` |
| Client using `ERASE` then reinserting | Erased versions gone at every system and valid time; reinsertion visible normally | No resurrection | CAT TIME07, TIME08; FV TIME-2, acceptance A05 |
| Auditor | `FOR SYSTEM_TIME AS OF t` and `FOR SYSTEM_TIME ALL` answers; repeat runs | The past, once recorded, does not change except by a recorded `ERASE`; an `AS OF t` answer reveals nothing committed after `t` | G1.3, G4, G6.2, G11; not stated anywhere today (section 1.4) |
| Operator | Same answers before and after compaction, recovery, failover, format change, search acceleration | Representation independence | G4; TOUR lifecycle step 3; PRG W4, W5 |
| Hosted tenant / other sessions of the same database | System time of the shared database | No session can corrupt the database's clock for others | G1.4 accuracy clause; G10.4 (window measured in system time) — not protected today (section 1.4, OD-T1) |
| Bijection | Exact-cut reads (Funrun "reads through the Conductor at an exact RTDB basis", `dev/doc/rtdb-multi-bijection.md`); retry window | Exact cut = exact answers (G5.4); system time is **not** a physical deadline clock (00 OD-11, LK G12) | 00 G5.4, G10, G21 |

### 1.2 Guarantees delivered

| G-id | What this boundary owns | Clause |
| --- | --- | --- |
| **G4** | The temporal part of `Ref`: two axes, half-open intervals, `PUT`/`DELETE`/`ERASE` precedence, correction scope, per-entity isolation, no resurrection; equality of every specialised temporal path with the general one | 00 G4 (replaces CAT TIME01–TIME12, FV TIME-1, TIME-2 query half, `TemporalPointRefinement`) |
| **G1.4** | System-time assignment: recorded once, strictly increasing, `max(observation, prev + 1)` for automatic time, admission rule for supplied time; never re-sampled | 00 G1 clause 4, OD-4 |
| **G11.1** | Fresh views behave as if erased versions never existed, at every requested system and valid time | 00 G11 clause 1 |
| **G5.1, G5.5** (semantic half) | One cut per read: events after the cut have no effect; a system-time cap filters *within* the cut and never selects another | 00 G5 clauses 1 and 5 |
| **G13** (local) | Out-of-order input, overflow and unrepresentable bounds are typed refusals; a needed but unreadable event refuses rather than resolving without it | 00 G13.2 |

Contributes to, but does not own: **G2** (`assign` is part of the batch decision), **G8** (replay reuses the recorded time, so replay is deterministic), **G10.4** (the retry window is measured in the system time this boundary assigns), **G11.2** (the refusal after the erasure deadline is raised by the payload/key shell, not by the resolver; OD-T4).

### 1.3 Assumptions

| ID | Assumption | Where it comes from |
| --- | --- | --- |
| A-det | `assign`, `select`, `resolve` are pure and deterministic | 00 A-det |
| H-serial | The resolver is given events of **one** committed history `H_d`; each batch carries its recorded `t_i` and its operations in original order | 00 G1 (owned by the Log/Apply boundaries) |
| H-strict | `t_i` strictly increases with position (00 OD-4) | 00 G1.4; ST1 below proves `assign` gives it |
| R-complete | For each scanned entity, the representation delivers exactly the events of `H_d[..c]`, newest first by `(t, ordinal)`, or refuses | 00 P4 (`α`); this boundary only **checks** order (it already refuses `xtdb/unsorted-events`) and states the completeness obligation the Repr boundary must prove |
| A-clock | Used only by the *accuracy* of automatic system time and the default query clock; **no law in section 3 depends on it** | 00 A-clock |

### 1.4 Consumer findings: guarantees nobody relies on, and needs nobody states

**Relied on by nobody (delete or move, section 2.3):**
- A positional cut *separate* from the system-time cut inside the resolver (`temporal::event_applies_at_cut`, `query::scan` `position_mask`, `transaction_cut`). It exists because "Owned publications use distinct history coordinates" while "Temporal SQL system time is nondecreasing and may tie" (SR owner decision 1, SR Coordinates). With strict time the two cuts are the same set of events (theorem ST8).
- `EventOp::Redacted` and `ResolvedImage::Erased` ("The payload-free image of one original owned assertion", `types/src/time.rs`). Only the owned path produces them.
- The archive-history projection that replaces the system axis by transaction position (`query/src/scan.rs`, `ARCHIVE_TX_FROM`/`ARCHIVE_TX_TO`; "Only the authenticated stage admits this projection", PRG W4). Its only reason is "Distinct puts at one SQL time keep their separate positional intervals" — ties again.
- The non-budgeted `PolygonCalculator` / `HistoryResolver::new` path. It duplicates `AdmittedPolygonCalculator` minus memory admission; production uses it only through `visibility`/`resolve_ordered` (search index build, `search/src/file/write.rs:258`).
- Per-partition `TimeBasis` tokens read "against the snapshot it opens" (`node/src/sql_snapshots.rs` `read_at`): a time vector, not a cut, already deleted by SR ("Timestamp-vector snapshot tokens") and 00 OD-6.
- Clock slots, grid readings, receiver clocks, acceptance-relative terms and funded seats in `tx/src/system_time.rs` (00 row 10). No temporal-query consumer reads them.

**Needed but unstated (new laws in section 3, owner decisions in section 7):**
1. **Read-your-writes under the default valid time (T-RYW).** A write's default `valid_from` is its system time `t_i` (`tx/src/resolver.rs:1549`); a default read is `VALID_TIME AS OF` the query clock `q` (`scan.rs` `bounds`). If `q < t_i` the client's own acknowledged write is invisible even though the cut contains it. Multi already evaluates "at the later of the sampled receiver clock and the cut's system time" (MW line 603 at `79843c049f`, line 606 at `origin/main`; `node/src/session.rs` `#[cfg(feature = "multi")]` `current_time.max(journal.view.cut.system_time)`). **Default mode does not**: a follower whose clock is a few milliseconds behind the leader breaks G5.2. OD-T2.
2. **Bounded clock poisoning (ST7).** "A supplied time … may lead the source-log append observation, and later automatic assignments are smoothed past it" (SR owner decision 2). One session supplying `9999-12-31` moves the database's system time into year 9999 for every later batch: default-valid reads stop seeing new rows (item 1), `CURRENT_TIMESTAMP` in writes reads 9999, and the G10 retry window (measured in system time, 00 OD-8) expires every in-flight key at once. A supplied time at `i64::MAX` makes the next automatic assignment fail with `xtdb/time-overflow` (`automatic_time` returns `None`; `Resolver::smooth` propagates it with `?`), so the database stops accepting writes. OD-T1.
3. **Settled past (T-SETTLED) and no future leakage (T-NOLEAK).** An auditor needs "an `AS OF t` answer with `t ≤ t_c` never changes except by a recorded `ERASE`", and "`_system_to` under a cap never reveals a supersession after the cap". The code has both properties (ceilings come only from events below the cap: `event_step::applies`), but no document states them, and the search path computes rectangles under unbounded time (`temporal::visibility`), so the second needs a law and a control there.
4. **Canonical row decomposition (T-ROWS).** FV leaves it open ("When fragment decomposition is an implementation detail, compare the induced point observations"), but clients see it: a `FOR VALID_TIME ALL FOR SYSTEM_TIME ALL` query returns one row per fragment, and the count and endpoints are observable. Today the range path splits a version's rows at every later event's valid-time breakpoint, even where its `_system_to` is the same on both sides, while the point paths return the maximal interval. OD-T3.
5. **What "erased under view" refuses (G11.2).** Physical erasure destroys a key *generation* (00 G12.4), so after `D` an old view may refuse even when it reads no erased entity (its pages share the generation). G11.2 says only "a read that needs erased material fails". OD-T4.
6. **Reference coverage.** The only Lean reference with a generated cross-check (`lean/History.lean` `point`, `lean/Trace.lean`) covers *point* answers only. Its 4,096 expected values are computed by a fourth, Python reference inside `verification/run.py` (`write_generated_temporal_trace`: 128 cases × 32 observations, commits 1–5, point system and point valid). No reference covers row fragments, `_system_to`, caps below the cut, supplied times or empty selections.

---

## 2. The minimal kernel

### 2.1 State

The kernel has **no persistent state**.
`assign` reads the predecessor's recorded time; `select` and `resolve` are functions of the admitted cut's events and the statement.
The only state is transient and per entity: the **ceiling** (a step function from valid time to the earliest superseding system time seen so far) plus an "erased" flag, exactly as `temporal::CalculatorState` / `Ceiling` today.
It is created per entity and dropped at the next entity, so it never outlives a read.

### 2.2 Primitives (exact signatures)

Three primitives. Everything else in section 2.3 is deleted, moved, or becomes a theorem that it equals one of these.

**T1 `assign` (system time of the next batch; G1.4, part of 00 P2).**
```lean
-- RTDB.Core.History.Time
abbrev Time := Int                       -- one chronon = 1 µs; Rust `Timestamp(i64)`
def Time.open : Time := 2^63 - 1         -- reserved "never/open"; Rust `Timestamp::MAX`
inductive TimeRequest
  | atLeast (t : Time)                   -- automatic (append observation) or a corrected external hint
  | exact (t observed : Time)            -- client-supplied system time, with the append observation
inductive TimeRefusal | notAfterPredecessor | leadsTooFar | exhausted
def assign (lead : Option Nat) (prev : Option Time) : TimeRequest → Except TimeRefusal Time
```
```rust
// rust/crates/tx/src/system_time.rs (sans-IO)
pub(crate) enum TimeRequest { AtLeast(i64), Exact { time: i64, observed: i64 } }
pub(crate) enum TimeRefusal { NotAfterPredecessor, LeadsTooFar, Exhausted }
pub(crate) fn assign(lead: Option<u64>, previous: Option<i64>, request: TimeRequest) -> Result<i64, TimeRefusal>
```
`AtLeast(x)` returns `max(x, prev + 1)` (or `x` at genesis); `Exact{t, o}` returns `t` iff `prev < t` and (if a lead bound `Λ` is configured, OD-T1) `t ≤ o + Λ`; any result `≥ Time.open` is `Exhausted`.
A refused `Exact` aborts the batch, which still occupies its position with an `AtLeast(observed)` time (today's behaviour: Lean `SystemTime.chosen` falls back to `automatic`).
This one function replaces `advances`, `automatic_time` and `external_time` (the external path is `AtLeast(hint)`).

**T2 `select` (the read basis; G5.1, G5.5, TIME12).**
```lean
-- RTDB.Core.Temporal.Basis
structure Span where lo : Time; hi : Time; ok : lo ≤ hi      -- half-open [lo, hi); lo = hi is empty
inductive Sel | default | all | at (x : Time) | fromTo (a b : Option Time) | between (a b : Option Time)
structure Basis where
  cut   : Time        -- t_c, the recorded system time of the last batch in the admitted cut
  sys   : Span        -- system-time selection, already intersected with (-∞, cut + 1)
  val   : Span        -- valid-time selection
def queryClock (observed : Time) (explicit : Option Time) (cut : Time) : Time   -- OD-T2: max(·, cut)
def select (cut : Time) (q : Time) (sys val : Sel) : Basis
```
```rust
// rust/crates/temporal/src/basis.rs (new, sans-IO; the async expression evaluation stays in query)
pub fn query_clock(observed: Timestamp, explicit: Option<Timestamp>, cut: Option<Timestamp>) -> Timestamp
pub fn select(cut: Option<Timestamp>, clock: Timestamp, system: Selection, valid: Selection) -> Result<TemporalBounds>
pub enum Selection { Default, All, At(Timestamp), FromTo(Option<Timestamp>, Option<Timestamp>), Between(Option<Timestamp>, Option<Timestamp>) }
```
`select` is the pure part of today's `query/src/scan.rs` `bounds` and `dimension` (l. 4134 onwards), with its existing rules: default system = point at `cut`; default valid = point at `q`; `BETWEEN` is inclusive; reversed bounds give an empty span; a system selection starting after `cut` becomes the point at `cut` ("Any non-empty system-time range starting after the basis sees the state current at the basis").
`clamp_valid_time` moves out of the resolver into the projection (section 2.3, row 10).

**T3 `resolve` (the visible history; G4 temporal part, G11.1).**
Reference (Lean, the definition clients are promised):
```lean
-- RTDB.Core.Temporal.Event / Ref
inductive Op (V) | put (v : V) | delete | erase
structure Event (V) where iid : Iid; t : Time; ord : Nat; op : Op V; span : Span   -- span ignored for erase
def prec (e : Event V) : Time × Nat := (e.t, e.ord)                                   -- lexicographic
def inCut (b : Basis) (e) : Bool := e.t ≤ b.cut                                       -- all ops, incl. erase
def applicable (b : Basis) (e) : Bool := e.op = .erase ∨ e.t < b.sys.hi               -- cap filters put/delete only
def live (es : List (Event V)) (b : Basis) (k : Iid) : List (Event V)                -- events of k in cut, newer than k's latest erase, applicable
def winnerAt (es) (b) (k) (s v : Time) : Option (Event V)                              -- max prec over live with e.t ≤ s ∧ v ∈ e.span
def valueAt  (es) (b) (k) (s v) : Option V                                             -- put ↦ value; delete/none ↦ none
def ceilingAt (es) (b) (e : Event V) (v : Time) : Time                                 -- min t' of live e' with prec e' > prec e, v ∈ e'.span; else Time.open
structure Row (V) where event : Event V; valid : Span; system : Span                  -- system = [e.t, ceilingAt …)
def rows (es) (b) : List (Row V)    -- canonical fragments (T-ROWS, OD-T3), filtered to those meeting b.sys × b.val
```
Implementation (Rust, verified): one streaming step per event, per entity, newest first.
```rust
// rust/crates/temporal/src/lib.rs
pub struct EntityResolver { /* CalculatorState<Ceiling> */ }
impl EntityResolver {
    pub fn new(bounds: TemporalBounds) -> Self;
    /// Ceiling cells the next event needs; the shell reserves memory for them before calling `step`.
    pub fn required(&self, event: &EventHeader) -> Result<usize>;
    /// Refuses `xtdb/unsorted-events` on order violation before changing state.
    pub fn step(&mut self, event: &EventHeader, emit: impl FnMut(Image, Rectangle) -> Result<()>) -> Result<()>;
}
pub enum Image { Value, Absent }      // `Erased` deleted (OD-T4)
```
Two specialisations stay because the hot path ("for as-of-now queries, we can usually skip all bar the most recent event for each entity", TOUR) needs them, but each is a **theorem**, not a second semantics:
- `PointSystem` (today `PointSystemCoverage`): at a point system time only coverage matters, so the ceiling collapses to a set of covered valid spans. Law T11a.
- `point(bounds)` (today `query::scan::AsOfResolver`, moved into `temporal`): point system and point valid, with early stop at the first covering event. Law T11b.
- `covers_history` early entity skip (`query/src/scan.rs:1178`) moves with it. Law T11c.

`EventHeader` loses nothing structurally, but the resolver's precedence becomes `(system_from, commit_position)`: `position` (transaction, ordinal) is no longer read by the resolver (it may stay as provenance for G18's record binding).

### 2.3 Deleted, merged, moved

**[Codex]** marks code inside the Codex lane `codex/funded-recovery-hosted-integration` (`server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement).
**[row n]** refers to 00 section 6.

| # | Mechanism (where) | Why no guarantee needs it | Verdict and destination |
| --- | --- | --- | --- |
| 1 | `PolygonCalculator`, `Polygon`, `HistoryCalculator::Legacy`, `HistoryResolver::new` (`temporal/src/lib.rs:179`, `:464`); callers `conformance/src/controls.rs:90`, `index/tests/live_index.rs:568`, `maintenance/tests/merge.rs:684`, `resolve_ordered`, `visibility` | Same function as the admitted calculator without memory admission | **Delete**; callers use `EntityResolver` with a budget. `visibility` keeps its signature |
| 2 | `query::scan::AsOfResolver`, `covers_history`, `skip_entity` decision (`query/src/scan.rs:1178–1232`), used also by `query/src/accelerate.rs:187` `resolve_located_point` | A specialisation living outside the temporal crate, checked only by one fixture test (`point_and_history_resolution_agree_on_fragment_bounds_and_disclosure`) | **Move** into `temporal::point` with Verus area and Lean theorem T11b/T11c |
| 3 | `event_applies_at_cut`, `event_step::position_visible` (`temporal/src/lib.rs:9`, `event_step.rs`); scan `transaction_cut` and `position_mask` (`scan.rs:3738`, `:3743`) | Positional cut ≠ time cut only under ties (00 OD-4); its erase clause ("an erase … applies" beyond the cut, Verus `exact_cut_excludes_a_later_position_and_applies_erasure`) contradicts G5.1/G11.2 for ordinary reads | **Delete** with 00 row 7 (owned paths) and OD-4 |
| 4 | `EventOp::Redacted`, `ResolvedImage::Erased`, `rtdb.temporal/erased-assertion` (`types/src/time.rs:144`, `temporal/src/lib.rs:451`, `scan.rs` `AsOfResolver`) | Owned per-assertion erasure only; G11.2 is enforced where payloads and keys are read | **Delete** from the kernel; the erased-under-view refusal belongs to the payload/key shell (OD-T4) |
| 5 | Archive-history projection (`scan.rs:1802`, `:3680`, `:3877`; `types/src/time.rs` `ARCHIVE_TX_FROM`/`TO`) | Exists to separate tied SQL times by position | **Delete** with 00 row 7 and OD-4 (owned "frozen archive") |
| 6 | Keyed owned resolvers (`scan.rs` `keyed`, `identities` map, `owned_entity_key`), `query/src/owned_range_order.rs` and its control in Verus `temporal_admission` | Owned surface (MW §0 retires it) | **Delete** or **move** to the Store adapter as ordinary batches (00 row 16) |
| 7 | `system_time.rs`: `advances`, `automatic_time`, `external_time` | Three spellings of one rule | **Merge** into T1 `assign` |
| 8 | `system_time.rs`: `next_grid_reading`, `owned_deadline_is_live`, `acceptance_relative_time`, `owned_point_matches`, `clock_slot_admits`, `clock_slot_contains`, `accepts_clock_lineage`, `original_funded_seat`, `clock_slot_time`, `clock_slot_wait`, `clock_slot_reading`; callers `tx/src/decision_clock.rs`, `tx/src/resolver.rs:448–529` | Clock domains (00 row 10) and funding (00 row 5, OD-11) | **Delete** / **move to Bijection**. `tx` is not Codex, but the receiver and funded callers are **[Codex]**-adjacent: coordinate |
| 9 | Ties at equal system time across batches (SR Coordinates "may tie", "Equal-time overwritten events remain identifiable at their positional cuts", "A superseded equal-time event has no positive-length SQL system-time interval") | 00 OD-4 | **Delete** from SR Coordinates; intra-batch order remains via `ord` |
| 10 | `clamp_valid_time` inside the resolver (`TemporalBounds::admit_fragment` clamp flag, `HistoryResolver` field) | A projection (`valid ∩ query valid`), not a visibility decision | **Move** to the projection step in `query`; the kernel always returns unclamped rows |
| 11 | Basis arithmetic inside the async scan (`scan.rs` `bounds`, `dimension`) | Pure, consumer-visible rules buried in an operator | **Move** to `temporal::basis::select` (T2); `query` keeps expression evaluation |
| 12 | Two query-clock rules: Multi `max(clock, cut)`, default wall clock (`node/src/session.rs`, `#[cfg(feature = "multi")]` block near l. 693) | T-RYW needs one rule in both modes | **Merge** into `temporal::basis::query_clock`, called by `node` **[Codex]** |
| 13 | `bijection.at` world clock as a session parameter that sets `current_time` (`node/src/session.rs:344`, `:466`, `:522`, `:545`, `:755`) | A Bijection application concept in the engine session | **Move** to the Bijection adapter, which passes an explicit query clock (`Exact` statement clock, already supported as `options.clock_time`) **[Codex]** |
| 14 | Kani harnesses `temporal/src/proofs.rs`, `temporal/tests/proofs.rs` | A ninth proof tool; same properties as Verus `ceiling`/`interval_intersection` | **Port** to Verus laws, then delete |
| 15 | Python expected values in `verification/run.py` `write_generated_temporal_trace` | A fourth reference | **Replace** by expectations computed by the Lean reference (`#eval`) |
| 16 | Search rectangle visibility (`search/src/rectangle.rs`, `search/src/accelerate.rs` `RectangleScratch`, `judge_key`) | Needed (accelerator), but a separate temporal algorithm | **Keep** as a derived representation (00 P4) with law T11d and the no-leak control |
| 17 | Compaction same-time normalisation and recency (`maintenance/src/merge.rs` `resolve_same_time`, `recency_step`) | Needed for compaction | **Keep** as lemmas (T-NORM, T-RECENCY) consumed by the Repr boundary |
| 18 | `node/src/ordered_index/projection.rs` use of `HistoryResolver::new_in` | Ordered index for the Store (00 row 16) | **Keep** the call; it moves with the Store adapter **[Codex]** |

Net effect on the resolver surface: 5 implementations (legacy, admitted, point-system, as-of, search cut) + 3 owned filters → 1 general step + 2 proved specialisations + 1 proved derived representation.

---

## 3. Core laws (Lean-ready), module structure, model verdicts

Notation: `es` is a finite list of events, `b : Basis`, `k : Iid`, points `(s, v)`.
`H[..c]` is the cut; `cutEvents c := events of H[..c]`.
Every law below is a proposition over the definitions of section 2.2 with no axioms beyond `propext`, `Classical.choice`, `Quot.sound` (the audit `verification/run.py` already enforces for the existing Lean files).
CAT IDs are given for traceability; the Verus law IDs `RTDB-TIME-01…09` in `verification/verus/{temporal_admission,ceiling}/laws.rs` collide with CAT `TIME01…12` and are renamed to the `T-` names below.

### 3.1 System time (module `RTDB.Core.History.Time`)

- **ST1 strict.** `assign Λ (some p) r = .ok t → p < t`. *(Lean `SystemTime.chosen_time_advances`; Verus `every_automatic_assignment_advances`.)*
- **ST2 minimal automatic.** `assign Λ (some p) (.atLeast x) = .ok (max x (p+1))` whenever `max x (p+1) < Time.open`; `assign Λ none (.atLeast x) = .ok x` whenever `x < Time.open`. *(Verus `a_stalled_clock_advances_one_tick`.)*
- **ST3 exact admission.** `assign Λ (some p) (.exact t o) = .ok t ↔ p < t ∧ (Λ = none ∨ t ≤ o + Λ) ∧ t < Time.open`; otherwise a definite `TimeRefusal`. *(Verus `a_supplied_time_must_follow_its_predecessor`, `a_supplied_time_may_lead_now`.)*
- **ST4 never open.** `assign … = .ok t → t < Time.open`. *(New: today `automatic_time` can return `i64::MAX`.)*
- **ST5 trace order.** For any request list, the produced trace is `Pairwise (· < ·)`. *(Lean `staged_times_increase`, `a_fresh_trace_is_ordered`.)*
- **ST6 resumable.** A completed prefix's last time seeds the rest. *(Lean `completed_prefix_can_seed_replay`; this is what makes recovery and leader change keep the clock without re-sampling, G1.4, G8.)*
- **ST7 bounded lead (OD-T1).** With `Λ = some n`, every admitted time satisfies `t ≤ max(prev + 1, o + n)`; hence a history's clock never leads its latest append observation by more than `n` plus the smoothing of `prev + 1` steps.
- **ST8 order isomorphism.** For a history whose times satisfy ST5: `i ≤ j ↔ t_i ≤ t_j`. Corollary: `cutEvents c = {e ∈ H | e.t ≤ t_c}`. This is the theorem that deletes rows 3 and 5.
- **ST9 recorded once.** `Apply` and `Fold` never call `assign`: the time is a field of the batch. (Stated as a definitional fact of `RTDB.Core.History.apply`; a Rust control re-samples on replay and must fail the replay test, section 5.)

### 3.2 Basis (module `RTDB.Core.Temporal.Basis`)

- **B1 cap within cut.** `(select c q s v).sys.hi ≤ c + 1`. *(G5.5.)*
- **B2 defaults.** `(select c q .default .default) = ⟨c, [c, c+1), [q, q+1)⟩`.
- **B3 future selection is the cut.** If a selection's lower bound is `> c` and it is non-empty, `sys = [c, c+1)`.
- **B4 inclusive `BETWEEN`, exclusive `FROM … TO`.** `between a b` = `[a, b+1)` (or open if `b = Time.open`); reversed bounds give an empty span. *(TIME02, TIME12.)*
- **B5 clock dominates cut (OD-T2).** `queryClock o e c ≥ c`, and `= max (e.getD o) c`.
- **B6 one chronon.** All comparisons are on chronons; a supplied value with sub-microsecond precision is truncated *before* `assign`/`select` (`Timestamp::from_epoch_parts`), so ST1–ST3 hold on stored values. *(TIME12; makes the truncation an explicit premise of the refinement map.)*

### 3.3 Resolution (modules `RTDB.Core.Temporal.Ref`, `…Laws`)

- **T-AXES (TIME01).** (a) System: `rows es b = rows (es.filter (applicable b)) {b with sys := all}` restricted to rows meeting `b.sys`, with `_system_to` computed in the filtered list. (b) Valid: `rows es b = (rows es {b with val := all}).filter (meets b.val)`.
- **T-ENDPOINTS (TIME02).** `¬ span.contains span.hi`; two adjacent spans never both contain a point; an event whose span is empty changes no `winnerAt` (or, under OD-T5(b), is refused at `Resolve`). *(Lean `half_open`; Verus `adjacent_validity_ranges_never_intersect`.)*
- **T-OPEN (TIME03).** A row's `valid.hi = Time.open` ↔ the period column is `NULL`; by ST4 `system.hi = Time.open` ↔ not superseded within the cap.
- **T-POINT (TIME04, FV `TemporalPointRefinement`).** For every `(s, v) ∈ b.sys × b.val` with `s ≤ b.cut`: the rows of `k` containing `(s, v)` are exactly `[winner]` if `winnerAt es b k s v` is a put, and `[]` otherwise. *(At most one row per entity per point.)*
- **T-FRAME (TIME05, correction scope).** For a new non-erase event `e'` of highest precedence: `winnerAt (es ++ [e']) b k s v = winnerAt es b k s v` whenever `v ∉ e'.span ∨ s < e'.t`.
- **T-DELETE (TIME06).** A winning delete yields `valueAt = none`; for `s < t_del` answers are unchanged (instance of T-FRAME).
- **T-ERASE (TIME07, G11.1).** If `k` has an erase `x ∈ cutEvents c`, then for every `s, v` (including `s < x.t` and `s` above the cap) `winnerAt` returns only events with `prec > prec x`. *(Lean `erase_masks_older_events`, `erased_history_cannot_change_fresh_answer`; Verus `an_erase_in_the_admitted_history_applies_beyond_the_query_time`.)*
- **T-REINSERT (TIME08).** After the latest erase, newer events resolve exactly as in a history that starts at the erase: `rows es b k = rows (eventsAfterLastErase es k) b k`. *(Lean `later_events_do_not_reveal_erased_history`.)*
- **T-ISOLATION (TIME09).** `rows es b k = rows (es.filter (·.iid = k)) b k`. *(Lean `key_partition_preserves_answer`, multi `newest_for_iid`.)*
- **T-ROWS (TIME10, OD-T3).** Rows of one entity are pairwise disjoint as point sets, their union is `{(s, v) | winnerAt is a put}` within the selection, and under OD-T3(b) no two rows of the same event are adjacent in valid time with the same `system` span (coalesced normal form).
- **T-CUT (G5.1).** `rows es b = rows (es.filter (inCut b)) b`. With ST8: events after the positional cut have no effect, **including erases**. *(Generalises Lean `ExactTemporalCut.exact_cut_suffix_invariance`.)*
- **T-SETTLED (auditor).** For `c ≤ c'` and a selection with `b.sys.hi ≤ t_c + 1`: if no erase of `k` lies in `H(c..c']`, then `rows (cutEvents c') b' k = rows (cutEvents c) b k` where `b'` differs from `b` only in `cut`. *(The past is final except by a recorded erase: G1.3, G6.2.)*
- **T-NOLEAK (auditor).** If `es` and `es'` contain the same erases and agree on every non-erase event with `t < b.sys.hi`, then `rows es b = rows es' b` (including `_system_to`). *(Noninterference of the future below a cap.)*
- **T-RYW (G5.2).** If `e ∈ cutEvents c` is a put of `k` with default span `[e.t, Time.open)`, no later event of `k` in `cutEvents c` covers `v = queryClock o x c`, and `k` has no later erase, then the default read at cut `c` returns `e`. *(Needs B5.)*
- **T-NORM (compaction).** Replacing one batch's events of one entity by their normal form (an optional erase first, then put/delete fragments with disjoint spans, later ordinal winning) preserves `rows` up to OD-T3 coalescing. *(Today `maintenance/src/merge.rs` `resolve_same_time`; W5 "same-time normalization".)*
- **T-RECENCY (compaction).** `recency` of an event's polygon is `≥` every `min(valid.hi, system.hi)` of its rows, and the early stop equals the full fold for valid-ordered ranges. *(Lean `ordered_recency_shortcut_refines_full_fold`; Verus `recency_cannot_prune_a_live_point`.)*

**Specialisations (TIME11), each an equality with `rows`:**
- **T11a point-system.** If `b.sys` is a point, the coverage algorithm's emitted spans equal `rows es b` (with `system.hi = Time.open`).
- **T11b point lookup.** If both selections are points, the early-stop lookup returns `rows es b` (zero or one row).
- **T11c entity skip.** If the newest applicable event `e` of `k` is an erase, or `e.t ≤ b.sys.lo ∧ b.val ⊆ e.span`, then `rows es b k = rows [e] b k ∪ []`-for-older-events: no older event of `k` contributes a row meeting the selection.
- **T11d rectangles.** Let `R = rows es {b with sys := all, val := all}`. Then `{r.event | r ∈ rows es b} = {r.event | r ∈ R, r meets b}` for **every** `b`, and for capped `b` the reported `_system_to` is recomputed under the cap (T-NOLEAK), never copied from `R`.
- **T11e ceiling.** The streaming ceiling algorithm over newest-first input equals `rows` (generalises Lean `Ceiling.ceiling_refines_point`, `bounded_ceiling_refines_point`; multi `rangeRows_eq_ceilingRows`, `observed_range_rows_eq_chronological_replay`).

### 3.4 Lean module structure

Within the single `RTDB` package of 00 section 7 (`RTDB.Core.History` and `RTDB.Core.Temporal`):

```
RTDB/Core/History/Time.lean        Time, TimeRequest, assign; ST1–ST9
RTDB/Core/Temporal/Span.lean       Span, contains, inter, meets, Rect; T-ENDPOINTS, T-OPEN
RTDB/Core/Temporal/Event.lean      Op, Event, prec, inCut, applicable
RTDB/Core/Temporal/Basis.lean      Sel, Basis, select, queryClock; B1–B6
RTDB/Core/Temporal/Ref.lean        live, winnerAt, valueAt, ceilingAt, rows (the reference)
RTDB/Core/Temporal/Laws.lean       T-AXES … T-RYW
RTDB/Core/Temporal/Ceiling.lean    ceiling step function, overwrite, cell window; T11e
RTDB/Core/Temporal/Special.lean    T11a–T11d
RTDB/Core/Temporal/Normalize.lean  T-NORM, T-RECENCY (imported by RTDB.Repr)
RTDB/Core/Temporal/Controls.lean   negative witnesses (mutated definitions that violate a law)
RTDB/Core/Temporal/Trace.lean      executable replay and expected-row generator (#eval)
```
`RTDB.Core.Temporal.Ref` imports only `Span`, `Event`, `Basis`; nothing in `Temporal` imports `Repr`, `Log` or `Multi`.

### 3.5 Existing models: keep, port, retire

| Model | Verdict | What moves where |
| --- | --- | --- |
| `verification/lean/History.lean` | **Port** temporal half, then retire | `point`, `scan`, `redact`, erase theorems, `key_partition_preserves_answer`, `scan_constant_between_*` → `Ref`/`Laws`; recency → `Normalize`; the ranking, BM25 and top-k theorems → `RTDB.Repr` (search) |
| `verification/lean/Ceiling.lean` | **Port**, retire | → `Ceiling.lean` (T11e); keep `unordered_events_can_emit_twice` as a control |
| `verification/lean/ExactTemporalCut.lean` | **Port** `exact_cut_suffix_invariance`, `newest_prefix_irrelevant`; retire | → T-CUT; `release`/`erased` result type deleted (OD-T4) |
| `verification/lean/SystemTime.lean` | **Port**, retire | → `History/Time.lean` (ST1–ST6); `catalog` request kind merges into `atLeast` |
| `verification/lean/Trace.lean`, `verification/traces/temporal.tsv` | **Port** | → `Trace.lean`; trace format gains `cap`, `row` and `supplied` lines |
| `verification/lean/Minimality.lean` (temporal witnesses) | **Port** to `Controls.lean` | independence witnesses (intra-batch order, horizon) |
| `verification/multi/lean/TemporalHistory.lean`, `TemporalCeiling.lean`, `TemporalProjection.lean` | **Port** unique content, retire | `newest_constant_between_event_boundaries`, `ceilingsAt_overwrite`, `initial_and_overwrites_cover_domain_once`, `rangeRows_eq_ceilingRows` → `Ceiling`/`Special`. `verification/multi` is adjacent to the Codex lane: coordinate |
| `verification/ordered-index/Temporal.lean` | **Port** `replay_checkpoint`, `erase_cuts_history`, `replay_keeps_one`; retire | → `Laws`/`Special`; the rest moves with the Store adapter (00 row 16) |
| TLA `verification/tla/ExactTemporalCut.tla` + 7 `.cfg` (`Cap`, `Lead`, `Tie`, `TieReach`, `Survivor`, `BackdatedReach`, `ErasureReach`) | **Retire** | No interleaving: it is a pure-function property. `Tie*` configurations become meaningless under OD-4; `Lead` becomes ST7; `Cap` becomes B1 + T-AXES; `Survivor`/`ErasureReach` become T-ERASE and T-CUT |
| Kani `temporal/src/proofs.rs`, `temporal/tests/proofs.rs` | **Port** to Verus, retire Kani | `one_split_*` → Verus `cell_window`; `three_range_recency_*` → Verus `recency_step`; `interval_intersection_is_exact_*` already in Verus `interval_intersection` |
| Python reference in `verification/run.py` | **Retire** | Lean computes expected rows |

No temporal model remains in TLA, Alloy, Maude, mCRL2, HyperLTL or SMT; none needs liveness.

---

## 4. Rust shape

### 4.1 The verified kernel (pure, sans-IO)

| Function | File | Refines (Lean) |
| --- | --- | --- |
| `assign` | `rust/crates/tx/src/system_time.rs` | `RTDB.Core.History.Time.assign` |
| `query_clock`, `select` | `rust/crates/temporal/src/basis.rs` (new) | `RTDB.Core.Temporal.Basis.queryClock`, `.select` |
| `applies`, `recency_step` | `rust/crates/temporal/src/event_step.rs` | `Event.applicable`, `Normalize.extendBound` / `earlyRecency` |
| `boundary_index`, `cell_window`, `clip_cell`, `split_at`, `discard_span`, `overwrite` | `rust/crates/temporal/src/ceiling_step.rs` | `Ceiling.cellOf`, `Ceiling.window`, `Span.inter`, `Ceiling.overwrite` |
| `EntityResolver::{required, step}` (the classify/advance/emit logic of today's `AdmittedPolygonCalculator::visit` and `HistoryResolver::visit_winners`) | `rust/crates/temporal/src/lib.rs` | `Ceiling.step`, T11e |
| `point_system_step`, `point_step`, `covers_history` | `rust/crates/temporal/src/point.rs` (new) | `Special` T11a–T11c |
| `intersect`, `admit_fragment` | `rust/crates/types/src/interval_step.rs` | `Span.inter`, `Rect.meets` |
| `cut_rectangle` | `rust/crates/search/src/rectangle.rs` | `Rect.subtract`, T11d |

All of these already avoid IO; the changes are merges and moves, not rewrites.
The kernel never touches the memory budget: `required` returns a count, the shell reserves, then calls `step` (today's `AdmittedCeiling::replacement` interleaves reservation with ceiling growth; splitting them makes `step` total and verifiable).

### 4.2 The shell (thin, tested, not Verus)

- **Scan shell** (`query/src/scan.rs`): merge-heap per entity, page loading, cancellation, memory reservation, row materialisation, `clamp` projection. Obligations: (S1) every event of the cut for a scanned IID is presented or the read refuses (no skipped page); (S2) order is newest-first, but the kernel *checks* it (`xtdb/unsorted-events`) so a wrong order is a refusal, never a wrong answer; (S3) a payload or key that cannot be read refuses (`rtdb/erased-under-view` or a decode error), never falls through to another version.
- **Write shell** (`tx/src/resolver.rs`): reads the predecessor time, builds the `TimeRequest`, maps `TimeRefusal` to `invalid-system-time` / `xtdb/time-overflow` / the new lead refusal.
- **Session shell** (`node/src/session.rs`) **[Codex]**: calls `query_clock` once per read.
These are covered by native replays and trace validation (section 5), as 00 section 7 prescribes for shells.

### 4.3 Verus laws (area → laws)

| Area | Laws (renamed) | Status |
| --- | --- | --- |
| `system_time` | ST1 `every_automatic_assignment_advances`, ST2 `a_stalled_clock_advances_one_tick`, ST3 `a_supplied_time_must_follow_its_predecessor` / `a_supplied_time_may_lead_now` (becomes `…within_lead` under OD-T1), ST4 `the_maximum_cannot_be_assigned` (replaces `the_maximum_cannot_be_advanced`), ST7 `lead_is_bounded` | **Shrink**: drop the 9 controls on funded seats, receiver lineage, clock slots, grid, owned deadlines and acceptance-relative time (they leave with 00 rows 5 and 10) |
| `temporal_admission` | T-ERASE `an_erase_in_the_admitted_history_applies_beyond_the_query_time`, T-AXES `an_ordinary_future_event_is_excluded`, T-REINSERT `no_older_event_survives_a_preceding_erase`, T-RECENCY (two laws) | **Keep**; delete `exact_cut_excludes_a_later_position_and_applies_erasure` and `a_tied_history_group_must_advance_within_the_covered_prefix` with rows 3 and 6, and the `include_a_later_original_position`, `exclude_erasure_from_position_cut`, `replay_the_range_anchor_as_a_change` controls |
| `ceiling` | T11e `applying_a_write_sets_the_ceiling_at_every_covered_point`, `clipping_never_skips_a_queried_point`, plus the Kani split laws | **Keep**, add the ported Kani laws |
| `interval_intersection` | T-ENDPOINTS, T-AXES (b) | **Keep** |
| `temporal_point` (new) | T11a, T11b, T11c | **New** |
| `temporal_basis` (new) | B1, B3, B4, B5 | **New** |
| `search_visibility` | T11d membership | **Keep**, re-link; add the no-leak law |

### 4.4 Verus-to-Lean link (equivalences each `laws.rs` names)

| Verus `spec fn` / contract | Lean definition | Equivalence to state |
| --- | --- | --- |
| `ceiling_step::valid_ceiling(bounds, ceilings)` | `Ceiling.WF c` | bounds strictly increasing, first `= Time.min`, last `= Time.open`, one ceiling per cell |
| `ceiling_step::covers(bounds, i, p)` | `Ceiling.cellOf c p = i` | half-open cell membership |
| `overwrite` postconditions | `Ceiling.ceilingAt (overwrite c sp t) v = if sp.contains v then t else Ceiling.ceilingAt c v` | pointwise, both directions |
| `cell_window`, `clip_cell` | `Ceiling.window`, `Span.inter` | `meets` ↔ positive overlap |
| `event_step::applies(erased, erase, t, upper)` | `!erased && applicable b e` | with `upper = b.sys.hi` |
| `recency_step` | `Normalize.extendBound` and `earlyRecency` step | same max/min formula |
| `system_time::assign` contract | `Time.assign` | equal as functions on `i64` with `Time.open = i64::MAX` |
| `basis::select` contract | `Basis.select` | equal on evaluated selections |
| `interval_step::intersect`, `admit_fragment` | `Span.inter`, `Rect.meets` | `None` ↔ empty intersection |
| `rectangle::cut_rectangle` | `Rect.subtract` | union of results = rectangle minus span × `[t, ∞)` |

Link mechanism (00 section 7): each `laws.rs` names the Lean constant in a header comment (`// LEAN RTDB.Core.Temporal.Ceiling.overwrite_spec`), a generated check compares the `spec fn` text with a projection of the Lean definition (the `verification/lean/*.py` source-projection pattern run in the other direction), and the differential `#eval` of section 5 backs the structural link.
Refinement map conventions to record next to `Ref.lean`: `Timestamp::MIN` ↔ the open lower end of valid time; `Timestamp::MAX` ↔ `Time.open`; `EventHeader.commit_position` ↔ `Event.ord`; `EventHeader.system_from` ↔ `Event.t`; `Interval { lower, upper }` ↔ `Span`.

---

## 5. Other evidence

**Native replays (crate-scoped, `cargo test --locked -p <crate> <filter>`).**
- `rtdb-temporal --test visibility the_production_resolver_agrees_with_the_reference_trace`, extended to read Lean-generated traces that contain *row* expectations (event, valid span, system span), caps below the cut, empty and reversed selections, intra-batch reorderings, and supplied times. Seeds stay fixed (`0x52544442` today) and the observation count is checked on both sides, as `run.py` does now ("`{count} trace observations match`").
- `rtdb-query point_and_history_resolution_agree_on_fragment_bounds_and_disclosure`, moved to `rtdb-temporal` and generalised from four fixed histories to the generated trace (T11a–c).
- `rtdb-maintenance merge`: compact a generated history, then compare `rows` before and after at every cut and selection (T-NORM, G4 over compaction).
- `rtdb-search`: judged-visible documents equal resolver rows at random capped bounds; `_system_to` from the accelerated path equals the resolver's (T11d, T-NOLEAK).
- `rtdb-tx system_time`: assign traces including `Exact` far in the future, at `i64::MAX - 1`, and abort fallbacks (ST1–ST7).
- `rtdb-node` **[Codex]**: a default-mode follower whose clock is 10 ms behind the leader awaits its own write's token and reads it with the default valid time (T-RYW). This test fails on `79843c049f` by construction of `node/src/session.rs`.

**Differential tests.**
- Lean `#eval` of `Ref.rows` versus Rust `EntityResolver` on the same generated histories (the PRG W4 template, now on rows rather than points).
- All in-tree paths against each other per entity: general, point-system, point, search rectangles, post-compaction files.
- Optional: the JVM XTDB node as an oracle for histories without ties and without OD-T3 coalescing (00 OD-20 keeps it as a test oracle only).

**Negative controls (each mutation must fail a named law; Verus controls are `area.json` mutations, the others are Lean controls or native test mutations).**

| # | Mutation | Must fail |
| --- | --- | --- |
| C1 | `applies`: `system_from < upper` → `<=` | T-AXES (Verus, exists: `admit_upper_endpoint`) |
| C2 | `applies`: erase treated as ordinary | T-ERASE (exists: `erase_as_ordinary_event`) |
| C3 | `automatic_time`: `last + 1` → `last` | ST1 (exists: `reuse_the_previous_tick`) |
| C4 | `assign` admits `t = i64::MAX` | ST4 (new) |
| C5 | `assign` admits `Exact` beyond `o + Λ` | ST7 (new) |
| C6 | `query_clock` returns the wall clock without `max(·, cut)` | B5 Verus; T-RYW native |
| C7 | ceilings taken from events at or above the cap | T-NOLEAK (Lean control; native search control) |
| C8 | search `_system_to` copied from the unbounded rectangle under a cap | T11d / T-NOLEAK (native) |
| C9 | an erase after the cut is applied (today's `position_visible` erase clause) | T-CUT (Lean control) |
| C10 | `covers_history` with `valid.hi ≥ bound.hi` weakened to `valid.lo ≤ bound.lo` only | T11c (Verus `temporal_point`) |
| C11 | point lookup ignores an erase | T11b |
| C12 | intra-batch order reversed (`atCommit` without `reverse`) | T-POINT (Lean, exists as the `correction.reverse` example in `History.lean`) |
| C13 | ceiling input not newest-first | T11e (Lean `unordered_events_can_emit_twice`, exists) |
| C14 | row emission without coalescing (under OD-T3(b)) | T-ROWS (Lean and native) |
| C15 | scan shell skips an unreadable page instead of refusing | S1/S3 (native, fault-injected `ObjectStore`) |
| C16 | replay re-samples system time | ST9 (native replay of a recorded history) |
| C17 | `select` maps a future `AT x` to `x` instead of the cut | B3 (Verus `temporal_basis`) |
| C18 | `clip_cell` widens the lower bound | T11e (exists: `clip-widens-cell`) |

---

## 6. Implementation steps

Rules applied: `origin/main` first (AGENTS.md); tidy-first, equivalence commits separate from behaviour commits; only `cargo test --locked -p <crate> <filter>` for the crate changed; **no Gradle**, no workspace runs; format changed files only.
"Gate" is the objective acceptance condition.
Steps 1–4 can run in parallel; 5–7 depend on 00 OD-4 and row 7 being accepted.

| # | Step | Files (owner) | Gate | Codex lane? |
| --- | --- | --- | --- | --- |
| 0 | Record decisions: amend SR Coordinates (strict time; delete tie sentences), SR owner decision 2 (OD-T1), FV "Point and range answers" (rows canonical form, OD-T3), CAT TIME (add T-SETTLED, T-NOLEAK, T-RYW as TIME13–TIME15; map to `T-` names), PRG W4 obligations 1, 5, 6 (tie and funded items removed) | `dev/doc/structural-redesign.adoc`, `dev/doc/rtdb-formal-verification-design.adoc`, `dev/doc/rtdb-engine-proof-properties.md`, `verification/PROGRAMME.md` | Owner review; no build (doc-only) | No |
| 1 | Lean `RTDB.Core.History.Time` and `RTDB.Core.Temporal.*` (section 3.4), porting the files in 3.5 | `verification/lean/RTDB/**` (path per 00 section 7) | `lake build RTDB.Core.Temporal RTDB.Core.History.Time` succeeds; `#print axioms` on every theorem shows only the standard three; every `Controls.lean` witness checks | No (port of `verification/multi/lean/Temporal*.lean` is adjacent: notify) |
| 2 | Lean trace generator emits rows; `run.py` uses it and drops the Python reference | `verification/lean/RTDB/Core/Temporal/Trace.lean`, `verification/run.py`, `verification/traces/temporal.tsv` | Lean replays its own generated trace with the expected count; `cargo test --locked -p rtdb-temporal --test visibility` passes on the new trace (it reads `RTDB_TEMPORAL_TRACE`) | No |
| 3 | Tidy: delete `PolygonCalculator`/`HistoryResolver::new`; route `visibility`, `resolve_ordered`, `conformance` controls and tests through the budgeted resolver | `rust/crates/temporal/src/lib.rs`, `rust/crates/conformance/src/controls.rs`, `rust/crates/index/tests/live_index.rs`, `rust/crates/maintenance/tests/merge.rs` | `cargo test --locked -p rtdb-temporal`; `-p rtdb-conformance controls`; `-p rtdb-index live_index`; `-p rtdb-maintenance merge`; `git grep PolygonCalculator` empty | No |
| 4 | Split `required`/`step` in the resolver; port Kani harnesses to Verus; add `temporal_point` area after moving `AsOfResolver`, `covers_history` into `temporal::point` | `rust/crates/temporal/src/{lib.rs,point.rs,event_step.rs,ceiling_step.rs,proofs.rs}`, `rust/crates/temporal/tests/proofs.rs`, `rust/crates/query/src/{scan.rs,accelerate.rs}`, `verification/verus/{ceiling,temporal_point}/**` | Verus areas `ceiling`, `temporal_point`, `temporal_admission` verify with `min_verified_functions` met and every control failing at its declared function; `cargo test --locked -p rtdb-temporal`; `-p rtdb-query point_and_history` | No |
| 5 | `assign` replaces `advances`/`automatic_time`/`external_time`; ST4 (never `i64::MAX`); delete clock-slot, grid, funded, owned functions and their Verus controls | `rust/crates/tx/src/{system_time.rs,resolver.rs,decision_clock.rs,lib.rs}`, `verification/verus/system_time/**` | Verus `system_time` verifies; C3–C5 fail at declared laws; `cargo test --locked -p rtdb-tx system_time`; `git grep -E "clock_slot|original_funded_seat|acceptance_relative_time"` empty outside moved Bijection code | **Coordinate**: `resolver.rs:448–529` funded and receiver callers are the lane's settlement work (00 rows 5, 10) |
| 6 | `temporal::basis::{select, query_clock}`; `scan.rs` `bounds` calls `select`; clamp moves to projection | `rust/crates/temporal/src/basis.rs`, `rust/crates/query/src/scan.rs`, `rust/crates/types/src/time.rs` (`admit_fragment` without clamp), `verification/verus/temporal_basis/**` | Verus `temporal_basis` with C6, C17; `cargo test --locked -p rtdb-query bounds`; `-p rtdb-types` | No |
| 7 | One query clock in both modes (OD-T2); move `bijection.at` out of the session | `rust/crates/node/src/session.rs`, Bijection adapter | `cargo test --locked -p rtdb-node <ryw_follower_clock_behind>` passes, and fails with C6 applied | **Yes** (`node`) |
| 8 | Delete positional and owned resolver inputs (rows 3–6): `event_applies_at_cut`, `position_visible`, `EventOp::Redacted`, `ResolvedImage::Erased`, archive projection, `position_mask`, `transaction_cut`, keyed owned resolvers, `owned_range_order` | `rust/crates/temporal/src/{lib.rs,event_step.rs}`, `rust/crates/types/src/{time.rs,owned_changes.rs,owned_schema.rs}`, `rust/crates/query/src/{scan.rs,owned_*.rs}`, `rust/crates/maintenance/src/merge.rs` (`Redacted`, positioned history), `verification/verus/temporal_admission/**` | `git grep -E "Redacted|event_applies_at_cut|ARCHIVE_TX_FROM|owned_transaction_cut"` empty; `cargo test --locked -p rtdb-temporal`, `-p rtdb-types`, `-p rtdb-query`, `-p rtdb-maintenance merge` | Borders row 7 (not Codex); `node/src/node/owned_*.rs` and `node/src/ordered_index/**` callers are **Yes** |
| 9 | Canonical coalesced rows (OD-T3(b)) in `EntityResolver` emission | `rust/crates/temporal/src/lib.rs` | Lean-generated row trace passes; C14 fails; `cargo test --locked -p rtdb-temporal` | No |
| 10 | Search no-leak: recompute `_system_to` under the cap; drop cross-file tie fallback once strict time holds | `rust/crates/search/src/{accelerate.rs,rectangle.rs,file/write.rs}`, `verification/verus/search_visibility/**` | `cargo test --locked -p rtdb-search`; C8 fails; Verus `search_visibility` verifies | No |
| 11 | Compaction lemmas wired: T-NORM, T-RECENCY cited by the Repr boundary; same-time path simplified after step 8 | `rust/crates/maintenance/src/merge.rs` | `cargo test --locked -p rtdb-maintenance merge` including the before/after `rows` comparison | No |
| 12 | Lead bound `Λ` (OD-T1(b)): resolver setting, capability check, refusal code | `rust/crates/resolve/src/resolver.rs`, `rust/crates/tx/src/system_time.rs`, gateway capability (G19) | `cargo test --locked -p rtdb-resolve supplied_time`; C5 fails | No (gateway capability part is hosted) |
| 13 | Retire: `verification/tla/ExactTemporalCut*`, old Lean files, Kani harnesses, multi and ordered-index temporal Lean, `run.py` temporal cases | `verification/**` | `git grep -E "ExactTemporalCut|CeilingStudy|RTDB.Temporal\b"` only in history; `run.py` lists no retired case | Adjacent for `verification/multi`: coordinate |

---

## 7. Owner decisions

00 OD-4 (strict system time) is a **prerequisite** of rows 3, 5, 9 and of ST8; 00 OD-6 (logical tokens) removes the `TimeBasis` per-partition reading in `node/src/sql_snapshots.rs`.
The decisions below are new to this boundary.

**OD-T1. Bound the lead of a client-supplied system time** (changes SR owner decision 2 "as in XTDB, it may lead the source-log append observation"; PRG "Future system time"; RR README's stale "may not lead" happens to point the same way).
- (a) Unbounded lead (today).
- (b) Admit a supplied time only if `prev < t ≤ observed + Λ`, `Λ` a per-database setting (default 0), and only for principals whose capability carries `supply-system-time` (G19). Backfill in order (`prev < t ≤ now`) keeps working.
- (c) No supplied system time at all; importers keep their source time in a column.
**Recommend (b).** With (a), one session supplying `9999-12-31` moves every later batch into year 9999: default-valid reads stop seeing new rows, the G10 retry window (in system time, 00 OD-8) expires every in-flight key, and G1.4's accuracy clause fails for all sessions; supplying `i64::MAX` stops all writes (ST4 finding). (c) removes a real use (ordered historical import). (b) keeps that use and makes clock poisoning impossible.

**OD-T2. The query clock never precedes the cut's system time, in both modes** (changes default-mode behaviour in `node/src/session.rs`; generalises MW's hosted rule "the later of the sampled receiver clock and the cut's system time").
- (a) Default mode uses the node's wall clock (today).
- (b) `q = max(explicit or observed clock, t_c)` everywhere.
**Recommend (b).** Without it, a follower whose clock is behind the leader's fails read-your-writes for any write using the default valid time, which is every plain `INSERT` (`tx/src/resolver.rs:1549`). The cost is that `CURRENT_TIMESTAMP` in a read can be up to the clock skew ahead of the reader's wall clock, which G1.4 already permits. **[Codex]** for the `node` change.

**OD-T3. Canonical row decomposition of range answers** (FV "Point and range answers" leaves decomposition open; CAT TIME10).
- (a) Ceiling cells as today: a version's rows split at every later event's valid-time breakpoint.
- (b) Coalesced: one row per maximal valid interval on which the version's `_system_to` is constant.
**Recommend (b).** Clients count and read these rows. Under (b) a version's rows depend only on where it is visible, not on how later writes were chunked (two puts over `[20,30)` and `[30,40)` versus one over `[20,40)`), so compaction normalisation (T-NORM) and every representation give identical rows, which is G4's promise. The point paths already return the maximal interval, so (b) also removes a point/range discrepancy. XTDB row-for-row parity is not a constraint (SR).

**OD-T4. What an old view refuses after the erasure deadline** (changes G11.2's wording; deletes `Redacted`).
- (a) Per assertion: keep payload-free `Redacted` images and refuse only where the erased assertion wins (today's owned path).
- (b) Per read: the resolver has no erasure-under-view concept; after `D`, any read of an old view that needs a page, key or payload destroyed by the erasure refuses `rtdb/erased-under-view`. Because 00 G12.4 destroys a key *generation*, that can include pages of entities outside `E`.
- (c) Per entity: refuse only if an erased entity has a row meeting the selection (needs headers that outlive their keys).
**Recommend (b)**, and amend G11.2 to say "a read of a view admitted before the erasure may refuse after `D`; it never returns erased material and never substitutes another version". (a) needs a second event algebra only the owned path uses; (c) needs plaintext headers to survive physical erasure, which conflicts with G12.

**OD-T5. Empty valid-time spans on write.**
- (a) Accept and ignore (today: `Ceiling::apply_event` returns early, the resolver emits a zero-width range that admission drops).
- (b) Refuse at `Resolve` with a definite error.
**Recommend (b).** An empty span is almost always a computed-bounds bug; refusing it tells the client (G13), and the kernel loses the zero-width special cases in `PolygonView::ranges` and `PointSystemCoverage`.

**OD-T6. Report the cut's system time with every read** (extends G5's token and reply; complements 00 OD-6).
- (a) Today: the token carries a position (Multi) or times (default).
- (b) Every reply carries `(d, c, t_c)`, so a client can tell whether its `AS OF x` answer is settled (`x ≤ t_c`, T-SETTLED) or was evaluated at the cut because `x` lay beyond it (B3).
**Recommend (b).** The clamp in B3 is the exact answer at the cut, but an auditor re-running "as of yesterday 17:00" needs to know whether that instant was already covered.

---

## 8. Repository conflicts found for this boundary

- **Ties.** SR Coordinates "Temporal SQL system time is nondecreasing and may tie" and "Owned publications use distinct history coordinates" versus Verus `system_time` (`admit_a_tied_timestamp` controls) and Lean `SystemTime.lean`, which enforce strict advance. 00 OD-4 already resolves this; the resolver consequences are rows 3, 5, 9.
- **`i64::MAX` is assignable.** `automatic_time` returns `last + 1` up to `i64::MAX`, and a supplied `i64::MAX` is admitted, but `Timestamp::MAX` also means "open" in rows (`resolved_text`) and `maintenance/src/merge.rs` special-cases `system_from == Timestamp::MAX`. The next automatic assignment then fails with `xtdb/time-overflow`. ST4.
- **Read-your-writes differs by mode.** `node/src/session.rs` raises the query clock to the cut's system time only under `#[cfg(feature = "multi")]` for journal captures.
- **Erase beyond the cut.** `event_step::position_visible` returns `Some(true)` for an erase at any position, and Verus law `exact_cut_excludes_a_later_position_and_applies_erasure` asserts it; for an ordinary view this contradicts G5.1 and G11.2 (an earlier view keeps its answers until `D`). It is used only by the owned `transaction_cut` path.
- **Reference count.** Four independent temporal references (`lean/History.lean`, `multi/lean/TemporalHistory.lean`, `ordered-index/Temporal.lean`, the Python oracle in `verification/run.py`), plus `ExactTemporalCut` in Lean and TLA, and five production resolvers (legacy, admitted, point-system, `AsOfResolver`, search rectangle cut).
- **Tool count.** Besides the eight tools in `verification/`, the temporal crate uses Kani (`#[cfg(kani)]` in `temporal/src/lib.rs`), and `verification/README.adoc` documents Apalache and OpenJML runs.
- **Law naming.** Verus `RTDB-TIME-01…09` reuse CAT's `TIME01…12` numbers with different meanings.
- **Point-only cross-check.** `verification/README.adoc` describes "the same seeded 4,096-observation trace that the Lean evaluator checks"; `run.py` shows it is 128 × 32 point observations with expected values computed in Python, and no range, cap-below-cut or supplied-time case.
