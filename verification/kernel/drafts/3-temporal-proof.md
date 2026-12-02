# Boundary 3: the temporal resolver (proof-first draft)

2026-12-02. Lens: **proof-first**. The kernel is shaped so that its laws are short Lean theorems and its Rust is per-step Verus contracts linked to those Lean definitions.

RTDB snapshot: `origin/main` `79843c049f`, read only through `git show`, `git ls-tree` and `git grep`. Nothing was built or run.
`origin/main` has since moved one commit, to `4a06298adb` ("drive closure scans from the Multi writer"). That commit touches only `tx/src/transact/address_close*`, `pipeline.rs` and tests, so nothing below depends on it.

Inputs:
- the converged guarantee list `/Users/sachaichbiah/code/rtdb-kernel-design/00-guarantees.md`, cited as **G1–G22**, **OD-n** and **DEC-n**;
- Logkeeper's converged boundaries under `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/`. This boundary needs none of LK G1–G14. It borrows two patterns: LK 2-takeover's law K0 ("the guard only refuses, so G1–G9 are proved over the unguarded step") and LK 3-history §4.3's Verus-to-Lean bridge (`verification/link/` in the Logkeeper repo).

Source abbreviations follow 00-guarantees (SR, FV, CAT, PRG, VR, RR). In addition:

| Short | Path at `79843c049f` |
| --- | --- |
| **TMP** | `rust/crates/temporal/src/lib.rs` (`PolygonCalculator`, `AdmittedPolygonCalculator`, `PointSystemCoverage`, `HistoryResolver`, `visibility`, `resolve_ordered`, `event_applies_at_cut`) |
| **CST** | `rust/crates/temporal/src/ceiling_step.rs` (Verus-annotated `boundary_index`, `cell_window`, `clip_cell`, `discard_span`, `split_at`, `overwrite`) |
| **EST** | `rust/crates/temporal/src/event_step.rs` (Verus-annotated `applies`, `recency_step`, `position_visible`) |
| **IST** | `rust/crates/types/src/interval_step.rs` (`intersect`, `admit_fragment`) and `rust/crates/types/src/time.rs` (`Interval`, `TemporalBounds`, `EventHeader`, `EventOp`, `EventPosition`, `precedence`, `written_in`) |
| **STM** | `rust/crates/tx/src/system_time.rs` (`advances`, `automatic_time`, `external_time`, plus clock-slot, receiver and funded predicates) |
| **SCN** | `rust/crates/query/src/scan.rs` (`AsOfResolver` l.1185, `covers_history` l.1178, the resolution loop l.3683–3800, owned and archive masks) |

---

## Verdict in one page

1. **The hypothesis holds, with four corrections.**
   The resolver is a pure function from per-entity ordered events and a basis to the visible history.
   (a) The basis is `(cut, system-time interval, valid-time interval, clamp)`, not a bare cap: the system-time *upper* bound gates which events resolve, and the lower bound only admits fragments (EST `applies`, IST `admit_fragment`).
   (b) ERASE ignores the system-time bound but **must not** ignore the positional cut. Today the exact-cut path applies an erase from beyond the cut (EST `position_visible` returns `Some(true)` for an erase at any position, and Verus `temporal_admission` has a law asserting it). That silently substitutes absence for the answer at the cut. It contradicts G4, G5.4 and G11.2. The kernel replaces it with a definite refusal (OD-T1).
   (c) A fourth image, `Redacted` (IST `EventOp::Redacted`, "the payload-free image of one original owned assertion"), is a *representation* state, not a history operation. It belongs to the disclosure step (G11.2), not to `Ref`.
   (d) Under OD-4 (strict system time), **ties survive inside a batch**. Every operation of batch `b_i` carries `t_i`, so precedence by ordinal and the zero-length superseded fragment remain. 00-guarantees OD-4 says "`Ref` loses the 'superseded equal-time event' special case". That is true across batches and false within one (correction C1, appendix B).

2. **The minimal kernel is one abstract object and seven pure functions.**
   The object is a per-entity *ceiling*: a step function from valid time to a system-time ceiling.
   The functions: two for time assignment (`advances` and `automatic_time`, already Verus-checked in STM), one ordering check (`classify`), two ceiling operations (`cell_window`/`clip_cell` view and `overwrite`, already Verus-checked in CST), one admission (`admit_fragment`, already Verus-checked in IST), and one gate (`applies`, already Verus-checked in EST).
   Everything else is shell: memory reservation, buffer reuse, visitor callbacks, the scan's merge heap.

3. **Today there are five resolvers and five reference definitions.**
   - Resolvers: `PolygonCalculator`, `AdmittedPolygonCalculator`, `PointSystemCoverage` (TMP), `AsOfResolver` (SCN), and compaction's `resolve_same_time` (`maintenance/src/merge.rs` l.693).
   - Lean references: `lean/History.lean` `point`, `multi/lean/TemporalHistory.lean` `newest`, `ordered-index/Temporal.lean` `tableAt` and `lean/ExactTemporalCut.lean` `winner`.
   - Python oracle: `write_generated_temporal_trace` in `verification/run.py` l.2194, which produces the "4,096 generated observations" PRG W4 cites.
   - TLA: `tla/ExactTemporalCut.tla`, which still models ties and **forbids a supplied time leading the append observation** (`sql <= at \/ Defect = "lead"`). That contradicts SR owner decision 2.

   Target: **one** Lean reference (`RTDB.Core.Temporal.Ref`), one general Rust fold, and specializations proved equal to it in Lean by simulation. The Python oracle, the TLA model and the three other Lean references are retired.

4. **Strict time turns the cut into a time.**
   Under WF(H), meaning G1.4 strictness plus G1.2 atomic batches, an event's coordinate `(position, ordinal)` orders exactly like `(system_from, ordinal)`, and `pos ≤ c ⇔ sys ≤ t_c` (law **T-H2**).
   So `EventHeader.position: Option<EventPosition>`, the `i128` precedence hack (`EventHeader::precedence`), `written_in`'s "tied transactions share a system time (T7)" caveat, SCN's `archive_history` rewrite of `system_from` into positions, and the `owned_position_mask`/`owned_transaction_cut` plumbing can all go once the owned surface (00-guarantees row 7) is gone (OD-T3).
   PRG W4 obligation 1 ("select by original position and system-time cap, break ties by original position and ordinal") then reduces to one theorem, **cap-as-cut** (T-R6).

5. **Proof split.**
   - Lean proves the whole-fold theorems by induction: fold = `Ref`, each specialization = `Ref`, cap-as-cut, erase-as-if-never.
   - Verus proves each Rust step function against a `spec fn`.
   - A mechanical bridge, ported from Logkeeper's `verification/link`, proves each `spec fn` equal to the Lean step it mirrors.
   - The shell loop is covered by trace replay of a **Lean-generated** trace through every Rust path, and by negative controls.

---

## 1. Guarantees delivered and assumptions

### 1.1 Delivered

| G | Clause this boundary owns or proves | Share |
| --- | --- | --- |
| **G4** | The temporal core of `Ref`: two independent axes; half-open intervals; open bounds and representable extremes; PUT/DELETE/ERASE precedence by `(position, ordinal)`; correction scope; per-entity isolation; an erased winner masks and never exposes an older version; no resurrection; equality across every resolver path (TIME01–TIME11) | **Full** for the temporal clauses. Value, type and SQL semantics are other boundaries |
| **G1.4** | System time is recorded per batch, strictly increasing, automatic `max(observation, t_{i−1} + 1 tick)`, supplied `> t_{i−1}` or abort, may lead the observation, never re-sampled | **Full** for the assignment functions. That the recorded time reaches every replica is G1's log boundary |
| **G11.1** | Fresh views (cut `≥ e`) behave as if the erased versions never existed, at every requested system time, with no resurrection | **Full** (pure, A-det only, as G11 states) |
| **G11.2** | Earlier views: an answer at cut `c < e` is either the exact `Ref` answer or a definite `rtdb/erased-under-view`, never a substitute | **Law T-D1** here. The deadline `D` and key destruction belong to G12 and the erase boundary |
| **G5.1, G5.4, G5.5** | One basis per read; an exact cut answers `Ref` at that cut or refuses; a cap filters within the cut and never selects another cut | **Resolver half** (T-R6, T-R9, T-D1). Admission, waiting and tokens belong to the read boundary |
| **G13.2** | Unsorted input, a non-monotone coordinate, an overflowing time and a withheld winner give typed errors before any wrong row | **Full** for this boundary's inputs |
| G2, G8, G10.4 | Contributions only: time assignment is the first step of `Resolve` (G2); time is data, so replay is time-free (G8); the retry window is measured in `t_i` (G10.4) | Consumer |

### 1.2 Assumptions (theorem hypotheses, never axioms)

| ID | Statement | Owner |
| --- | --- | --- |
| **T-A1** = A-det | Every function below is deterministic | — |
| **T-A2** WF(H) | Batches have strictly increasing `t_i`. All operations of one batch share `t_i` and have distinct ordinals. A batch is atomic (G1.2) | Established by `Resolve` using **P-T1/P-T2** (T-S6), checked again at read time by **P-T3** |
| **T-A3** Input completeness | For each candidate IID, the reader supplies every event of `α(R)` at positions `≤ c`, before any value predicate (CAT SCAN01, SCAN03; TMP `resolve_ordered`: "without applying value predicates") | Representation boundary (P4) |
| **T-A4** Erase retention | A representation drops an event only if it keeps an ERASE that masks it. This is today's behaviour: `merge.rs` `resolve_same_time` pushes a marker with `valid_time = Interval::ALL` | Compaction boundary; becomes a P4 lemma |
| A-clock(ε) | Used **only** in G1.4's accuracy clause (the observation fed to P-T2) | — |

As in LK K0, no temporal safety law mentions a clock. The observation `now` is an *input* to `automatic_time`, and every law holds for every input.

---

## 2. The minimal kernel

### 2.1 What exists (verified at `79843c049f`)

| Piece | Where | Verified today |
| --- | --- | --- |
| Ceiling geometry and mutation | CST | Verus `ceiling` (18 functions, 5 controls) |
| Event gate, recency step, exact-cut visibility | EST | Verus `temporal_admission` (6 laws, 6 controls) |
| Interval intersection, fragment admission | IST | Verus `interval_intersection` (4 controls) |
| System-time assignment | STM `advances`, `automatic_time`, `external_time`, called from `tx/src/resolver.rs` l.774, 825, 838, 858, `resolver/interactive.rs` l.24, `transact.rs` l.2000 | Verus `system_time` (36 functions, 13 time laws plus about 15 clock-slot, receiver and funded laws) |
| General fold (two copies) | TMP `PolygonCalculator` ("Legacy", used by `HistoryResolver::new`, `resolve_ordered`, `visibility`, and therefore `search/src/file/write.rs` l.258 and `conformance/src/controls.rs` l.90), `AdmittedPolygonCalculator` (used by `HistoryResolver::new_in` and `maintenance/src/merge.rs`) | Steps only; the loops are not verified |
| Point-system specialization | TMP `PointSystemCoverage` | None |
| Point-point specialization | SCN `AsOfResolver`, also `query/src/accelerate.rs` l.189 | Differential unit test `point_and_history_resolution_agree_on_fragment_bounds_and_disclosure` (SCN l.4754) |
| Rectangle index | TMP `visibility` + `Rectangle::meets`; `search/src/rectangle.rs` (`merge_adjacent_valid_time`, `can_shadow`) | Verus `search_visibility` |
| Kani harnesses | `temporal/src/proofs.rs`, `temporal/tests/proofs.rs` | `#[cfg(kani)]`. Neither `verification/run.py` nor `README.adoc` runs Kani (`git grep kani` finds no runner). **Dormant** |
| Shared trace | `verification/traces/temporal.tsv` (13 observations) plus the Python generator (`run.py` l.2194, seed `0x52544442`, 128 cases × 32 observations = 4,096) replayed by `lean/Trace.lean` against `History.point` and by `temporal/tests/visibility.rs` against three Rust paths | Point observations only; system time equals commit number; no ranges, no ordinals within a cut, no cap-versus-cut separation |

### 2.2 State

There is one abstract state per entity, and nothing outside the entity is read (TIME09):

```
Ceiling     := strictly increasing bounds b[0]=MIN < … < b[n]=MAX, and ceilings c[0..n)
               (CST valid_ceiling); meaning: for valid time v in [b[j], b[j+1]),
               no event at or above ceiling c[j] has been seen yet over v
Cursor      := { iid, last : Coord, erased : Bool }        (TMP CalculatorState / EntityState)
Coord       := (sys : Time, ord : Nat), lexicographic       (after OD-T3; today (sys, position-or-commit_position))
```

The kernel has no other state. In particular it has no clock, no position counter (positions become times by T-H2), no budget, and no owned or archive mode.

### 2.3 Primitives (exact signatures)

The Lean names in the third column are the link targets (§4.3).

| # | Rust (pure, sans-IO; `i64` micros) | Lean (`RTDB.Core`) | Status |
| --- | --- | --- | --- |
| **P-T1** | `fn advances(prev: Option<i64>, candidate: i64) -> bool` | `SystemTime.admitsSupplied` | exists, STM |
| **P-T2** | `fn automatic_time(prev: Option<i64>, candidate: i64) -> Option<i64>` (`None` = exhausted). An external source's time is `automatic_time(prev, supplied.unwrap_or(now))`, as STM `external_time` already is | `SystemTime.automatic` | exists, STM. `external_time` becomes a one-line alias (OD-T4) |
| **P-T3** | `fn classify(cur: Option<&Cursor>, ev: Coord, iid: Iid, erase: bool, upper: Option<i64>) -> Result<Step, Unsorted>`, where `Step { same_entity: bool, applies: bool }` | `Temporal.Fold.classify` | exists as `CalculatorState::classify` (TMP). **Changed:** it rejects a non-decreasing `Coord`, not only an increasing `system_from` |
| **P-T4** | `fn applies(already_erased: bool, erase: bool, sys: i64, upper: Option<i64>) -> bool` | `Temporal.Ref.gated` | exists, EST |
| **P-T5** | `fn cell_window(bounds: &[Ts], ceilings: &[Ts], lo: Ts, hi: Ts) -> (usize, usize)` and `fn clip_cell(cell: (Ts, Ts), q: (Ts, Ts)) -> (Ts, Ts)` | `Temporal.Ceiling.window`, `.clip` | exists, CST |
| **P-T6** | `fn overwrite(bounds: &mut Vec<Ts>, ceilings: &mut Vec<Ts>, lo: Ts, hi: Ts, sys: Ts)` | `Temporal.Ceiling.overwrite` | exists, CST |
| **P-T7** | `fn admit_fragment(valid: (i64,i64), system: (i64,i64), sel_valid: (i64,i64), sel_system: (i64,i64), clamp: bool) -> Option<(i64,i64)>` | `Time.admit` | exists, IST |

Derived, proved rather than primitive:
- `step(ceiling, cursor, ev) → (ceiling', cursor', fragments)` is the composition P-T3 → P-T4 → P-T5 → P-T7 → P-T6.
- `recency(view) = max_j min(valid_to_j, ceiling_j)` (EST `recency_step`, Lean `Recency`) is a projection of the ceiling.
- The three specializations (point-point, point-system, rectangles) are alternative representations of the ceiling, related to it by an abstraction function (T-F3).

**Disclosure** is not a kernel primitive. It is a shell predicate over the representation:

```
fn disclose(winner_image: Image, erase_beyond_cut: bool) -> Result<(), ErasedUnderView>
```

It refuses iff the winner's payload is withheld (`Redacted`) or a retained ERASE for the entity lies beyond the cut (T-D1).

### 2.4 Deleted, merged, moved out

| # | Mechanism (where) | Why | Verdict |
| --- | --- | --- | --- |
| T1 | `PolygonCalculator` (Legacy) beside `AdmittedPolygonCalculator` (TMP) | Two implementations of one ceiling fold, and only one is budgeted. `visibility()` (used by search) runs unbudgeted | **Merge**: `HistoryResolver::new` becomes `new_in` with an explicit budget. `Polygon` stays only as the conformance fixture's output type, or goes with OD-20 |
| T2 | `AsOfResolver` in `query/src/scan.rs` | A temporal specialization living in the query crate, outside every Verus area | **Move** into `rust/crates/temporal` as `PointResolver`, proved by T-F3a. The scan keeps calling it |
| T3 | `position_visible`'s rule that an erase beyond the cut applies at an exact cut (EST), with its Verus law `exact_cut_excludes_a_later_position_and_applies_erasure` and its control `exclude_erasure_from_position_cut` | Masks instead of refusing, which violates G5.4 and G11.2 | **Delete**. Replace with T-D1 refusal (OD-T1) |
| T4 | `EventHeader.position: Option<EventPosition>`, `commit_position` as a fallback ordinal, `EventHeader::precedence`'s `i128::MIN + commit_position` encoding, `written_in`'s T7 tie caveat (IST) | Under WF(H), `(sys, ord)` *is* the coordinate (T-H2). The field exists because owned publications tie (SR owner decision 1: "Owned publications use distinct history coordinates") | **Delete** after row 7 (owned surface) and OD-4; the coordinate becomes `(system_from, ordinal: u32)` (OD-T3) |
| T5 | SCN `archive_history` (rewrites `system_from := position`), `owned_position_mask`, `owned_transaction_cut`, keyed owned-event per-key resolvers (SCN l.3683–3790; `query/src/context.rs` l.62–63) | Owned-surface and tie workarounds | **Delete** with row 7 and T4. The exact cut becomes `sys ≤ t_c` |
| T6 | `rtdb.temporal/erased-assertion` error (TMP `resolve_fragments`, SCN l.1218) | G11.2 names `rtdb/erased-under-view` for the same observation | **Merge** codes (OD-T5) |
| T7 | STM clock-slot, receiver, grid and funded predicates (`next_grid_reading`, `clock_slot_*`, `owned_deadline_is_live`, `acceptance_relative_time`, `owned_point_matches`, `accepts_clock_lineage`, `original_funded_seat`) and their about 15 Verus laws | 00-guarantees row 10 (clock domains), row 5 (Timed Store), OD-8, OD-11 | **Delete or move** with those rows. STM keeps P-T1, P-T2 |
| T8 | `tx/src/decision_clock.rs` ("installed decision clock"), SR Coordinates paragraphs on the installed clock authority, receiver observation and certified clock bounds | Row 10, OD-8: one history clock | **Delete** (not this boundary's code, listed for traceability) |
| T9 | SR Coordinates sentences "Temporal SQL system time is nondecreasing and may tie", "Equal-time overwritten events remain identifiable at their positional cuts", "resolve equal system times by position and ordinal" | OD-4, and T-H2 makes them vacuous across batches | **Restate** as "strictly increasing per batch; operations of a batch share its time and are ordered by ordinal" |
| T10 | Kani harnesses (TMP `proofs.rs`, `tests/proofs.rs`) | A ninth tool, never run. Its two facts are Verus `cell_window`/`clip_cell` and Lean `Recency` | **Retire** after T-V5 and T-F4 land |
| T11 | Python oracle in `run.py` (`write_generated_temporal_trace`) | A third reference semantics, unproved | **Replace** with a Lean `#eval` generator over `Ref` (§5.1) |
| T12 | Interactive transactions assign `system_time` at open from the snapshot basis (`resolver/interactive.rs` l.21–25) | Correct only because commit refuses any advanced basis (`validate_basis`, `rtdb/serialization-failure`) | **Keep**. It becomes lemma T-S7, so the open-time assignment is provably the commit-time one |

Nothing in this table moves platform concepts *into* the temporal kernel. The two time functions are the only part shared with `Resolve`.

---

## 3. Core laws and the Lean model

### 3.1 Definitions (`RTDB.Core`, ready to transcribe)

```lean
namespace RTDB.Core
abbrev Time := Int
def tMin : Time := -(2^63)        -- Timestamp::MIN
def tMax : Time := 2^63 - 1       -- Timestamp::MAX: encodes +∞ and is never addressable
def Addressable (t : Time) : Prop := tMin ≤ t ∧ t < tMax

structure Interval where lo : Time; hi : Time; ok : lo ≤ hi
def Interval.mem (I : Interval) (t : Time) : Prop := I.lo ≤ t ∧ t < I.hi
def Interval.all : Interval := ⟨tMin, tMax, by decide⟩
def Interval.at (t : Time) : Option Interval := if t < tMax then some ⟨t, t+1, _⟩ else none
def Interval.inter (I J : Interval) : Option Interval     -- IST expected_intersection

inductive Op (α) | put (v : α) | delete | erase
structure Event (α) where
  iid : Iid; pos : Nat; ord : Nat; sys : Time; valid : Interval; op : Op α
def Event.coord (e : Event α) : Nat ×ₗ Nat := (e.pos, e.ord)

structure Batch (α) where sys : Time; ops : List (Iid × Interval × Op α)
abbrev History (α) := List (Batch α)                         -- oldest first; position = index + 1
def events (H : History α) : List (Event α)                   -- op k of batch i ↦ ⟨_, i, k, t_i, _, _⟩
def WF (H : History α) : Prop := H.Pairwise (·.sys < ·.sys)   -- T-A2 (atomicity is structural)
def upTo (E : List (Event α)) (c : Nat) := E.filter (·.pos ≤ c)

structure Selector where sys : Interval; valid : Interval; clamp : Bool
structure Basis where cut : Nat; sel : Selector

def gated (u : Time) (e : Event α) : Bool := e.op = .erase ∨ e.sys < u           -- EST applies
def erasedBy (E) (e) : Prop := ∃ x ∈ E, x.op = .erase ∧ x.iid = e.iid ∧ e.coord < x.coord
def live (E) (e) : Prop := e ∈ E ∧ e.op ≠ .erase ∧ ¬ erasedBy E e
def winner (E) (k : Iid) (s v : Time) : Option (Event α) :=
  argmaxBy Event.coord {e | live E e ∧ e.iid = k ∧ e.sys ≤ s ∧ e.valid.mem v}
def sysEnd (E) (e) (v : Time) : Time :=
  min tMax (inf {x.sys | live E x ∧ x.iid = e.iid ∧ e.coord < x.coord ∧ x.valid.mem v})
def vis (E) (e) : Set (Time × Time) := {(v, s) | live E e ∧ e.valid.mem v ∧ e.sys ≤ s ∧ s < sysEnd E e v}

structure Fragment (α) where src : Event α; valid : Interval; sys : Interval
def view (E) (b : Basis) := (upTo E b.cut).filter (gated b.sel.sys.hi)
def resolve (E) (b : Basis) : List (Fragment α)   -- canonical: cells of vis over (view E b), admitted by Time.admit
def point (E) (b : Basis) (k) (s v) : Option α :=
  match winner (view E b) k s v with | some ⟨.., .put x⟩ => some x | _ => none
```

`resolve` is defined by cells, not by a fold, so it is visibly order-free. The fold is a theorem (T-F1).

### 3.2 Laws

Each law gets one Lean theorem. Names are final. "Port" names the existing theorem it replaces.

**Time and intervals (TIME02, TIME03; module `Time`)**
- **T-I1** `mem_half_open : ¬ I.mem I.hi`. An empty interval has no point.
- **T-I2** `adjacent_partition : a ≤ b → b ≤ c → (⟨a,c⟩.mem t ↔ ⟨a,b⟩.mem t ∨ ⟨b,c⟩.mem t) ∧ ¬(⟨a,b⟩.mem t ∧ ⟨b,c⟩.mem t)`.
- **T-I3** `all_iff_addressable : Interval.all.mem t ↔ Addressable t` and `at_defined : (Interval.at t).isSome ↔ t < tMax`. This makes TIME03's sentinel convention explicit (OD-T6).
- **T-I4** `inter_exact : (I.inter J).any (·.mem t) ↔ I.mem t ∧ J.mem t` (port: Kani `interval_intersection_is_exact_at_every_point`; Verus `interval_intersection`).
- **T-I5** `admit_exact : admit sel f = some g ↔ (f.valid ∩ sel.valid ≠ ∅ ∧ f.sys ∩ sel.sys ≠ ∅) ∧ g.sys = f.sys ∧ g.valid = (if sel.clamp then f.valid ∩ sel.valid else f.valid)`.

**System time (G1.4; module `SystemTime`; port `lean/SystemTime.lean`, Verus `system_time` laws)**
- **T-S1** `automatic_strict : automatic (some p) c = some t → p < t` (`TIME-SYSTEM-MONOTONIC`).
- **T-S2** `automatic_uses_clock : p < c → automatic (some p) c = some c` (`TIME-SYSTEM-CLOCK`); `automatic none c = some c` (`TIME-SYSTEM-FIRST`).
- **T-S3** `automatic_minimal : c ≤ p → p < tMax → automatic (some p) c = some (p + 1)`; `automatic_exhausted : automatic (some tMax) c = none`.
- **T-S4** `supplied_iff : admitsSupplied (some p) r ↔ p < r`. It has no clock parameter, so a supplied time may lead the observation (SR owner decision 2; `TIME-SUPPLIED-FUTURE`).
- **T-S5** `refused_supplied_aborts : ¬ admitsSupplied (some p) r → chosen (some p) (.explicit c r) = (automatic (some p) c, .abort)`. The aborted batch still occupies its position and takes the automatic time: `tx/src/resolver.rs` l.453 (`unwrap_or(default_time)`) and l.507; Lean `SystemTime.chosen`.
- **T-S6** `resolve_establishes_WF : (∀ i, H[i+1].sys = (chosen (some H[i].sys) req_i).1) → WF H` (port `staged_times_increase`, `a_fresh_trace_is_ordered`, `completed_prefix_can_seed_replay`).
- **T-S7** `interactive_open_eq_commit : (Hcommit).last? = (Hopen).last? → (automatic (Hopen.last?.map (·.sys)) c).isSome → WF (Hcommit ++ [⟨(automatic (Hopen.last?.map (·.sys)) c).get!, ops⟩])`. A time assigned at open against the snapshot basis is a valid successor at commit whenever `validate_basis` has checked that the predecessor is unchanged. This is the lemma behind T12.

**History and coordinates (module `History`)**
- **T-H1** `coord_total : e ≠ f → e ∈ events H → f ∈ events H → e.coord ≠ f.coord`.
- **T-H2** `coord_collapse (h : WF H) : e.coord < f.coord ↔ (e.sys, e.ord) <ₗ (f.sys, f.ord)` and `cut_is_time (h : WF H) : e.pos ≤ c ↔ e.sys ≤ H[c].sys`. Together they justify T4 and T5.
- **T-H3** `same_sys_same_batch (h : WF H) : e.sys = f.sys ↔ e.pos = f.pos`.

**Reference (TIME01, TIME04–TIME10; G11.1; module `Temporal.Ref`)**
- **T-R1** (TIME04) `vis_iff_winner (h : WF H) : (v, s) ∈ vis E e ↔ winner E e.iid s v = some e`, for `E = events H`, addressable `s`.
- **T-R2** (TIME10, FV `TemporalPointRefinement`) `resolve_exact`: for all `v ∈ b.sel.valid`, `s ∈ b.sel.sys`: `(∃ f ∈ resolve E b, f.src = e ∧ f.valid.mem v ∧ f.sys.mem s) ↔ winner (view E b) e.iid s v = some e`. Every `f` has `f.sys = ⟨f.src.sys, sysEnd (view E b) f.src v⟩` for each `v ∈ f.valid`, and passes T-I5.
- **T-R3** `resolve_disjoint`: two fragments of one IID never share an addressable point. "A row origin contributes at most one visible answer" (FV).
- **T-R4** (intra-batch ties) `superseded_in_batch (h : WF H) : e.pos = x.pos → e.ord < x.ord → live E x → x.valid.mem v → sysEnd E e v = e.sys`. A same-batch superseded event emits no positive system interval at `v` (SR "A superseded equal-time event has no positive-length SQL system-time interval"; FV TIME-1 "in either original operation order"; `History.lean` example "Reversing the same-commit commands changes the public result").
- **T-R5** (TIME01) `point_gate_free : s < u → winner ((upTo E c).filter (gated u)) k s v = winner (upTo E c) k s v`. The system upper bound never changes which version wins at an included point. It changes only `sysEnd`, meaning the reported `_system_to`, and the cell splitting.
- **T-R6** (cap as cut) `cap_as_cut (h : WF H) : (upTo E c).filter (gated u) = upTo E c' ++ ((upTo E c).filter (fun e => c' < e.pos ∧ e.op = .erase))`, where `c' = max {i ≤ c | H[i].sys < u}`. With T-R5, `point E ⟨c, ⟨S, V, _⟩⟩ = point (E \ erasedBy_{(c', c]}) ⟨c', ⟨S, V, _⟩⟩`. This one theorem replaces PRG W4 obligation 1 and `ExactTemporalCut`.
- **T-R7** (TIME05) `correction_scope : newest x → ¬(x.valid.mem v ∧ x.sys ≤ s) → point (E ++ [x]) b k s v = point E b k s v`. Its corollary `history_retained` covers `s < x.sys`.
- **T-R8** (TIME06) `delete_wins : newest x → x.op = .delete → x.valid.mem v → x.sys ≤ s → point (E ++ [x]) b x.iid s v = none`, and T-R7 gives preservation elsewhere.
- **T-R9** (TIME07, G11.1) `erase_as_if_never : x ∈ upTo E b.cut → x.op = .erase → resolve E b = resolve (E \ pre x) b`, with `pre x = {x} ∪ {e | e.iid = x.iid ∧ e.coord < x.coord}`. It holds for **every** `b.sel.sys`, including an erase beyond the cap (port `History.erase_masks_older_events`, `erased_history_cannot_change_fresh_answer`; Verus `TIME-01`).
- **T-R10** (TIME08) `no_resurrection : winner (view E b) k s v = some e → ∀ x ∈ upTo E b.cut, x.op = .erase → x.iid = k → x.coord < e.coord`.
- **T-R11** (TIME09) `per_entity : (resolve E b).filter (·.src.iid = k) = resolve (E.filter (·.iid = k)) b` (port `key_partition_preserves_answer`, `newest_for_iid`).
- **T-R12** (G5.1, G4 prefix stability) `suffix_invariance : (∀ e ∈ F, b.cut < e.pos) → resolve (E ++ F) b = resolve E b` (port `exact_cut_suffix_invariance`, `pinned_answers_survive_publication`, `newest_prefix_irrelevant`).
- **T-R13** (representation independence) `perm_invariance : E ~ E' → resolve E b = resolve E' b`. Compaction, merging and file order cannot change an answer. W5 builds on it.
- **T-R14** (TIME02 at cells) `constant_between_breakpoints`: `point` is constant on every open cell that no event endpoint crosses (port `scan_constant_between_valid_endpoints`, `scan_constant_between_system_commits`, `newest_constant_between_event_boundaries`).

**Fold and specializations (TIME10, TIME11; modules `Temporal.Ceiling`, `Temporal.Fold`, `Temporal.Special`)**
- **T-C1** `overwrite_spec : (overwrite C lo hi t).at v = if lo ≤ v ∧ v < hi then t else C.at v` and `overwrite_wf : WF C → WF (overwrite C lo hi t)` (mirrors Verus `RTDB-TIME-08` and the `overwrite` postconditions).
- **T-C2** `window_exact : lo < hi → (j ∈ window C lo hi ↔ meets C j lo hi)` and `clip_exact` (mirror Verus `cell_window`, `clip_cell`, `RTDB-TIME-09`).
- **T-F1** `fold_eq_resolve : SortedNewestFirst E → (fold step init E).out ≈ resolve E b`. Here `≈` means equal as multisets of `(src, valid, sys)` after merging adjacent cells with equal `(src, sys)`, which is the observation FV specifies ("compare the induced point observations"). Port and generalize `Ceiling.ceiling_refines_point`, `TemporalHistory.ceilingRows_eq_newest` and `TemporalProjection.rangeRows_eq_ceilingRows`.
- **T-F2** `fold_rejects_unsorted : ¬ SortedNewestFirst E → fold step init E = .error Unsorted` before emitting any fragment for the offending entity (TMP doc: "returns `xtdb/unsorted-events` before advancing the ordering position"; port `unordered_events_can_emit_twice` as the counterexample showing why).
- **T-F3** For each specialization `S` with abstraction `α_S : S.State → Ceiling`, a simulation `α_S (S.step σ e) = step (α_S σ) e` on the projected region, hence `S.fold E = resolve E b`:
  - **(a)** `PointResolver` (today `AsOfResolver`): state `(left, right)`, the nearest valid breakpoints around the point; `b.sel.valid` and `b.sel.sys` are points; early exit after the first covering event is sound by T-R1.
  - **(b)** `PointSystemCoverage`: state = the union of covered spans; `b.sel.sys` is a point; correct because a fixed system point turns every gated overwrite into "hide its whole interval".
  - **(c)** Rectangles: `{f.src | f ∈ resolve E b} = {r.src | r ∈ visibility E, r.meets b}`; bounds are equal when `b.sel.sys.hi = tMax ∧ ¬ b.sel.clamp` (TMP doc of `visibility`; Verus `search_visibility`).
- **T-F4** (recency, compaction input) `recency_bound : ∀ f ∈ resolve E b, min f.valid.hi f.sys.hi ≤ recency E` and `early_exit_eq` (port `History.ordered_recency_shortcut_refines_full_fold`, `multi/Recency.lean`, Kani `three_range_recency_matches_the_direct_formula`).

**Disclosure (G11.2, G5.4; module `Temporal.Disclose`)**

A representation `R` is a list of stored events whose image may be `put v`, `put ⊥` (redacted) or dropped. `α R` maps `⊥` to a withheld payload. `observe R b : Rows ⊕ Refused`.
- **T-D1** `disclose_sound : Complete R H b.cut → EraseRetained R → observe R b = .rows rs → rs = resolve (events H) b`. Answers are never substituted.
- **T-D2** `disclose_refuses_only_if_needed : observe R b = .refused → ∃ k touched by b, (∃ f ∈ resolve (α R) b, f.src.iid = k ∧ withheld f.src) ∨ (∃ x ∈ R, x.op = .erase ∧ x.iid = k ∧ b.cut < x.pos)`.
- **T-D3** `fresh_never_refuses : (∀ x ∈ R, x.op = .erase → x.pos ≤ b.cut) → NoWithheldLive R b → observe R b = .rows (resolve (events H) b)`. Fresh views after an erase always answer (G11.1).

The *deadline* clause of G11.2 ("keeps its answers until D") is not a temporal law. Until `D`, held views read their held files (G6), so `R` is complete and T-D3's premises hold. After `D`, keys are destroyed and the image becomes `⊥`. That transition is G12's.

### 3.3 Lean module structure

This boundary lives in the single package `RTDB` of 00-guarantees §7. A new `verification/rtdb/` Lake package pins the PRG toolchain `leanprover--lean4---v4.36.0`.

```
RTDB/Core/Time.lean               T-I1..I5                         (TIME02, TIME03)
RTDB/Core/SystemTime.lean         T-S1..S7                         (G1.4)
RTDB/Core/History.lean            Batch, events, WF, T-H1..H3      (G1.2, G1.4)
RTDB/Core/Temporal/Ref.lean       winner, sysEnd, vis, resolve, point
RTDB/Core/Temporal/Laws.lean      T-R1..R14                        (G4, G11.1, G5.5)
RTDB/Core/Temporal/Ceiling.lean   Ceiling, overwrite, window, clip; T-C1, T-C2
RTDB/Core/Temporal/Fold.lean      classify, step, fold; T-F1, T-F2
RTDB/Core/Temporal/Special.lean   PointResolver, PointSystem, Rectangles, Recency; T-F3, T-F4  (TIME11)
RTDB/Core/Temporal/Disclose.lean  observe; T-D1..D3               (G11.2, G5.4)
RTDB/Trace/Temporal.lean          #eval generator + replayer (replaces lean/Trace.lean and the Python oracle)
RTDB/Link/Temporal.lean           equivalences to generated Verus specs (§4.3)
```

Import order: `Time ← SystemTime ← History ← Ref ← {Laws, Ceiling} ← Fold ← Special ← Disclose`.
`RTDB.Repr` (compaction, ordered index, search) imports `Temporal.Ref` and uses T-R13 and T-F4. It never redefines a resolver.

Hygiene rules:
- no `sorry`;
- `#print axioms` limited to `propext`, `Classical.choice`, `Quot.sound` (the existing `run.py` audit already enforces this list);
- `Iid` is an abstract linear order, so the byte-order lemma `lean/IidByteOrder.lean` instantiates it rather than being imported by the laws.

### 3.4 Fate of the existing models (every tool)

| Model | Verdict | Reason |
| --- | --- | --- |
| `lean/History.lean` | **Port** the temporal theorems into `Laws` (T-R9, T-R11, T-R12, T-R14) and `Special` (recency). **Move** the rank and BM25 lemmas (`cutoff_keeps_possible_ties`, `rankFrontier`, `idealized_bm25_term_bound`, `keeping_first_rows_preserves_top_k`) to `RTDB.Repr.Search`. **Retire** the file | Its `point` identifies system time with commit number, so it cannot state T-R5/T-R6 or tie laws |
| `lean/Ceiling.lean` | **Port** to `Fold` (T-F1, point case) | Its ceiling is per valid point; T-F1 generalizes it to ranges |
| `lean/ExactTemporalCut.lean` | **Retire**; replaced by T-R6 and T-R12 | It models tied `sqlTime` across positions, which OD-4 removes |
| `lean/SystemTime.lean` | **Port** verbatim to `Core/SystemTime` | Already exactly P-T1/P-T2 with strictness |
| `lean/ObservedClockAndRetry.lean` | **Split**: clock half retired (row 10), retry half goes to G10's boundary | — |
| `lean/CompactionIntervals.lean` | **Keep in `Repr`**, restated over `Temporal.Ref` (its `normalization_preserves_visible_winners` is T-R13 plus T-R4 for same-batch cohorts) | W5 |
| `lean/Trace.lean` | **Replace** by `RTDB/Trace/Temporal.lean` | One reference |
| `multi/lean/TemporalHistory.lean`, `TemporalCeiling.lean`, `TemporalProjection.lean`, `Recency.lean` | **Port** the theorems (`rangeRows_eq_ceilingRows`, `ceilingsAt_clip`, `observeRanges_clamp_valid`, recency early exit) into `Fold`/`Special`, then **retire** | A second, separate Lake package (`verification/multi/lakefile.lean`) with a second `Event` type |
| `ordered-index/Temporal.lean` | **Port** `edits_refine_step`, `replay_keeps_one` as a `Repr.OrderedIndex` refinement *of* `Temporal.Ref`, if the ordered index survives OD-18; else **retire** with it | Third reference (`tableAt`) |
| TLA `tla/ExactTemporalCut.tla` | **Retire** | Ties plus a "no-lead" invariant contradicting SR owner decision 2; time is not concurrent behaviour |
| Python `write_generated_temporal_trace` | **Retire** (T11) | Unproved reference |
| Kani (temporal) | **Retire** (T10) | Dormant; subsumed |
| Verus `ceiling`, `interval_intersection` | **Keep**, merged into area `temporal` (§4.2) | Production steps |
| Verus `temporal_admission` | **Keep** `applies`/`recency_step` laws; **delete** the `position_visible` erase law and its control (T3); **move** `ordered_range_group` (`query/src/owned_range_order.rs`) out with row 7 | — |
| Verus `system_time` | **Keep** the 13 time laws and the `reuse_the_previous_tick*`, `admit_a_tied_timestamp*`, `clamp_a_future_external_time` controls; **delete or move** the slot, receiver and funded laws and controls with T7. **[Codex]** for `node/src/node/funded_mutation_clock.rs` in its correspondence list | — |
| Verus `search_visibility` | **Keep**, linked to T-F3c | — |
| Alloy, Maude, mCRL2, HyperLTL, SMT | **None temporal** (00-guarantees §7 verdicts unchanged) | — |
| Allium (`dev/doc/*.allium`) | Non-normative narrative (00-guarantees row 27) | — |

---

## 4. Rust shape, Verus laws and the Verus-to-Lean link

### 4.1 Verified kernel versus shell

**Kernel (pure, `#[cfg_attr(verus_keep_ghost, verus_spec(..))]`, no allocation in spec, no `Result` from budgets):**

| Module | Functions |
| --- | --- |
| `rust/crates/temporal/src/ceiling_step.rs` | `boundary_index`, `cell_window`, `clip_cell`, `discard_span`, `split_at`, `overwrite` (unchanged) |
| `rust/crates/temporal/src/event_step.rs` | `applies`, `recency_step`; **new** `coord_precedes(a: (i64, u32), b: (i64, u32)) -> bool`; **deleted** `position_visible` |
| `rust/crates/temporal/src/order_step.rs` (**new**, extracted from `CalculatorState::classify`) | `classify(cur: Option<(Iid, (i64, u32), bool)>, iid, coord, erase, upper) -> Result<(bool, bool), ()>` |
| `rust/crates/temporal/src/point_step.rs` (**new**, from SCN `AsOfResolver::resolve`) | `point_step(state: (i64, i64), event) -> ControlFlow<..>` |
| `rust/crates/temporal/src/coverage_step.rs` (**new**, from `PointSystemCoverage::visit`'s span arithmetic) | `cover_step(spans: &mut Vec<(i64,i64)>, lo, hi) -> (from, to)` |
| `rust/crates/types/src/interval_step.rs` | `intersect`, `admit_fragment` (unchanged) |
| `rust/crates/tx/src/system_time.rs` | `advances`, `automatic_time`, `external_time` (alias); everything else is deleted or moved (T7) |
| `rust/crates/search/src/rectangle.rs` | `merge_adjacent_valid_time`, `can_shadow` (unchanged) |

**Shell (thin, not Verus-checked; covered by §5):**
- `AdmittedCeiling::replacement`/`required`, `ResolvedRows::push` and `PointSystemCoverage::admit` (memory reservations);
- `spare` buffer reuse and the `pending` first-event optimization in `AdmittedPolygonCalculator::visit`;
- the `visit_winners` closure plumbing;
- SCN's merge heap and `skip_entity`.

The shell may only refuse: it returns budget, allocation or cancellation errors (G13.3). It never changes a value the kernel produced. LK K0's argument transfers: every law is proved over the unguarded step, and a shell that can only refuse preserves them.

Shell code size after T1, T2, T5: roughly `lib.rs` minus `PolygonCalculator` (about 80 lines) and SCN minus the owned and archive branches (about 60 lines).

### 4.2 Verus laws (area `verification/verus/temporal/`, merging `ceiling`, `temporal_admission`, `interval_intersection`)

| Law | Statement | Mirrors |
| --- | --- | --- |
| `RTDB-TIME-01..05` | existing (`applies`, `recency_step`) | T-R9, T-F4 |
| `RTDB-TIME-08`, `-09` | existing (`overwrite`, `cell_window`) | T-C1, T-C2 |
| `TV-ORDER` | `classify` returns `Err` iff `same iid ∧ ¬ coord_precedes(new, last)` or `iid < last.iid` | T-F2 |
| `TV-ERASE-STICKY` | after `classify` with `erase ∧ applies`, every later same-IID call has `applies = false` | T-R9 (fold half) |
| `TV-POINT-SIM` | `point_step`'s `(left, right)` equals the ceiling's cell at the point, restricted to `[left, right)` | T-F3a |
| `TV-COVER-SIM` | after `cover_step`, `spans` is sorted and disjoint, and its union equals the old union ∪ `[lo, hi)`; emitted gaps are exactly `[lo, hi) \ old` | T-F3b |
| `TV-ADMIT` | existing `interval_intersection` contracts | T-I4, T-I5 |
| `TIME-SYSTEM-*`, `TIME-SUPPLIED-*`, `TIME-EXTERNAL-*` | existing 13 laws in `system_time` (that area stays separate; its production file is in `tx`) | T-S1..S5 |

Area flags stay `--no-external-by-default --no-cheating`. `min_verified_functions` is recomputed after the merge.

### 4.3 Verus-to-Lean equivalences

These are new `temporal` entries in a `verification/link/specs.json` ported from Logkeeper's `verification/link/` (Bridge.lean, mappings.py, run.py, controls.json).

| Verus `spec fn` / contract | Lean definition | Representation note |
| --- | --- | --- |
| `increasing`, `valid_ceiling`, `covers`, `meets`, `contains` (CST) | `Temporal.Ceiling.Increasing`, `.WF`, `.Covers`, `.Meets`, `Interval.mem` | `Seq<Timestamp>` ↦ `List Int`; `i64::MIN/MAX` ↦ `tMin/tMax` |
| `overwrite` postcondition | `Temporal.Ceiling.overwrite` (pointwise `at`) | ensures clauses become a Lean `Prop`; equivalence `link_overwrite : VerusPost ↔ (∀ v, at' v = …)` |
| `applies` | `Temporal.Ref.gated` ∧ `¬ erased` | `Option<i64>` upper ↦ `tMax` when `None` |
| `recency_step`, `last_possible_coordinate` | `Temporal.Special.Recency.step`, `.score` | — |
| `coord_precedes`, `classify` | `History.coordLt` under T-H2, `Temporal.Fold.classify` | `(i64, u32)` ↦ `Int × Nat` |
| `expected_intersection`, `admit_fragment` spec (IST) | `Interval.inter`, `Time.admit` | — |
| `advances`, `automatic_time` spec (STM) | `SystemTime.admitsSupplied`, `SystemTime.automatic tMax` | `None` ↦ exhausted |
| `merge_adjacent_valid_time`, `can_shadow` (search) | `Special.Rectangles.merge`, `.shadows` | arrays `[i64; 4]` ↦ structure |

Link controls, per equivalence, as in LK: flip one comparison on the Verus side, drop one conjunct, and change the Lean definition. Each must break `lake build RTDB.Link`.

The chain of trust is:
1. Verus proves each Rust function meets its `spec fn`.
2. The link proves the `spec fn` equals the Lean step.
3. Lean proves fold(step) = `Ref` (T-F1, T-F3).

The loop that calls the steps is the only unproved link. §5 covers it.

### 4.4 What is not claimed

- No Verus proof of the shell loops. A Verus loop invariant over `AdmittedPolygonCalculator::visit` is possible but couples to buffer reuse. Trace replay is the stronger evidence per unit of effort *and* is mode-independent.
- No claim about the scan's completeness (T-A3) or compaction's erase retention (T-A4). Those are the representation boundary's obligations, stated here as hypotheses.

---

## 5. Evidence besides proofs

### 5.1 Native replay (one Lean-generated trace for every path)

`RTDB/Trace/Temporal.lean` generates cases by `#eval` over `Ref` and emits a TSV with rows `batch <sys>`, `put|delete|erase <ord> <iid> <lo> <hi> [<v>]`, `expect-point <cut> <s> <v> <iid> <value|none>`, `expect-range <cut> <S.lo> <S.hi> <V.lo> <V.hi> <clamp> <iid> <src> <vlo> <vhi> <slo> <shi>`, and `expect-refuse <cut> …`.

Generation covers:
- batches with ≥ 2 operations on one IID (T-R4);
- a system time distinct from position, with gaps;
- caps strictly inside the cut, including erases between `c'` and `c` (T-R5, T-R6);
- `tMin`/`tMax` and empty intervals (T-I1..I3);
- the FV fixtures A04 (broad write, retroactive correction, partial DELETE) and A05 (erase then narrower reinsertion, both in-batch orders), and PRG W4's 10/20/15/40 correction;
- exact cuts below a retained erase (T-D1/T-D2 refusals).

Consumers:
- Lean replays its own output (a self-check of `Ref` against `fold`).
- `rust/crates/temporal/tests/visibility.rs` (extended) runs every row through `HistoryResolver::new_in`, `PointResolver`, `PointSystemCoverage` (when the selector's system axis is a point), `visibility` + `meets`, and `search::rectangle` merging.
- `rust/crates/query` replays point rows through the scan with pruning on and off. This is a SCAN02 replay, owned by the scan boundary but sharing this trace.

`run.py` replaces the `lean-generated-trace` step (l.2183–2191) with this generator. The seed and size stay fixed so a failing row is reproducible.

### 5.2 Differential tests

- `PointResolver` against general fold on every point-point selector: extend SCN l.4754's histories with same-batch ties and caps inside the cut. After T2 the test moves to `temporal/tests`.
- `PointSystemCoverage` against general fold over random histories (new; today none exists).
- Old against new coordinate: before T4 deletes `position`, run the general fold on both the `(sys, position)` and `(sys, ordinal)` orders and require equal output over the generated trace. This is T-H2's executable witness.
- `merge.rs` `resolve_same_time` output against its input under `resolve` (T-R13): a property test in `rust/crates/maintenance`, shared with W5.

### 5.3 Negative controls (each mutation must fail the named law; fewer than these is not evidence)

| # | Mutation (file) | Must fail |
| --- | --- | --- |
| N1 | `system_from < upper` → `<=` in `applies` (EST) | Verus `applies`; trace T-R2 at `s = upper − 1` |
| N2 | Treat erase as ordinary in `applies` | Verus `RTDB-TIME-01`; trace T-R9 erase-beyond-cap rows |
| N3 | `split_at` uses `MAX` as the new cell's ceiling (CST) | Verus `split_at`; trace T-R2 bounds |
| N4 | `cell_window` includes the upper cell | Verus `cell_window` |
| N5 | `clip_cell` takes the query lower bound | Verus `clip_cell` |
| N6 | `overwrite` skipped for deletes (only puts set ceilings) | Lean T-R8 replay; trace delete rows |
| N7 | `classify` accepts equal `Coord` (tie collapse) | Verus `TV-ORDER`; trace T-R4 in-batch rows |
| N8 | `classify` orders by `system_from` only, ignoring ordinal | trace T-R4 (reversed in-batch order gives a different winner, as `History.lean`'s example) |
| N9 | Cap removes erases (gate erases by `sys < u`) | T-R6 rows with an erase in `(c', c]` |
| N10 | Later erase masks at an exact cut (today's `position_visible`) | `expect-refuse` rows (T-D1) |
| N11 | `PointResolver` forgets `left`/`right` update | `TV-POINT-SIM`; differential 5.2 |
| N12 | `cover_step` merges touching spans with `<` instead of `<=` | `TV-COVER-SIM` |
| N13 | `recency_step` stop condition `<=` | Verus `RTDB-TIME-04` |
| N14 | Emit zero-length system fragments | T-I5 / T-R2 nonempty clause in trace |
| N15 | `automatic_time` reuses previous tick | Verus `TIME-SYSTEM-MONOTONIC` (existing control) |
| N16 | `advances` admits ties | Verus `TIME-SYSTEM-STRICT` (existing control) |
| N17 | Supplied time clamped to `now` | Verus `TIME-SUPPLIED-FUTURE` (existing `clamp_a_future_external_time`) |
| N18 | Resolve before value predicate removal reversed (predicate filters input events) | trace row from `polygons.rs` `a_correction_failing_the_value_predicate_still_supersedes_the_old_price`, lifted into the trace (T-A3 witness) |
| L1–L3 per link entry | flip comparison, drop conjunct, change Lean def | `lake build RTDB.Link` |

---

## 6. Implementation steps (ordered; exact file ownership; objective gates)

Rules: crate-scoped `cargo test --locked -p <crate> <filter>` only; no `--workspace`; no Gradle (RTDB `AGENTS.md` "Fast iteration mode"). Lean, Verus and link runs are local proofs under the PRG owner authorization. `verification/run.py` has no per-area selector today (its CLI requires every tool, l.4944–4957), so step 5 adds `--only`.

**[Codex]** marks the lane `codex/funded-recovery-hosted-integration` (`server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement).

| # | Step | Files (exclusive owner of the step) | Codex? | Gate |
| --- | --- | --- | --- | --- |
| 1 | Doc corrections: SR Coordinates per T9; record OD-T1..T7; mark `tla/ExactTemporalCut.tla` historical | `dev/doc/structural-redesign.adoc` (Coordinates only), `verification/redesign/README.md` (stale "may not lead" line), this draft's successor | No | Doc only: no build. Reviewer check that every sentence in SR Coordinates is implied by T-S*, T-H*, T-R4 |
| 2 | Lean package: `Time`, `SystemTime`, `History`, `Temporal.{Ref,Laws,Ceiling,Fold,Special,Disclose}` with T-I*, T-S*, T-H*, T-R*, T-C*, T-F*, T-D* | new `verification/rtdb/**` | No | `lake build RTDB` succeeds; `grep -r sorry` empty; axiom audit as in `run.py` l.2165 |
| 3 | Lean trace generator; retire Python oracle and `lean/Trace.lean` | `verification/rtdb/RTDB/Trace/Temporal.lean`, `verification/run.py` (temporal block l.2172–2246 only), `verification/traces/temporal.tsv` | No | Lean self-replay passes; generator emits ≥ 4,096 point and ≥ 1,024 range and refusal rows |
| 4 | Rust replay of the new trace through general fold, `visibility`, search rectangles | `rust/crates/temporal/tests/visibility.rs`, `rust/crates/search/src/rectangle.rs` tests | No | `cargo test --locked -p rtdb-temporal --test visibility`; `cargo test --locked -p rtdb-search rectangle` |
| 5 | Verus area `temporal` (merge `ceiling`, `interval_intersection`, `temporal_admission` minus `owned_range_order`), new `order_step.rs` with `TV-ORDER`, `TV-ERASE-STICKY`; `run.py --only <area>` | `verification/verus/temporal/**` (delete the three old dirs), `rust/crates/temporal/src/{event_step,order_step}.rs`, `rust/crates/temporal/src/lib.rs` (`classify` delegates), `verification/run.py` (argument parsing only) | No | `run.py --only temporal`: baseline verified ≥ new minimum; N1–N5, N7, N13 each fail at the named function; `cargo test --locked -p rtdb-temporal` |
| 6 | Merge Legacy into Admitted (T1) | `rust/crates/temporal/src/lib.rs`, callers `search/src/file/write.rs` l.258, `conformance/src/controls.rs` l.90, `index/tests/live_index.rs`, `maintenance/tests/merge.rs` | No | `cargo test --locked -p rtdb-temporal`; `-p rtdb-search`; `-p rtdb-conformance temporal`; `-p rtdb-maintenance merge` |
| 7 | Move `AsOfResolver` → `temporal::PointResolver` + `point_step.rs` (`TV-POINT-SIM`); `coverage_step.rs` (`TV-COVER-SIM`) | `rust/crates/temporal/src/{lib,point_step,coverage_step}.rs`, `rust/crates/query/src/scan.rs` (l.1185–1225 and its call at l.3692, test l.4754 moved), `rust/crates/query/src/accelerate.rs` l.189 | No | `cargo test --locked -p rtdb-temporal`; `cargo test --locked -p rtdb-query point_and_history`; `run.py --only temporal` with N11, N12 failing |
| 8 | Link bridge port and temporal equivalences; T-F1 and T-F3 then apply to Rust | new `verification/link/**` (ported from Logkeeper `verification/link/`), `verification/rtdb/RTDB/Link/Temporal.lean` | No | link `run.py` passes; every link control fails |
| 9 | Exact-cut erase refusal (T3, OD-T1) and error-code merge (T6, OD-T5). Delete `position_visible`'s erase rule; return `rtdb/erased-under-view` | `rust/crates/temporal/src/{event_step,lib}.rs`, `rust/crates/query/src/scan.rs` (l.3738), **`rust/crates/node/src/node/{owned_changes,historical_owned_read,hosted_control}.rs`** (callers of `with_owned_transaction_cut`) | **Yes** (node callers) | After OD-T1. `cargo test --locked -p rtdb-temporal`, `-p rtdb-query exact_cut`; trace `expect-refuse` rows pass; N10 fails. The node part is handed to the Codex lane, or done after row 7 deletes those callers |
| 10 | System-time shrink (T7): keep P-T1/P-T2 and `external_time`; delete slot, receiver and funded predicates with their Verus laws | `rust/crates/tx/src/system_time.rs`, `verification/verus/system_time/**`; callers in **`rust/crates/node/src/node/funded_mutation_clock.rs`**, `tx/src/resolver/{hosted_control,prepared_landing}.rs`, `tx/src/decision_clock.rs` | **Yes** for `node`; `tx` borders funding (coordinate, as 00-guarantees row 7) | After OD-8 and OD-11 land. `cargo test --locked -p rtdb-tx system_time`; Verus `system_time` with the 13 time laws and N15–N17 failing |
| 11 | Coordinate collapse (T4, T5; OD-T3): `EventHeader { iid, system_from, ordinal: u32, valid_time, op }`; delete `position`, `precedence`'s `i128`, `written_in` T7; delete SCN `archive_history`, `owned_position_mask`, `owned_transaction_cut` | `rust/crates/types/src/time.rs`, `rust/crates/format/src/{data,entity_directory,entity_history}.rs`, `rust/crates/query/src/{scan,context}.rs`, `rust/crates/maintenance/src/merge.rs`, `rust/crates/index/src/branches/**`, `rust/crates/replication/src/serving/classic.rs`, **`rust/crates/node/src/ordered_index/projection.rs`** | **Yes** (node) | Only after row 7 (owned surface) and OD-4. Per crate: `cargo test --locked -p rtdb-types`, `-p rtdb-format`, `-p rtdb-query`, `-p rtdb-maintenance merge`; differential 5.2 "old against new coordinate" passes before the old field is removed |
| 12 | Retire superseded models: `lean/{History,Ceiling,ExactTemporalCut,SystemTime,Trace}.lean`, `multi/lean/Temporal*.lean`, `Recency.lean`, `tla/ExactTemporalCut.tla` (+ `run.py` cases l.3431–3452), Kani temporal harnesses | `verification/lean/**` (those files), **`verification/multi/lean/**`** (temporal files), `verification/tla/ExactTemporalCut.*`, `rust/crates/temporal/{src/proofs.rs,tests/proofs.rs}` | `verification/multi` is not Codex code but is shared with the Multi lane: notify | Traceability table (old theorem → new law) complete; `run.py` no longer names a retired file; `lake build RTDB` still green |

Ordering: steps 1–8 are independent of the Codex lane and of OD-T1/T3, and can land now. Step 9 waits for OD-T1. Step 10 waits for OD-8 and OD-11. Step 11 waits for row 7 and OD-4. Step 12 follows 2–8.

---

## 7. Owner decisions

**OD-T1. A later ERASE at an exact earlier cut refuses; it does not mask.**
This changes EST `position_visible`, the Verus law `exact_cut_excludes_a_later_position_and_applies_erasure`, and the owned exact-read behaviour.
- (a) Keep masking. A token below an erase answers "absent". That is a different answer from `Ref(q, Fold(H[..c]))`, so G4 and G5.4 fail silently.
- (b) Refuse with `rtdb/erased-under-view` when an entity the read touches has a retained erase beyond the cut, or a withheld winner (T-D1..D3).

**Recommend (b).** It is the only option under which every answer equals `Ref` (G4) and G5.4 "never substitutes" holds. Fresh views are unaffected (T-D3). **[Codex]** for the node callers.

**OD-T2. `FOR SYSTEM_TIME` upper bound gates resolution** (confirms TMP/EST behaviour and makes it normative).
- (a) Gate: events at or above the upper bound neither win nor set ceilings, so `_system_to` reports what a reader at that time saw (T-R5, T-R6).
- (b) Ceilings from the whole cut: `_system_to` reveals later supersessions.

**Recommend (a).** An `AS OF u` report is then reproducible bit for bit at any later cut (cap-as-cut), and winners are identical under both options (T-R5), so only the projection differs. State it in the SQL reference.

**OD-T3. Event coordinate is `(system_from, ordinal)`; delete `EventHeader.position`** (changes SR owner decision 1's "Owned publications use distinct history coordinates", the storage format and `EventPosition`).
- (a) Keep the separate position field.
- (b) Collapse under WF(H), after the owned surface is deleted (row 7) and OD-4 is adopted.

**Recommend (b).** T-H2 proves equivalence, and it deletes the `i128` precedence encoding, the T7 tie caveat and the archive rewrite. Hard cutover is allowed. **[Codex]** for `node/src/ordered_index`.

**OD-T4. Three time sources, one rule set** (clarifies G1.4).
- Automatic: `automatic_time(prev, observation)`.
- Supplied by SQL (`SYSTEM_TIME` option): must be `> prev`, else the batch aborts and takes the automatic time (T-S5).
- External source (CDC, external writer): the source time is a *candidate*, stepped past `prev` (`external_time`), with provenance kept (SR Coordinates "A corrected external hint retains its provenance").

**Recommend confirm**, and write G1.4 with these three cases. The alternative, aborting external sources on a tie, would stall a CDC pipeline whose upstream clock is coarser than RTDB's tick.

**OD-T5. One client error code for withheld history: `rtdb/erased-under-view`**, retiring `rtdb.temporal/erased-assertion`.
This changes a client-visible error.
**Recommend.** G11.2 names that code, and two codes for one observation complicate G13's "typed error" contract.

**OD-T6. Domain convention (TIME03):** addressable instants are `[Timestamp::MIN, Timestamp::MAX)`; `MAX` encodes +∞ and `AS OF MAX` is an invalid argument (`Interval::at` already fails there with `xtdb/time-overflow`).
**Recommend confirm and document.** Today it is an unstated consequence of `Interval::at`.

**OD-T7. Lean is the normative temporal reference.** The Python oracle, the `ExactTemporalCut` TLA model, the three other Lean references and the Kani harnesses retire (§3.4).
**Recommend.** One reference definition is what makes "every path equals `Ref`" a theorem rather than four agreeing tests.

**Correction to the converged list (not a decision; recorded for the owner): C1.**
00-guarantees OD-4's argument "`Ref` loses the 'superseded equal-time event' special case" holds only across batches. Within a batch, operations share `t_i`: precedence is by ordinal, and the superseded operation has a zero-length system interval (T-R4). FV TIME-1 acceptance ("Same-system-time operations produce the correct final point answer in either original operation order") and `lean/History.lean`'s final example depend on it.

---

## Appendix A. Hypotheses from the task, checked

| Hypothesis | Finding |
| --- | --- |
| A pure function from ordered events (put, delete, erase) and a basis (system cap, positional cut, valid selection) to the visible history | **Holds**, with the basis refined to `(cut, system interval, valid interval, clamp)` and a fourth representation image `Redacted` handled by disclosure (Verdict 1) |
| Laws TIME01–12 | TIME01–11 are T-R*, T-I*, T-F*. **TIME12** (time zone, precision, temporal defaults across frontends) is not a resolver property: it is the statement context of `Ref` (G4 `ctx`) and belongs to the values/frontend boundary. This boundary only consumes normalized `Interval`s (`Interval::at`, `Interval::between` in IST) |
| System-time assignment rules from SR Coordinates | SR Coordinates contradicts SR owner decisions and the code on ties (T9, OD-4). The code (STM) and `lean/SystemTime.lean` already implement the strict rule |
| Specialized paths equal the general resolver (TIME11) | Four specialized paths exist, not two: `PointSystemCoverage`, `AsOfResolver`, `visibility` rectangles, search rectangle merge. Only `AsOfResolver` has a differential test; none is proved (T-F3 closes it) |
| Lean reference resolver with theorems | Four Lean references in three packages or directories, plus Python. None defines range fragments with `_system_to`. `multi/lean/TemporalProjection.lean` comes closest (§3.4) |
| Verus on the Rust resolver, `rust/crates/temporal` | Exists for the step functions (CST, EST, IST), not for the folds or specializations (§4) |
| Workstream W4 | PRG W4 lists six open obligations. Obligation 1 becomes T-R6; obligations 2 and 3 become T-F1, T-F3 and the link; obligation 4 becomes T-R9, T-R12, T-R13 and T-D1; obligation 5 becomes the §5.1 trace; obligation 6 (funded clock schedules) leaves with rows 5 and 10 |

## Appendix B. Repository facts re-checked

1. EST `position_visible(original, through, erase)` returns `Some(true)` for any erase; `temporal_admission/laws.rs` asserts that a later erase applies at an exact cut. This is today's masking behaviour (OD-T1).
2. `tla/ExactTemporalCut.tla` `AppendWrite`: `sql >= history[Len(history)].sql` (ties allowed) and `sql <= at \/ Defect = "lead"` (no lead). Both contradict SR owner decisions 1–2 as they now stand and OD-4.
3. The "4,096 generated observations" in PRG W4 come from `run.py` `write_generated_temporal_trace`, a Python oracle. The committed `temporal.tsv` has 13 observations, which `run.py` checks against the literal "13 trace observations match".
4. `lean/History.lean` and `lean/Trace.lean` take system time to be the commit number, so they cannot distinguish cap from cut.
5. `HistoryResolver::new` (Legacy, unbudgeted) is reachable in production through `resolve_ordered` → `visibility` → `search/src/file/write.rs` l.258.
6. A supplied time that fails `advances` aborts the batch, and the batch takes `smooth(log_time)` (`tx/src/resolver.rs` l.405–453, l.507). `lean/SystemTime.lean` `chosen` models the same fallback.
7. Interactive transactions fix `system_time` at open (`resolver/interactive.rs` l.21–25), and commit refuses any advanced basis (`validate_basis`, `rtdb/serialization-failure`, SQLSTATE 40001).
8. `merge.rs` `resolve_same_time` resets the ceiling whenever `system_from` changes and keeps every position-bearing, ordinal-bearing or `Redacted` event unresolved. Under OD-T3 this simplifies to "same `system_from` ⇒ same batch".
9. Kani harnesses exist in `temporal`, `columnar`, `trie` and `types`. No runner invokes them.
10. `verification/run.py` requires every tool on each run (l.4944–4957), so per-area gates need the `--only` flag of step 5.
