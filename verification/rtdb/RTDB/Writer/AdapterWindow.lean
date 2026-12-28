import Std

set_option autoImplicit false
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false

/-!
E-window-submit: an adapter `Submit`'s `HistoryWindow` is judged on its assigned history time (Pass E, ruling E:243).

The window law is universal: an adapter submission commits only at an assigned time `t` inside its window, so
`t ≥ not_before`; a time outside it is a terminal `Outside(Early | Late)` refusal that is appended and receipted at
`t`, never an unrecorded answer.

Production correspondence (`shells/adapter-window.json`):
- `rust/crates/typed-model/src/submit.rs`: `HistoryWindow::judge` and `HistoryWindow::between` delegate to
  `judge_window` and `valid_between` in `rust/crates/typed-model/src/submit/window_step.rs`.
  The bounded window requires `not_before < before`.
- `rust/crates/typed-engine/src/judge.rs`: `SubmitJudge::judge_at` (`resolve`): the receipt lookup, then the assigned time,
  then the window judged on that time; outside it the batch is `Append` with `Refused(OutsideWindow(side))` at the
  assigned time, inside it the selected writes are `Append`ed at that time or the submission is `Validated`.
- `rust/crates/tx/src/transact/adapter_resolve.rs`: `resolve_adapter`: an appended batch is recorded at
  `batch.time()` with its receipt, and a refused one with no writes.

A retained receipt answers before the window (`Replay`, `KeyConflict`); that half is `RTDB.Writer.Window`'s ledger
law and is not repeated here. The model starts at an unseen key.
-/

namespace RTDB.Writer.AdapterWindow

inductive Side where
  | early
  | late
  deriving DecidableEq

/-- `HistoryWindow`. -/
inductive Window where
  | notBefore (bound : Int)
  | before (bound : Int)
  | between (notBefore before : Int)
  deriving DecidableEq

def Window.lower : Window → Option Int
  | .notBefore bound => some bound
  | .before _ => none
  | .between lo _ => some lo

def Window.upper : Window → Option Int
  | .notBefore _ => none
  | .before bound => some bound
  | .between _ hi => some hi

/-- `HistoryWindow::judge`: `none` is inside. -/
def judge : Window → Int → Option Side
  | .notBefore bound, t => if t < bound then some .early else none
  | .before bound, t => if bound ≤ t then some .late else none
  | .between lo hi, t => if t < lo then some .early else if hi ≤ t then some .late else none

def outside (within : Option Window) (t : Int) : Option Side :=
  match within with
  | none => none
  | some window => judge window t

/-- A `PreparedBatch`: its assigned time and, as `judge` answers it, the side it is refused on: `none` appends its
writes (`BatchOutcome::Writes`), `some side` is `Refused(OutsideWindow(side))`. -/
structure Batch where
  time : Int
  refused : Option Side
  deriving DecidableEq

inductive Resolution where
  | append (batch : Batch)
  | validated
  | unrecorded (side : Side)
  deriving DecidableEq

structure Guards where
  /-- The window is judged on the assigned time, not the observed one. -/
  assigned : Bool
  /-- An outside time is appended as a refused batch. -/
  receipted : Bool

def Guards.code : Guards := ⟨true, true⟩

def judgedTime (g : Guards) (assigned observed : Int) : Int := if g.assigned then assigned else observed

theorem judgedTime_code (assigned observed : Int) : judgedTime Guards.code assigned observed = assigned := rfl

/-- `SubmitJudge::judge_at` for an unseen key, with `assigned` the time `assign_time` returned. -/
def resolve (g : Guards) (within : Option Window) (assigned observed : Int) (hasWrites : Bool) : Resolution :=
  match outside within (judgedTime g assigned observed) with
  | some side => if g.receipted then .append ⟨assigned, some side⟩ else .unrecorded side
  | none => if hasWrites then .append ⟨assigned, none⟩ else .validated

theorem inside_bounds {within : Option Window} {t : Int} (inside : outside within t = none) :
    ∀ w, within = some w → (∀ low, w.lower = some low → low ≤ t) ∧ (∀ high, w.upper = some high → t < high) := by
  intro w found
  subst found
  have judged : judge w t = none := inside
  cases w with
  | notBefore bound =>
    have h : (if t < bound then some Side.early else none) = none := judged
    by_cases lt : t < bound
    · rw [ite_eq_left lt] at h
      cases h
    · refine ⟨fun low e => ?_, fun high e => ?_⟩
      · have same : bound = low := Option.some.inj e
        subst same
        exact Int.not_lt.mp lt
      · have absent : (none : Option Int) = some high := e
        cases absent
  | before bound =>
    have h : (if bound ≤ t then some Side.late else none) = none := judged
    by_cases le : bound ≤ t
    · rw [ite_eq_left le] at h
      cases h
    · refine ⟨fun low e => ?_, fun high e => ?_⟩
      · have absent : (none : Option Int) = some low := e
        cases absent
      · have same : bound = high := Option.some.inj e
        subst same
        exact Int.not_le.mp le
  | between lo hi =>
    have h : (if t < lo then some Side.early else if hi ≤ t then some Side.late else none) = none :=
      judged
    by_cases lt : t < lo
    · rw [ite_eq_left lt] at h
      cases h
    · rw [ite_eq_right lt] at h
      by_cases le : hi ≤ t
      · rw [ite_eq_left le] at h
        cases h
      · refine ⟨fun low e => ?_, fun high e => ?_⟩
        · have same : lo = low := Option.some.inj e
          subst same
          exact Int.not_lt.mp lt
        · have same : hi = high := Option.some.inj e
          subst same
          exact Int.not_le.mp le

/-- A committed submission is recorded at its assigned time, and that time lies inside its window: at or after
`not_before`, before `before`. -/
theorem a_committed_submission_is_inside_its_window {within : Option Window} {assigned observed : Int}
    {hasWrites : Bool} {batch : Batch}
    (resolved : resolve Guards.code within assigned observed hasWrites = .append batch)
    (committed : batch.refused = none) :
    batch.time = assigned ∧
      ∀ w, within = some w →
        (∀ low, w.lower = some low → low ≤ assigned) ∧ (∀ high, w.upper = some high → assigned < high) := by
  unfold resolve at resolved
  rw [judgedTime_code] at resolved
  cases inside : outside within assigned with
  | some side =>
    rw [inside] at resolved
    have appended : Resolution.append ⟨assigned, some side⟩ = .append batch := resolved
    cases appended
    have wrong : (some side : Option Side) = none := committed
    cases wrong
  | none =>
    rw [inside] at resolved
    cases hasWrites with
    | false =>
      have wrong : Resolution.validated = .append batch := resolved
      cases wrong
    | true =>
      have appended : Resolution.append ⟨assigned, none⟩ = .append batch := resolved
      cases appended
      exact ⟨rfl, inside_bounds inside⟩

/-- A time outside the window is a terminal refusal, appended and receipted at the assigned time. -/
theorem an_outside_time_is_a_receipted_refusal {within : Option Window} {assigned observed : Int}
    {hasWrites : Bool} {side : Side} (out : outside within assigned = some side) :
    resolve Guards.code within assigned observed hasWrites = .append ⟨assigned, some side⟩ := by
  unfold resolve
  rw [judgedTime_code, out]
  rfl

/-- `Outside(Early)` means the assigned time is below `not_before`. -/
theorem early_is_below_not_before (w : Window) (t : Int) (early : judge w t = some .early) :
    ∃ low, w.lower = some low ∧ t < low := by
  cases w with
  | notBefore bound =>
    have h : (if t < bound then some Side.early else none) = some Side.early := early
    by_cases lt : t < bound
    · exact ⟨bound, rfl, lt⟩
    · rw [ite_eq_right lt] at h
      cases h
  | before bound =>
    have h : (if bound ≤ t then some Side.late else none) = some Side.early := early
    by_cases le : bound ≤ t
    · rw [ite_eq_left le] at h
      cases h
    · rw [ite_eq_right le] at h
      cases h
  | between lo hi =>
    have h : (if t < lo then some Side.early else if hi ≤ t then some Side.late else none) =
        some Side.early := early
    by_cases lt : t < lo
    · exact ⟨lo, rfl, lt⟩
    · rw [ite_eq_right lt] at h
      by_cases le : hi ≤ t
      · rw [ite_eq_left le] at h
        cases h
      · rw [ite_eq_right le] at h
        cases h

/-- `Outside(Late)` means the assigned time is at or past `before`. -/
theorem late_is_at_or_past_before (w : Window) (t : Int) (late : judge w t = some .late) :
    ∃ high, w.upper = some high ∧ high ≤ t := by
  cases w with
  | notBefore bound =>
    have h : (if t < bound then some Side.early else none) = some Side.late := late
    by_cases lt : t < bound
    · rw [ite_eq_left lt] at h
      cases h
    · rw [ite_eq_right lt] at h
      cases h
  | before bound =>
    have h : (if bound ≤ t then some Side.late else none) = some Side.late := late
    by_cases le : bound ≤ t
    · exact ⟨bound, rfl, le⟩
    · rw [ite_eq_right le] at h
      cases h
  | between lo hi =>
    have h : (if t < lo then some Side.early else if hi ≤ t then some Side.late else none) =
        some Side.late := late
    by_cases lt : t < lo
    · rw [ite_eq_left lt] at h
      cases h
    · rw [ite_eq_right lt] at h
      by_cases le : hi ≤ t
      · exact ⟨hi, rfl, le⟩
      · rw [ite_eq_right le] at h
        cases h

/-! Negative controls: each drops one guard of `Guards.code` and breaks the law named beside it. -/

namespace Controls

/-- The window judged on the observed time (`a_committed_submission_is_inside_its_window`): an observation past
`not_before` commits a write assigned before it. -/
def judgeObserved : Guards := { Guards.code with assigned := false }

theorem judging_the_observed_time_commits_before_not_before :
    resolve judgeObserved (some (.notBefore 10)) 5 12 true = .append ⟨5, none⟩ ∧
      resolve Guards.code (some (.notBefore 10)) 5 12 true = .append ⟨5, some .early⟩ := by
  decide

/-- An outside time answered without a record (`an_outside_time_is_a_receipted_refusal`). -/
def unrecorded : Guards := { Guards.code with receipted := false }

theorem an_unrecorded_outside_time_is_not_receipted :
    resolve unrecorded (some (.before 10)) 12 12 true = .unrecorded .late ∧
      resolve Guards.code (some (.before 10)) 12 12 true = .append ⟨12, some .late⟩ := by
  decide

end Controls

end RTDB.Writer.AdapterWindow
