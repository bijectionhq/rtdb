import RTDB.Link.Generated
import RTDB.Core.Temporal.OrderedRead
import RTDB.Core.Temporal.Ceiling
import RTDB.Core.Temporal.EventAdmission
import RTDB.Repr.Temporal.Recency
import RTDB.Repr.Temporal.Coverage
import RTDB.Repr.Temporal.PointCell

namespace RTDB.Link.temporal

open RTDB.Core (Coord tMax)
open RTDB.Core.Temporal (systemWindowCap capSystem point)

abbrev EventAdmission := RTDB.Core.Temporal.EventAdmission.Admission

theorem link_genesis_admits (time : Int) (erase observed : Bool) (head : Int) :
    genesis_admits time erase observed head ↔
      RTDB.Core.Temporal.EventAdmission.admitGenesis time erase
        (if observed then some head else none) = .apply := by
  rw [RTDB.Core.Temporal.EventAdmission.genesis_applies_only_an_observed_erase]
  cases observed <;> cases erase <;> simp [genesis_admits]

theorem link_admits_event (time : Int) (erase : Bool) (cut seen cap : Int) (alreadyErased : Bool) :
    admits_event time erase cut seen cap alreadyErased ↔
      RTDB.Core.Temporal.EventAdmission.admitEvent ⟨cut, seen, cap⟩ time erase alreadyErased = .apply := by
  rw [RTDB.Core.Temporal.EventAdmission.admit_applies]
  cases erase <;> cases alreadyErased <;> simp [admits_event]

private def admissionCode : EventAdmission → Int
  | .skip => 0
  | .apply => 1

theorem link_admission (time : Int) (erase : Bool) (cut seen cap : Int) (masked : Bool) :
    admission time erase cut seen cap masked =
      admissionCode (RTDB.Core.Temporal.EventAdmission.admitEvent ⟨cut, seen, cap⟩ time erase masked) := by
  cases erase <;> cases masked <;>
    by_cases beyond : seen < time <;> by_cases future : cut < time <;> by_cases gated : cap ≤ time <;>
    simp [admission, admissionCode, RTDB.Core.Temporal.EventAdmission.admitEvent, beyond, future, gated]

theorem link_query_clock (observed cut : Int) :
    query_clock observed cut = RTDB.Core.Temporal.query_clock observed cut := by
  by_cases advances : cut ≤ observed
  · simp [query_clock, RTDB.Core.Temporal.query_clock, advances, Int.max_eq_left advances]
  · have capped := Int.le_of_lt (Int.not_le.mp advances)
    simp [query_clock, RTDB.Core.Temporal.query_clock, advances, Int.max_eq_right capped]

theorem link_recency_bound_step (previous validFrom validTo systemTo : Int) :
    recency_bound_step previous validFrom validTo systemTo =
      let best := RTDB.Repr.Recency.extendBound previous ⟨validFrom, validTo, systemTo⟩
      (best, decide (best ≥ validFrom)) := by
  by_cases validFirst : validTo < systemTo
  · by_cases preserves : validTo < previous <;>
      simp [recency_bound_step, RTDB.Repr.Recency.extendBound, validFirst, preserves,
        Int.min_eq_left (Int.le_of_lt validFirst), Int.max_eq_left, Int.max_eq_right, Int.le_of_lt, Int.not_lt.mp]
  · by_cases preserves : systemTo < previous <;>
      simp [recency_bound_step, RTDB.Repr.Recency.extendBound, validFirst, preserves,
        Int.min_eq_right (Int.not_lt.mp validFirst), Int.max_eq_left, Int.max_eq_right, Int.le_of_lt, Int.not_lt.mp]

theorem link_step (time previous : Int) (ordinal previousOrdinal : Nat) :
    step time ordinal previous previousOrdinal ↔ Coord.Lt ⟨time, ordinal⟩ ⟨previous, previousOrdinal⟩ :=
  Iff.rfl

open RTDB.Core.Temporal in
/-- CalculatorState::classify invokes the linked step only on the two
original u64 ordinals. The mathematical rank never crosses that ABI. -/
theorem positioned_classification {Key Value : Type} (current previous : Positioned Key Value) :
    (if current.time = previous.time ∧ current.tx ≠ previous.tx then current.tx < previous.tx
     else step current.time current.ordinal previous.time previous.ordinal) ↔
      current.event.earlier previous.event = true := by
  unfold Positioned.event
  rw [positioned_earlier_iff current.signed.1 previous.signed.1 current.width previous.width]
  simp only [link_step, Coord.Lt]
  by_cases sameTime : current.time = previous.time
  · by_cases sameTx : current.tx = previous.tx <;> simp [sameTime, sameTx]
  · simp [sameTime]


theorem link_window (cut lo hi : Int) (addressable : cut < tMax) :
    window cut lo hi = systemWindowCap cut lo hi := by
  have bounded : cut + 1 ≤ tMax := by omega
  by_cases nonempty : lo < hi <;> by_cases future : cut < lo
  · simp [window, systemWindowCap, capSystem, point, RTDB.Core.Span.nonempty,
      nonempty, future, Int.min_eq_right bounded]
  all_goals
    by_cases tight : cut + 1 < hi
    · simp [window, systemWindowCap, capSystem, point, RTDB.Core.Span.nonempty,
        nonempty, future, tight, Int.min_eq_right bounded, Int.min_eq_left (Int.le_of_lt tight)]
    · simp [window, systemWindowCap, capSystem, point, RTDB.Core.Span.nonempty,
        nonempty, future, tight, Int.min_eq_right bounded, Int.min_eq_right (Int.not_lt.mp tight)]

theorem link_window_start (cut lo hi : Int) (addressable : cut < tMax) :
    window_start cut lo hi = (capSystem cut ⟨lo, hi⟩).lo := by
  have lower (a b : Int) : (if a < b then a else b) = min a b := by
    by_cases earlier : a < b
    · rw [ite_eq_left earlier, Int.min_eq_left (Int.le_of_lt earlier)]
    · rw [ite_eq_right earlier, Int.min_eq_right (Int.not_lt.mp earlier)]
  unfold window_start
  rw [link_window cut lo hi addressable]
  by_cases nonempty : lo < hi <;> by_cases future : cut < lo <;>
    simp [systemWindowCap, capSystem, point, RTDB.Core.Span.nonempty, nonempty, future, lower]

open RTDB.Repr.Temporal (clipUncovered joinConnected)

theorem link_point_cell_clip (point cellLo cellHi spanLo spanHi : Int) :
    point_cell_clip point cellLo cellHi spanLo spanHi =
      let clipped := clipUncovered point ⟨cellLo, cellHi⟩ ⟨spanLo, spanHi⟩
      (clipped.lo, clipped.hi) := by
  by_cases left : spanHi ≤ point
  · by_cases larger : spanHi < cellLo
    · simp only [point_cell_clip, clipUncovered, ite_eq_left left, ite_eq_left larger,
        Int.max_eq_right (Int.le_of_lt larger)]
    · simp only [point_cell_clip, clipUncovered, ite_eq_left left, ite_eq_right larger,
        Int.max_eq_left (Int.not_lt.mp larger)]
  · by_cases smaller : cellHi < spanLo
    · simp only [point_cell_clip, clipUncovered, ite_eq_right left, ite_eq_left smaller,
        Int.min_eq_right (Int.le_of_lt smaller)]
    · simp only [point_cell_clip, clipUncovered, ite_eq_right left, ite_eq_right smaller,
        Int.min_eq_left (Int.not_lt.mp smaller)]

theorem link_join_coverage (leftLo leftHi rightLo rightHi : Int) :
    join_coverage leftLo leftHi rightLo rightHi =
      let joined := joinConnected ⟨leftLo, leftHi⟩ ⟨rightLo, rightHi⟩
      (joined.lo, joined.hi) := by
  have start : (if leftLo < rightLo then leftLo else rightLo) = min leftLo rightLo := by
    by_cases lower : leftLo < rightLo
    · rw [ite_eq_left lower, Int.min_eq_left (Int.le_of_lt lower)]
    · rw [ite_eq_right lower, Int.min_eq_right (Int.not_lt.mp lower)]
  have finish : (if rightHi < leftHi then leftHi else rightHi) = max leftHi rightHi := by
    by_cases upper : rightHi < leftHi
    · rw [ite_eq_left upper, Int.max_eq_left (Int.le_of_lt upper)]
    · rw [ite_eq_right upper, Int.max_eq_right (Int.not_lt.mp upper)]
  change ((if leftLo < rightLo then leftLo else rightLo),
    if rightHi < leftHi then leftHi else rightHi) = (min leftLo rightLo, max leftHi rightHi)
  rw [start, finish]

theorem link_overwrite_at (point lower upper previous assigned : Int) :
    overwrite_at point lower upper previous assigned =
      RTDB.Core.Temporal.overwrite (fun _ => previous) ⟨lower, upper⟩ assigned point := by
  by_cases inside : lower ≤ point ∧ point < upper <;>
    simp [overwrite_at, RTDB.Core.Temporal.overwrite, RTDB.Core.Span.mem, inside]

end RTDB.Link.temporal
