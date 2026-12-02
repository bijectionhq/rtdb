import RTDB.Link.Generated
import RTDB.Core.Temporal.Ceiling
import RTDB.Core.Temporal.Fold
import RTDB.Repr.Temporal.Recency
import RTDB.Repr.Temporal.Coverage
import RTDB.Repr.Temporal.PointCell

namespace RTDB.Link.temporal

open RTDB.Core (Coord tMax)
open RTDB.Core.Temporal (admissionRefuses admit_refuses systemWindowCap capSystem point)
open RTDB.Core.Temporal (Basis Event Window answer erased_iff)

theorem link_admit (time : Int) (erase : Bool) (cut seen cap : Int) (alreadyErased : Bool) :
    admit time erase cut seen ↔ admissionRefuses time erase cut seen cap alreadyErased := by
  rw [admissionRefuses, admit_refuses]
  simp only [admit, and_assoc]

private def admissionCode : RTDB.Core.Temporal.Admission → Int
  | .skip => 0
  | .apply => 1
  | .refuse => 2

theorem link_admission (time : Int) (erase : Bool) (cut seen cap : Int) (masked : Bool) :
    admission time erase cut seen cap masked =
      admissionCode (RTDB.Core.Temporal.admit ⟨cut, seen, cap⟩ time erase masked) := by
  cases erase <;> cases masked <;>
    by_cases beyond : seen < time <;> by_cases future : cut < time <;> by_cases gated : cap ≤ time <;>
    simp [admission, admissionCode, RTDB.Core.Temporal.admit, beyond, future, gated]

theorem link_query_clock (observed explicit : Int) (hasExplicit : Bool) (cut : Int) :
    query_clock observed explicit hasExplicit cut =
      RTDB.Core.Temporal.query_clock observed (if hasExplicit then some explicit else none) cut := by
  cases hasExplicit
  · by_cases advances : cut ≤ observed
    · simp [query_clock, RTDB.Core.Temporal.query_clock, advances, Int.max_eq_left advances]
    · have capped := Int.le_of_lt (Int.not_le.mp advances)
      simp [query_clock, RTDB.Core.Temporal.query_clock, advances, Int.max_eq_right capped]
  · by_cases advances : cut ≤ explicit
    · simp [query_clock, RTDB.Core.Temporal.query_clock, advances, Int.max_eq_left advances]
    · have capped := Int.le_of_lt (Int.not_le.mp advances)
      simp [query_clock, RTDB.Core.Temporal.query_clock, advances, Int.max_eq_right capped]

theorem link_recency_bound_step (previous validFrom validTo systemTo : Int) :
    recency_bound_step previous validFrom validTo systemTo =
      let best := RTDB.Repr.Temporal.extendBound previous ⟨validFrom, validTo, systemTo⟩
      (best, decide (best ≥ validFrom)) := by
  by_cases validFirst : validTo < systemTo
  · by_cases preserves : validTo < previous <;>
      simp [recency_bound_step, RTDB.Repr.Temporal.extendBound, validFirst, preserves,
        Int.min_eq_left (Int.le_of_lt validFirst), Int.max_eq_left, Int.max_eq_right, Int.le_of_lt, Int.not_lt.mp]
  · by_cases preserves : systemTo < previous <;>
      simp [recency_bound_step, RTDB.Repr.Temporal.extendBound, validFirst, preserves,
        Int.min_eq_right (Int.not_lt.mp validFirst), Int.max_eq_left, Int.max_eq_right, Int.le_of_lt, Int.not_lt.mp]

theorem link_step (time previous : Int) (ordinal previousOrdinal : Nat) :
    step time ordinal previous previousOrdinal ↔ Coord.Lt ⟨time, ordinal⟩ ⟨previous, previousOrdinal⟩ :=
  Iff.rfl

theorem link_answer [Ord Key] [DecidableEq Key] (events : List (Event Key Value))
    (basis : Basis) (meets : Key → Bool) (queryWindow : Window) :
    (∃ event ∈ events, meets event.iid = true ∧
      admit event.time event.op.isErase basis.cut basis.seen) ↔
      answer events basis meets queryWindow = .error .erasedUnderView := by
  have refuses (event : Event Key Value) : admit event.time event.op.isErase basis.cut basis.seen ↔
      event.op.isErase = true ∧ basis.cut < event.time ∧ event.time ≤ basis.seen := by
    rw [link_admit _ _ _ _ basis.cap false, admissionRefuses, admit_refuses]
  have equivalent : (∃ event ∈ events, meets event.iid = true ∧
      admit event.time event.op.isErase basis.cut basis.seen) ↔ RTDB.Core.Temporal.Erased events basis meets := by
    simp only [refuses, RTDB.Core.Temporal.Erased]
    constructor
    · rintro ⟨event, member, domain, erase, afterCut, untilSeen⟩
      exact ⟨event, member, erase, afterCut, untilSeen, domain⟩
    · rintro ⟨event, member, erase, afterCut, untilSeen, domain⟩
      exact ⟨event, member, domain, erase, afterCut, untilSeen⟩
  rw [equivalent, erased_iff]
  simp [answer]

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
