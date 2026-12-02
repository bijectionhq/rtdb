import RTDB.Link.Generated
import RTDB.Core.Temporal.Fold

namespace RTDB.Link.temporal

open RTDB.Core (Coord tMax)
open RTDB.Core.Temporal (admissionRefuses admit_refuses systemWindowCap capSystem point)
open RTDB.Core.Temporal (Basis Event Window answer erased_iff)

theorem link_admit (time : Int) (erase : Bool) (cut seen cap : Int) (alreadyErased : Bool) :
    admit time erase cut seen ↔ admissionRefuses time erase cut seen cap alreadyErased := by
  rw [admissionRefuses, admit_refuses]
  simp only [admit, and_assoc]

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

end RTDB.Link.temporal
