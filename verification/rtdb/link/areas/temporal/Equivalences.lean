import RTDB.Link.Generated
import RTDB.Core.Temporal.Fold

namespace RTDB.Link.temporal

open RTDB.Core (Coord tMax)
open RTDB.Core.Temporal (admissionRefuses admit_refuses systemWindowCap capSystem point)

theorem link_admit (time : Int) (erase : Bool) (cut seen cap : Int) (alreadyErased : Bool) :
    admit time erase cut seen ↔ admissionRefuses time erase cut seen cap alreadyErased := by
  rw [admissionRefuses, admit_refuses]
  simp only [admit, and_assoc]

theorem link_step (time previous : Int) (ordinal previousOrdinal : Nat) :
    step time ordinal previous previousOrdinal ↔ Coord.Lt ⟨time, ordinal⟩ ⟨previous, previousOrdinal⟩ :=
  Iff.rfl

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
