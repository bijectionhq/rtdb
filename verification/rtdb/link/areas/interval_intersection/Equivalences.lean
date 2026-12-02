import RTDB.Link.Generated
import RTDB.Core.Temporal.Span

namespace RTDB.Link.interval_intersection

open RTDB.Core (Span)
open RTDB.Core.Temporal (Row Window)

private theorem overlap (left right : Span) :
    (left.inter right).nonempty = true ↔
      left.lo < left.hi ∧ right.lo < right.hi ∧ left.lo < right.hi ∧ right.lo < left.hi := by
  have normalized : max left.lo right.lo < max (max left.lo right.lo) (min left.hi right.hi) ↔
      max left.lo right.lo < min left.hi right.hi := by
    by_cases included : max left.lo right.lo ≤ min left.hi right.hi
    · rw [Int.max_eq_right included]
    · have outside := Int.le_of_not_le included
      simp [Int.max_eq_left outside, Int.not_lt.mpr outside]
  simp only [Span.inter, Span.nonempty, decide_eq_true_eq, normalized, Int.lt_min, Int.max_lt]
  constructor
  · rintro ⟨⟨ownLeft, fromRight⟩, ⟨fromLeft, ownRight⟩⟩
    exact ⟨ownLeft, ownRight, fromLeft, fromRight⟩
  · rintro ⟨ownLeft, ownRight, fromLeft, fromRight⟩
    exact ⟨⟨ownLeft, fromRight⟩, ⟨fromLeft, ownRight⟩⟩

theorem link_intersects (leftLo leftHi rightLo rightHi : Int) :
    intersects leftLo leftHi rightLo rightHi ↔
      (Span.inter ⟨leftLo, leftHi⟩ ⟨rightLo, rightHi⟩).nonempty = true := by
  simp [intersects, overlap, and_assoc]

theorem link_project (validLo validHi systemLo systemHi queryVlo queryVhi querySlo queryShi : Int)
    (clamp : Bool) :
    project validLo validHi systemLo systemHi queryVlo queryVhi querySlo queryShi clamp =
      (RTDB.Core.Temporal.project ⟨⟨queryVlo, queryVhi⟩, ⟨querySlo, queryShi⟩, clamp⟩
        (⟨(), ⟨systemLo, 0⟩, (), ⟨validLo, validHi⟩, ⟨systemLo, systemHi⟩⟩ : Row Unit Unit)).map
        (fun row => (row.valid.lo, row.valid.hi)) := by
  rw [project, link_intersects, link_intersects]
  simp only [RTDB.Core.Temporal.project, Bool.and_eq_true]
  split
  next included =>
    cases clamp
    · rfl
    · obtain ⟨validOverlap, _⟩ := included
      have inside := overlap _ _ |>.mp validOverlap
      have nonempty : max validLo queryVlo < min validHi queryVhi := by
        rw [Int.lt_min, Int.max_lt, Int.max_lt]
        exact ⟨⟨inside.1, inside.2.2.2⟩, ⟨inside.2.2.1, inside.2.1⟩⟩
      simp [Span.inter, Int.max_def, Int.min_def]
      split <;> split <;> simp_all <;> omega
  next excluded => rfl

end RTDB.Link.interval_intersection
