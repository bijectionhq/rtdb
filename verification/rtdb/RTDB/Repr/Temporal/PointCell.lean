import RTDB.Core.Temporal.Ceiling
import RTDB.Core.Temporal.Ref

namespace RTDB.Repr.Temporal

open RTDB.Core.Temporal
open RTDB.Core (Span tMax)

def clipUncovered (point : Int) (cell overwrite : Span) : Span :=
  if overwrite.hi ≤ point then ⟨max overwrite.hi cell.lo, cell.hi⟩
  else ⟨cell.lo, min overwrite.lo cell.hi⟩

theorem contains_target {point : Int} {cell span : Span}
    (contains : cell.mem point) (miss : ¬ span.mem point) :
    (clipUncovered point cell span).mem point := by
  by_cases left : span.hi ≤ point
  · rw [clipUncovered, ite_eq_left left]
    exact ⟨Int.max_le.mpr ⟨left, contains.1⟩, contains.2⟩
  · rw [clipUncovered, ite_eq_right left]
    have right : point < span.lo := Int.not_le.mp (fun lower => miss ⟨lower, Int.not_le.mp left⟩)
    exact ⟨contains.1, Int.lt_min.mpr ⟨right, contains.2⟩⟩

theorem clips_to_uncovered_side {point candidate : Int} {cell span : Span}
    (retained : (clipUncovered point cell span).mem candidate) :
    cell.mem candidate ∧ ¬ span.mem candidate := by
  by_cases left : span.hi ≤ point
  · rw [clipUncovered, ite_eq_left left] at retained
    have starts := Int.max_le.mp retained.1
    exact ⟨⟨starts.2, retained.2⟩, fun overlaps => Int.not_lt.mpr starts.1 overlaps.2⟩
  · rw [clipUncovered, ite_eq_right left] at retained
    have ends := Int.lt_min.mp retained.2
    exact ⟨⟨retained.1, ends.2⟩, fun overlaps => Int.not_le.mpr ends.1 overlaps.1⟩

theorem point_cell_simulates_ceiling {point candidate : Int} {cell span : Span}
    (ceiling : Ceiling) (time : Int)
    (openCell : ∀ t, cell.mem t → ceiling t = tMax)
    (retained : (clipUncovered point cell span).mem candidate) :
    overwrite ceiling span time candidate = tMax := by
  obtain ⟨original, outside⟩ := clips_to_uncovered_side retained
  rw [overwrite_disjoint outside, openCell _ original]

theorem first_eligible_cover_is_point_winner [DecidableEq Key] [Ord Key]
    (events : List (Event Key Value)) (basis : Basis) (iid : Key) (system valid : Int)
    (ordered : (liveEvents events basis).Pairwise (fun left right => newestFirst left right = true)) :
    winner events basis iid system valid = (liveEvents events basis).find? (fun event =>
      event.iid == iid && event.time ≤ system && event.covers valid) := by
  let eligible (event : Event Key Value) := event.iid == iid && event.time ≤ system && event.covers valid
  change (((liveEvents events basis).filter eligible).mergeSort newestFirst).head? = _
  rw [List.mergeSort_of_pairwise (ordered.filter eligible), List.head?_filter]

end RTDB.Repr.Temporal
