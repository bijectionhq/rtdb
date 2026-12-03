import RTDB.Link.Generated
import RTDB.Query.SearchVisibility

namespace RTDB.Link.search_visibility

open RTDB.Core.Temporal
open RTDB.Repr.Temporal (meets)

private theorem flat_merge_form (leftFrom leftTo leftSystemFrom leftSystemTo
    rightFrom rightTo rightSystemFrom rightSystemTo : Int) :
    RTDB.Query.SearchVisibility.merge leftFrom leftTo leftSystemFrom leftSystemTo
      rightFrom rightTo rightSystemFrom rightSystemTo =
      if leftTo = rightFrom ∧ leftSystemFrom = rightSystemFrom ∧ leftSystemTo = rightSystemTo then
        some (leftFrom, rightTo, leftSystemFrom, leftSystemTo)
      else none := by
  by_cases compatible : leftTo = rightFrom ∧ leftSystemFrom = rightSystemFrom ∧
      leftSystemTo = rightSystemTo <;>
    simp [RTDB.Query.SearchVisibility.merge, RTDB.Repr.Temporal.merge, compatible]

theorem link_merge_rule (leftFrom leftTo leftSystemFrom leftSystemTo
    rightFrom rightTo rightSystemFrom rightSystemTo : Int) :
    merge_rule leftFrom leftTo leftSystemFrom leftSystemTo rightFrom rightTo rightSystemFrom rightSystemTo =
      RTDB.Query.SearchVisibility.merge leftFrom leftTo leftSystemFrom leftSystemTo rightFrom rightTo rightSystemFrom rightSystemTo := by
  change _ = RTDB.Query.SearchVisibility.merge leftFrom leftTo leftSystemFrom leftSystemTo
    rightFrom rightTo rightSystemFrom rightSystemTo
  rw [flat_merge_form]
  unfold merge_rule
  have sameTest : ((leftTo = rightFrom ∧ leftSystemFrom = rightSystemFrom) ∧
      leftSystemTo = rightSystemTo) =
      (leftTo = rightFrom ∧ leftSystemFrom = rightSystemFrom ∧ leftSystemTo = rightSystemTo) :=
    propext and_assoc
  exact ite_cond_congr (x := some (leftFrom, rightTo, leftSystemFrom, leftSystemTo))
    (y := none) sameTest

theorem linked_merge_preserves_window_visibility (window : Window) (left right : Row Key Value)
    (lo hi systemFrom systemTo : Int)
    (leftOrdered : left.valid.lo ≤ left.valid.hi) (rightOrdered : right.valid.lo ≤ right.valid.hi)
    (result : merge_rule left.valid.lo left.valid.hi left.system.lo left.system.hi
      right.valid.lo right.valid.hi right.system.lo right.system.hi = some (lo, hi, systemFrom, systemTo)) :
    meets window { left with valid := ⟨lo, hi⟩, system := ⟨systemFrom, systemTo⟩ } =
      (meets window left || meets window right) := by
  rw [link_merge_rule] at result
  exact RTDB.Query.SearchVisibility.merge_result_preserves_window_visibility window left right
    lo hi systemFrom systemTo leftOrdered rightOrdered result

theorem link_can_shadow_rule (systemStart systemEnd eventTime : Int) (erase : Bool) :
    can_shadow_rule systemStart systemEnd eventTime erase ↔
      RTDB.Query.SearchVisibility.canShadow systemStart systemEnd eventTime erase := by
  rfl

#print axioms linked_merge_preserves_window_visibility

end RTDB.Link.search_visibility
