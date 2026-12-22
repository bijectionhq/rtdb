import RTDB.Link.Generated
import RTDB.Repr.Account
import RTDB.Repr.Exec.MergeStream
import RTDB.Repr.Merge

namespace RTDB.Link.compaction_step

theorem link_earlier (oldTime : Int) (oldOrdinal : Nat) (newTime : Int) (newOrdinal : Nat) :
    earlier oldTime oldOrdinal newTime newOrdinal ↔
      (RTDB.Repr.Prec.mk oldTime oldOrdinal).before ⟨newTime, newOrdinal⟩ := by
  rfl

theorem link_below_erase_position (position bound : Nat) :
    below_erase_position position bound ↔ RTDB.Repr.Exec.MergeStream.belowErasePosition position bound := by
  rfl

theorem link_cell_closed_by_horizon (lower upper systemTo horizon : Int) :
    cell_closed_by_horizon lower upper systemTo horizon ↔
      RTDB.Repr.Merge.closedByHorizon horizon ⟨⟨lower, upper⟩, systemTo⟩ := by
  rfl

theorem link_marker_may_elide (position bound : Nat) :
    marker_may_elide position bound ↔ RTDB.Repr.Merge.markerWithinFloor position bound := by
  rfl

theorem link_visible_cell (lower upper start finish : Int) : visible_cell lower upper start finish ↔
    RTDB.Repr.Merge.canReadCell (some start) ⟨⟨lower, upper⟩, finish⟩ := by
  rfl

theorem link_precedes (leftIid : Nat) (leftSystem : Int) (leftOrdinal : Nat) (leftValid : Int)
    (rightIid : Nat) (rightSystem : Int) (rightOrdinal : Nat) (rightValid : Int) :
    precedes leftIid leftSystem leftOrdinal leftValid rightIid rightSystem rightOrdinal rightValid ↔
      RTDB.Repr.keyFieldsBefore leftIid ⟨leftSystem, leftOrdinal⟩ leftValid
        rightIid ⟨rightSystem, rightOrdinal⟩ rightValid := by
  simp only [precedes, RTDB.Repr.keyFieldsBefore, RTDB.Repr.Prec.before, RTDB.Repr.Prec.mk.injEq,
    eq_comm (a := rightSystem), and_or_left, and_assoc, or_assoc] <;> rfl

/-- `account::balanced`, the count `Accounted::settle` checks, is `Account.balanced`. -/
theorem link_balanced (read split kept capped unowned overwritten expired masked marked superseded : Int) :
    balanced read split kept capped unowned overwritten expired masked marked superseded ↔
      RTDB.Repr.Account.balanced read split kept capped unowned overwritten expired masked marked superseded := by
  rfl

#print axioms link_earlier
#print axioms link_balanced
#print axioms link_below_erase_position
#print axioms link_cell_closed_by_horizon
#print axioms link_marker_may_elide
#print axioms link_visible_cell
#print axioms link_precedes

end RTDB.Link.compaction_step
