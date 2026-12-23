import RTDB.Link.Generated
import RTDB.Read.SectionHistory

/-! `maintenance/src/carry_step.rs` `carries_spec` and `keeps_entry_spec`, the contracts of `carries` and `keeps_entry` in
Verus area `section_carry`, are Lean `RTDB.Read.SectionHistory.carries` and `keepsEntry`. -/

namespace RTDB.Link.section_carry

open RTDB.Read.SectionHistory

theorem link_carries_spec (maintained masked closes occupancy : Bool) (generation : Nat) (droppedBelow : Option Nat) :
    carries_spec maintained masked closes occupancy generation droppedBelow ↔
      carries maintained masked closes occupancy generation droppedBelow = true := by
  cases maintained <;> cases masked <;> cases closes <;> cases occupancy <;> cases droppedBelow <;>
    simp [carries_spec, carries]

theorem link_keeps_entry_spec (erased closed : Bool) :
    keeps_entry_spec erased closed ↔ keepsEntry erased closed = true := by
  cases erased <;> cases closed <;> simp [keeps_entry_spec, keepsEntry]

#print axioms link_carries_spec
#print axioms link_keeps_entry_spec

end RTDB.Link.section_carry
