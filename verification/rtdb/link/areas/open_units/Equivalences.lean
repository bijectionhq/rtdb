import RTDB.Link.Generated
import RTDB.Erase.ClosedUnits

/-! `typed/src/erase/open_units.rs` `barred`, by which `open_units` judges each unit of a write, is Lean
`RTDB.Erase.ClosedUnits.barred`, by which `admitted` judges each unit of a record. -/

namespace RTDB.Link.open_units

theorem link_barred (closing closed : Bool) :
    barred closing closed ↔ RTDB.Erase.ClosedUnits.barred closing closed = true := by
  cases closing <;> cases closed <;> simp [barred, RTDB.Erase.ClosedUnits.barred]

#print axioms link_barred

end RTDB.Link.open_units
