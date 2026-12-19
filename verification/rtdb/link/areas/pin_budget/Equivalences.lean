import RTDB.Link.Generated
import Logkeeper.Budget

namespace RTDB.Link.pin_budget

open Logkeeper.Budget

/-- The register's admission (`rtdb_history::pin_budget::slot_admits`) is the catalog's one-class
admission `(Budget.slots limit).admit held 1`, read through the law `slots_admit_one`. -/
theorem link_slot_admits_spec (held limit : Nat) :
    slot_admits_spec held limit ↔ (slots limit).admit held 1 = true := by
  rw [slots_admit_one]
  unfold slot_admits_spec
  constructor <;> intro h <;> omega

/-- A class of the pin register (R45 `PinRegisterBudget`), deciding by the Rust rule on its own
`charged` count against its own limit, admits exactly what the class partition admits beside a
register whose every class fits (`Budget.classes_admit_one`): no other class is read. -/
theorem class_admits_is_classes {C : Type} [DecidableEq C] {all : List C} {limit held : C → Nat}
    (fits : (classes all limit).fits held = true) {c : C} (hc : c ∈ all) :
    slot_admits_spec (held c) (limit c) ↔ (classes all limit).admit held (slotOf c) = true := by
  rw [classes_admit_one fits hc, link_slot_admits_spec, slots_admit_one]

end RTDB.Link.pin_budget
