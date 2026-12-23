import RTDB.Link.Generated
import RTDB.Erase.FamilyHead

/-! `keys/src/family_head/retired_floor.rs` `past` and `risen`, the contracts of `expired` and `raised` in Verus area
`retired_floor`, are Lean `RTDB.Erase.FamilyHead.Expired` and `retire`. A family that has retired nothing has no floor in Rust,
and the floor zero in Lean. -/

namespace RTDB.Link.retired_floor

open RTDB.Erase.FamilyHead

def clockOf (lower : Nat) (floor : Option Nat) : BindingClock := ⟨lower, floor.getD 0⟩

theorem link_past (lower expiry : Nat) (floor : Option Nat) :
    past (lower : Int) (floor.map fun time => (time : Int)) (expiry : Int) ↔ Expired (clockOf lower floor) expiry := by
  cases floor with
  | none =>
    simp only [past, Expired, clockOf, Option.map_none, Option.getD_none]
    omega
  | some time =>
    simp only [past, Expired, clockOf, Option.map_some, Option.getD_some]
    omega

theorem link_risen (lower : Nat) (floor : Option Nat) :
    risen (floor.map fun time => (time : Int)) (lower : Int) = ((retire (clockOf lower floor)).retiredThrough : Int) := by
  cases floor with
  | none =>
    simp only [risen, retire, clockOf, Option.map_none, Option.getD_none]
    split <;> omega
  | some time =>
    simp only [risen, retire, clockOf, Option.map_some, Option.getD_some]
    (repeat' split) <;> omega

#print axioms link_past
#print axioms link_risen

end RTDB.Link.retired_floor
