import RTDB.Link.Generated
import RTDB.Writer.BasisHeld

namespace RTDB.Link.basis_held

open RTDB.Writer

theorem link_is_before_spec (basis : Nat) (frontier : Option Nat) :
    is_before_spec basis frontier ↔ BasisHeld.below basis frontier := by
  cases frontier <;> simp [is_before_spec, BasisHeld.below]

theorem link_retired_floor_spec (basis : Nat) (raised retired : Option Nat) (head : Nat) :
    retired_floor_spec basis raised retired head = BasisHeld.retry basis raised retired head := by
  simp [retired_floor_spec, link_is_before_spec, BasisHeld.below, BasisHeld.retry]

theorem link_is_held_spec (basis latest : Nat) (raised retired : Option Nat) :
    is_held_spec basis latest raised retired ↔ BasisHeld.held basis latest raised retired := by
  simp [is_held_spec, link_is_before_spec, BasisHeld.below, BasisHeld.held] <;> omega

#print axioms link_is_before_spec
#print axioms link_retired_floor_spec
#print axioms link_is_held_spec

end RTDB.Link.basis_held
