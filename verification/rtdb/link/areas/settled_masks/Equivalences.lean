import RTDB.Link.Generated
import RTDB.Erase.SettledMasks

namespace RTDB.Link.settled_masks

open RTDB.Erase

theorem link_is_left (through : Option Nat) (position : Nat) :
    is_left through position ↔ SettledMasks.omits through position := by
  cases through <;> simp [is_left, SettledMasks.omits]

theorem link_still_serves_spec (held now : Option Nat) :
    still_serves_spec held now ↔ SettledMasks.Reusable held now := by
  cases held with
  | none => simp [still_serves_spec, SettledMasks.Reusable, SettledMasks.omits]
  | some last =>
    rw [SettledMasks.some_reusable]
    cases now <;> simp [still_serves_spec, SettledMasks.omits]

theorem link_combined_bound_spec (prior suffix : Option Nat) :
    combined_bound_spec prior suffix = SettledMasks.combined prior suffix := by
  cases prior <;> cases suffix <;>
    simp [combined_bound_spec, SettledMasks.combined, Nat.max_def] <;> split <;> rfl

#print axioms link_is_left
#print axioms link_still_serves_spec
#print axioms link_combined_bound_spec

end RTDB.Link.settled_masks
