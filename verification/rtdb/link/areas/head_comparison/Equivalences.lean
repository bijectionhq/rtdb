import RTDB.Link.Generated
import RTDB.Recovery.Image

namespace RTDB.Link.head_comparison

open RTDB.Recovery.Image

def report : Told → Option Bool
  | .Nothing => none
  | .Holds => some true
  | .Family => some false

theorem link_told_as_spec (cut same holds : Bool) :
    report (told_as_spec cut same holds) = sectionDifference cut same holds := by
  cases cut <;> cases same <;> cases holds <;> rfl

theorem link_window_moved (own other : Nat) :
    window_moved own other ↔ windowChanged own other := by
  unfold window_moved windowChanged
  omega

theorem unequal_windows_expand_in_both_directions (own other : Nat) (same : Bool)
    (faithful : same = true → own = other) (changed : window_moved own other) :
    report (told_as_spec false same true) = some true ∧ window_moved other own := by
  rw [link_told_as_spec, link_window_moved]
  exact changed_window_reported own other same faithful ((link_window_moved own other).mp changed)

#print axioms link_told_as_spec
#print axioms link_window_moved
#print axioms unequal_windows_expand_in_both_directions

end RTDB.Link.head_comparison
