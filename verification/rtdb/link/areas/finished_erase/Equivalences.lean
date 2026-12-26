import RTDB.Link.Generated
import RTDB.Erase.Ledger

namespace RTDB.Link.finished_erase

open RTDB.Erase.Ledger

/-- The boundary returned by `through` is the maximum prefix in `maximal_settled_prefix`. -/
theorem link_settled_prefix_spec (asked first settled : Nat) :
    settled_prefix_spec asked first settled ↔ settledPrefix asked first settled := by
  unfold settled_prefix_spec settledPrefix
  rw [Nat.min_def]
  split <;> split <;> omega

theorem link_may_have_punctured_spec (marked : Bool) (swept : Nat) (unfinished : Bool) :
    may_have_punctured_spec marked swept unfinished ↔ punctureTrace marked swept unfinished = true := by
  cases swept <;> cases marked <;> cases unfinished <;>
    simp [may_have_punctured_spec, punctureTrace]

def remaining : PunctureDebt → PunctureLeft
  | .clear => .Nothing
  | .record => .Record
  | .markerAndRecord => .MarkerAndRecord

theorem link_puncture_left_spec (marked : Bool) (swept : Nat) (unfinished carried : Bool) :
    puncture_left_spec marked swept unfinished carried =
      remaining (punctureDebt marked swept unfinished carried) := by
  cases swept <;> cases marked <;> cases unfinished <;> cases carried <;>
    simp [puncture_left_spec, link_may_have_punctured_spec, punctureDebt, punctureTrace, remaining]

#print axioms link_settled_prefix_spec
#print axioms link_may_have_punctured_spec
#print axioms link_puncture_left_spec

end RTDB.Link.finished_erase
