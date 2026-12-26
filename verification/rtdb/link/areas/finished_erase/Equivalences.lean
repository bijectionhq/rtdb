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

#print axioms link_settled_prefix_spec

end RTDB.Link.finished_erase
