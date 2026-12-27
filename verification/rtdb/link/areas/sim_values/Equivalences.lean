import RTDB.Link.Generated
import RTDB.Serve.SimValues

namespace RTDB.Link.sim_values

open RTDB.Serve.SimValues

theorem link_valid_chance (value : Nat) : valid_chance value ↔ admissible value := by
  unfold valid_chance admissible
  omega

theorem link_end_mismatch (common left right : Nat) :
    end_mismatch common left right = endMismatch common left right := by
  unfold end_mismatch endMismatch
  split <;> split <;> first | rfl | omega

end RTDB.Link.sim_values
