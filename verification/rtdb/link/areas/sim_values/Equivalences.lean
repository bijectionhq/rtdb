import RTDB.Link.Generated
import RTDB.Serve.SimValues

namespace RTDB.Link.sim_values

open RTDB.Serve.SimValues

theorem link_valid_chance (value : Nat) : valid_chance value ↔ admissible value := by
  unfold valid_chance admissible
  omega

theorem link_delay_micros (micros : Nat) : delay_micros micros = delay micros := by
  unfold delay_micros delay
  split
  · rw [clipUnsigned_nat _ _ (by omega)]
    omega
  · omega

theorem link_activity_delta (current earlier : Nat) (bound : current < 2 ^ 64) :
    activity_delta current earlier = delta current earlier := by
  unfold activity_delta delta
  split
  · rw [← Int.ofNat_sub (by omega), clipUnsigned_nat _ _ (by omega)]
  · omega

theorem link_end_mismatch (common left right : Nat) :
    end_mismatch common left right = endMismatch common left right := by
  unfold end_mismatch endMismatch
  split <;> split <;> first | rfl | omega

end RTDB.Link.sim_values
