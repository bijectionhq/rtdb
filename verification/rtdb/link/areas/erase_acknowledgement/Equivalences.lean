import RTDB.Link.Generated
import RTDB.Erase.Inflight

/-! When an erase may be acknowledged. `value/src/lapse/deadline.rs` states `before_reserve` over `in_reserve`, and
`EraseInflight::require_acknowledged` asks it with the bound that the erase recorded and the delivery margin. -/

namespace RTDB.Link.erase_acknowledgement

open RTDB.Erase

/-- The code refuses a deadline past the timestamp range. Within it the code decides what the model decides. -/
theorem link_in_reserve (time upper : Int) (recorded margin : Nat) :
    in_reserve time recorded margin upper ↔
      time + (recorded : Int) ≤ Logkeeper.DurableTime.i64Max ∧
        Inflight.acknowledgeable ⟨time, recorded⟩ margin (some upper) := by
  have bound : (Inflight.Entry.mk time recorded).cutoff = Inflight.deadline time recorded := rfl
  rw [Inflight.acknowledgeable_iff, Inflight.acknowledgeBy, bound]
  constructor
  · intro held
    unfold in_reserve at held
    have fits : time + (recorded : Int) ≤ Logkeeper.DurableTime.i64Max := by
      unfold Logkeeper.DurableTime.i64Max
      omega
    refine ⟨fits, ?_⟩
    rw [Inflight.deadline_of_fit fits]
    omega
  · rintro ⟨fits, before⟩
    rw [Inflight.deadline_of_fit fits] at before
    unfold Logkeeper.DurableTime.i64Max at fits
    unfold in_reserve
    omega

#print axioms link_in_reserve

end RTDB.Link.erase_acknowledgement
