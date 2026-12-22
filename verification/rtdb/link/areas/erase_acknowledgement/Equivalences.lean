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
  have hmax : Logkeeper.DurableTime.i64Max = 9223372036854775807 := by decide
  rw [Inflight.acknowledgeable_iff, Inflight.acknowledgeBy, bound]
  constructor
  · intro held
    unfold in_reserve at held
    have fits : time + (recorded : Int) ≤ Logkeeper.DurableTime.i64Max := by
      rw [hmax]
      exact held.1
    refine ⟨fits, ?_⟩
    rw [Inflight.deadline_of_fit fits]
    exact held.2
  · rintro ⟨fits, before⟩
    rw [Inflight.deadline_of_fit fits] at before
    rw [hmax] at fits
    unfold in_reserve
    exact ⟨fits, before⟩

#print axioms link_in_reserve

end RTDB.Link.erase_acknowledgement
