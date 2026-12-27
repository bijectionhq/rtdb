import RTDB.Link.Generated
import RTDB.Erase.Inflight

/-! When an erase may be acknowledged.
`domain/src/lapse/deadline.rs` states the complete reserve check.
`EraseInflight::require_acknowledged` supplies the recorded interval and the delivery margin. -/

namespace RTDB.Link.erase_acknowledgement

open RTDB.Erase

/-- A missed-erase search can open exactly when its inclusive endpoint is itself in range. -/
theorem link_leaves_room (previous : Option Int) (latest : Int) :
    leaves_room (previous.map fun first => decide (first ≥ latest)) ↔
      Inflight.inRange previous latest latest := by
  cases previous <;> simp [leaves_room, Inflight.inRange] <;> omega

/-- Rejecting crossed bounds can never skip a timestamp at which an erase could have been recorded. -/
theorem search_has_an_instant (previous : Option Int) (latest : Int) :
    leaves_room (previous.map fun first => decide (first ≥ latest)) ↔
      ∃ instant, Inflight.inRange previous latest instant := by
  rw [link_leaves_room]
  constructor
  · intro inside
    exact ⟨latest, inside⟩
  · rintro ⟨instant, above, bounded⟩
    refine ⟨?_, Int.le_refl latest⟩
    intro held same
    exact Int.lt_of_lt_of_le (above held same) bounded

/-- The code refuses a deadline past the timestamp range. Within it the code decides what the model decides. -/
theorem link_in_reserve (time upper : Int) (recorded margin : Nat) :
    in_reserve time recorded margin upper ↔
      time + (recorded : Int) ≤ Logkeeper.i64Max ∧
        Inflight.acknowledgeable ⟨time, recorded⟩ margin (some upper) := by
  have bound : (Inflight.Entry.mk time recorded).cutoff = Inflight.deadline time recorded := rfl
  have hmax : Logkeeper.i64Max = 9223372036854775807 := by decide
  rw [Inflight.acknowledgeable_iff, Inflight.acknowledgeBy, bound]
  constructor
  · intro held
    unfold in_reserve at held
    have fits : time + (recorded : Int) ≤ Logkeeper.i64Max := by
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

/-- A witness earlier than the start cannot rescue an interval shorter than the delivery margin. -/
theorem link_before_reserve_spec (time upper : Int) (recorded margin : Nat) :
    before_reserve_spec time recorded margin upper ↔
      margin ≤ recorded ∧ time + (recorded : Int) ≤ Logkeeper.i64Max ∧
        Inflight.acknowledgeable ⟨time, recorded⟩ margin (some upper) := by
  simp only [before_reserve_spec, link_in_reserve]

#print axioms link_before_reserve_spec
#print axioms link_leaves_room
#print axioms search_has_an_instant
#print axioms link_in_reserve

end RTDB.Link.erase_acknowledgement
