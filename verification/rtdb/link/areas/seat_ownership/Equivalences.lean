import RTDB.Link.Generated
import RTDB.System.Multi.SeatOwnership

/-! Seat ownership. `cell/src/lifecycle/tenure.rs` and `cell-membership/src/membership/absence_step.rs` decide which writer
a residency installs, keeps, parks or replaces. `RTDB.System.Multi.SeatOwnership` composes the same decisions with the
register's tenures. -/

namespace RTDB.Link.seat_ownership

open RTDB.System.Multi

theorem link_admits (sealed_at lowest : Nat) (pinned : Bool) :
    admits sealed_at lowest pinned <-> SeatOwnership.admits sealed_at lowest pinned = true := by
  cases pinned <;> simp [admits, SeatOwnership.admits]

theorem link_serves (occupied names : Bool) :
    serves occupied names <-> SeatOwnership.serves occupied names = true := by
  cases occupied <;> simp [serves, SeatOwnership.serves]

theorem link_continues (held opened : Nat) (recorded : Bool) :
    continues held opened recorded <-> SeatOwnership.continues held opened recorded = true := by
  cases recorded <;> simp [continues, SeatOwnership.continues]

theorem link_authorizes (decided current : Nat) (same : Bool) :
    authorizes decided current same <-> SeatOwnership.authorizes decided current same = true := by
  cases same <;> simp [authorizes, SeatOwnership.authorizes]

theorem link_succeeds (predecessor current : Nat) (names : Bool) :
    succeeds predecessor current names <-> SeatOwnership.succeeds predecessor current names = true := by
  cases names <;> simp [succeeds, SeatOwnership.succeeds]

theorem link_covers (subject version : Nat) (same_writer : Bool) :
    covers subject version same_writer <-> SeatOwnership.covers subject version same_writer = true := by
  cases same_writer <;> simp [covers, SeatOwnership.covers]

#print axioms link_admits
#print axioms link_serves
#print axioms link_continues
#print axioms link_authorizes
#print axioms link_succeeds
#print axioms link_covers

end RTDB.Link.seat_ownership
