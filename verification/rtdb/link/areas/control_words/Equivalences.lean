import RTDB.Link.Generated
import RTDB.Cell.Membership

namespace RTDB.Link.control_words

open RTDB.Cell

/-- The roster supplies the exact registration comparison and the recorded deadline. -/
private def observed {Tag : Type} [DecidableEq Tag] (current : Option (Tag × Int))
    (expected : Option Tag) : Option HeldSeat :=
  current.map fun (tag, expiresAt) => ⟨decide (some tag = expected), expiresAt⟩

theorem link_seat_admitted {Tag : Type} [DecidableEq Tag] (now : Int)
    (current : Option (Tag × Int)) (expected : Option Tag) :
    seat_admitted (observed current expected) expected.isSome now ↔
      Membership.controlRegistrationApplies now current expected = true := by
  cases current with
  | none =>
    cases expected <;> simp [seat_admitted, observed, Membership.controlRegistrationApplies, Membership.casApplies]
  | some pair =>
    rcases pair with ⟨tag, expiry⟩
    cases expected <;> simp [seat_admitted, observed, Membership.controlRegistrationApplies, Membership.casApplies]

theorem link_stays (expiry now : Int) :
    stays expiry now ↔ Membership.liveMatch (fun _ : Int => true) id now expiry = true := by
  simp [stays, Membership.liveMatch]

theorem link_lease_held (expires : Option Int) (now : Int) :
    lease_held expires now ↔ expires.any (Membership.liveMatch (fun _ : Int => true) id now) = true := by
  cases expires <;> simp [lease_held, Membership.liveMatch, Option.any]

#print axioms link_seat_admitted
#print axioms link_stays
#print axioms link_lease_held

end RTDB.Link.control_words
