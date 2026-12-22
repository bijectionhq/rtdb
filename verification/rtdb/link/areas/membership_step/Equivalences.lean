import RTDB.Cell.Membership
import RTDB.Link.Generated

namespace RTDB.Link.membership_step

open RTDB.Cell.Membership (Presence Outcome holdsRecord renew answered afterFailure rejoinSince ownSince)

/-- The coded presence of `renew_code`: kind 1 advertises, 2 lapsed, 3 displaced, any other starting. -/
private def presence (kind time : Int) (tagged : Bool) (tag : Int) : Presence Int :=
  if kind = 1 then .active tag time
  else if kind = 2 then .lapsed time (if tagged then some tag else none)
  else if kind = 3 then .displaced
  else .starting

/-- The coded outcome of `renew_code`: 0 applied, 1 own record, 2 foreign, 3 absent, any other a failure. -/
private def outcomeOf (outcome written expiry : Int) : Outcome Int :=
  if outcome = 0 then .applied written
  else if outcome = 1 then .conflictOwn written expiry
  else if outcome = 2 then .conflictForeign
  else if outcome = 3 then .conflictAbsent
  else .failed

private def coded : Presence Int → Int × Int × Bool × Int
  | .starting => (0, 0, false, 0)
  | .active tag expiresAt => (1, expiresAt, true, tag)
  | .lapsed since (some tag) => (2, since, true, tag)
  | .lapsed since none => (2, since, false, 0)
  | .displaced => (3, 0, false, 0)

theorem link_renew_code (kind time : Int) (tagged : Bool) (tag now ttl outcome written expiry : Int) :
    renew_code kind time tagged tag now ttl outcome written expiry =
      coded (renew ttl now (presence kind time tagged tag) (outcomeOf outcome written expiry)) := by
  have kinds : kind = 1 ∨ kind = 2 ∨ kind = 3 ∨ (kind ≠ 1 ∧ kind ≠ 2 ∧ kind ≠ 3) := by omega
  have outcomes : outcome = 0 ∨ outcome = 1 ∨ outcome = 2 ∨ outcome = 3 ∨
      (outcome ≠ 0 ∧ outcome ≠ 1 ∧ outcome ≠ 2 ∧ outcome ≠ 3) := by omega
  rcases kinds with hk | hk | hk | ⟨k1, k2, k3⟩ <;>
    rcases outcomes with ho | ho | ho | ho | ⟨o0, o1, o2, o3⟩ <;>
    by_cases expired : expiry ≤ now <;> by_cases lapsed : time ≤ now <;> cases tagged <;>
    simp_all [-Int.not_le, renew_code, renew, answered, afterFailure, rejoinSince, ownSince, presence, outcomeOf, coded]

theorem link_holds_record (sameNode sameInstance ended : Bool) :
    holds_record sameNode sameInstance ended ↔ holdsRecord sameNode sameInstance ended = true := by
  cases sameNode <;> cases sameInstance <;> cases ended <;> simp [holds_record, holdsRecord]

end RTDB.Link.membership_step
