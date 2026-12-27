import RTDB.Link.Generated
import RTDB.System.Multi.MoveClaim

/-! `cell-registers/src/records/move_claim.rs`: the specifications that Verus area `move_claim` holds `claim` to are the
decisions of Lean `RTDB.System.Multi.MoveClaim`. -/

namespace RTDB.Link.move_claim

open RTDB.System.Multi

def placeOf : Place → MoveClaim.Place
  | .Absent => .absent
  | .Unborn => .unborn
  | .At generation here => .routed generation here
  | .Leaving generation here own => .leaving generation here own
  | .Replaced => .replaced

def claimOf : Claim → MoveClaim.Claim
  | .Take => .take
  | .GoOn => .goOn
  | .Lost => .lost
  | .Wait => .wait

theorem link_used_up (place : Place) (named : Nat) :
    used_up place named ↔ MoveClaim.usedUp (placeOf place) named = true := by
  cases place with
  | Absent => simp [used_up, MoveClaim.usedUp, placeOf]
  | Unborn => simp [used_up, MoveClaim.usedUp, placeOf]
  | At generation here => cases here <;> simp [used_up, MoveClaim.usedUp, placeOf]
  | Leaving generation here own => cases here <;> cases own <;> simp [used_up, MoveClaim.usedUp, placeOf]
  | Replaced => simp [used_up, MoveClaim.usedUp, placeOf]

theorem link_claimed (place : Place) (named : Nat) (opens : Bool) :
    claimOf (claimed place named opens) = MoveClaim.claim (placeOf place) named opens := by
  cases place with
  | Absent => simp [claimed, MoveClaim.claim, placeOf, claimOf]
  | Unborn => simp [claimed, MoveClaim.claim, placeOf, claimOf]
  | At generation here =>
    by_cases before : generation < named <;> by_cases past : named < generation <;> cases here <;> cases opens <;>
      simp [claimed, MoveClaim.claim, placeOf, claimOf, before, past]
  | Leaving generation here own =>
    by_cases before : generation < named <;> by_cases past : named < generation <;> cases here <;> cases own <;>
      simp [claimed, MoveClaim.claim, placeOf, claimOf, before, past]
  | Replaced => simp [claimed, MoveClaim.claim, placeOf, claimOf]

#print axioms link_used_up
#print axioms link_claimed

end RTDB.Link.move_claim
