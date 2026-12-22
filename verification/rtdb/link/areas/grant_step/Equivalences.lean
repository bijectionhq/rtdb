import RTDB.Link.Generated
import RTDB.System.Multi.ServingAuthority

/-! `cell/src/lifecycle/seats/grant_step.rs` `granted`, the contract of `judge_grant` in Verus area `grant_step`, is Lean
`RTDB.System.Multi.ServingAuthority.grant`. Lean forgets which refusal was given, and Rust forgets the identities and cuts of a
suspension, which `seat_grant` adds to the grant itself. -/

namespace RTDB.Link.grant_step

open RTDB.Cell.Standing
open RTDB.System.Multi.ServingAuthority

def stoodOf : Standing → Stood
  | .ended _ => .Ended
  | .live _ (some _) => .Quarantined
  | .live (.serving retired) none => .Serving retired
  | .live (.suspending _ _ retired) none => .Suspending retired
  | .live (.suspended _ _ _ _ retired) none => .Suspended retired
  | .live (.resuming _ retired _) none => .Resuming retired

def erases : SeatKind → Bool
  | .serving => false
  | .erasure => true

def grantOf : Granted → Option SeatGrant
  | .Serving retired => some (.serving retired)
  | .ErasureOnly retired => some (.erasureOnly retired)
  | .Ended | .Quarantined | .Suspended => none

theorem link_granted (standing : Standing) (kind : SeatKind) :
    grantOf (granted (stoodOf standing) (erases kind)) = grant standing kind := by
  cases standing with
  | ended decision => cases kind <;> simp [stoodOf, erases, granted, grantOf, grant]
  | live service quarantine =>
    cases quarantine <;> cases service <;> cases kind <;> simp [stoodOf, erases, granted, grantOf, grant]

#print axioms link_granted

end RTDB.Link.grant_step
