import RTDB.Link.Generated
import RTDB.Read.RunDerivation

/-! `index/src/derive/claim.rs` `claims_spec`, the contract of `claims` in Verus area `run_claim`, is
`RTDB.Read.RunDerivation.claims`. -/

namespace RTDB.Link.run_claim

open RTDB.Read

def claimOf : Claim → RunDerivation.Claim
  | .Owned => .owned
  | .Elsewhere => .elsewhere
  | .Refused => .refused

theorem link_claims_spec (held unclaimed same : Bool) :
    claimOf (claims_spec held unclaimed same) = RunDerivation.claims held unclaimed same := by
  cases held <;> cases unclaimed <;> cases same <;> simp [claims_spec, RunDerivation.claims, claimOf]

#print axioms link_claims_spec

end RTDB.Link.run_claim
