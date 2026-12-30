import RTDB.Link.Generated
import RTDB.Cell.FixedAudience

/-! `domain/src/audience_step.rs` `admitted`, the contract of `admits` in Verus area `audience_step`, is
`RTDB.Cell.FixedAudience.Access.admits`. -/

namespace RTDB.Link.audience_step

open RTDB.Cell

def admissionOf : FixedAudience.Access → Admission
  | .hidden => .NoOne
  | .unrestricted => .Everyone
  | .restricted _ _ => .Listed

/-- Whether the audience lists the proved member. Production asks this only of a restricted database. -/
def listedIn : FixedAudience.Access → Option FixedAudience.Member → Option Bool
  | .restricted audience _, some member => some (audience.contains member)
  | _, _ => none

theorem link_admitted (access : FixedAudience.Access) (member : Option FixedAudience.Member) :
    admitted (admissionOf access) (listedIn access member) ↔ access.admits member = true := by
  cases access <;> cases member <;>
    simp [admitted, admissionOf, listedIn, FixedAudience.Access.admits]

#print axioms link_admitted

end RTDB.Link.audience_step
