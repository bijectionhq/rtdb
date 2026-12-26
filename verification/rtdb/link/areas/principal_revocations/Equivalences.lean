import RTDB.Link.Generated
import RTDB.Cell.PrincipalRevocations

namespace RTDB.Link.principal_revocations

open RTDB.Cell

theorem link_acts (member revoked : Bool) :
    acts member revoked ↔ PrincipalRevocations.mayAct member revoked = true := by
  cases member <;> cases revoked <;> simp [acts, PrincipalRevocations.mayAct]

theorem link_complete_page_spec (unreadable : Nat) (missingNames : Bool) (prefixes : Nat) :
    complete_page_spec unreadable missingNames prefixes ↔
      PrincipalRevocations.completePage unreadable missingNames prefixes = true := by
  cases missingNames <;> simp [complete_page_spec, PrincipalRevocations.completePage, and_assoc]

theorem link_identified_row_spec (identity : Nat) (sameCell : Bool) :
    identified_row_spec identity sameCell ↔ PrincipalRevocations.identified identity sameCell = true := by
  cases sameCell <;> simp [identified_row_spec, PrincipalRevocations.identified, Nat.pos_iff_ne_zero]

#print axioms link_acts
#print axioms link_complete_page_spec
#print axioms link_identified_row_spec

end RTDB.Link.principal_revocations
