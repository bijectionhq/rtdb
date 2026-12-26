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

theorem link_distinct_page_spec (prior supplied total : Nat) :
    distinct_page_spec prior supplied total ↔ PrincipalRevocations.distinctPage prior supplied total := by
  unfold distinct_page_spec PrincipalRevocations.distinctPage
  omega

theorem link_has_winner {Entry : Type} (settlement : Option (Option Entry)) :
    has_winner (settlement.map fun row => row.isSome) ↔ PrincipalRevocations.hasWinner settlement := by
  cases settlement with
  | none => simp [has_winner, PrincipalRevocations.hasWinner]
  | some row => cases row <;> simp [has_winner, PrincipalRevocations.hasWinner]

#print axioms link_distinct_page_spec
#print axioms link_has_winner
#print axioms link_acts
#print axioms link_complete_page_spec
#print axioms link_identified_row_spec

end RTDB.Link.principal_revocations
