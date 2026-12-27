import RTDB.Link.Generated
import RTDB.Cell.FamilyWalk

namespace RTDB.Link.family_walk

open RTDB.Read.FamilyIntake RTDB.Cell.FamilyWalk

theorem link_prefix_confirmed (answered : Option Nat) (recorded : Nat) :
    prefix_confirmed answered recorded ↔ holdsHead answered recorded := by
  cases answered <;> simp [prefix_confirmed, holdsHead]

theorem link_admits_evidence (required : Bool) (observed : Option Bool) :
    admits_evidence required observed ↔ admitsEvidence required observed := by
  cases observed with
  | none => cases required <;> simp [admits_evidence, admitsEvidence]
  | some allowed => cases allowed <;> simp [admits_evidence, admitsEvidence]

#print axioms link_prefix_confirmed
#print axioms link_admits_evidence

end RTDB.Link.family_walk
