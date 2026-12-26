import RTDB.Link.Generated
import RTDB.Read.FamilyIntake

namespace RTDB.Link.family_member

theorem link_resume_allowed (sameRequest : Bool) (issued revision intake epoch member : Nat) (positioned : Bool) :
    resume_allowed sameRequest issued revision intake epoch member positioned ↔
      RTDB.Read.FamilyIntake.admitted sameRequest issued revision intake epoch member positioned := by
  cases sameRequest <;> cases positioned <;>
    simp [resume_allowed, RTDB.Read.FamilyIntake.admitted, and_assoc]

#print axioms link_resume_allowed
#print axioms RTDB.Read.FamilyIntake.stable_intake

end RTDB.Link.family_member
