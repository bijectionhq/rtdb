import RTDB.Link.Generated
import RTDB.Read.FamilyIntake

namespace RTDB.Link.family_member

theorem link_completes (drained : Bool) (visits rows : Nat) :
    completes drained visits rows ↔ RTDB.Read.FamilyIntake.completed drained visits rows := by
  cases drained <;> simp [completes, RTDB.Read.FamilyIntake.completed, and_assoc]

theorem link_scan_budget (visits rows bytes limit : Nat) :
    scan_budget visits rows bytes limit ↔ RTDB.Read.FamilyIntake.funded visits rows bytes limit := by
  simp [scan_budget, RTDB.Read.FamilyIntake.funded, and_assoc]

theorem link_resume_allowed (sameRequest : Bool) (issued revision intake epoch member : Nat) (positioned : Bool) :
    resume_allowed sameRequest issued revision intake epoch member positioned ↔
      RTDB.Read.FamilyIntake.admitted sameRequest issued revision intake epoch member positioned := by
  cases sameRequest <;> cases positioned <;>
    simp [resume_allowed, RTDB.Read.FamilyIntake.admitted, and_assoc]

#print axioms link_completes
#print axioms RTDB.Read.FamilyIntake.completed_after_work
#print axioms link_scan_budget
#print axioms RTDB.Read.FamilyIntake.funded_after_caps
#print axioms link_resume_allowed
#print axioms RTDB.Read.FamilyIntake.stable_intake

end RTDB.Link.family_member
