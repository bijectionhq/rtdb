import RTDB.Link.Generated
import RTDB.Read.FamilyIntake

namespace RTDB.Link.family_member

theorem link_holds_head (found : Option Nat) (head : Nat) :
    holds_head found head ↔ RTDB.Read.FamilyIntake.holdsHead found head := by
  simp [holds_head, RTDB.Read.FamilyIntake.holdsHead]

theorem link_takes_turn (rewind keep : Bool) :
    takes_turn rewind keep ↔ RTDB.Read.FamilyIntake.takesTurn rewind keep := by
  simp [takes_turn, RTDB.Read.FamilyIntake.takesTurn]

#print axioms link_holds_head
#print axioms link_takes_turn
#print axioms RTDB.Read.FamilyIntake.stationary_turn

theorem link_birth_slot (born epoch : Nat) (unique : Bool) :
    birth_slot born epoch unique ↔ RTDB.Read.FamilyIntake.birthSlot born epoch unique := by
  simp [birth_slot, RTDB.Read.FamilyIntake.birthSlot, and_assoc]

theorem link_observed_at (born observed epoch : Nat) :
    observed_at born observed epoch ↔ RTDB.Read.FamilyIntake.observation born observed epoch := by
  simp [observed_at, RTDB.Read.FamilyIntake.observation]

theorem link_live_ancestor (sameRoot : Bool) (ancestor born : Nat) (inherited : Bool) :
    live_ancestor sameRoot ancestor born inherited ↔
      RTDB.Read.FamilyIntake.liveAncestor sameRoot ancestor born inherited := by
  simp [live_ancestor, RTDB.Read.FamilyIntake.liveAncestor, and_assoc]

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

#print axioms link_birth_slot
#print axioms link_observed_at
#print axioms link_live_ancestor
#print axioms RTDB.Read.FamilyIntake.ancestor_precedes_observation
#print axioms link_completes
#print axioms RTDB.Read.FamilyIntake.completed_after_work
#print axioms link_scan_budget
#print axioms RTDB.Read.FamilyIntake.funded_after_caps
#print axioms link_resume_allowed
#print axioms RTDB.Read.FamilyIntake.stable_intake

end RTDB.Link.family_member
