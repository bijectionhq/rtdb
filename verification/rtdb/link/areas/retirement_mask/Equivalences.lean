import RTDB.Link.Generated
import RTDB.Erase.RetirementMask

namespace RTDB.Link.retirement_mask

open RTDB.Erase

theorem link_reached_spec (frontier : Option Nat) (position : Nat) :
    reached_spec frontier position ↔ RetirementMask.retired frontier position := by
  cases frontier <;> simp [reached_spec, RetirementMask.retired]

theorem link_needs_journal (frontier : Option Nat) (position : Nat) :
    needs_journal frontier position ↔ RetirementMask.needsJournal frontier position := by
  cases frontier <;> simp [needs_journal, RetirementMask.needsJournal, RetirementMask.retired] <;> omega

#print axioms link_reached_spec
#print axioms link_needs_journal

theorem link_router_evidence_matches_spec (models line matchesLine : Bool) :
    router_evidence_matches_spec models line matchesLine ↔ RetirementMask.routerEvidence models line matchesLine := by
  cases models <;> cases line <;> cases matchesLine <;>
    simp [router_evidence_matches_spec, RetirementMask.routerEvidence]

theorem link_settled_mask_admitted_spec (issuer position settled covered routers digest : Bool) :
    settled_mask_admitted_spec issuer position settled covered routers digest ↔
      RetirementMask.admitted issuer position settled covered routers digest := by
  simp [settled_mask_admitted_spec, RetirementMask.admitted, and_assoc]

theorem link_record_floor_valid_spec (through floor : Nat) :
    record_floor_valid_spec through floor ↔ RetirementMask.exclusive through floor := by
  simp [record_floor_valid_spec, RetirementMask.exclusive] <;> omega

#print axioms link_router_evidence_matches_spec
#print axioms link_settled_mask_admitted_spec
#print axioms link_record_floor_valid_spec

end RTDB.Link.retirement_mask
