import RTDB.Link.Generated
import RTDB.Read.WireEvidence

namespace RTDB.Link.wire_evidence

open RTDB.Read.WireEvidence

theorem link_has_record (answer recipe : Nat) (contributors : Bool) :
    has_record answer recipe contributors ↔ reusable answer recipe contributors := by
  simp [has_record, reusable, or_assoc]

theorem link_permits_record (unwitnessed recorded : Bool) :
    permits_record unwitnessed recorded ↔ permitted unwitnessed recorded := by
  cases unwitnessed <;> cases recorded <;> simp [permits_record, permitted]

theorem admitted_parts_are_empty (parts : List Component) (recorded : Bool)
    (projection : recorded = true ↔ ∃ p ∈ parts, has_record p.answer p.recipe p.contributors)
    (accepted : permits_record true recorded) :
    ∀ p ∈ parts, p.answer = 0 ∧ p.recipe = 0 ∧ p.contributors = false := by
  refine every_component_empty parts recorded ?_ ((link_permits_record _ _).mp accepted)
  simpa only [link_has_record] using projection

#print axioms link_has_record
#print axioms link_permits_record
#print axioms admitted_parts_are_empty

end RTDB.Link.wire_evidence
