import RTDB.Link.Generated
import RTDB.Trust.WirePermit

namespace RTDB.Link.wire_permit

open RTDB.Trust RTDB.Trust.WirePermit

def authorityOf : AuthorityArm → Authority
  | .ConfiguredGrant => .configured
  | .ChainMember => .member
  | .DevelopmentRule => .development

theorem link_authority_admits_spec (arm : AuthorityArm) (number : Int) (isLocal : Bool) :
    authority_admits_spec arm number isLocal ↔ proofFits (authorityOf arm) number isLocal := by
  cases arm <;> simp [authority_admits_spec, proofFits, authorityOf]

theorem link_read_authority_spec (arm : AuthorityArm) (number : Int) (isLocal : Bool) (width : Nat) :
    read_authority_spec arm number isLocal width ↔ authorityFrame (authorityOf arm) number isLocal width := by
  simp only [read_authority_spec, link_authority_admits_spec, authorityFrame]

theorem link_read_position_spec (source incarnation : Nat) (version : Option Nat) :
    read_position_spec source incarnation version ↔ positionFrame source incarnation version := by
  cases version <;> simp [read_position_spec, positionFrame, and_assoc]

theorem named_account_evidence {number : Int} {isLocal missing blank nul : Bool}
    {width source incarnation schema : Nat} {version : Option Nat}
    (auth : read_authority_spec .DevelopmentRule number isLocal width)
    (position : read_position_spec source incarnation version)
    (recorded : RecordedPermit.supported schema missing (.named blank nul)) :
    number = 2 ∧ isLocal = true ∧ missing = false ∧ blank = false ∧ nul = false ∧
      width = 32 ∧ source = 32 ∧ incarnation = 16 ∧ schema = 1 ∧ version ≠ none :=
  named_permit ((link_read_authority_spec _ _ _ _).mp auth) ((link_read_position_spec _ _ _).mp position) recorded

theorem zero_still_needs_a_field (source incarnation : Nat) :
    ¬ read_position_spec source incarnation none ∧
      (read_position_spec source incarnation (some 0) ↔ source = 32 ∧ incarnation = 16) := by
  simpa only [link_read_position_spec] using origin_is_present source incarnation

#print axioms link_authority_admits_spec
#print axioms link_read_authority_spec
#print axioms link_read_position_spec
#print axioms named_account_evidence
#print axioms zero_still_needs_a_field

end RTDB.Link.wire_permit
