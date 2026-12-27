import RTDB.Link.Generated
import RTDB.Trust.WirePermit

namespace RTDB.Link.wire_permit

open RTDB.Trust RTDB.Trust.WirePermit

theorem link_read_authority_spec (width : Nat) :
    read_authority_spec width ↔ authorityFrame width := by
  simp [read_authority_spec, authorityFrame]

theorem link_read_position_spec (source incarnation : Nat) (version : Option Nat) :
    read_position_spec source incarnation version ↔ positionFrame source incarnation version := by
  cases version <;> simp [read_position_spec, positionFrame]

theorem recorded_evidence {missing : Bool} {width source incarnation schema : Nat} {version : Option Nat}
    (auth : read_authority_spec width)
    (position : read_position_spec source incarnation version)
    (recorded : RecordedPermit.supported schema missing) :
    missing = false ∧ width = 32 ∧ source = 32 ∧ incarnation = 16 ∧ schema = 1 ∧ version ≠ none :=
  a_permit_is_whole ((link_read_authority_spec _).mp auth) ((link_read_position_spec _ _ _).mp position) recorded

theorem zero_still_needs_a_field (source incarnation : Nat) :
    ¬ read_position_spec source incarnation none ∧
      (read_position_spec source incarnation (some 0) ↔ source = 32 ∧ incarnation = 16) := by
  simpa only [link_read_position_spec] using origin_is_present source incarnation

#print axioms link_read_authority_spec
#print axioms link_read_position_spec
#print axioms recorded_evidence
#print axioms zero_still_needs_a_field

end RTDB.Link.wire_permit
