import RTDB.Link.Generated
import RTDB.Writer.RecordShape

namespace RTDB.Link.record_shape

open RTDB.Writer

theorem link_text_section_allowed_spec (sameCut admitted : Bool) :
    text_section_allowed_spec sameCut admitted ↔ RecordShape.textSection sameCut admitted := by
  cases sameCut <;> cases admitted <;> simp [text_section_allowed_spec, RecordShape.textSection]

theorem link_text_erase_allowed_spec (erases sameCut admitted covered : Bool) :
    text_erase_allowed_spec erases sameCut admitted covered ↔ RecordShape.correction erases sameCut admitted covered := by
  simp [text_erase_allowed_spec, link_text_section_allowed_spec, RecordShape.correction, and_comm, and_left_comm, and_assoc]

theorem link_addresses_match_spec (position version database owner : Nat) :
    addresses_match_spec position version database owner ↔ RecordShape.addresses position version database owner := by
  simp [addresses_match_spec, RecordShape.addresses, and_comm]

#print axioms link_text_section_allowed_spec
#print axioms link_text_erase_allowed_spec
#print axioms link_addresses_match_spec

end RTDB.Link.record_shape
