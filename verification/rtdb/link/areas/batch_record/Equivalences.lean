import RTDB.Link.Generated
import RTDB.Recovery.StoredRecords

namespace RTDB.Link.batch_record

open RTDB.Recovery.StoredRecords

theorem link_framing_spec (wire : UInt8) : framing_spec wire = recordWire wire := by
  simp [framing_spec, recordWire, or_assoc]

theorem a_kept_field_retains_its_tag {wire kept : UInt8} (h : framing_spec wire = some kept) :
    wire = kept := by
  rw [link_framing_spec, record_wire_iff] at h
  exact h.2

#print axioms link_framing_spec
#print axioms a_kept_field_retains_its_tag
#print axioms RTDB.Recovery.StoredRecords.record_groups_refused

end RTDB.Link.batch_record
