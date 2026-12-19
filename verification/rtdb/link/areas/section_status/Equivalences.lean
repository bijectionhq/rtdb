import RTDB.Link.Generated
import RTDB.Read.SectionStatus

namespace RTDB.Link.section_status

open RTDB.Read.SectionStatus

theorem link_section_status_spec (advertised : Bool) (lastWritten : Option Nat) (generation : Nat) :
    section_status_spec advertised lastWritten generation = status advertised lastWritten generation := by
  cases advertised <;> cases lastWritten <;> simp [section_status_spec, status]

end RTDB.Link.section_status
