import RTDB.Link.Generated
import RTDB.Read.Readback

namespace RTDB.Link.readback_identity

theorem link_matching_sequence (observed : Option Int) (expected : Int) :
    matching_sequence observed expected ↔ RTDB.Read.Readback.sequenceMatches observed expected := by
  rfl

end RTDB.Link.readback_identity
