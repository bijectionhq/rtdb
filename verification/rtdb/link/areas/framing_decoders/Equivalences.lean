import RTDB.Link.Generated
import RTDB.Recovery.Framing

namespace RTDB.Link.framing_decoders

theorem link_bounded_field_end (available body length : Nat) :
    bounded_field_end available body length = RTDB.Recovery.Framing.boundedFieldEnd available body length := by
  rfl

end RTDB.Link.framing_decoders
