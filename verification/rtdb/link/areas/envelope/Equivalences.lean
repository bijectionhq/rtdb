import RTDB.Erase.Keys
import RTDB.Link.Generated

namespace RTDB.Link.envelope

theorem link_context_suffix (domain : UInt8) (bytes : List UInt8) :
    context_suffix domain bytes = RTDB.Erase.Keys.context_suffix domain bytes := by
  rfl

end RTDB.Link.envelope
