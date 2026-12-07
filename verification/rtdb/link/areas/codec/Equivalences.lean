import RTDB.Link.Generated
import RTDB.Recovery.Image

namespace RTDB.Link.codec

theorem link_supported_codec (current observed : Nat) :
    supported_codec current observed ↔ RTDB.Recovery.Image.supported current observed = true := by
  have previous : (observed : Int) + 1 = (current : Int) ↔ observed + 1 = current := by omega
  simp [supported_codec, RTDB.Recovery.Image.supported, *]

end RTDB.Link.codec
