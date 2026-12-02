import RTDB.Link.Generated
import RTDB.Recovery.Image

namespace RTDB.Link.codec

theorem link_supported_codec (current observed : Nat) :
    supported_codec current observed ↔ RTDB.Recovery.Image.supported current observed = true := by
  simp [supported_codec, RTDB.Recovery.Image.supported]
  omega

end RTDB.Link.codec
