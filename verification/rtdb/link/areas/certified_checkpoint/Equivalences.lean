import RTDB.Link.Generated
import RTDB.Recovery.Image

namespace RTDB.Link.certified_checkpoint

theorem link_same_publication_digest (selected observed : List UInt8) :
    same_publication_digest selected observed ↔ RTDB.Recovery.Image.sameRoot selected observed := by
  rfl

end RTDB.Link.certified_checkpoint
