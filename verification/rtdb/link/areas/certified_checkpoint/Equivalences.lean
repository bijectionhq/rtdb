import RTDB.Link.Generated
import RTDB.Recovery.Image

namespace List
private abbrev toList {α : Type} (value : List α) := value
end List

namespace RTDB.Link.certified_checkpoint

theorem link_same_publication_digest (selected observed) :
    same_publication_digest selected observed ↔
      RTDB.Recovery.Image.sameRoot selected.toList observed.toList := by
  rfl

end RTDB.Link.certified_checkpoint
