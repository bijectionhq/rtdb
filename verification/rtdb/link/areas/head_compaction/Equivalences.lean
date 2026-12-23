import RTDB.Link.Generated
import RTDB.System.Compose.HeadImage

namespace RTDB.Link.head_compaction

open RTDB.System.Compose

theorem link_passing (held next : Int) : passing ⟨held⟩ ⟨next⟩ ↔ HeadImage.passes held next := by
  simp [passing, HeadImage.passes]

#print axioms link_passing

end RTDB.Link.head_compaction
