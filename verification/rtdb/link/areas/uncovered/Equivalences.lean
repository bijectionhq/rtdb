import RTDB.Link.Generated
import RTDB.Writer.RegionExposure

namespace RTDB.Link.uncovered

theorem link_admits (head ahead covered limit : Nat) :
    admits head ahead covered limit ↔ RTDB.Writer.RegionExposure.admits head ahead covered limit = true := by
  constructor <;> intro held <;> simp [admits, RTDB.Writer.RegionExposure.admits] at held ⊢ <;> omega

#print axioms link_admits

end RTDB.Link.uncovered
