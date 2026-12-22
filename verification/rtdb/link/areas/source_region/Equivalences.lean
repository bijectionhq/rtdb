import RTDB.Link.Generated
import RTDB.Erase.ReplacedRegion

namespace RTDB.Link.source_region

theorem link_purges (settledHere regionOutstanding : Bool) :
    purges settledHere regionOutstanding ↔ RTDB.Erase.ReplacedRegion.purges settledHere regionOutstanding = true := by
  cases settledHere <;> cases regionOutstanding <;> simp [purges, RTDB.Erase.ReplacedRegion.purges]

#print axioms link_purges

end RTDB.Link.source_region
