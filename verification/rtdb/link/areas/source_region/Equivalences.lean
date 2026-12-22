import RTDB.Link.Generated
import RTDB.Erase.ReplacedRegion

namespace RTDB.Link.source_region

theorem link_purges (settledHere replaced : Bool) :
    purges settledHere replaced ↔ RTDB.Erase.ReplacedRegion.purges settledHere replaced = true := by
  cases settledHere <;> cases replaced <;> simp [purges, RTDB.Erase.ReplacedRegion.purges]

#print axioms link_purges

end RTDB.Link.source_region
