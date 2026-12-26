import RTDB.Link.Generated
import RTDB.Erase.ReplacedRegion

namespace RTDB.Link.source_region

theorem link_purges (settledHere regionOutstanding : Bool) :
    purges settledHere regionOutstanding ↔ RTDB.Erase.ReplacedRegion.purges settledHere regionOutstanding = true := by
  cases settledHere <;> cases regionOutstanding <;> simp [purges, RTDB.Erase.ReplacedRegion.purges]

theorem link_carried_ready (destroyed pending : Bool) :
    carried_ready destroyed pending ↔ RTDB.Erase.ReplacedRegion.carriedReady destroyed pending = true := by
  rw [RTDB.Erase.ReplacedRegion.carried_ready_iff]
  cases destroyed <;> cases pending <;> simp [carried_ready]

theorem link_carried_stamp (destroyed pending : Bool) (recorded : Option Int) :
    carried_stamp destroyed pending recorded =
      RTDB.Erase.ReplacedRegion.carriedStamp destroyed pending recorded := by
  simp [carried_stamp, RTDB.Erase.ReplacedRegion.carriedStamp, link_carried_ready]

#print axioms link_carried_stamp
#print axioms link_carried_ready
#print axioms link_purges

end RTDB.Link.source_region
