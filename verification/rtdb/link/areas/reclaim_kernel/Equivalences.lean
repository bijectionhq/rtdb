import RTDB.Link.Generated
import RTDB.Reclaim.Policy

namespace RTDB.Link.reclaim_kernel

open RTDB.Reclaim

theorem link_history_floor_refuses (cut floor : Position) (cap : Option Int) (floorTime : Int) :
    history_floor_refuses cut floor cap floorTime ↔ RTDB.Reclaim.belowHistoryFloor cut floor cap floorTime := by
  cases cap <;> simp [history_floor_refuses, RTDB.Reclaim.belowHistoryFloor]

end RTDB.Link.reclaim_kernel
