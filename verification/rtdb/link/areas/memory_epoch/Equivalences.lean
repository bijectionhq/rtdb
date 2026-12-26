import RTDB.Link.Generated
import RTDB.Read.EpochSlice

namespace RTDB.Link.memory_epoch

open RTDB.Read.EpochSlice

theorem link_epoch_arrival (expires : Option Int) (start : Int) :
    epoch_arrival expires start ↔ arrives expires start := by
  cases expires <;> simp [epoch_arrival, arrives]

#print axioms link_epoch_arrival

end RTDB.Link.memory_epoch
