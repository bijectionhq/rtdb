import RTDB.Link.Generated
import RTDB.Read.EpochSlice

namespace RTDB.Link.memory_epoch

open RTDB.Read.EpochSlice

theorem link_purge_settled_event_excluded (owned touched closed : Bool) :
    purge_settled_event_excluded owned touched closed ↔ excludedFromPurge owned touched closed := by
  cases owned <;> cases touched <;> cases closed <;>
    simp [purge_settled_event_excluded, excludedFromPurge]

#print axioms link_purge_settled_event_excluded
#print axioms row_erasure_quiet
#print axioms purge_iff_new_local_mask

end RTDB.Link.memory_epoch
