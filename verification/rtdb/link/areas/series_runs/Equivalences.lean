import RTDB.Link.Generated
import RTDB.Erase.Keys

namespace RTDB.Link.series_runs

open RTDB.Erase.Keys

theorem link_permits_change (ending retiring : Bool) :
    permits_change ending retiring ↔ permitsChange ending retiring := by
  cases ending <;> cases retiring <;> simp [permits_change, permitsChange]

theorem link_owns_series (service series : Bool) :
    owns_series service series ↔ ownsSeries service series := by
  simp [owns_series, ownsSeries]

#print axioms link_permits_change
#print axioms link_owns_series

end RTDB.Link.series_runs
