import RTDB.Link.Generated
import RTDB.Core.Resolve

namespace RTDB.Link.sql_resolution_candidate

open RTDB.Core.Resolve (BoundedAdd)

theorem link_counter_sum_is_bounded (spec : BoundedAdd) (current : Int64) :
    counter_sum_is_bounded current.toInt spec.delta.toInt spec.min.toInt spec.max.toInt ↔
      ∃ result, spec.apply current = some result := by
  unfold counter_sum_is_bounded BoundedAdd.apply
  by_cases allowed : spec.min.toInt ≤ current.toInt + spec.delta.toInt ∧
      current.toInt + spec.delta.toInt ≤ spec.max.toInt <;> simp [allowed]

end RTDB.Link.sql_resolution_candidate
