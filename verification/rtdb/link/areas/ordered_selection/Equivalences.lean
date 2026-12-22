import RTDB.Link.Generated
import RTDB.Query.Relational

namespace RTDB.Link.ordered_selection

/-- `index_key::comparison::mirror_of`, the contract of `Comparison::mirrored`, is `RangeComparison.mirror`. -/
theorem link_mirror_of (op : RTDB.Query.Relational.RangeComparison) :
    RTDB.Link.ordered_selection.mirror_of op = RTDB.Query.Relational.RangeComparison.mirror op := by
  cases op <;> rfl

#print axioms link_mirror_of

end RTDB.Link.ordered_selection
