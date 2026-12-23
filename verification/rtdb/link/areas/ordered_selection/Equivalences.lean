import RTDB.Link.Generated
import RTDB.Query.Relational

namespace RTDB.Link.ordered_selection

/-- `index_key::comparison::mirror_of`, the contract of `Comparison::mirrored`, is `RangeComparison.mirror`. -/
theorem link_mirror_of (op : RTDB.Query.Relational.RangeComparison) :
    RTDB.Link.ordered_selection.mirror_of op = RTDB.Query.Relational.RangeComparison.mirror op := by
  cases op <;> rfl

/-- `index_key::comparison::answers`, by which `admits` decides, is `RangeComparison.answers` for a stored value that is
equal to the bound, before it or after it. -/
theorem link_answers (op : RTDB.Query.Relational.RangeComparison) (sameFamily : Bool) (o : Ordering) :
    RTDB.Link.ordered_selection.answers op sameFamily (o == .eq) (o == .lt) (o == .gt) =
      RTDB.Query.Relational.RangeComparison.answers op sameFamily o := by
  cases op <;> cases sameFamily <;> cases o <;>
    simp [RTDB.Link.ordered_selection.answers, RTDB.Query.Relational.RangeComparison.answers,
      RTDB.Query.Relational.RangeComparison.toComparison, RTDB.Query.Relational.Comparison.holds]

#print axioms link_mirror_of
#print axioms link_answers

end RTDB.Link.ordered_selection
