import RTDB.Link.Generated
import RTDB.Query.Relational

namespace RTDB.Link.range_cut

/-- `index_key::cut::keeps_above` is `RangeCut.keepsAbove`. -/
theorem link_keeps_above (cut : RTDB.Query.Relational.RangeCut) (order : Ordering) :
    RTDB.Link.range_cut.keeps_above cut order = RTDB.Query.Relational.RangeCut.keepsAbove cut order := by
  cases cut <;> cases order <;>
    simp [RTDB.Link.range_cut.keeps_above, RTDB.Query.Relational.RangeCut.keepsAbove]

/-- `index_key::cut::keeps_below` is `RangeCut.keepsBelow`. -/
theorem link_keeps_below (cut : RTDB.Query.Relational.RangeCut) (order : Ordering) :
    RTDB.Link.range_cut.keeps_below cut order = RTDB.Query.Relational.RangeCut.keepsBelow cut order := by
  cases cut <;> cases order <;>
    simp [RTDB.Link.range_cut.keeps_below, RTDB.Query.Relational.RangeCut.keepsBelow]

/-- `index_key::cut::lower_cut` is `Comparison.lowerCut`. -/
theorem link_lower_cut (relation : RTDB.Query.Relational.Comparison) :
    RTDB.Link.range_cut.lower_cut relation = RTDB.Query.Relational.Comparison.lowerCut relation := by
  cases relation <;> rfl

/-- `index_key::cut::upper_cut` is `Comparison.upperCut`. -/
theorem link_upper_cut (relation : RTDB.Query.Relational.Comparison) :
    RTDB.Link.range_cut.upper_cut relation = RTDB.Query.Relational.Comparison.upperCut relation := by
  cases relation <;> rfl

#print axioms link_keeps_above
#print axioms link_keeps_below
#print axioms link_lower_cut
#print axioms link_upper_cut

end RTDB.Link.range_cut
