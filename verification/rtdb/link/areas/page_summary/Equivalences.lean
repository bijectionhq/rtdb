import RTDB.Link.Generated
import RTDB.Repr.Summary

namespace RTDB.Link.page_summary

theorem link_minimum_bound (left right : Int) :
    minimum_bound left right = RTDB.Repr.Summary.lowerBound left right := by
  rfl

theorem link_range_position_covers (outerLo outerHi innerLo innerHi : Nat) :
    range_position_covers outerLo outerHi innerLo innerHi ↔
      RTDB.Repr.Summary.includesPositionRange outerLo outerHi innerLo innerHi := by
  rfl

#print axioms link_minimum_bound
#print axioms link_range_position_covers

end RTDB.Link.page_summary
