import RTDB.Link.Generated
import RTDB.Query.Aggregates

namespace RTDB.Link.sum_total

/-- `sum_total::measured`, the rule of `integer_total`, is `Aggregates.measured`. -/
theorem link_measured (contributors s : Int) :
    RTDB.Link.sum_total.measured contributors s = RTDB.Query.Aggregates.measured contributors s := by
  unfold RTDB.Link.sum_total.measured RTDB.Query.Aggregates.measured
  rfl

/-- `sum_total::fits`, the rule of `narrow`, is `Aggregates.fits`. -/
theorem link_fits (s low high : Int) :
    RTDB.Link.sum_total.fits s low high ↔ RTDB.Query.Aggregates.fits s low high = true := by
  unfold RTDB.Link.sum_total.fits RTDB.Query.Aggregates.fits
  constructor
  · intro h
    exact decide_eq_true (by omega)
  · intro h
    have w := of_decide_eq_true h
    omega

#print axioms link_measured
#print axioms link_fits

end RTDB.Link.sum_total
