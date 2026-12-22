import RTDB.Link.Generated
import RTDB.Query.Aggregates

namespace RTDB.Link.extremum

/-- `extremum::replacement`, the contract of `replaces`, is `Aggregates.replaces`. -/
theorem link_replacement (order : Option Ordering) (minimum : Bool) :
    RTDB.Link.extremum.replacement order minimum ↔ RTDB.Query.Aggregates.replaces order minimum = true := by
  cases order with
  | none => simp [RTDB.Link.extremum.replacement, RTDB.Query.Aggregates.replaces]
  | some o =>
    cases minimum <;> cases o <;>
      simp [RTDB.Link.extremum.replacement, RTDB.Query.Aggregates.replaces]

#print axioms link_replacement

end RTDB.Link.extremum
