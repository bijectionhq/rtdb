import RTDB.Link.Generated
import RTDB.Query.Aggregates

namespace RTDB.Link.junction

/-- `junction::joins`, the EVERY/ANY step, is `Aggregates.junction`. -/
theorem link_joins (previous : Option Bool) (value every : Bool) :
    RTDB.Link.junction.joins previous value every = RTDB.Query.Aggregates.junction every previous value := by
  cases previous with
  | none => cases value <;> cases every <;> rfl
  | some p => cases p <;> cases value <;> cases every <;> rfl

#print axioms link_joins

end RTDB.Link.junction
