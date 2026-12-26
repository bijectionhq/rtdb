import RTDB.Link.Generated
import RTDB.Read.ReturnedRegion

namespace RTDB.Link.region_answer

theorem link_serves (replaced witnessed : Bool) (age lives : Nat) :
    serves replaced witnessed age lives ↔ RTDB.Read.ReturnedRegion.serves replaced witnessed age lives = true := by
  cases replaced <;> cases witnessed <;> simp [serves, RTDB.Read.ReturnedRegion.serves]

theorem link_replaced_after_spec (replaced serving : Bool) :
    replaced_after_spec replaced serving ↔ RTDB.Read.ReturnedRegion.replacedAfter replaced serving = true := by
  cases replaced <;> cases serving <;> simp [replaced_after_spec, RTDB.Read.ReturnedRegion.replacedAfter]

theorem link_refresh_serving_spec (serving : Bool) (older : Option Bool) :
    refresh_serving_spec serving older ↔ RTDB.Read.ReturnedRegion.refreshServing serving older = true := by
  cases older with
  | none => cases serving <;> simp [refresh_serving_spec, RTDB.Read.ReturnedRegion.refreshServing]
  | some before =>
    cases serving <;> cases before <;> simp [refresh_serving_spec, RTDB.Read.ReturnedRegion.refreshServing]

#print axioms link_serves
#print axioms link_replaced_after_spec
#print axioms link_refresh_serving_spec

end RTDB.Link.region_answer
