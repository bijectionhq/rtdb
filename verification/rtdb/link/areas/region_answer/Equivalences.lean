import RTDB.Link.Generated
import RTDB.Read.ReturnedRegion

namespace RTDB.Link.region_answer

theorem link_serves (replaced witnessed : Bool) (age lives : Nat) :
    serves replaced witnessed age lives ↔ RTDB.Read.ReturnedRegion.serves replaced witnessed age lives = true := by
  cases replaced <;> cases witnessed <;> simp [serves, RTDB.Read.ReturnedRegion.serves]

#print axioms link_serves

end RTDB.Link.region_answer
