import RTDB.Link.Generated
import RTDB.Query.Arithmetic

namespace RTDB.Link.nearest_integer

/-- `nearest_integer::takes_next` is `Arithmetic.takesNext`. -/
theorem link_takes_next (rest : Ordering) (tie : RTDB.Query.Arithmetic.Tie) (odd : Bool) :
    RTDB.Link.nearest_integer.takes_next rest tie odd = RTDB.Query.Arithmetic.takesNext rest tie odd := by
  cases rest <;> cases tie <;> cases odd <;>
    simp [RTDB.Link.nearest_integer.takes_next, RTDB.Query.Arithmetic.takesNext]

#print axioms link_takes_next

end RTDB.Link.nearest_integer
