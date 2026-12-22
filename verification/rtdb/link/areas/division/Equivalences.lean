import RTDB.Link.Generated
import RTDB.Query.Arithmetic

namespace RTDB.Link.division

/-- `division::truncates`, the contract of `quotient` and `remainder`, is `Arithmetic.truncates`. -/
theorem link_truncates (dividend divisor quotient : Int) :
    RTDB.Link.division.truncates dividend divisor quotient ↔
      RTDB.Query.Arithmetic.truncates dividend divisor quotient := by
  unfold RTDB.Link.division.truncates RTDB.Query.Arithmetic.truncates
  first
  | exact Iff.rfl
  | (constructor <;> intro h <;> omega)

#print axioms link_truncates

end RTDB.Link.division
