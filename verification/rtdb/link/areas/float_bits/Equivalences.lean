import RTDB.Link.Generated
import RTDB.Query.Binary64

namespace RTDB.Link.float_bits

/-- `float_bits::magnitude_of` is `Binary64.magnitude`. -/
theorem link_magnitude_of (bits : Nat) :
    RTDB.Link.float_bits.magnitude_of bits = RTDB.Query.Binary64.magnitude bits := by
  unfold RTDB.Link.float_bits.magnitude_of RTDB.Query.Binary64.magnitude
  by_cases low : bits < 9223372036854775808
  · rw [ite_eq_left low, ite_eq_left low]
  · have within : 0 ≤ (bits : Int) - 9223372036854775808 := by omega
    rw [ite_eq_right low, ite_eq_right low, asNatural_of_nonneg _ within]
    omega

/-- `float_bits::not_number`, what `float_bits::is_nan` decides (Verus `arithmetic`), is `Binary64.isNan`. -/
theorem link_not_number (bits : Nat) :
    RTDB.Link.float_bits.not_number bits = RTDB.Query.Binary64.isNan bits := by
  unfold RTDB.Link.float_bits.not_number RTDB.Query.Binary64.isNan
  rw [link_magnitude_of]

/-- `float_bits::word_of`, what `float_bits::key` computes (Verus `arithmetic`), is `Binary64.word`. -/
theorem link_word_of (bits : Nat) :
    RTDB.Link.float_bits.word_of bits = RTDB.Query.Binary64.word bits := by
  unfold RTDB.Link.float_bits.word_of RTDB.Query.Binary64.word
  have same := link_not_number bits
  by_cases n : RTDB.Query.Binary64.isNan bits
  · have g : RTDB.Link.float_bits.not_number bits := by rw [same]; exact n
    rw [ite_eq_left g, ite_eq_left n]
  · have g : ¬ RTDB.Link.float_bits.not_number bits := by rw [same]; exact n
    by_cases low : bits < 9223372036854775808
    · rw [ite_eq_right g, ite_eq_right n, ite_eq_left low, ite_eq_left low]
    · have small : ¬ RTDB.Query.Binary64.magnitude bits > 9218868437227405312 := n
      have m := RTDB.Query.Binary64.magnitude_high low
      have within : 0 ≤ (18446744073709551615 : Int) - (bits : Int) := by omega
      rw [ite_eq_right g, ite_eq_right n, ite_eq_right low, ite_eq_right low, asNatural_of_nonneg _ within]
      omega

/-- `float_bits::number_of`, what `float_bits::numeric` computes (Verus `arithmetic`), is `Binary64.numeric`. -/
theorem link_number_of (bits : Nat) :
    RTDB.Link.float_bits.number_of bits = RTDB.Query.Binary64.numeric bits := by
  unfold RTDB.Link.float_bits.number_of RTDB.Query.Binary64.numeric
  have same := link_not_number bits
  by_cases n : RTDB.Query.Binary64.isNan bits
  · have g : RTDB.Link.float_bits.not_number bits := by rw [same]; exact n
    rw [ite_eq_left g, ite_eq_left n]
  · have g : ¬ RTDB.Link.float_bits.not_number bits := by rw [same]; exact n
    by_cases z : bits = 9223372036854775808
    · rw [ite_eq_right g, ite_eq_right n, ite_eq_left z, ite_eq_left z]
    · rw [ite_eq_right g, ite_eq_right n, ite_eq_right z, ite_eq_right z]

#print axioms link_magnitude_of
#print axioms link_not_number
#print axioms link_word_of
#print axioms link_number_of

end RTDB.Link.float_bits
