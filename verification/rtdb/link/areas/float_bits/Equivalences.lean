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

/-- `float_bits::field_of` is `Binary64.field`. -/
theorem link_field_of (bits : Nat) :
    RTDB.Link.float_bits.field_of bits = RTDB.Query.Binary64.field bits := by
  unfold RTDB.Link.float_bits.field_of RTDB.Query.Binary64.field
  rw [link_magnitude_of]

/-- `float_bits::fraction_of` is `Binary64.fraction`. -/
theorem link_fraction_of (bits : Nat) :
    RTDB.Link.float_bits.fraction_of bits = RTDB.Query.Binary64.fraction bits := by
  unfold RTDB.Link.float_bits.fraction_of RTDB.Query.Binary64.fraction
  rw [link_field_of, link_magnitude_of]
  unfold RTDB.Query.Binary64.field
  rw [asNatural_of_nonneg]
  · omega
  · omega

/-- `float_bits::significand_of` is `Binary64.significand`. -/
theorem link_significand_of (bits : Nat) :
    RTDB.Link.float_bits.significand_of bits = RTDB.Query.Binary64.significand bits := by
  unfold RTDB.Link.float_bits.significand_of RTDB.Query.Binary64.significand
  rw [link_field_of, link_fraction_of]

/-- `float_bits::place_of` is `Binary64.place`. -/
theorem link_place_of (bits : Nat) :
    RTDB.Link.float_bits.place_of bits = RTDB.Query.Binary64.place bits := by
  unfold RTDB.Link.float_bits.place_of RTDB.Query.Binary64.place
  rw [link_field_of]
  by_cases z : RTDB.Query.Binary64.field bits = 0
  · rw [ite_eq_left z, ite_eq_left z]
  · rw [ite_eq_right z, ite_eq_right z, asNatural_of_nonneg]
    · omega
    · omega

/-- `float_bits::scale` is `Binary64.scale`, the power of two. -/
theorem link_scale (k : Nat) : RTDB.Link.float_bits.scale k = RTDB.Query.Binary64.scale k := by
  induction k with
  | zero =>
    unfold RTDB.Link.float_bits.scale RTDB.Query.Binary64.scale
    rfl
  | succ k ih =>
    unfold RTDB.Link.float_bits.scale
    rw [ite_eq_right (Nat.succ_ne_zero k), asNatural_of_nonneg]
    · have back : (((k + 1 : Nat) : Int) - 1).toNat = k := by omega
      rw [back, ih]
      unfold RTDB.Query.Binary64.scale
      rw [Nat.pow_succ, Nat.mul_comm]
    · omega

/-- `float_bits::scaled_of` is `Binary64.scaled`: the exact value of finite bits, times `2^1074`. -/
theorem link_scaled_of (bits : Nat) :
    RTDB.Link.float_bits.scaled_of bits = RTDB.Query.Binary64.scaled bits := by
  unfold RTDB.Link.float_bits.scaled_of RTDB.Query.Binary64.scaled
  rw [link_significand_of, link_place_of, link_scale]
  all_goals (try push_cast)
  all_goals (try rfl)

/-- `scalar_order::int_float_order`, the contract of `scalar_order::int_float`, is `Binary64.intFloat`. -/
theorem link_int_float_order (n : Int) (bits : Nat) :
    RTDB.Link.float_bits.int_float_order n bits = RTDB.Query.Binary64.intFloat n bits := by
  unfold RTDB.Link.float_bits.int_float_order RTDB.Query.Binary64.intFloat
  have same := link_not_number bits
  by_cases n' : RTDB.Query.Binary64.isNan bits
  · have g : RTDB.Link.float_bits.not_number bits := by rw [same]; exact n'
    rw [ite_eq_left g, ite_eq_left n']
  · have g : ¬ RTDB.Link.float_bits.not_number bits := by rw [same]; exact n'
    rw [ite_eq_right g, ite_eq_right n', link_magnitude_of]
    by_cases inf : RTDB.Query.Binary64.magnitude bits = 9218868437227405312
    · rw [ite_eq_left inf, ite_eq_left inf]
    · rw [ite_eq_right inf, ite_eq_right inf, link_scaled_of, link_scale]
      unfold RTDB.Link.float_bits.int_order RTDB.Query.Relational.byValue
      rfl

#print axioms link_magnitude_of
#print axioms link_not_number
#print axioms link_word_of
#print axioms link_number_of
#print axioms link_field_of
#print axioms link_fraction_of
#print axioms link_significand_of
#print axioms link_place_of
#print axioms link_scale
#print axioms link_scaled_of
#print axioms link_int_float_order

end RTDB.Link.float_bits
