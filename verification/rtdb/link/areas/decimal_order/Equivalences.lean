import RTDB.Link.Generated
import RTDB.Query.Relational

namespace RTDB.Link.decimal_order

/-- The spec's power of ten is `10 ^ exponent`. -/
theorem ten_to_pow : ∀ exponent : Nat, RTDB.Link.decimal_order.ten_to exponent = 10 ^ exponent
  | 0 => by
    rw [RTDB.Link.decimal_order.ten_to]
    simp
  | exponent + 1 => by
    rw [RTDB.Link.decimal_order.ten_to]
    rw [ite_eq_right (Nat.succ_ne_zero exponent), asNatural_of_nonneg _ (by omega)]
    have back : (((exponent + 1 : Nat) : Int) - 1).toNat = exponent := by omega
    rw [back, ten_to_pow exponent]
    simp [Int.pow_succ, Int.mul_comm]

/-- `decimal_order::decimal_order`, the contract of `decimals`, is `Relational.decimalOrder`. -/
theorem link_decimal_order (left leftScale right rightScale : Int) :
    RTDB.Link.decimal_order.decimal_order left leftScale right rightScale =
      RTDB.Query.Relational.decimalOrder left leftScale right rightScale := by
  unfold RTDB.Link.decimal_order.decimal_order RTDB.Query.Relational.decimalOrder
  by_cases h : rightScale ≤ leftScale
  · rw [ite_eq_left h, ite_eq_left h, asNatural_of_nonneg _ (by omega), ten_to_pow]
    first
    | rfl
    | simp [RTDB.Link.decimal_order.by_value, RTDB.Query.Relational.byValue]
  · rw [ite_eq_right h, ite_eq_right h, asNatural_of_nonneg _ (by omega), ten_to_pow]
    first
    | rfl
    | simp [RTDB.Link.decimal_order.by_value, RTDB.Query.Relational.byValue]

#print axioms link_decimal_order

/-- `decimal_order::numeral_value`, the value `numerals` reads from digits, is `Relational.numeralValue`. -/
theorem link_numeral_value : ∀ digits : List UInt8,
    RTDB.Link.decimal_order.numeral_value digits = RTDB.Query.Relational.numeralValue digits
  | [] => by
    rw [RTDB.Link.decimal_order.numeral_value]
    simp [RTDB.Query.Relational.numeralValue]
  | digit :: rest => by
    have ih := link_numeral_value rest
    rw [RTDB.Link.decimal_order.numeral_value]
    simp [seqIndex, RTDB.Query.Relational.numeralValue, ih, ten_to_pow, asNatural_of_nonneg]

/-- `decimal_order::text_value`, the integer the contract of `numerals` reads from a numeral, is
`Relational.numeralText`, so that contract is `Relational.decimalOrder` of `numeralText` (`numeralOrder_value`). -/
theorem link_text_value (text : List UInt8) :
    RTDB.Link.decimal_order.text_value text = RTDB.Query.Relational.numeralText text := by
  cases text with
  | nil =>
    unfold RTDB.Link.decimal_order.text_value
    simp [RTDB.Query.Relational.numeralText, link_numeral_value, RTDB.Query.Relational.numeralValue]
  | cons first rest =>
    unfold RTDB.Link.decimal_order.text_value
    by_cases minus : first = 45
    · simp [seqIndex, RTDB.Query.Relational.numeralText, minus, link_numeral_value]
    · simp [seqIndex, RTDB.Query.Relational.numeralText, minus, link_numeral_value]

#print axioms link_numeral_value
#print axioms link_text_value

end RTDB.Link.decimal_order
