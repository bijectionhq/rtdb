import RTDB.Link.Generated
import RTDB.Query.Relational

namespace RTDB.Link.decimal_order

/-- The spec's power of ten is `10 ^ exponent`. -/
theorem ten_to_pow : ∀ exponent : Nat, RTDB.Link.decimal_order.ten_to exponent = 10 ^ exponent
  | 0 => by
    rw [RTDB.Link.decimal_order.ten_to]
    simp
  | exponent + 1 => by
    rw [RTDB.Link.decimal_order.ten_to, ten_to_pow exponent]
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

end RTDB.Link.decimal_order
