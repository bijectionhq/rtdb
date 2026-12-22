import RTDB.Link.Generated
import RTDB.Query.Relational

namespace RTDB.Link.scalar_order

/-- `scalar_order::int_order`, the contract of `integers`, is `Relational.byValue` over the integers. -/
theorem link_int_order (left right : Int) :
    RTDB.Link.scalar_order.int_order left right = RTDB.Query.Relational.byValue left right := by
  unfold RTDB.Link.scalar_order.int_order RTDB.Query.Relational.byValue
  by_cases lr : left < right
  · simp [lr]
  · by_cases rl : right < left
    · simp [lr, rl]
    · simp [lr, rl]

/-- `scalar_order::bool_order`, the contract of `bools`, is `Relational.boolOrder`. -/
theorem link_bool_order (left right : Bool) :
    RTDB.Link.scalar_order.bool_order left right = RTDB.Query.Relational.boolOrder left right := by
  cases left <;> cases right <;> simp [RTDB.Link.scalar_order.bool_order, RTDB.Query.Relational.boolOrder,
    link_int_order]

/-- `scalar_order::then_order`, the contract of `then`, is `Ordering.then`. -/
theorem link_then_order (first second : Ordering) :
    RTDB.Link.scalar_order.then_order first second = first.then second := by
  cases first <;> cases second <;> rfl

#print axioms link_int_order
#print axioms link_bool_order
#print axioms link_then_order

end RTDB.Link.scalar_order
