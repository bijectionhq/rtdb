import RTDB.Link.Generated
import RTDB.Query.Relational

namespace RTDB.Link.three_valued

/-- The contract of `truth::and` is the strong Kleene conjunction. -/
theorem link_and : ∀ left right : Option Bool,
    RTDB.Link.three_valued.and left right = RTDB.Query.Relational.conj left right := by
  decide

theorem link_or : ∀ left right : Option Bool,
    RTDB.Link.three_valued.or left right = RTDB.Query.Relational.disj left right := by
  decide

theorem link_not : ∀ truth : Option Bool,
    RTDB.Link.three_valued.not truth = RTDB.Query.Relational.neg truth := by
  decide

end RTDB.Link.three_valued
