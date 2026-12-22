import RTDB.Link.Generated
import RTDB.Query.Relational
import RTDB.Query.Operators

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

/-- The contract of `truth::absorbs` is `Relational.absorbs`, so by `absorbs_iff` the short-circuit paths read the
right operand exactly when the connective's answer can still depend on it. -/
theorem link_absorbs : ∀ (conjunctive : Bool) (left : Option Bool),
    RTDB.Link.three_valued.absorbs conjunctive left = RTDB.Query.Relational.absorbs conjunctive left := by
  decide

/-- The contract of `truth::compared` is the null rule of `Relational.compared` (`compared_decided`). -/
theorem link_compared (relation : RTDB.Query.Relational.Comparison) (order : Option Ordering) :
    RTDB.Link.three_valued.compared relation order = RTDB.Query.Relational.decided relation order := by
  cases order with
  | none => rfl
  | some o => cases relation <;> cases o <;> rfl

/-- The contract of `truth::holds_partial` is `Relational.Comparison.holdsPartial`: under the IEEE predicate relation
unordered operands satisfy only `<>`, so `predicated`, `nan_equals_nothing` and `predicate_coarsens_key` hold of the
typed predicate path (`typed::filter::Compare::holds_partial`). -/
theorem link_holds_partial (relation : RTDB.Query.Relational.Comparison) (order : Option Ordering) :
    RTDB.Link.three_valued.holds_partial relation order
      = RTDB.Query.Relational.Comparison.holdsPartial relation order := by
  cases order with
  | none => cases relation <;> rfl
  | some o => cases relation <;> cases o <;> rfl

/-- The row contract of `truth::within_words` is `Relational.membership`, which `within_membership` shows is `IN`. -/
theorem link_membership (absent present matched : Bool) :
    RTDB.Link.three_valued.membership absent present matched
      = RTDB.Query.Relational.membership absent present matched := by
  cases absent <;> cases present <;> cases matched <;> rfl

/-- `truth::absent_equality` is `Operators.absentEquality`, the rule `keyEq` and `inner_join_keys_present` use. -/
theorem link_absent_equality (nulls : RTDB.Query.Operators.NullEquality) (leftAbsent rightAbsent : Bool) :
    RTDB.Link.three_valued.absent_equality nulls leftAbsent rightAbsent
      = RTDB.Query.Operators.absentEquality nulls leftAbsent rightAbsent := by
  cases nulls <;> cases leftAbsent <;> cases rightAbsent <;> rfl

end RTDB.Link.three_valued
