import RTDB.Link.Generated
import RTDB.Query.Relational
import RTDB.Query.Operators

namespace RTDB.Link.three_valued

/-- The contract of `truth::and` is the strong Kleene conjunction. -/
theorem link_and : ∀ left right : Option Bool,
    RTDB.Link.three_valued.and left right = RTDB.Query.Relational.conj left right := by
  intro left right
  rcases left with _ | _ | _ <;> rcases right with _ | _ | _ <;>
    simp [RTDB.Link.three_valued.and, RTDB.Link.three_valued.conjunction, RTDB.Link.three_valued.rank,
      RTDB.Query.Relational.conj, RTDB.Query.Relational.rank]

theorem link_or : ∀ left right : Option Bool,
    RTDB.Link.three_valued.or left right = RTDB.Query.Relational.disj left right := by
  intro left right
  rcases left with _ | _ | _ <;> rcases right with _ | _ | _ <;>
    simp [RTDB.Link.three_valued.or, RTDB.Link.three_valued.disjunction, RTDB.Link.three_valued.rank,
      RTDB.Query.Relational.disj, RTDB.Query.Relational.rank]

theorem link_not : ∀ truth : Option Bool,
    RTDB.Link.three_valued.not truth = RTDB.Query.Relational.neg truth := by
  intro truth
  rcases truth with _ | _ | _ <;>
    simp [RTDB.Link.three_valued.not, RTDB.Link.three_valued.negation, RTDB.Query.Relational.neg]

/-- The contract of `truth::absorbs` is `Relational.absorbs`, so by `absorbs_iff` the short-circuit paths read the
right operand exactly when the connective's answer can still depend on it. -/
theorem link_absorbs : ∀ (conjunctive : Bool) (left : Option Bool),
    RTDB.Link.three_valued.absorbs conjunctive left = RTDB.Query.Relational.absorbs conjunctive left := by
  intro conjunctive left
  cases conjunctive <;> cases left <;>
    simp [RTDB.Link.three_valued.absorbs, RTDB.Link.three_valued.absorbing, RTDB.Query.Relational.absorbs]

/-- The contract of `truth::compared` is the null rule of `Relational.compared` (`compared_decided`). -/
theorem link_compared (relation : RTDB.Query.Relational.Comparison) (order : Option Ordering) :
    RTDB.Link.three_valued.compared relation order = RTDB.Query.Relational.decided relation order := by
  cases order with
  | none => rfl
  | some o =>
    cases relation <;> cases o <;>
      simp [RTDB.Link.three_valued.compared, RTDB.Link.three_valued.comparison, RTDB.Link.three_valued.holds,
        RTDB.Query.Relational.decided, RTDB.Query.Relational.Comparison.holds]

/-- The row contract of `truth::within_words` is `Relational.membership`, which `within_membership` shows is `IN`. -/
theorem link_membership (absent present matched : Bool) :
    RTDB.Link.three_valued.membership absent present matched
      = RTDB.Query.Relational.membership absent present matched := by
  cases absent <;> cases present <;> cases matched <;>
    simp [RTDB.Link.three_valued.membership, RTDB.Query.Relational.membership]

/-- What a filter's stage keeps of its page is what `Relational.select` keeps. Verus `truth_rows` proves that the bit of
each row is `admitted` of its truth, and `Read.Answer.filtered_is_where` carries it from the page to the answer. -/
theorem link_admitted (truth : Option Bool) :
    RTDB.Link.three_valued.admitted truth ↔ RTDB.Query.Relational.admits truth = true := by
  rcases truth with _ | _ | _ <;> simp [RTDB.Link.three_valued.admitted, RTDB.Query.Relational.admits]

#print axioms link_admitted
#print axioms link_and
#print axioms link_or
#print axioms link_not
#print axioms link_compared
#print axioms link_membership

/-- `truth::absent_equality` is `Operators.absentEquality`, the rule `keyEq` and `inner_join_keys_present` use. -/
theorem link_absent_equality (nulls : RTDB.Query.Operators.NullEquality) (leftAbsent rightAbsent : Bool) :
    RTDB.Link.three_valued.absent_equality nulls leftAbsent rightAbsent
      = RTDB.Query.Operators.absentEquality nulls leftAbsent rightAbsent := by
  cases nulls <;> cases leftAbsent <;> cases rightAbsent <;> rfl

end RTDB.Link.three_valued
