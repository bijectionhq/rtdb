import RTDB.Link.Generated
import RTDB.Query.Aggregates
import RTDB.Query.Semantics
import RTDB.Query.WholeAggregate

namespace RTDB.Link.whole_answer

open RTDB.Query

theorem link_count_fits (prior delta : Int) :
    count_fits prior delta ↔ Aggregates.countFits prior delta := by
  unfold count_fits Aggregates.countFits
  omega

#print axioms link_count_fits
#print axioms Aggregates.a_count_can_be_reversed

theorem link_merge_sum_spec (left right : Option Int) :
    merge_sum_spec left right = Aggregates.combine left right := by
  cases left <;> cases right <;> rfl

theorem sums_merge_across_pages (xs ys : List (Option Int)) :
    merge_sum_spec (Aggregates.sum xs) (Aggregates.sum ys) = Aggregates.sum (xs ++ ys) := by
  rw [link_merge_sum_spec, Aggregates.sum_append]

open RTDB.Read.WholeAggregate in
def measureOf : Operation → Admission.Operation
  | .Count => .count
  | .Sum => .sum
  | .Extreme => .extreme

open RTDB.Read.WholeAggregate in
def termOf : Term → Admission.Term
  | .Wide => .wide
  | .Null => .null
  | .Nonnegative => .nonnegative
  | .Negative => .negative
  | .Float => .float
  | .Ordered => .ordered
  | .Unordered => .unordered

theorem link_accepted (op : Operation) (term : Term) (fragment : Bool) :
    accepted op term fragment ↔
      RTDB.Read.WholeAggregate.Admission.accepts (measureOf op) (termOf term) fragment = true := by
  cases op <;> cases term <;> cases fragment <;>
    simp [accepted, measureOf, termOf, RTDB.Read.WholeAggregate.Admission.accepts]

#print axioms link_accepted
#print axioms link_merge_sum_spec
#print axioms sums_merge_across_pages

end RTDB.Link.whole_answer
