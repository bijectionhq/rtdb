import RTDB.Link.Generated
import RTDB.Query.Aggregates

namespace RTDB.Link.whole_answer

open RTDB.Query

theorem link_merge_sum_spec (left right : Option Int) :
    merge_sum_spec left right = Aggregates.combine left right := by
  cases left <;> cases right <;> rfl

theorem sums_merge_across_pages (xs ys : List (Option Int)) :
    merge_sum_spec (Aggregates.sum xs) (Aggregates.sum ys) = Aggregates.sum (xs ++ ys) := by
  rw [link_merge_sum_spec, Aggregates.sum_append]

#print axioms link_merge_sum_spec
#print axioms sums_merge_across_pages

end RTDB.Link.whole_answer
