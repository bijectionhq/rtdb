import RTDB.Link.Generated
import RTDB.Query.Aggregates
import RTDB.Query.Semantics

namespace RTDB.Link.whole_answer

open RTDB.Query

theorem link_page_end (start size len : Nat) :
    page_end start size len = Semantics.sliceEnd start size len := by
  unfold page_end Semantics.sliceEnd
  split <;> omega

theorem delivered_slice {α : Type} (rows : List α) (start size : Nat) (within : start ≤ rows.length) :
    (rows.drop start).take (page_end start size rows.length - start) = Semantics.slice start (some size) rows := by
  rw [link_page_end, Semantics.slice_by_end]
  simp only [Semantics.sliceStart, Nat.min_eq_left within]

theorem link_merge_sum_spec (left right : Option Int) :
    merge_sum_spec left right = Aggregates.combine left right := by
  cases left <;> cases right <;> rfl

theorem sums_merge_across_pages (xs ys : List (Option Int)) :
    merge_sum_spec (Aggregates.sum xs) (Aggregates.sum ys) = Aggregates.sum (xs ++ ys) := by
  rw [link_merge_sum_spec, Aggregates.sum_append]

#print axioms link_page_end
#print axioms delivered_slice
#print axioms link_merge_sum_spec
#print axioms sums_merge_across_pages

end RTDB.Link.whole_answer
