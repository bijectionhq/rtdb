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

def groupIssueOf : Misshapen → Aggregates.GroupIssue
  | .Term => .unknownTerm
  | .Arity => .arity

def resumptionOf : Resumption → Aggregates.GroupResumption
  | .Forbidden => .forbidden
  | .Recomputes => .recompute

theorem link_misshapen_spec (known shared : Bool) :
    (misshapen_spec known shared).map groupIssueOf = Aggregates.groupIssue known shared := by
  cases known <;> cases shared <;> rfl

theorem link_held_or_full_spec (bytes : Option Nat) :
    held_or_full_spec bytes = Aggregates.groupCharge bytes := by
  cases bytes <;> rfl

theorem link_pages_spec (pending : Bool) :
    pages_spec pending ↔ Aggregates.groupPaged pending = true := by
  cases pending <;> simp [pages_spec, Aggregates.groupPaged]

theorem link_resumption_spec (paged : Bool) :
    resumptionOf (resumption_spec paged) = Aggregates.groupResumption paged := by
  cases paged <;> simp [resumption_spec, resumptionOf, Aggregates.groupResumption]

theorem erasure_blocks_group_resumption (pending paged : Bool)
    (permission : paged = true ↔ pages_spec pending) :
    resumptionOf (resumption_spec paged) = .forbidden ↔ pending = true := by
  rw [link_pages_spec] at permission
  have same : paged = Aggregates.groupPaged pending := by
    cases paged <;> cases pending <;> simp_all [Aggregates.groupPaged]
  rw [link_resumption_spec, same, Aggregates.pending_blocks_group_pages]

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

#print axioms link_misshapen_spec
#print axioms link_held_or_full_spec
#print axioms link_pages_spec
#print axioms link_resumption_spec
#print axioms erasure_blocks_group_resumption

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
#print axioms link_page_end
#print axioms delivered_slice
#print axioms link_merge_sum_spec
#print axioms sums_merge_across_pages

end RTDB.Link.whole_answer
