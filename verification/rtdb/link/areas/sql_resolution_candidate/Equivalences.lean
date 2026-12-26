import RTDB.Link.Generated
import RTDB.Core.Resolve

namespace RTDB.Link.sql_resolution_candidate

open RTDB.Core.Resolve (BoundedAdd)

theorem link_counter_sum_is_bounded (spec : BoundedAdd) (current : Int64) :
    counter_sum_is_bounded current.toInt spec.delta.toInt spec.min.toInt spec.max.toInt ↔
      ∃ result, spec.apply current = some result := by
  unfold counter_sum_is_bounded BoundedAdd.apply
  by_cases allowed : spec.min.toInt ≤ current.toInt + spec.delta.toInt ∧
      current.toInt + spec.delta.toInt ≤ spec.max.toInt <;> simp [allowed]

theorem link_allows_step (spec : BoundedAdd) (current : Int64) (before live unexpired accepted : Bool) :
    allows_step before ⟨current.toInt, spec.delta.toInt, spec.min.toInt, spec.max.toInt, live, unexpired, accepted⟩ ↔
      spec.writesCell current before live unexpired accepted := by
  simp [allows_step, BoundedAdd.writesCell, link_counter_sum_is_bounded spec current, and_assoc]

def baseOf : BoundedAdd.Base → Base
  | .written => .Written
  | .opening => .Opening
  | .created => .Created

theorem link_base_spec (live : Bool) (written : Option Bool) :
    base_spec live written = (BoundedAdd.editBase live written).map baseOf := by
  cases written with
  | none => cases live <;> simp [base_spec, BoundedAdd.editBase, baseOf]
  | some alike => cases live <;> cases alike <;> simp [base_spec, BoundedAdd.editBase, baseOf]

#print axioms link_allows_step
#print axioms link_base_spec
#print axioms RTDB.Core.Resolve.conditional_write_is_bounded
#print axioms RTDB.Core.Resolve.creation_conflict_only

end RTDB.Link.sql_resolution_candidate
