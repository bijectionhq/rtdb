import RTDB.Link.Generated
import RTDB.Core.Resolve

namespace RTDB.Link.sql_resolution_candidate

open RTDB.Core.Resolve (BoundedAdd Resolver evaluate resolve applyOutcome aborted_preserves_state)

theorem link_release_candidate {Candidate Writes Error State Request Value : Type}
    [Nonempty Candidate] [Nonempty Writes] [Nonempty Error] (candidate : Candidate)
    (writes : Option Writes) (resolver : Resolver State Request Value Error)
    (head : State) (requests : List Request) :
    release_candidate candidate writes ((evaluate resolver head requests).map (fun _ => ())) =
      (match resolve resolver head requests with
        | .committed _ => .ok (candidate, writes)
        | .aborted error => .error error) := by
  cases decision : evaluate resolver head requests <;>
    simp [release_candidate, resolve, decision, Except.map]

theorem link_counter_sum_is_bounded (spec : BoundedAdd) (current : Int64) :
    counter_sum_is_bounded current.toInt spec.delta.toInt spec.min.toInt spec.max.toInt ↔
      ∃ result, spec.apply current = some result := by
  unfold counter_sum_is_bounded BoundedAdd.apply
  by_cases allowed : spec.min.toInt ≤ current.toInt + spec.delta.toInt ∧
      current.toInt + spec.delta.toInt ≤ spec.max.toInt <;> simp [allowed]

end RTDB.Link.sql_resolution_candidate
