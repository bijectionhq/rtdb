import RTDB.Link.Generated
import RTDB.Trust.DialBudget

namespace RTDB.Link.dial_budget

open RTDB.Trust.DialBudget

theorem link_may_dial (left : Nat) : may_dial left ↔ positive left := by
  unfold may_dial positive
  omega

theorem retry_uses_original_deadline {start budget ceiling resolved retry : Nat}
    (ordered : start ≤ resolved ∧ resolved ≤ retry)
    (live : may_dial (min (start + budget) ceiling - retry)) :
    let deadline := min (start + budget) ceiling
    may_dial (deadline - resolved) ∧
      retry - start + (deadline - retry) ≤ budget ∧
      deadline - retry + (retry - resolved) = deadline - resolved := by
  simp only [link_may_dial] at live ⊢
  exact remaining_at_retry ordered live

theorem no_later_retry {deadline first later : Nat} (ordered : first ≤ later)
    (spent : ¬ may_dial (deadline - first)) : ¬ may_dial (deadline - later) := by
  simp only [link_may_dial] at spent ⊢
  exact once_spent ordered spent

#print axioms link_may_dial
#print axioms retry_uses_original_deadline
#print axioms no_later_retry

end RTDB.Link.dial_budget
