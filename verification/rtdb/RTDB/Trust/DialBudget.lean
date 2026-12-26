import Std

namespace RTDB.Trust.DialBudget

def positive (remaining : Nat) : Prop := remaining ≠ 0

/-- A saturated deadline can shorten the budget.
Even the last admitted attempt has a positive balance paid from the original budget. -/
theorem remaining_at_retry {start budget ceiling resolved retry : Nat}
    (ordered : start ≤ resolved ∧ resolved ≤ retry)
    (live : positive (min (start + budget) ceiling - retry)) :
    let deadline := min (start + budget) ceiling
    positive (deadline - resolved) ∧
      retry - start + (deadline - retry) ≤ budget ∧
      deadline - retry + (retry - resolved) = deadline - resolved := by
  dsimp only
  unfold positive at *
  omega

theorem once_spent {deadline first later : Nat} (ordered : first ≤ later)
    (spent : ¬ positive (deadline - first)) : ¬ positive (deadline - later) := by
  unfold positive at *
  omega

#print axioms remaining_at_retry
#print axioms once_spent

end RTDB.Trust.DialBudget
