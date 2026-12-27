namespace RTDB.Serve.SimValues

def admissible (value : Nat) : Prop := value < 1001

/-- After the common prefix ends, only a longer trace can have an unmatched effect. -/
def endMismatch (common left right : Nat) : Option Nat :=
  if common < max left right then some common else none

theorem endpoints : admissible 0 ∧ admissible 1000 ∧ ¬ admissible 1001 := by
  unfold admissible
  omega

theorem prefix_agreement (left right : Nat) :
    endMismatch (min left right) left right = none ↔ left = right := by
  unfold endMismatch
  split <;> simp_all <;> omega

end RTDB.Serve.SimValues
