namespace RTDB.Serve.SimValues

def admissible (value : Nat) : Prop := value < 1001

def delay (micros : Nat) : Nat := min micros (2 ^ 64 - 1)

def delta (current earlier : Nat) : Nat := current - earlier

/-- After the common prefix ends, only a longer trace can have an unmatched effect. -/
def endMismatch (common left right : Nat) : Option Nat :=
  if common < max left right then some common else none

theorem endpoints : admissible 0 ∧ admissible 1000 ∧ ¬ admissible 1001 := by
  unfold admissible
  omega

theorem delay_exact (n : Nat) : delay n = n ↔ n < 2 ^ 64 := by
  unfold delay
  omega

theorem delta_recovers (current earlier : Nat) (h : earlier ≤ current) :
    earlier + delta current earlier = current := by
  unfold delta
  omega

theorem prefix_agreement (left right : Nat) :
    endMismatch (min left right) left right = none ↔ left = right := by
  unfold endMismatch
  split <;> simp_all <;> omega

end RTDB.Serve.SimValues
