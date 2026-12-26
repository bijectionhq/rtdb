import Std

namespace RTDB.Trust.DialBudget

def delimiter (byte : UInt8) : Prop := byte ∈ [47, 58, 91, 93]

def namedHost (port : Nat) (host : List UInt8) (blank : Bool) : Prop :=
  port ≠ 0 ∧ host.length > 0 ∧ ¬ blank ∧ ∀ byte ∈ host, ¬ delimiter byte

/-- No prefix or suffix can hide an embedded path, port or literal delimiter. -/
theorem embedded_delimiter (port : Nat) (left right : List UInt8) (byte : UInt8)
    (blank : Bool) (delimiterByte : delimiter byte) :
    ¬ namedHost port (left ++ byte :: right) blank := by
  intro accepted
  exact accepted.2.2.2 byte (by simp) delimiterByte

#print axioms embedded_delimiter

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
