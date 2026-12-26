import Std

namespace RTDB.Writer.BasisHeld

def below (basis : Nat) (frontier : Option Nat) : Prop :=
  basis < frontier.getD 0

/-- A guard below the raised floor restarts there.
Only a retired erase past that check forces a restart at the head. -/
def retry (basis : Nat) (raised retired : Option Nat) (head : Nat) : Option Nat :=
  if basis < raised.getD 0 then raised
  else if basis < retired.getD 0 then some head
  else none

/-- Both frontiers constrain the witness, as does the latest cut. -/
def held (basis latest : Nat) (raised retired : Option Nat) : Prop :=
  max (raised.getD 0) (retired.getD 0) ≤ basis ∧ basis ≤ latest

theorem guard_and_witness_agree {basis head : Nat} (ordered : basis ≤ head)
    (raised retired : Option Nat) :
    retry basis raised retired head = none ↔ held basis head raised retired := by
  by_cases low : basis < raised.getD 0
  · have present : raised ≠ none := by
      intro absent
      simp [absent] at low
    simp [retry, held, low, present] <;> omega
  · by_cases lost : basis < retired.getD 0 <;> simp [retry, held, low, lost] <;> omega

theorem retired_erase_blocks_witness {basis head edge : Nat} (past : below basis (some edge))
    (raised : Option Nat) : ¬ held basis head raised (some edge) := by
  simp [below] at past
  simp [held] <;> omega

end RTDB.Writer.BasisHeld
