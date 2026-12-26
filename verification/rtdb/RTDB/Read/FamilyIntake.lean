import Std

namespace RTDB.Read.FamilyIntake

/-- The intake is the last birth the scan may visit.
A cursor within a member names a positive birth epoch. -/
def admitted (sameRequest : Bool) (issued revision intake epoch member : Nat) (positioned : Bool) : Prop :=
  sameRequest = true ∧ issued = revision ∧ member ≤ intake ∧ intake ≤ epoch ∧
    (positioned = false ∨ 0 < member)

/-- Later births preserve a cursor at its original intake.
Changing the retirement revision invalidates it even if the named member survives. -/
theorem stable_intake {sameRequest positioned : Bool} {issued revision intake epoch member later next : Nat}
    (valid : admitted sameRequest issued revision intake epoch member positioned)
    (grows : epoch ≤ later) :
    (admitted sameRequest issued next intake later member positioned ↔ next = revision) ∧
    ∀ born, epoch < born → ¬ admitted sameRequest issued next intake later born positioned := by
  obtain ⟨same, rfl, within, taken, position⟩ := valid
  constructor
  · constructor
    · intro resumed
      exact resumed.2.1.symm
    · intro unchanged
      exact ⟨same, unchanged.symm, within, Nat.le_trans taken grows, position⟩
  · intro born after resumed
    exact Nat.not_lt_of_ge (Nat.le_trans resumed.2.2.1 taken) after

end RTDB.Read.FamilyIntake
