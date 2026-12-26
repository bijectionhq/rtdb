import Std

namespace RTDB.Read.FamilyIntake

/-- Visits, examined candidates, member bytes and returned hits have independent allowances. -/
def funded (visits rows bytes limit : Nat) : Prop :=
  0 < visits ∧ 0 < rows ∧ 0 < bytes ∧ 0 < limit

theorem funded_after_caps (visits rows bytes limit visitCap rowCap : Nat) :
    funded (min visits visitCap) (min rows rowCap) bytes limit ↔
      funded visits rows bytes limit ∧ 0 < visitCap ∧ 0 < rowCap := by
  simp only [funded, Nat.lt_min]
  constructor
  · rintro ⟨⟨v, vc⟩, ⟨r, rc⟩, b, l⟩
    exact ⟨⟨v, r, b, l⟩, vc, rc⟩
  · rintro ⟨⟨v, r, b, l⟩, vc, rc⟩
    exact ⟨⟨v, vc⟩, ⟨r, rc⟩, b, l⟩

/-- An exhausted request always carries a continuation, even on a drained roster. -/
def completed (drained : Bool) (visits rows : Nat) : Prop :=
  drained = true ∧ 0 < visits ∧ 0 < rows

theorem completed_after_work (drained : Bool) (visits rows used examined : Nat) :
    completed drained (visits - used) (rows - examined) ↔
      drained = true ∧ used < visits ∧ examined < rows := by
  cases drained <;> simp [completed] <;> omega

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
