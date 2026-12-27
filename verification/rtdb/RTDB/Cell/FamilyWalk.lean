import RTDB.Read.FamilyIntake

namespace RTDB.Cell.FamilyWalk

open RTDB.Read.FamilyIntake

/-- Missing authorization refuses. A missing route still permits the independent head check. -/
def admitsEvidence (required : Bool) (observed : Option Bool) : Prop :=
  observed = some true ∨ (required = false ∧ observed = none)

def parkedRead (coverage route : Option Bool) (answer : Option Nat) (cut : Nat) : Prop :=
  admitsEvidence true coverage ∧ admitsEvidence false route ∧ holdsHead answer cut

theorem a_parked_read_requires_coverage {cut : Nat} {coverage route : Option Bool} {answer : Option Nat}
    (read : parkedRead coverage route answer cut) :
    coverage = some true ∧ route ≠ some false := by
  obtain ⟨grant, localRoute, _⟩ := read
  cases coverage <;> cases route <;> simp_all [admitsEvidence]

theorem one_round_cannot_open_two_cuts {a b : Nat}
    {coverage route : Option Bool} {answer : Option Nat}
    (left : parkedRead coverage route answer a)
    (right : parkedRead coverage route answer b) :
    a = b := by
  obtain ⟨_, _, x⟩ := left
  obtain ⟨_, _, y⟩ := right
  unfold holdsHead at x y
  exact Option.some.inj (x.symm.trans y)

end RTDB.Cell.FamilyWalk
