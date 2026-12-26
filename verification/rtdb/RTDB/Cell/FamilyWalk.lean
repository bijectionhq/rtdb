import RTDB.Read.FamilyIntake

namespace RTDB.Cell.FamilyWalk

open RTDB.Read.FamilyIntake

/-- Missing authorization refuses. A missing route still permits the independent head check. -/
def admitsEvidence (required : Bool) (observed : Option Bool) : Prop :=
  observed = some true ∨ (required = false ∧ observed = none)

def parkedRead (held asked : Nat) (coverage route : Option Bool) (answer : Option Nat) (cut : Nat) : Prop :=
  namesMember held asked ∧ admitsEvidence true coverage ∧ admitsEvidence false route ∧ holdsHead answer cut

theorem a_parked_read_requires_coverage {held asked cut : Nat} {coverage route : Option Bool} {answer : Option Nat}
    (read : parkedRead held asked coverage route answer cut) :
    coverage = some true ∧ route ≠ some false := by
  obtain ⟨_, grant, localRoute, _⟩ := read
  cases coverage <;> cases route <;> simp_all [admitsEvidence]

theorem one_roster_and_round_cannot_open_two_cuts {held first second a b : Nat}
    {coverage route : Option Bool} {answer : Option Nat}
    (left : parkedRead held first coverage route answer a)
    (right : parkedRead held second coverage route answer b) :
    first = second ∧ a = b := by
  obtain ⟨l, _, _, x⟩ := left
  obtain ⟨r, _, _, y⟩ := right
  unfold namesMember at l r
  unfold holdsHead at x y
  exact ⟨l.symm.trans r, Option.some.inj (x.symm.trans y)⟩

end RTDB.Cell.FamilyWalk
