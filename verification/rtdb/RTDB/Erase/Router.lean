import Std

namespace RTDB.Erase.Router

/-- Missing history widens the set of affected places irreversibly. -/
def unknown (prior found lacks : Bool) : Prop :=
  prior = true ∨ found = false ∨ lacks = true

def includes (uncertain named : Bool) : Prop :=
  uncertain = true ∨ named = true

theorem omission_requires_complete_history (prior found lacks result named : Bool)
    (step : result = true ↔ unknown prior found lacks)
    (omitted : ¬ includes result named) :
    prior = false ∧ found = true ∧ lacks = false ∧ named = false := by
  have complete : ¬ unknown prior found lacks := fun uncertain => omitted (Or.inl (step.mpr uncertain))
  have absent : named ≠ true := fun present => omitted (Or.inr present)
  cases prior <;> cases found <;> cases lacks <;> cases named <;> simp_all [unknown]

def maySkip (named tainted : Bool) : Prop :=
  named = true ∧ tainted = true

def taintValid (taint commit : Nat) (strict : Bool) : Prop :=
  taint ≤ commit ∧ (strict = true → taint = commit)

def eraseValid (count : Nat) (ends kept : Bool) : Prop :=
  0 < count ∧ ends = true ∧ kept = false

def earlier (position commit : Nat) : Prop :=
  position < commit

theorem exact_erase (taint commit position count : Nat) (ends kept tainted : Bool)
    (current : taintValid taint commit true) (shape : eraseValid count ends kept)
    (past : earlier position commit) :
    ¬ maySkip false tainted ∧ position < taint ∧ count ≠ 0 ∧ ends = true ∧ kept = false := by
  rw [current.2 rfl]
  exact ⟨by simp [maySkip], past, Nat.ne_of_gt shape.1, shape.2⟩

end RTDB.Erase.Router
