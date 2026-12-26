import Std
import RTDB.Read.SectionHistory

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

def batch (count tail : Nat) : Prop :=
  0 < count ∧ tail = 0

def follows (order : Option Bool) : Prop :=
  order ≠ some false

/-- A standalone erase contains at least one pair, ends on a pair boundary and cannot repeat
or reverse the generation at any step where a predecessor exists. -/
theorem standalone_erase {count tail : Nat} {increasing : Bool}
    (shape : batch count tail) (step : follows (some increasing)) :
    2 ≤ 2 * count + tail ∧ 2 * count + tail = 2 * count ∧ increasing = true := by
  have more := shape.1
  have whole := shape.2
  exact ⟨by omega, by omega, by simpa [follows] using step⟩

def lifecycle (generation whole : Bool) : Prop :=
  generation = true ∧ whole = true

def standing (dropped same : Bool) : Prop :=
  dropped = false ∧ same = true

def deadline (now legal : Int) (waiting : Option Int) : Int :=
  max now (min legal (waiting.getD legal))

theorem inherits_earlier_deadline {now legal parent : Int} (valid : now ≤ legal) :
    now ≤ deadline now legal (some parent) ∧ deadline now legal (some parent) ≤ legal ∧
    (parent ≤ now → deadline now legal (some parent) = now) ∧
    (now ≤ parent → deadline now legal (some parent) ≤ parent) := by
  simp [deadline, Int.min_def, Int.max_def] <;> grind

/-- Neither an obsolete generation nor a gap in the row's history can spare a model of its table. -/
theorem takes_obsolete_or_uncertain_model {dropped same current uncertain named here byUnit : Bool}
    (table : current = true ↔ standing dropped same) (place : here = true ↔ includes uncertain named)
    (atRisk : dropped = true ∨ same = false ∨ uncertain = true) :
    RTDB.Read.SectionHistory.takesModel byUnit true current here = true := by
  apply RTDB.Read.SectionHistory.no_erased_sample_keeps_its_model rfl
  intro live
  have present := table.mp live
  apply place.mpr
  simp [standing] at present
  simp [present.1, present.2] at atRisk
  exact Or.inl atRisk

theorem exact_erase (taint commit position count : Nat) (ends kept tainted : Bool)
    (current : taintValid taint commit true) (shape : eraseValid count ends kept)
    (past : earlier position commit) :
    ¬ maySkip false tainted ∧ position < taint ∧ count ≠ 0 ∧ ends = true ∧ kept = false := by
  rw [current.2 rfl]
  exact ⟨by simp [maySkip], past, Nat.ne_of_gt shape.1, shape.2⟩

theorem replayable_pair {taint commit position count : Nat} {generation whole ends kept : Bool}
    (row : lifecycle generation whole) (current : taintValid taint commit true)
    (shape : eraseValid count ends kept) (past : earlier position commit) :
    generation = true ∧ whole = true ∧ position < taint ∧ count ≠ 0 ∧ ends = true ∧ kept = false :=
  ⟨row.1, row.2, (exact_erase taint commit position count ends kept true current shape past).2⟩

end RTDB.Erase.Router
