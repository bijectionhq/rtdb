import RTDB.Erase.RetirementReview

set_option autoImplicit false

namespace RTDB.Erase.SettledFamily

open RTDB.Erase.RetirementReview

/-- Each pair records disposal and proof of the birth root, respectively. -/
def allMembers (forks : List (Bool × Bool)) : Prop :=
  ∀ fork ∈ forks, fork.1 = true ∨ fork.2 = true

def rechecked (late : List (Bool × Bool)) (forgets : Bool) : Prop :=
  if forgets then late = [] else allMembers late

inductive Answer where
  | free
  | held
  | unknown

def admits (reply : Option Answer) (forgets : Bool) : Prop :=
  reply ≠ some .held ∧ (forgets = true → reply ≠ some .unknown)

theorem a_live_join_requires_birth_evidence {forks : List (Bool × Bool)}
    (answered : allMembers forks) {readings : List Reading}
    (member : (false, (firstProof readings).isSome) ∈ forks) (position : Nat) :
    ∃ r ∈ readings, r.position = imageSource (firstProof readings) position ∧
      (r.clean = true ∨ r.walked = true) := by
  exact live_member_has_a_witness (counted := none) (ended := false) (readings := readings)
    position (by simp) rfl (fun _ => answered _ member)

theorem retirement_needs_complete_deadlines (late : List (Bool × Bool)) (reply : Option Answer) :
    rechecked late true ∧ admits reply true ↔ late = [] ∧ (reply = none ∨ reply = some .free) := by
  cases reply with
  | none => simp [rechecked, admits]
  | some answer => cases answer <;> simp [rechecked, admits]

theorem retirement_implies_record (late : List (Bool × Bool)) (reply : Option Answer)
    (retirement : rechecked late true ∧ admits reply true) :
    rechecked late false ∧ admits reply false := by
  obtain ⟨rfl, disposed | free⟩ := (retirement_needs_complete_deadlines late reply).mp retirement
  · simp [rechecked, allMembers, admits, disposed]
  · simp [rechecked, allMembers, admits, free]

theorem clean_birth_is_not_a_deadline_read :
    rechecked [(false, true)] false ∧ ¬ rechecked [(false, true)] true := by
  simp [rechecked, allMembers]

end RTDB.Erase.SettledFamily
