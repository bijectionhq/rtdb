import Std

/-! A staged row overlay pays for both lists before combining edits at equal keys.
A staged instant overlay has its own table storage and cannot stamp the acceptance time. -/

namespace RTDB.Query.StagedAdmission

def editBudget (added removed limit : Nat) : Prop := added + removed ≤ limit

def storage (instant : Bool) (rows series limit : Nat) : Prop :=
  if instant then rows = 0 ∧ series ≤ limit else series = 0

def lifetime (expires accepted absolute relative : Bool) : Prop :=
  accepted = false ∧ (expires = false → absolute = false ∧ relative = false)

theorem every_input_edit_counts {α : Type} (added removed : List α) (limit : Nat) :
    editBudget added.length removed.length limit ↔ (removed ++ added).length ≤ limit := by
  simp [editBudget, Nat.add_comm]

theorem mixed_storage_refused (instant : Bool) {rows series : Nat} (limit : Nat)
    (hasRows : 0 < rows) (hasSeries : 0 < series) : ¬storage instant rows series limit := by
  cases instant <;> simp [storage, Nat.ne_of_gt hasRows, Nat.ne_of_gt hasSeries]

theorem staged_samples_are_unaccepted (expires absolute relative : Bool) :
    ¬lifetime expires true absolute relative := by
  simp [lifetime]

end RTDB.Query.StagedAdmission
