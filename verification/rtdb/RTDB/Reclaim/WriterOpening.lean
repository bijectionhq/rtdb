import Std

set_option autoImplicit false

namespace RTDB.Reclaim.WriterOpening

/-- Staging preserves the exact catalog at a position within the applied prefix. -/
def staging {T : Type} (root : Nat × T) (head : Nat) : Option (Nat × T) :=
  if head < root.1 then none else some root

theorem staged_exactly {T : Type} (proposed accepted : Nat × T) (head : Nat) :
    staging proposed head = some accepted ↔ proposed.1 ≤ head ∧ proposed = accepted := by
  by_cases future : head < proposed.1
  · simp [staging, future, Nat.not_le.mpr future]
  · simp [staging, future, Nat.le_of_not_gt future]

theorem at_the_head {T : Type} (catalog : T) (head : Nat) :
    staging (head, catalog) head = some (head, catalog) := by
  simp [staging]

theorem no_catalog_substitution {T : Type} (left right : T) (cut head : Nat)
    (different : left ≠ right) :
    staging (cut, left) head ≠ some (cut, right) := by
  simp [staged_exactly, different]

end RTDB.Reclaim.WriterOpening
