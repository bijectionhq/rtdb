import Logkeeper.Fold

set_option autoImplicit false

namespace RTDB.System.Multi.ReaderRelease

open _root_.Logkeeper.Fold.Fold

/-- The guarded subtraction in replay_order::after_trim is reached only for
a positive floor. An anchor at any other position requires a fresh open. -/
theorem checkpoint_decision (requested : Nat) (verify : Option Nat) (target floor : Nat) :
    afterTrim requested verify target floor =
      if floor ≤ requested then .unavailable
      else if target < floor - 1 then .unavailable
      else if requested = floor - 1 ∧ verify = some (floor - 1) then .retainPrefix
      else .restart := by
  by_cases stale : floor ≤ requested
  · have ne : floor ≠ requested + 1 := by omega
    simp [afterTrim, stale, ne, Nat.not_lt_of_ge stale]
  have progress : requested < floor := by omega
  by_cases short : target < floor - 1
  · have impossible : ¬ (requested ≤ target ∧ floor = requested + 1) := by omega
    simp [afterTrim, stale, short, impossible, Nat.not_le_of_lt short]
  have enough : floor - 1 ≤ target := by omega
  by_cases same : requested = floor - 1
  · have next : floor = requested + 1 := by omega
    have fits : requested ≤ target := by omega
    unfold afterTrim
    rw [if_neg stale, if_neg short, if_pos (show requested < floor ∧ floor - 1 ≤ target from ⟨progress, enough⟩)]
    rw [← same]
    simp [fits, next]
  · have ne : floor ≠ requested + 1 := by omega
    simp [afterTrim, stale, short, same, ne, progress, enough]

end RTDB.System.Multi.ReaderRelease
