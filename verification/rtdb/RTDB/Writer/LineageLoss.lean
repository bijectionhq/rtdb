import Std

set_option autoImplicit false

/-! A lineage mask can retry a shorter prefix for unread evidence.
An irrecoverable loss remains reportable regardless of how the prefix was chosen.
On restore the last series of a table may itself have been erased. -/

namespace RTDB.Writer.LineageLoss

def deadline (held : Option Int) (next : Int) : Int :=
  match held with
  | none => next
  | some old => min old next

def countLoss (gone unread : Nat) : Prop := gone ≠ 0 ∨ unread ≠ 0

def overflow (unread : Nat) : Prop := unread ≠ 0

def retry {T : Type} (shorter : Option T) (unread : Nat) : Option T :=
  if unread = 0 then none else shorter

def afterCut (erased position : Nat) : Prop := position < erased

def warn (forgotten : Bool) (erased : Option Nat) (position : Nat) : Prop :=
  forgotten = true ∨ ∃ atCut, erased = some atCut ∧ afterCut atCut position

theorem deadline_bounds_both (old next : Int) :
    deadline (some old) next ≤ old ∧ deadline (some old) next ≤ next := by
  exact ⟨Int.min_le_left old next, Int.min_le_right old next⟩

theorem retry_keeps_exact_prefix {T : Type} (shorter : Option T) (unread : Nat) (prefix : T) :
    retry shorter unread = some prefix ↔ overflow unread ∧ shorter = some prefix := by
  by_cases empty : unread = 0 <;> simp [retry, overflow, empty]

theorem settled_loss {T : Type} {shorter : Option T} {gone unread : Nat}
    (done : retry shorter unread = none) (lost : countLoss gone unread) :
    gone ≠ 0 ∨ (shorter = none ∧ overflow unread) := by
  rcases lost with goneToo | missed
  · exact Or.inl goneToo
  · exact Or.inr ⟨by simpa [retry, missed] using done, missed⟩

theorem retired_warns_all (erased : Option Nat) (position : Nat) :
    warn true erased position := Or.inl rfl

theorem surviving_series_warns_exactly_after_cut (erased position : Nat) :
    warn false (some erased) position ↔ afterCut erased position := by
  simp [warn]

end RTDB.Writer.LineageLoss
