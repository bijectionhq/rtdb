import Std

set_option autoImplicit false

/-! A lineage mask can retry a shorter prefix for unread evidence.
An irrecoverable loss remains reportable regardless of how the prefix was chosen.
On restore the last series of a table may itself have been erased. -/

namespace RTDB.Writer.LineageLoss

def resolved {T : Type} : Option (T × Bool) → Option T
  | some (mark, false) => some mark
  | some (_, true) => none
  | none => none

def afterModels {T E : Type} (prefix : T) : Except E Bool → Except E (Option T)
  | .error reason => .error reason
  | .ok true => .ok none
  | .ok false => .ok (some prefix)

/-- The prefix passed to the mask writer still belongs to the resolved reading.
An erase of a model invalidates the prefix even when its own ledger write succeeded. -/
theorem record_requires_same_resolved_capture {M T E : Type}
    {reading : Option (M × Bool)} {mark : M} (pending : M → T)
    {changed : Except E Bool} {prefix : T}
    (caught : resolved reading = some mark)
    (record : afterModels (pending mark) changed = .ok (some prefix)) :
    reading = some (mark, false) ∧ changed = .ok false ∧ prefix = pending mark := by
  constructor
  · cases reading with
    | none => simp [resolved] at caught
    | some sample =>
      obtain ⟨observed, debt⟩ := sample
      cases debt <;> simp [resolved] at caught
      exact congrArg (fun m => some (m, false)) caught
  · cases changed with
    | error => simp [afterModels] at record
    | ok wrote =>
      cases wrote <;> simp [afterModels] at record
      exact ⟨rfl, record.symm⟩

theorem failed_model_erase_refuses_record {T E : Type} (prefix : T) (failure : E) :
    afterModels prefix (.error failure) = .error failure := rfl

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

def collectDeadlines (held : Int) (later : List Int) : Int :=
  later.foldl (fun old next => deadline (some old) next) held

theorem covers_every_inherited_deadline (held : Int) (later : List Int) :
    collectDeadlines held later ≤ held ∧
      ∀ value ∈ later, collectDeadlines held later ≤ value := by
  induction later generalizing held with
  | nil => simp [collectDeadlines]
  | cons next rest ih =>
    let combined := deadline (some held) next
    have remain := ih combined
    have pair := deadline_bounds_both held next
    refine ⟨Int.le_trans remain.1 pair.1, ?_⟩
    intro value member
    rcases List.mem_cons.mp member with rfl | tail
    · exact Int.le_trans remain.1 pair.2
    · exact remain.2 value tail

#print axioms record_requires_same_resolved_capture
#print axioms failed_model_erase_refuses_record
#print axioms covers_every_inherited_deadline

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
