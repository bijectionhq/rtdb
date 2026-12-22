import Std

/-!
# A fork is refused for good only when no attempt can bear its child any more

A caller that forks under a child id it keeps has to know whether the same request can still succeed. One attempt that was
refused does not say so: another one, stalled, may hold an open edge on the parent, and an image that stands is adopted by a
retry even after the parent closed.

The answer is read from the child's create-only head slot. It is given once that slot holds an unborn fence or a drop. An
attempt that finds the parent closed and no image fences the slot first, so it and a stalled attempt compete for one
compare-and-swap. A step below is one such write, by any attempt, and a crash is a run that takes no further step.

* `a_final_refusal_lasts`: after the answer no run gives the child a head, and every retry gets the answer again.
* `a_closed_parent_is_answered`: with the parent closed and no image, one write reaches the answer or the child has a head.
* `a_closed_parent_alone_is_not_final` and `a_standing_image_can_still_be_born`: what the answer would hide without the slot.

A child that was born can end: by a drop, or by a terminal seal, a split or a declared loss (`ended`). A caller is told one of
three things: no fork was born and none will be, one was born and ended, or neither is known yet.

* `an_answer_lasts`: once a caller is told one of the first two, every later read says the same.
* `a_child_that_was_born_is_never_told_as_never`: an owner of a fork that ended is not told that it never existed.
* `the_owner_stays_known`: disposal records the end before it deletes the birth record, so a crash at any point leaves one of
  the two. `a_forget_without_a_record_loses_the_owner` is the order that loses both.

That the head slot is create-only, and that its fence lasts, is the contract of Logkeeper.
-/

namespace RTDB.Erase.ForkRefusal

inductive Slot where
  | empty
  | head
  | fenced
  | dropped
  | ended
  deriving DecidableEq

structure Fork where
  /-- The parent opens no edge any more. -/
  closed : Bool
  /-- An attempt under this child id holds an open edge. -/
  edge : Bool
  /-- The birth image of the child stands. -/
  image : Bool
  slot : Slot

inductive Step : Fork → Fork → Prop where
  | close {f : Fork} : Step f { f with closed := true }
  | openEdge {f : Fork} (opens : f.closed = false) : Step f { f with edge := true }
  | closeEdge {f : Fork} : Step f { f with edge := false }
  | write {f : Fork} (admitted : f.edge = true) : Step f { f with image := true }
  | bear {f : Fork} (written : f.image = true) (free : f.slot = .empty) : Step f { f with slot := .head }
  | drop {f : Fork} (born : f.slot = .head) : Step f { f with slot := .dropped }
  | finish {f : Fork} (born : f.slot = .head) : Step f { f with slot := .ended }
  | fence {f : Fork} (over : f.closed = true) (bare : f.image = false) (free : f.slot = .empty) : Step f { f with slot := .fenced }

inductive Run : Fork → Fork → Prop where
  | rest {f : Fork} : Run f f
  | next {f g h : Fork} (step : Step f g) (more : Run g h) : Run f h

/-- What `fork_id_spent` reads. -/
def spent (f : Fork) : Prop := f.slot = .fenced ∨ f.slot = .dropped

theorem step_keeps {f g : Fork} (step : Step f g) (over : spent f) : spent g := by
  cases step with
  | close => exact over
  | openEdge _ => exact over
  | closeEdge => exact over
  | write _ => exact over
  | bear _ free => rcases over with h | h <;> exact absurd (h.symm.trans free) (by decide)
  | drop born => rcases over with h | h <;> exact absurd (h.symm.trans born) (by decide)
  | finish born => rcases over with h | h <;> exact absurd (h.symm.trans born) (by decide)
  | fence _ _ free => rcases over with h | h <;> exact absurd (h.symm.trans free) (by decide)

/-- **The answer is final**, over every order of attempts, retries, crashes and disposals after it. -/
theorem a_final_refusal_lasts {f g : Fork} (run : Run f g) (over : spent f) : spent g ∧ g.slot ≠ .head := by
  induction run with
  | rest => exact ⟨over, fun born => by rcases over with h | h <;> exact absurd (h.symm.trans born) (by decide)⟩
  | next step _ ih => exact ih (step_keeps step over)

/-- **A caller of a closed parent is not left without an answer.** Another birth may hold the slot, or may have ended. -/
theorem a_closed_parent_is_answered {f : Fork} (over : f.closed = true) (bare : f.image = false) :
    f.slot = .head ∨ f.slot = .ended ∨ ∃ g, Run f g ∧ spent g := by
  cases slot : f.slot with
  | head => exact .inl rfl
  | ended => exact .inr (.inl rfl)
  | empty => exact .inr (.inr ⟨_, .next (.fence over bare slot) .rest, .inl rfl⟩)
  | fenced => exact .inr (.inr ⟨f, .rest, .inl slot⟩)
  | dropped => exact .inr (.inr ⟨f, .rest, .inr slot⟩)

/-! ## What a caller is told of the child -/

inductive Answer where
  /-- No fork was born under the id and none will be. -/
  | never
  /-- One was born and ended. -/
  | ended
  | unknown
  deriving DecidableEq

/-- What the replay of a fork answers from the child's head slot (`LifecycleRead::ForkBirth`). -/
def answer (f : Fork) : Answer :=
  match f.slot with
  | .fenced => .never
  | .dropped => .ended
  | .ended => .ended
  | .empty => .unknown
  | .head => .unknown

theorem a_step_keeps_the_answer {f g : Fork} (step : Step f g) (told : answer f ≠ .unknown) : answer g = answer f := by
  cases step with
  | close => rfl
  | openEdge _ => rfl
  | closeEdge => rfl
  | write _ => rfl
  | bear _ free => exact absurd (show answer f = .unknown by simp [answer, free]) told
  | drop born => exact absurd (show answer f = .unknown by simp [answer, born]) told
  | finish born => exact absurd (show answer f = .unknown by simp [answer, born]) told
  | fence _ _ free => exact absurd (show answer f = .unknown by simp [answer, free]) told

/-- **What a caller was told stays true.** -/
theorem an_answer_lasts {f g : Fork} (run : Run f g) (told : answer f ≠ .unknown) : answer g = answer f := by
  induction run with
  | rest => rfl
  | next step _ ih =>
    have same := a_step_keeps_the_answer step told
    exact (ih (by rw [same]; exact told)).trans same

def born (f : Fork) : Prop := f.slot = .head ∨ f.slot = .dropped ∨ f.slot = .ended

theorem a_step_keeps_a_birth {f g : Fork} (step : Step f g) (was : born f) : born g := by
  cases step with
  | close => exact was
  | openEdge _ => exact was
  | closeEdge => exact was
  | write _ => exact was
  | bear _ _ => exact .inl rfl
  | drop _ => exact .inr (.inl rfl)
  | finish _ => exact .inr (.inr rfl)
  | fence _ _ free => rcases was with h | h | h <;> exact absurd (h.symm.trans free) (by decide)

/-- **A fork that existed is never told as one that did not.** -/
theorem a_child_that_was_born_is_never_told_as_never {f g : Fork} (run : Run f g) (was : born f) : answer g ≠ .never := by
  induction run with
  | rest => rcases was with h | h | h <;> simp [answer, h]
  | next step _ ih => exact ih (a_step_keeps_a_birth step was)

/-! ## Whose fork it was, after disposal

The head slot says that a database ended and not whose it was. That is in the birth record, which disposal deletes. -/

structure Registers where
  /-- The birth record stands. -/
  birth : Bool
  /-- The end was recorded for good (`EndedDatabase`). -/
  kept : Bool

/-- One durable write of `dispose_registers`. -/
inductive Disposal : Registers → Registers → Prop where
  | record {r : Registers} : Disposal r { r with kept := true }
  | forget {r : Registers} (recorded : r.kept = true) : Disposal r { r with birth := false }

def ownerKnown (r : Registers) : Prop := r.birth = true ∨ r.kept = true

/-- **The owner can be told at every point**, also after a crash between the two writes. -/
theorem the_owner_stays_known {r s : Registers} (step : Disposal r s) (_known : ownerKnown r) : ownerKnown s := by
  cases step with
  | record => exact .inr rfl
  | forget recorded => exact .inr recorded

/-! ## One history for each guard -/

/-- A stalled attempt still holds its edge after the parent closed. -/
theorem a_closed_parent_alone_is_not_final :
    ∃ g, Run ⟨true, true, false, .empty⟩ g ∧ g.slot = .head :=
  ⟨_, .next (.write rfl) (.next (.bear rfl rfl) .rest), rfl⟩

/-- An attempt wrote its image and crashed before its head. The retry adopts it, so it must not fence the slot. -/
theorem a_standing_image_can_still_be_born :
    ∃ g, Run ⟨true, false, true, .empty⟩ g ∧ g.slot = .head :=
  ⟨_, .next (.bear rfl rfl) .rest, rfl⟩

/-- A disposal that deletes the birth record first and stops there. -/
theorem a_forget_without_a_record_loses_the_owner : ownerKnown ⟨true, false⟩ ∧ ¬ ownerKnown ⟨false, false⟩ :=
  ⟨.inl rfl, fun known => by rcases known with h | h <;> exact absurd h (by decide)⟩

#print axioms a_final_refusal_lasts
#print axioms a_closed_parent_is_answered
#print axioms an_answer_lasts
#print axioms a_child_that_was_born_is_never_told_as_never
#print axioms the_owner_stays_known
#print axioms a_forget_without_a_record_loses_the_owner
#print axioms a_closed_parent_alone_is_not_final
#print axioms a_standing_image_can_still_be_born

end RTDB.Erase.ForkRefusal
