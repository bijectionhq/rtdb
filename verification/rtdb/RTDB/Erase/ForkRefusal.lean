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

That the head slot is create-only, and that its fence lasts, is the contract of Logkeeper.
-/

namespace RTDB.Erase.ForkRefusal

inductive Slot where
  | empty
  | head
  | fenced
  | dropped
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
  | fence _ _ free => rcases over with h | h <;> exact absurd (h.symm.trans free) (by decide)

/-- **The answer is final**, over every order of attempts, retries, crashes and disposals after it. -/
theorem a_final_refusal_lasts {f g : Fork} (run : Run f g) (over : spent f) : spent g ∧ g.slot ≠ .head := by
  induction run with
  | rest => exact ⟨over, fun born => by rcases over with h | h <;> exact absurd (h.symm.trans born) (by decide)⟩
  | next step _ ih => exact ih (step_keeps step over)

/-- **A caller of a closed parent is not left without an answer.** Another birth may hold the slot. -/
theorem a_closed_parent_is_answered {f : Fork} (over : f.closed = true) (bare : f.image = false) :
    f.slot = .head ∨ ∃ g, Run f g ∧ spent g := by
  cases slot : f.slot with
  | head => exact .inl rfl
  | empty => exact .inr ⟨_, .next (.fence over bare slot) .rest, .inl rfl⟩
  | fenced => exact .inr ⟨f, .rest, .inl slot⟩
  | dropped => exact .inr ⟨f, .rest, .inr slot⟩

/-! ## One history for each guard -/

/-- A stalled attempt still holds its edge after the parent closed. -/
theorem a_closed_parent_alone_is_not_final :
    ∃ g, Run ⟨true, true, false, .empty⟩ g ∧ g.slot = .head :=
  ⟨_, .next (.write rfl) (.next (.bear rfl rfl) .rest), rfl⟩

/-- An attempt wrote its image and crashed before its head. The retry adopts it, so it must not fence the slot. -/
theorem a_standing_image_can_still_be_born :
    ∃ g, Run ⟨true, false, true, .empty⟩ g ∧ g.slot = .head :=
  ⟨_, .next (.bear rfl rfl) .rest, rfl⟩

#print axioms a_final_refusal_lasts
#print axioms a_closed_parent_is_answered
#print axioms a_closed_parent_alone_is_not_final
#print axioms a_standing_image_can_still_be_born

end RTDB.Erase.ForkRefusal
