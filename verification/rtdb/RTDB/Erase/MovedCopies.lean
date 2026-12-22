import Std

/-!
# A pool move leaves no copy of a row key behind

The timers and the fired entries of a database hold row keys, and they are stored by pool. A review clears the pool of
the head. So no other pool may hold a copy once no move is selected.

A copy is written only by a stager. It starts in the pool that holds the head (`Seats::stage_moved_dues` after
`adopt_move_at`). The selected move in the head is the durable record of the pool that the database left, and
`finish_move` takes it off only after that pool was cleared. A stager looks at its move once more after its last write,
and clears its pool when the database left it (`stage_move`, `clear_left_pool`). The deadline index is not here: it is
stored by database, so a move copies no page.

A stager can stop at any point before the database leaves its pool. The premise that remains is `dies`: one that is
suspended until its pool was left, writes, and then stops before it looks again, leaves its last copy. Such a timer
clears itself when it fires, and a reader forgets such a fired entry.
-/

namespace RTDB.Erase.MovedCopies

structure Rules where
  adoptsFirst : Bool
  looksAgain : Bool

structure State where
  home : Nat
  source : Option Nat
  copies : Nat → Prop
  stagers : Nat → Nat
  /-- The database left this pool, and a stager can be older than that. -/
  left : Nat → Prop

inductive Step (rules : Rules) : State → State → Prop where
  | adopt {s : State} (to : Nat) (free : s.source = none) :
      Step rules s { s with home := to, source := some s.home }
  | start {s : State} (pool : Nat) (holds : rules.adoptsFirst = true → pool = s.home) :
      Step rules s { s with stagers := fun p => if p = pool then s.stagers p + 1 else s.stagers p }
  | write {s : State} (pool : Nat) (live : 0 < s.stagers pool) :
      Step rules s { s with copies := fun p => p = pool ∨ s.copies p }
  | settle {s : State} (pool : Nat) (live : 0 < s.stagers pool) :
      Step rules s { s with
        copies := fun p => s.copies p ∧ ¬ (rules.looksAgain = true ∧ p = pool ∧ pool ≠ s.home)
        stagers := fun p => if p = pool then s.stagers p - 1 else s.stagers p }
  | dies {s : State} (pool : Nat) (live : 0 < s.stagers pool)
      (early : pool = s.home ∨ s.source = some pool ∨ ¬ s.left pool) :
      Step rules s { s with stagers := fun p => if p = pool then s.stagers p - 1 else s.stagers p }
  | finish {s : State} (old : Nat) (selected : s.source = some old) :
      Step rules s { s with
        source := none
        copies := fun p => s.copies p ∧ p ≠ old
        left := fun p => p = old ∨ s.left p }

inductive Run (rules : Rules) : State → Prop where
  | birth (home : Nat) : Run rules ⟨home, none, fun p => p = home, fun _ => 0, fun _ => False⟩
  | next {before after : State} (rest : Run rules before) (step : Step rules before after) : Run rules after

/-- Every copy is in the head's pool, in the pool that the selected move names, or in one that a stager still clears. -/
def Accounted (s : State) : Prop :=
  (∀ p, s.copies p → p = s.home ∨ s.source = some p ∨ 0 < s.stagers p) ∧
  (∀ p, 0 < s.stagers p → p = s.home ∨ s.source = some p ∨ s.left p)

theorem every_copy_is_accounted {s : State} (run : Run ⟨true, true⟩ s) : Accounted s := by
  induction run with
  | birth home => exact ⟨fun _ h => Or.inl h, fun _ h => absurd h (Nat.lt_irrefl 0)⟩
  | next _ step ih =>
      obtain ⟨copies, stagers⟩ := ih
      cases step with
      | adopt to free =>
          refine ⟨fun p h => ?_, fun p h => ?_⟩
          · rcases copies p h with home | selected | live
            · exact Or.inr (Or.inl (congrArg some home.symm))
            · rw [free] at selected; cases selected
            · exact Or.inr (Or.inr live)
          · rcases stagers p h with home | selected | gone
            · exact Or.inr (Or.inl (congrArg some home.symm))
            · rw [free] at selected; cases selected
            · exact Or.inr (Or.inr gone)
      | start pool holds =>
          refine ⟨fun p h => ?_, fun p h => ?_⟩
          · rcases copies p h with home | selected | live
            · exact Or.inl home
            · exact Or.inr (Or.inl selected)
            · refine Or.inr (Or.inr ?_)
              by_cases same : p = pool
              · simp [same]
              · simpa [same] using live
          · by_cases same : p = pool
            · exact Or.inl (same.trans (holds rfl))
            · exact stagers p (by simpa [same] using h)
      | write pool live =>
          refine ⟨fun p h => ?_, stagers⟩
          rcases h with same | h
          · exact Or.inr (Or.inr (by rw [same]; exact live))
          · exact copies p h
      | settle pool live =>
          refine ⟨fun p h => ?_, fun p h => ?_⟩
          · obtain ⟨held, kept⟩ := h
            by_cases same : p = pool
            · exact Classical.byCases (fun home => Or.inl home)
                (fun away => absurd ⟨rfl, same, fun home => away (same.trans home)⟩ kept)
            · rcases copies p held with home | selected | other
              · exact Or.inl home
              · exact Or.inr (Or.inl selected)
              · exact Or.inr (Or.inr (by simpa [same] using other))
          · refine stagers p ?_
            by_cases same : p = pool
            · rw [same]; exact live
            · simpa [same] using h
      | dies pool live early =>
          refine ⟨fun p h => ?_, fun p h => ?_⟩
          · by_cases same : p = pool
            · rcases stagers pool live with home | selected | gone
              · exact Or.inl (same.trans home)
              · exact Or.inr (Or.inl (by rw [same]; exact selected))
              · rcases early with home | selected | stays
                · exact Or.inl (same.trans home)
                · exact Or.inr (Or.inl (by rw [same]; exact selected))
                · exact absurd gone stays
            · rcases copies p h with home | selected | other
              · exact Or.inl home
              · exact Or.inr (Or.inl selected)
              · exact Or.inr (Or.inr (by simpa [same] using other))
          · refine stagers p ?_
            by_cases same : p = pool
            · rw [same]; exact live
            · simpa [same] using h
      | finish old selected =>
          refine ⟨fun p h => ?_, fun p h => ?_⟩
          · rcases copies p h.1 with home | source | live
            · exact Or.inl home
            · rw [selected] at source
              exact absurd (Option.some.inj source).symm h.2
            · exact Or.inr (Or.inr live)
          · rcases stagers p h with home | source | gone
            · exact Or.inl home
            · rw [selected] at source
              exact Or.inr (Or.inr (Or.inl (Option.some.inj source).symm))
            · exact Or.inr (Or.inr (Or.inr gone))

/-- What a review relies on (`clear_ended_copies`): with no move selected and no stager at work, the pool of the head is
the only one to clear, whatever moves were adopted, given up or finished before. -/
theorem only_the_heads_pool_holds_a_copy {s : State} (run : Run ⟨true, true⟩ s) (settled : s.source = none)
    (quiet : ∀ p, s.stagers p = 0) {p : Nat} (held : s.copies p) : p = s.home := by
  rcases (every_copy_is_accounted run).1 p held with home | selected | live
  · exact home
  · rw [settled] at selected; cases selected
  · rw [quiet p] at live; exact absurd live (Nat.lt_irrefl 0)

/-- Control 1. A destination that arms before it adopts leaves its copies when the move is given up there. -/
theorem staging_before_adoption_leaves_a_copy :
    ∃ s, Run ⟨false, true⟩ s ∧ s.source = none ∧ (∀ p, s.stagers p = 0) ∧ s.copies 1 ∧ s.home = 0 := by
  have armed := Run.next (Run.next (Run.birth (rules := ⟨false, true⟩) 0)
    (Step.start 1 (fun early => absurd early (by decide)))) (Step.write 1 (by decide))
  refine ⟨_, Run.next armed (Step.dies 1 (by decide) (Or.inr (Or.inr id))), rfl, fun p => ?_, Or.inl rfl, rfl⟩
  by_cases same : p = 1 <;> simp [same]

/-- Control 2. A stager that wakes after the database left its pool and does not look again leaves a copy there. -/
theorem a_late_stager_that_does_not_look_again_leaves_a_copy :
    ∃ s, Run ⟨true, false⟩ s ∧ s.source = none ∧ (∀ p, s.stagers p = 0) ∧ s.copies 0 ∧ s.home = 1 := by
  have moved := Run.next (Run.next (Run.next (Run.birth (rules := ⟨true, false⟩) 0)
    (Step.start 0 (fun _ => rfl))) (Step.adopt 1 rfl)) (Step.finish 0 rfl)
  refine ⟨_, Run.next (Run.next moved (Step.write 0 (by decide))) (Step.settle 0 (by decide)), rfl, fun p => ?_,
    ⟨Or.inl rfl, fun looks => absurd looks.1 (by decide)⟩, rfl⟩
  by_cases same : p = 0 <;> simp [same]

end RTDB.Erase.MovedCopies
