import Logkeeper.Fold

/-!
# Recovery from a checkpoint that is not the state

`Logkeeper.Fold.machine_checkpoint` is the append law of every log: the tail folded onto the prefix's own state is the
whole log.
It says nothing of a checkpoint that stores less than that state, such as an image whose merges dropped rows below a
floor.
There the recovered state is another state, and what matters is that no reader and no later record tells the two apart.

A `Resumable` is the replay side: its records' step and that relation, `Agree`, which every step keeps
(`step_homomorphism`).
A state `Covers` some records when it agrees with their fold, and the tail replayed onto it covers the records and the tail
(`Covers.replay`), at every retained cut (`Covers.to_cut`).
A `FoldableLog` adds the checkpoint and its one equation: it opens to a state that agrees with the one it was taken of
(`checkpoint_sound`).
The commutation square over every prefix and suffix (`commutes`) and over every number of checkpoint generations (`next`)
follow here, once.

A floor and the tombstones it protects are part of the state, so `Agree` says what is kept of them.
-/

universe u v w

namespace RTDB.Recovery

structure Resumable (E : Type u) (S : Type v) where
  init : S
  step : S → E → S
  /-- No reader and no later record tells the left state from the right one. -/
  Agree : S → S → Prop
  step_homomorphism : ∀ left right entry, Agree left right → Agree (step left entry) (step right entry)

structure FoldableLog (E : Type u) (S : Type v) (C : Type w) extends Resumable E S where
  checkpoint : S → C
  restore : C → S
  checkpoint_sound : ∀ state, Agree (restore (checkpoint state)) state

/-- The records through a cut and the records after it, through a later cut. -/
theorem cut_parts {E : Type u} (source : List E) {through target : Nat} (ordered : through ≤ target) :
    source.take through ++ (source.take target).drop through = source.take target := by
  have parts := List.take_append_drop through (source.take target)
  rwa [List.take_take, Nat.min_eq_left ordered] at parts

namespace Resumable

variable {E : Type u} {S : Type v}

/-- A log whose recovered state is the state itself. Its laws are equations. -/
def plain (init : S) (step : S → E → S) : Resumable E S where
  init := init
  step := step
  Agree := fun left right => left = right
  step_homomorphism := fun _ _ entry same => congrArg (fun state => step state entry) same

def fold (log : Resumable E S) (entries : List E) : S :=
  entries.foldl log.step log.init

theorem fold_append (log : Resumable E S) (front suffix : List E) :
    log.fold (front ++ suffix) = suffix.foldl log.step (log.fold front) :=
  Logkeeper.Fold.machine_checkpoint log.step log.init front suffix

/-- The one induction: agreement survives every suffix. -/
theorem replay_agrees (log : Resumable E S) (suffix : List E) (left right : S)
    (agree : log.Agree left right) :
    log.Agree (suffix.foldl log.step left) (suffix.foldl log.step right) := by
  induction suffix generalizing left right with
  | nil => exact agree
  | cons entry rest ih => exact ih _ _ (log.step_homomorphism left right entry agree)

/-- `state` stands for the records of `front`. -/
def Covers (log : Resumable E S) (state : S) (front : List E) : Prop :=
  log.Agree state (log.fold front)

theorem Covers.replay {log : Resumable E S} {state : S} {front : List E}
    (held : log.Covers state front) (suffix : List E) :
    log.Covers (suffix.foldl log.step state) (front ++ suffix) := by
  unfold Covers
  rw [fold_append]
  exact log.replay_agrees suffix _ _ held

/-- The law at the cuts of one retained log: the records after the state's cut, through the target. -/
theorem Covers.to_cut {log : Resumable E S} {state : S} {source : List E} {through target : Nat}
    (held : log.Covers state (source.take through)) (ordered : through ≤ target) :
    log.Covers (((source.take target).drop through).foldl log.step state) (source.take target) := by
  have replayed := held.replay ((source.take target).drop through)
  rwa [cut_parts source ordered] at replayed

end Resumable

namespace FoldableLog

variable {E : Type u} {S : Type v} {C : Type w}

def foldFrom (log : FoldableLog E S C) (image : C) (suffix : List E) : S :=
  suffix.foldl log.step (log.restore image)

theorem covers_checkpoint (log : FoldableLog E S C) (front : List E) :
    log.Covers (log.restore (log.checkpoint (log.fold front))) front :=
  log.checkpoint_sound (log.fold front)

/-- The commutation square. -/
theorem commutes (log : FoldableLog E S C) (front suffix : List E) :
    log.Agree (log.foldFrom (log.checkpoint (log.fold front)) suffix) (log.fold (front ++ suffix)) :=
  (log.covers_checkpoint front).replay suffix

/-- An answer that agreeing states share is the same after a recovery as over the whole log. -/
theorem answers {A : Type w} (log : FoldableLog E S C) (observe : S → A)
    (reads : ∀ left right, log.Agree left right → observe left = observe right) (front suffix : List E) :
    observe (log.foldFrom (log.checkpoint (log.fold front)) suffix) = observe (log.fold (front ++ suffix)) :=
  reads _ _ (log.commutes front suffix)

/-- A checkpoint taken of a recovered state covers what that state replayed, so generations of checkpoints do not
drift from the log. -/
theorem next (log : FoldableLog E S C)
    (trans : ∀ a b c, log.Agree a b → log.Agree b c → log.Agree a c) {state : S} {front : List E}
    (held : log.Covers state front) (suffix : List E) :
    log.Covers (log.restore (log.checkpoint (suffix.foldl log.step state))) (front ++ suffix) :=
  trans _ _ _ (log.checkpoint_sound _) (held.replay suffix)

/-- `step_homomorphism` is needed. A checkpoint that keeps only whether a count is zero opens to a state with the same
answer, and one more record tells the two apart. -/
theorem a_step_that_sees_what_the_checkpoint_dropped :
    decide ((1 : Nat) = 0) = decide ((2 : Nat) = 0) ∧
      decide (([()] : List Unit).foldl (fun (count : Nat) (_ : Unit) => count - 1) 1 = 0) ≠
        decide (([()] : List Unit).foldl (fun (count : Nat) (_ : Unit) => count - 1) 2 = 0) := by
  decide

end FoldableLog

end RTDB.Recovery
