import Logkeeper.Fold

/-!
# Recovery from a checkpoint that is not the state

`Logkeeper.Fold.machine_checkpoint` is the append law of every log: the tail folded onto the prefix's own state is the
whole log.
It says nothing of a checkpoint that stores less than that state, such as an image whose merges dropped rows below a
floor.
There the recovered state is another state, and what matters is that no reader and no later record tells the two apart.

A `FoldableLog` names that relation as `Agree` and owes two local equations: a checkpoint opens to a state that agrees
with the one it was taken of (`checkpoint_sound`), and one record keeps agreeing states agreeing (`step_homomorphism`).
The commutation square over every prefix and suffix (`commutes`), every retained cut (`Covers.to_cut`) and every number of
checkpoint generations (`Covers.next`) follow here, once.

A floor and the tombstones it protects are part of the state, so `Agree` says what is kept of them.
-/

namespace RTDB.Recovery

structure FoldableLog (E S C : Type) where
  init : S
  step : S → E → S
  checkpoint : S → C
  restore : C → S
  /-- No reader and no later record tells the left state from the right one. -/
  Agree : S → S → Prop
  checkpoint_sound : ∀ state, Agree (restore (checkpoint state)) state
  step_homomorphism : ∀ left right entry, Agree left right → Agree (step left entry) (step right entry)

namespace FoldableLog

variable {E S C : Type}

def fold (log : FoldableLog E S C) (entries : List E) : S :=
  entries.foldl log.step log.init

def foldFrom (log : FoldableLog E S C) (image : C) (suffix : List E) : S :=
  suffix.foldl log.step (log.restore image)

theorem fold_append (log : FoldableLog E S C) (front suffix : List E) :
    log.fold (front ++ suffix) = suffix.foldl log.step (log.fold front) :=
  Logkeeper.Fold.machine_checkpoint log.step log.init front suffix

/-- The one induction: agreement survives every suffix. -/
theorem replay_agrees (log : FoldableLog E S C) (suffix : List E) (left right : S)
    (agree : log.Agree left right) :
    log.Agree (suffix.foldl log.step left) (suffix.foldl log.step right) := by
  induction suffix generalizing left right with
  | nil => exact agree
  | cons entry rest ih => exact ih _ _ (log.step_homomorphism left right entry agree)

/-- `image` stands for the records of `front`. -/
def Covers (log : FoldableLog E S C) (image : C) (front : List E) : Prop :=
  log.Agree (log.restore image) (log.fold front)

theorem covers_checkpoint (log : FoldableLog E S C) (front : List E) :
    log.Covers (log.checkpoint (log.fold front)) front :=
  log.checkpoint_sound (log.fold front)

theorem Covers.replay {log : FoldableLog E S C} {image : C} {front : List E}
    (held : log.Covers image front) (suffix : List E) :
    log.Agree (log.foldFrom image suffix) (log.fold (front ++ suffix)) := by
  rw [fold_append]
  exact log.replay_agrees suffix _ _ held

/-- The commutation square. -/
theorem commutes (log : FoldableLog E S C) (front suffix : List E) :
    log.Agree (log.foldFrom (log.checkpoint (log.fold front)) suffix) (log.fold (front ++ suffix)) :=
  (log.covers_checkpoint front).replay suffix

/-- An answer that agreeing states share is the same after a recovery as over the whole log. -/
theorem answers {A : Type} (log : FoldableLog E S C) (observe : S → A)
    (reads : ∀ left right, log.Agree left right → observe left = observe right) (front suffix : List E) :
    observe (log.foldFrom (log.checkpoint (log.fold front)) suffix) = observe (log.fold (front ++ suffix)) :=
  reads _ _ (log.commutes front suffix)

/-- The square at the cuts of one retained log: the records after the image's cut, through the target. -/
theorem Covers.to_cut {log : FoldableLog E S C} {image : C} {source : List E} {through target : Nat}
    (held : log.Covers image (source.take through)) (ordered : through ≤ target) :
    log.Agree (log.foldFrom image ((source.take target).drop through)) (log.fold (source.take target)) := by
  have replayed := held.replay ((source.take target).drop through)
  have parts := List.take_append_drop through (source.take target)
  rw [List.take_take, Nat.min_eq_left ordered] at parts
  rwa [parts] at replayed

/-- A checkpoint taken of a recovered state covers what that state replayed, so generations of checkpoints do not
drift from the log. -/
theorem Covers.next {log : FoldableLog E S C} {image : C} {front : List E}
    (trans : ∀ a b c, log.Agree a b → log.Agree b c → log.Agree a c)
    (held : log.Covers image front) (suffix : List E) :
    log.Covers (log.checkpoint (log.foldFrom image suffix)) (front ++ suffix) :=
  trans _ _ _ (log.checkpoint_sound _) (held.replay suffix)

/-- A checkpoint that encodes the whole state. Its square is an equation. -/
def coded (init : S) (step : S → E → S) (encode : S → C) (decode : C → S)
    (roundtrip : ∀ state, decode (encode state) = state) : FoldableLog E S C where
  init := init
  step := step
  checkpoint := encode
  restore := decode
  Agree := fun left right => left = right
  checkpoint_sound := roundtrip
  step_homomorphism := fun _ _ entry same => congrArg (fun state => step state entry) same

theorem coded_commutes (init : S) (step : S → E → S) (encode : S → C) (decode : C → S)
    (roundtrip : ∀ state, decode (encode state) = state) (front suffix : List E) :
    suffix.foldl step (decode (encode (front.foldl step init))) = (front ++ suffix).foldl step init :=
  (coded init step encode decode roundtrip).commutes front suffix

/-- `step_homomorphism` is needed. A checkpoint that keeps only whether a count is zero opens to a state with the same
answer, and one more record tells the two apart. -/
theorem a_step_that_sees_what_the_checkpoint_dropped :
    decide ((1 : Nat) = 0) = decide ((2 : Nat) = 0) ∧
      decide (([()] : List Unit).foldl (fun (count : Nat) (_ : Unit) => count - 1) 1 = 0) ≠
        decide (([()] : List Unit).foldl (fun (count : Nat) (_ : Unit) => count - 1) 2 = 0) := by
  decide

end FoldableLog

end RTDB.Recovery
