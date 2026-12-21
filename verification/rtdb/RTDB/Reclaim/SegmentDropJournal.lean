import Std

/-!
The segment drop journal row of `reclaim-ledger/src/collection/retirement.rs`.

`step` and `transition` mirror the Rust `transition` arm by arm, with `finish` standing for `Edit::End`.
The extent is omitted: `decide` checks it independently and it never changes the phase.
A refused edit (`none`) leaves the stored row unchanged, as `edit_segment_drop` writes nothing.

The row licenses journal accounting only.
Logkeeper's `drop_segment` admits the exact segment again in the call that deletes its key,
so these laws bound what a delayed sender can do to the row, not when a key may be deleted.
-/

namespace RTDB.Reclaim.SegmentDropJournal

inductive Live where
  | prepared
  | retry
  deriving DecidableEq, Repr

inductive State (D : Type) where
  | pending
  | first (generation : Nat)
  | shared
  | withdrawn (generation : Nat)
  | terminal
  | settled (deadline : D)
  deriving DecidableEq, Repr

inductive Edit (D : Type) where
  | observe
  | send (live : Live)
  | finish
  | withdraw (generation : Nat)
  | settle (deadline : D)

/-- `u128::MAX`. -/
def maxGeneration : Nat := 2 ^ 128 - 1

variable {D : Type}

def step : State D → Edit D → Option (State D)
  | .settled deadline, _ => some (.settled deadline)
  | .pending, edit =>
    match edit with
    | .observe => some .pending
    | .finish => some .terminal
    | .settle deadline => some (.settled deadline)
    | .withdraw _ => some .pending
    | .send .prepared => some (.first 0)
    | .send .retry => some .pending
  | .first held, edit =>
    match edit with
    | .observe => some (.first held)
    | .finish => some .terminal
    | .settle deadline => some (.settled deadline)
    | .withdraw sender => if held = sender then some (.withdrawn held) else some (.first held)
    | .send _ => some .shared
  | .shared, edit =>
    match edit with
    | .observe => some .shared
    | .finish => some .terminal
    | .settle deadline => some (.settled deadline)
    | .withdraw _ => some .shared
    | .send _ => some .shared
  | .withdrawn last, edit =>
    match edit with
    | .observe => some (.withdrawn last)
    | .finish => some .terminal
    | .settle _ => none
    | .withdraw _ => some (.withdrawn last)
    | .send .prepared => if last = maxGeneration then none else some (.first (last + 1))
    | .send .retry => some (.withdrawn last)
  | .terminal, edit =>
    match edit with
    | .observe => some .terminal
    | .finish => some .terminal
    | .settle deadline => some (.settled deadline)
    | .withdraw _ => some .terminal
    | .send _ => some .terminal

/-- An absent row admits only observation, a prepared send or terminal work. -/
def transition : Option (State D) → Edit D → Option (State D)
  | some state, edit => step state edit
  | none, .withdraw _ => none
  | none, .settle _ => none
  | none, .send .retry => none
  | none, edit => step .pending edit

/-- The stored row after one edit: a refusal writes nothing. -/
def record (row : Option (State D)) (edit : Edit D) : Option (State D) :=
  match transition row edit with
  | some next => some next
  | none => row

def run (row : Option (State D)) (edits : List (Edit D)) : Option (State D) :=
  edits.foldl record row

/-- The generation a live sender or a withdrawal holds. -/
def held : State D → Option Nat
  | .first generation => some generation
  | .withdrawn generation => some generation
  | _ => none

theorem settled_absorbing (deadline : D) (edit : Edit D) :
    step (.settled deadline) edit = some (.settled deadline) := by
  cases edit <;> rfl

theorem withdrawn_never_settles (generation : Nat) (deadline : D) :
    step (.withdrawn generation) (.settle deadline) = none := rfl

theorem absent_row_creates_no_retry : transition (none : Option (State D)) (.send .retry) = none := rfl

/-- Readmission after a withdrawal is a fresh prepared send installing exactly the next generation. -/
theorem readmission_advances {generation next : Nat} {edit : Edit D}
    (h : step (.withdrawn generation) edit = some (.first next)) :
    edit = .send .prepared ∧ next = generation + 1 := by
  cases edit with
  | observe => simp [step] at h
  | finish => simp [step] at h
  | settle deadline => simp [step] at h
  | withdraw sender => simp [step] at h
  | send live =>
    cases live with
    | retry => simp [step] at h
    | prepared =>
      by_cases exhausted : generation = maxGeneration
      · simp [step, exhausted] at h
      · simp [step, exhausted] at h
        exact ⟨rfl, by omega⟩

/-- A retry never creates sender authority the row did not already hold. -/
theorem retry_never_creates_authority (state : State D) (fresh : ∀ g, state ≠ .first g) (g : Nat) :
    step state (.send .retry) ≠ some (.first g) := by
  cases state with
  | pending => simp [step]
  | first held => exact absurd rfl (fresh held)
  | shared => simp [step]
  | withdrawn last => simp [step]
  | terminal => simp [step]
  | settled deadline => simp [step]

/-- A withdrawal of generation `g` lands only on the sole sender `first g`. -/
theorem withdraw_exact {state : State D} {sender g : Nat}
    (h : step state (.withdraw sender) = some (.withdrawn g)) :
    (state = .first g ∧ g = sender) ∨ state = .withdrawn g := by
  cases state with
  | pending => simp [step] at h
  | first held =>
    by_cases same : held = sender
    · subst same
      simp [step] at h
      subst h
      exact Or.inl ⟨rfl, rfl⟩
    · simp [step, same] at h
  | shared => simp [step] at h
  | withdrawn last =>
    simp [step] at h
    subst h
    exact Or.inr rfl
  | terminal => simp [step] at h
  | settled deadline => simp [step] at h

/-- The delayed `Needed` refusal of an older generation leaves a readmitted sender in place. -/
theorem stale_withdraw_inert {older current : Nat} (distinct : older ≠ current) :
    step (.first current : State D) (.withdraw older) = some (.first current) := by
  simp [step, Ne.symm distinct]

/-- A competing send makes the row shared, after which no refusal withdraws it. -/
theorem shared_never_withdraws (sender : Nat) :
    step (.shared : State D) (.withdraw sender) = some .shared := rfl

/-- No edit lowers the generation a row holds. -/
theorem held_monotone {state next : State D} {edit : Edit D} {g g' : Nat}
    (h : step state edit = some next) (before : held state = some g) (after : held next = some g') :
    g ≤ g' := by
  cases state with
  | pending => simp [held] at before
  | shared => simp [held] at before
  | terminal => simp [held] at before
  | settled deadline => simp [held] at before
  | first a =>
    have ha : a = g := by simpa [held] using before
    subst ha
    cases edit with
    | observe =>
      simp [step] at h
      subst h
      simp [held] at after
      omega
    | finish =>
      simp [step] at h
      subst h
      simp [held] at after
    | settle deadline =>
      simp [step] at h
      subst h
      simp [held] at after
    | send live =>
      simp [step] at h
      subst h
      simp [held] at after
    | withdraw sender =>
      by_cases same : a = sender
      · simp [step, same] at h
        subst h
        simp [held] at after
        omega
      · simp [step, same] at h
        subst h
        simp [held] at after
        omega
  | withdrawn a =>
    have ha : a = g := by simpa [held] using before
    subst ha
    cases edit with
    | observe =>
      simp [step] at h
      subst h
      simp [held] at after
      omega
    | finish =>
      simp [step] at h
      subst h
      simp [held] at after
    | settle deadline => simp [step] at h
    | withdraw sender =>
      simp [step] at h
      subst h
      simp [held] at after
      omega
    | send live =>
      cases live with
      | retry =>
        simp [step] at h
        subst h
        simp [held] at after
        omega
      | prepared =>
        by_cases exhausted : a = maxGeneration
        · simp [step, exhausted] at h
        · simp [step, exhausted] at h
          subst h
          simp [held] at after
          omega

/-- Separating history: generation 0 is refused and withdrawn, a retry cannot revive it,
fresh admission installs generation 1, and the delayed refusal of generation 0 arriving again leaves 1 live. -/
theorem stale_refusal_after_readmission :
    run (none : Option (State Nat))
      [.send .prepared, .withdraw 0, .send .retry, .send .prepared, .withdraw 0] = some (.first 1) := by
  decide

/-- Separating history: a competing retry turns the row shared, so the first sender's refusal withdraws nothing. -/
theorem competing_send_keeps_possible_effect :
    run (none : Option (State Nat)) [.send .prepared, .send .retry, .withdraw 0] = some .shared := by
  decide

/-- Separating history: a withdrawn row cannot settle; terminal work can. -/
theorem withdrawn_settles_only_through_terminal :
    run (none : Option (State Nat)) [.send .prepared, .withdraw 0, .settle 5] = some (.withdrawn 0) ∧
    run (none : Option (State Nat)) [.send .prepared, .withdraw 0, .finish, .settle 5] = some (.settled 5) := by
  decide

end RTDB.Reclaim.SegmentDropJournal
