import Std

/-!
The segment drop journal row of `reclaim-ledger/src/collection/retirement.rs`.

`step` and `transition` are `edit_phase` and `next`, the contract of the Rust `transition` (link area
`segment_drop_journal`), with `finish` standing for `Edit::End`.
The extent is omitted: `decide` checks it independently and it never changes the phase.
A refused edit (`none`) leaves the stored row unchanged, as `edit_segment_drop` writes nothing.

The row licenses journal accounting only.
Logkeeper's `drop_segment_past` admits the exact segment again in the call that deletes its key,
so these laws bound what a delayed sender can do to the row, not when a key may be deleted.
No phase before `settled` implies the key is destroyed: a row is `first g` while the key is live
before `drop_segment_past` runs, and stays `first g` after the key is retired when the reply is lost.
`settled` is written only after the regional tombstone acknowledgement (`acknowledge_segment_drop`),
so it certifies key retirement and never removal of keeper member bytes, which `drop_segment_past` drops best effort.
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

/-! ### One equation per arm of the Rust `transition` (`collection/retirement.rs`) -/

/-- An absent row refuses a withdrawal, a settlement and a retry. -/
theorem arm_absent_refused (g : Nat) (d : D) :
    transition (none : Option (State D)) (.withdraw g) = none ∧
    transition (none : Option (State D)) (.settle d) = none ∧
    transition (none : Option (State D)) (.send .retry) = none := ⟨rfl, rfl, rfl⟩

/-- Any other edit of an absent row starts from `Pending`. -/
theorem arm_absent_pending :
    transition (none : Option (State D)) .observe = some .pending ∧
    transition (none : Option (State D)) .finish = some .terminal ∧
    transition (none : Option (State D)) (.send .prepared) = some (.first 0) := ⟨rfl, rfl, rfl⟩

/-- Observation changes no phase. `settled_absorbing` is the other half of the arm. -/
theorem arm_observe (state : State D) : step state .observe = some state := by
  cases state <;> rfl

theorem arm_finish (state : State D) (live : ∀ d, state ≠ .settled d) :
    step state .finish = some .terminal := by
  cases state with
  | pending => rfl
  | first g => rfl
  | shared => rfl
  | withdrawn g => rfl
  | terminal => rfl
  | settled d => exact absurd rfl (live d)

/-- `withdrawn_never_settles` is the arm that refuses. -/
theorem arm_settle (state : State D) (d : D) (live : ∀ e, state ≠ .settled e)
    (admitted : ∀ g, state ≠ .withdrawn g) : step state (.settle d) = some (.settled d) := by
  cases state with
  | pending => rfl
  | first g => rfl
  | shared => rfl
  | withdrawn g => exact absurd rfl (admitted g)
  | terminal => rfl
  | settled e => exact absurd rfl (live e)

theorem arm_withdraw_own (g : Nat) : step (.first g : State D) (.withdraw g) = some (.withdrawn g) := by
  simp [step]

/-- For a row whose sender is another generation (`stale_withdraw_inert`) or holds none. -/
theorem arm_withdraw_other (state : State D) (unsent : ∀ g, state ≠ .first g) (sender : Nat) :
    step state (.withdraw sender) = some state := by
  cases state with
  | pending => rfl
  | first g => exact absurd rfl (unsent g)
  | shared => rfl
  | withdrawn g => rfl
  | terminal => rfl
  | settled d => rfl

theorem arm_send_live (g : Nat) (live : Live) :
    step (.first g : State D) (.send live) = some .shared ∧
    step (.shared : State D) (.send live) = some .shared := ⟨rfl, rfl⟩

theorem arm_send_terminal (live : Live) : step (.terminal : State D) (.send live) = some .terminal := rfl

theorem arm_admit : step (.pending : State D) (.send .prepared) = some (.first 0) := rfl

theorem arm_readmit (last : Nat) :
    step (.withdrawn last : State D) (.send .prepared) =
      if last = maxGeneration then none else some (.first (last + 1)) := rfl

theorem arm_retry (g : Nat) :
    step (.pending : State D) (.send .retry) = some .pending ∧
    step (.withdrawn g : State D) (.send .retry) = some (.withdrawn g) := ⟨rfl, rfl⟩

/-- Readmission is strict: no edit of a withdrawn row returns to the sender generation it withdrew. -/
theorem readmission_strict {generation next : Nat} {edit : Edit D}
    (h : step (.withdrawn generation) edit = some (.first next)) : generation < next := by
  have := (readmission_advances h).2
  omega

/-- The alternate evidence for an ended log is a complete listing of its segment keys. -/
inductive Sweep where
  | wait
  | carry (sawWork : Bool)
  | again
  | verify
  | restart
  | clean

def needsSweep (recorded empty : Bool) : Prop := ¬ (recorded = true ∧ empty = true)

def finalPage (complete more : Bool) : Prop := complete = true ∧ more = false

def confirmation (complete more work : Bool) : Prop := finalPage complete more ∧ work = false

def sweep (complete more : Bool) (waiting : Option Bool) (prior work first : Bool) : Sweep :=
  if complete then
    if more then .carry (prior || work)
    else match waiting with
      | some false =>
        if prior || work then (if first then .verify else .restart) else .clean
      | _ => .again
  else .wait

theorem clean_iff (complete more : Bool) (waiting : Option Bool) (prior work first : Bool) :
    sweep complete more waiting prior work first = .clean ↔
      confirmation complete more work ∧ waiting = some false ∧ prior = false := by
  cases complete <;> cases more <;> simp [sweep, confirmation, finalPage]
  rcases waiting with _ | (_ | _) <;> cases prior <;> cases work <;> cases first <;> simp

theorem dirty_prefix_survives (waiting : Option Bool) (work first : Bool) :
    sweep true true waiting true work first = .carry true ∧
      sweep true false waiting true work first ≠ .clean := by
  constructor
  · simp [sweep]
  · simp [clean_iff]

#print axioms clean_iff
#print axioms dirty_prefix_survives

end RTDB.Reclaim.SegmentDropJournal
