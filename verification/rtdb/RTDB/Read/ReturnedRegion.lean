/-!
A region is lost, its cell is replaced elsewhere, and then the region comes back. The replacement has ordered erases by then
that no log of the old cell holds. A node of the old cell learns of the replacement only from the recovery witness.

The shipped decision is `rust/crates/domain/src/region_answer.rs`; `cell/src/lifecycle/region_recovery/enrollment.rs` keeps
the observations. Premises, and who discharges them:

* `linear`: a read of the witness begun at or after the commit of the fence finds the generation retired. The witness is a
  strongly consistent register (`WitnessRegisters::get`), and a retired generation has no successor (`WriterGeneration`).
* `clock`: the age the host measures covers the true time since the read began, up to the factor `stretch`. The host clock
  counts a suspend (`RelayAnchor::observe`), and `stretch` is how much slower than true time it may run (Premise X-5).
-/

namespace RTDB.Read.ReturnedRegion

/-- The decision for one answer. -/
def serves (replaced witnessed : Bool) (age lives : Nat) : Bool :=
  witnessed && !replaced && decide (age < lives)

/-- One read of the witness that was answered: when it began, and whether it found the generation serving. -/
structure Observation where
  begun : Nat
  serving : Bool
deriving DecidableEq

/-- What a node keeps of its observations. -/
structure State where
  replaced : Bool := false
  serving : Option Nat := none
deriving DecidableEq

/-- `ObservedGeneration::read`. -/
def learn (state : State) (seen : Observation) : State :=
  if seen.serving then
    match state.serving with
    | some last => if last < seen.begun then { state with serving := some seen.begun } else state
    | none => { state with serving := some seen.begun }
  else { state with replaced := true }

def observed (seen : List Observation) : State := seen.foldl learn {}

def replacedAfter (replaced serving : Bool) : Bool :=
  if serving then replaced else true

def refreshServing (serving : Bool) (older : Option Bool) : Bool :=
  if serving then older.getD true else false

/-- The two decisions taken under the monitor lock implement one observation, including a late reply. -/
theorem learn_updates_both_fields (state : State) (seen : Observation) :
    learn state seen =
      ⟨replacedAfter state.replaced seen.serving,
       if refreshServing seen.serving (state.serving.map (fun last => decide (last < seen.begun)))
       then some seen.begun else state.serving⟩ := by
  cases state with
  | mk replaced serving =>
    cases seen with
    | mk begun found =>
      cases serving with
      | none => cases found <;> rfl
      | some last =>
        by_cases later : last < begun <;> cases found <;>
          simp [learn, replacedAfter, refreshServing, later]

/-- The witness may answer a request begun before the fence after a later request found the fence. -/
theorem a_late_reply_cannot_clear_retirement (state : State) (first last : Nat) :
    (learn (learn state ⟨last, false⟩) ⟨first, true⟩).replaced = true := by
  simp [learn_updates_both_fields, replacedAfter]

/-- `ObservedGeneration::answer`: `age` is what the host measures since a read began. -/
def State.answers (state : State) (age : Nat → Nat) (lives : Nat) : Bool :=
  serves state.replaced state.serving.isSome (match state.serving with | some begun => age begun | none => 0) lives

theorem serving_was_observed (seen : List Observation) : ∀ (state : State) (begun : Nat),
    (seen.foldl learn state).serving = some begun →
      state.serving = some begun ∨ ∃ o ∈ seen, o.serving = true ∧ o.begun = begun := by
  induction seen with
  | nil => intro state begun held; exact Or.inl held
  | cons o rest ih =>
    intro state begun held
    cases ih (learn state o) begun held with
    | inr found =>
      obtain ⟨p, member, facts⟩ := found
      exact Or.inr ⟨p, List.mem_cons_of_mem _ member, facts⟩
    | inl kept =>
      cases os : o.serving with
      | false => simp [learn, os] at kept; exact Or.inl kept
      | true =>
        cases ss : state.serving with
        | none =>
          simp [learn, os, ss] at kept
          exact Or.inr ⟨o, List.mem_cons.mpr (Or.inl rfl), os, kept⟩
        | some last =>
          by_cases later : last < o.begun
          · simp [learn, os, ss, later] at kept
            exact Or.inr ⟨o, List.mem_cons.mpr (Or.inl rfl), os, kept⟩
          · simp [learn, os, ss, later] at kept
            exact Or.inl (by rw [kept])

/-- A replaced region answers for less than the life of one observation after its replacement was fenced, whether it
reaches the witness or not. -/
theorem a_replaced_region_answers_only_within_the_bound {seen : List Observation} {fenced now lives stretch : Nat}
    {age : Nat → Nat} (linear : ∀ o ∈ seen, fenced ≤ o.begun → o.serving = false)
    (clock : ∀ begun, now ≤ begun + stretch * age begun)
    (answered : (observed seen).answers age lives = true) : now < fenced + stretch * lives := by
  unfold State.answers at answered
  cases at_ : (observed seen).serving with
  | none => rw [at_] at answered; simp [serves] at answered
  | some begun =>
    rw [at_] at answered
    simp [serves] at answered
    obtain ⟨_, young⟩ := answered
    cases serving_was_observed seen {} begun at_ with
    | inl start => cases start
    | inr found =>
      obtain ⟨o, member, serving, same⟩ := found
      have before : begun < fenced := by
        cases Nat.lt_or_ge begun fenced with
        | inl lt => exact lt
        | inr ge =>
          have retired := linear o member (by rw [same]; exact ge)
          rw [serving] at retired
          cases retired
      exact Nat.lt_of_le_of_lt
        (Nat.le_trans (clock begun) (Nat.add_le_add_left (Nat.mul_le_mul_left stretch (Nat.le_of_lt young)) begun))
        (Nat.add_lt_add_right before _)

/-- A node that starts after the fence answers nothing, ever. -/
theorem a_region_that_returns_answers_nothing {seen : List Observation} {fenced lives : Nat} {age : Nat → Nat}
    (linear : ∀ o ∈ seen, fenced ≤ o.begun → o.serving = false) (returned : ∀ o ∈ seen, fenced ≤ o.begun) :
    (observed seen).answers age lives = false := by
  unfold State.answers
  cases at_ : (observed seen).serving with
  | none => simp [serves]
  | some begun =>
    cases serving_was_observed seen {} begun at_ with
    | inl start => cases start
    | inr found =>
      obtain ⟨o, member, serving, _⟩ := found
      have retired := linear o member (returned o member)
      rw [serving] at retired
      cases retired

/-- What the gate costs: a healthy region that cannot reach the witness stops answering when its last observation ends, and
answers again after the next one. -/
theorem a_cut_off_healthy_region_stops_and_resumes :
    (observed [⟨0, true⟩]).answers (fun begun => 29 - begun) 30 = true ∧
      (observed [⟨0, true⟩]).answers (fun begun => 30 - begun) 30 = false ∧
      (observed [⟨0, true⟩, ⟨31, true⟩]).answers (fun begun => 32 - begun) 30 = true := by decide

/-- Without the life of an observation, a region that is cut off when it is replaced at 1 still answers at 1000. -/
theorem without_a_life_a_cut_off_region_answers_on :
    serves false true 0 1 = true ∧ (observed [⟨0, true⟩]).answers (fun _ => 0) 30 = true ∧
      (observed [⟨0, true⟩]).answers (fun begun => 1000 - begun) 30 = false := by decide

end RTDB.Read.ReturnedRegion
