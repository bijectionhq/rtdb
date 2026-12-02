import Std

namespace RTDB.Erase.Live

inductive Phase where
  | armed (inventory : Nat)
  | rotated (inventory : Nat)
  | clipped (remaining : Nat)
  | complete

def rank : Phase → Nat
  | .armed inventory => inventory + 3
  | .rotated inventory => inventory + 2
  | .clipped remaining => remaining + 1
  | .complete => 0

inductive Progress : Phase → Phase → Prop
  | rotate (inventory : Nat) : Progress (.armed inventory) (.rotated inventory)
  | clip (inventory : Nat) : Progress (.rotated inventory) (.clipped inventory)
  | settle (remaining : Nat) : Progress (.clipped (remaining + 1)) (.clipped remaining)
  | receipt : Progress (.clipped 0) .complete

theorem progress_decreases_rank {before after : Phase} (step : Progress before after) :
    rank after < rank before := by
  cases step <;> simp only [rank] <;> omega

theorem armed_persists {before after : Phase} (step : Progress before after) :
    after = .complete → before = .clipped 0 := by
  cases step <;> simp

theorem progress_enabled {phase : Phase} (pending : phase ≠ .complete) :
    ∃ after, Progress phase after := by
  cases phase with
  | armed inventory => exact ⟨_, .rotate inventory⟩
  | rotated inventory => exact ⟨_, .clip inventory⟩
  | clipped remaining =>
      cases remaining with
      | zero => exact ⟨_, .receipt⟩
      | succ remaining => exact ⟨_, .settle remaining⟩
  | complete => contradiction

def tick (before after : Phase) : Prop :=
  after = before ∨ Progress before after

def fairProgress (run : Nat → Phase) : Prop :=
  ∀ step, run step ≠ .complete → ∃ later, step < later ∧ Progress (run (later - 1)) (run later)

theorem rank_nonincreasing {run : Nat → Phase}
    (steps : ∀ step, tick (run step) (run (step + 1))) {start later : Nat} (ordered : start ≤ later) :
    rank (run later) ≤ rank (run start) := by
  induction later with
  | zero =>
    have : start = 0 := by omega
    subst start
    exact Nat.le_refl _
  | succ later ih =>
    by_cases sameIndex : start = later + 1
    · subst start
      exact Nat.le_refl _
    · have previous : start ≤ later := by omega
      rcases steps later with same | work
      · simpa only [same] using ih previous
      · exact Nat.le_trans (Nat.le_of_lt (progress_decreases_rank work)) (ih previous)

theorem eventually_complete (run : Nat → Phase)
    (steps : ∀ step, tick (run step) (run (step + 1))) (fair : fairProgress run) (start : Nat) :
    ∃ later, start ≤ later ∧ run later = .complete := by
  generalize size : rank (run start) = previous
  induction previous using Nat.strongRecOn generalizing start with
  | ind previous ih =>
    by_cases finished : run start = .complete
    · exact ⟨start, Nat.le_refl start, finished⟩
    · obtain ⟨next, later, progress⟩ := fair start finished
      have preceding : start ≤ next - 1 := by omega
      have decrease := progress_decreases_rank progress
      have before := rank_nonincreasing steps preceding
      have smaller : rank (run next) < previous := by omega
      obtain ⟨endStep, ordered, complete⟩ := ih (rank (run next)) smaller next rfl
      exact ⟨endStep, by omega, complete⟩

theorem pending_stutter_breaks_fairness (inventory : Nat) :
    ¬ fairProgress (fun _ => .armed inventory) := by
  intro fair
  obtain ⟨_, _, progress⟩ := fair 0 (by simp)
  have impossible := progress_decreases_rank progress
  exact Nat.lt_irrefl _ impossible

end RTDB.Erase.Live
