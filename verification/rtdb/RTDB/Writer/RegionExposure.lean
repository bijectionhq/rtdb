/-!
How many acknowledged commits the loss of a region costs. A replacement starts from the newest certified cut, so every
acknowledged commit above that cut is gone. A cell that states a limit refuses the user write that would exceed it.

The shipped decision is `rust/crates/writer/src/pipeline/writer/decisions/uncovered.rs`; `WriteView::require_covered` asks it before a write is ordered.
What the model takes as given, and who discharges it:

* A cut that a node observed is certified, and a later cut covers at least as much (`certify`). The witness lets the
  publication of a Cell only advance (`reserve_barrier`), and a lost database leaves the manifest with its history.
* A loss is declared against the newest publication or a later one than any node observed. `verify_fenced_database_cut`
  admits only the latest.
* Each ordered record takes the next version, and one writer orders them. A retired writer acknowledges nothing.

An erase-only write is not limited, and neither are the records that RTDB writes for itself. They take versions, so they
use up the limit of user writes and never extend it.
-/

namespace RTDB.Writer.RegionExposure

/-- The decision for one user write: `head` is the newest decided version, `ahead` what the same wave admitted since. -/
def admits (head ahead covered limit : Nat) : Bool := decide (head + ahead < covered + limit)

structure State where
  head : Nat := 0
  /-- What the newest certified cut covers. -/
  covered : Nat := 0
  /-- The covered version the node last observed. -/
  seen : Nat := 0
  /-- The versions of the acknowledged user commits, newest first. -/
  users : List Nat := []
deriving DecidableEq

inductive Event where
  /-- A user write arrives. -/
  | user
  /-- RTDB writes a record of its own, or an erase is ordered. -/
  | other
  /-- An image through this version is certified. -/
  | certify (through : Nat)
  /-- The node reads the newest certified cut. -/
  | observe
deriving DecidableEq

/-- `limit = none` is a cell without a limit. -/
def step (limit : Option Nat) (state : State) : Event → State
  | .user =>
    if (match limit with | some n => admits state.head 0 state.seen n | none => true) then
      { state with head := state.head + 1, users := (state.head + 1) :: state.users }
    else state
  | .other => { state with head := state.head + 1 }
  | .certify through =>
    if state.covered ≤ through ∧ through ≤ state.head then { state with covered := through } else state
  | .observe => { state with seen := state.covered }

def run (limit : Option Nat) (events : List Event) : State := events.foldl (step limit) {}

/-- The acknowledged user commits that a loss at this moment costs. -/
def lost (state : State) : List Nat := state.users.filter (fun version => decide (state.covered < version))

structure Sound (limit : Nat) (state : State) : Prop where
  seen : state.seen ≤ state.covered
  below : ∀ version ∈ state.users, version ≤ state.head
  near : ∀ version ∈ state.users, version ≤ state.covered + limit
  falling : state.users.Pairwise (· > ·)

theorem step_sound {limit : Nat} {state : State} (sound : Sound limit state) (event : Event) :
    Sound limit (step (some limit) state event) := by
  obtain ⟨seen, below, near, falling⟩ := sound
  cases event with
  | user =>
    by_cases room : state.head < state.seen + limit
    · have taken : step (some limit) state .user =
          { state with head := state.head + 1, users := (state.head + 1) :: state.users } := by
        simp [step, admits, room]
      rw [taken]
      refine ⟨seen, ?_, ?_, ?_⟩
      · intro version member
        cases List.mem_cons.mp member with
        | inl same => exact Nat.le_of_eq same
        | inr old => exact Nat.le_succ_of_le (below version old)
      · intro version member
        cases List.mem_cons.mp member with
        | inl same =>
          show version ≤ state.covered + limit
          omega
        | inr old => exact near version old
      · exact List.pairwise_cons.mpr ⟨fun version old => Nat.lt_succ_of_le (below version old), falling⟩
    · have refused : step (some limit) state .user = state := by simp [step, admits, room]
      rw [refused]
      exact ⟨seen, below, near, falling⟩
  | other => exact ⟨seen, fun version member => Nat.le_succ_of_le (below version member), near, falling⟩
  | certify through =>
    by_cases later : state.covered ≤ through ∧ through ≤ state.head
    · have taken : step (some limit) state (.certify through) = { state with covered := through } := by
        simp [step, later]
      rw [taken]
      refine ⟨Nat.le_trans seen later.1, below, ?_, falling⟩
      intro version member
      exact Nat.le_trans (near version member) (Nat.add_le_add_right later.1 limit)
    · have refused : step (some limit) state (.certify through) = state := by simp [step, later]
      rw [refused]
      exact ⟨seen, below, near, falling⟩
  | observe => exact ⟨Nat.le_refl _, below, near, falling⟩

theorem run_sound (limit : Nat) (events : List Event) : Sound limit (run (some limit) events) := by
  have general : ∀ (rest : List Event) (state : State), Sound limit state →
      Sound limit (rest.foldl (step (some limit)) state) := by
    intro rest
    induction rest with
    | nil => intro state sound; exact sound
    | cons event rest ih => intro state sound; exact ih _ (step_sound sound event)
  exact general events {} ⟨Nat.le_refl _, by simp, by simp, List.Pairwise.nil⟩

/-- Distinct versions within `limit` above `covered` are at most `limit` many. -/
theorem few_above {covered : Nat} : ∀ (versions : List Nat) (limit : Nat), versions.Pairwise (· > ·) →
    (∀ version ∈ versions, version ≤ covered + limit) →
      (versions.filter (fun version => decide (covered < version))).length ≤ limit
  | [], _, _, _ => by simp
  | newest :: older, limit, falling, near => by
    obtain ⟨above, falling⟩ := List.pairwise_cons.mp falling
    have top := near newest (List.mem_cons.mpr (Or.inl rfl))
    by_cases out : covered < newest
    · have rest := few_above (covered := covered) older (limit - 1) falling (by
        intro version member
        have less : version < newest := above version member
        omega)
      have kept : (newest :: older).filter (fun version => decide (covered < version)) =
          newest :: older.filter (fun version => decide (covered < version)) := by simp [out]
      rw [kept, List.length_cons]
      omega
    · have dropped : (newest :: older).filter (fun version => decide (covered < version)) =
          older.filter (fun version => decide (covered < version)) := by simp [out]
      rw [dropped]
      exact few_above older limit falling (fun version member => near version (List.mem_cons.mpr (Or.inr member)))

/-- Whatever was certified, observed or written, a loss costs at most `limit` acknowledged user commits of a database. -/
theorem a_loss_costs_at_most_the_limit (limit : Nat) (events : List Event) :
    (lost (run (some limit) events)).length ≤ limit :=
  few_above _ limit (run_sound limit events).falling (run_sound limit events).near

/-- What an operator and a caller see: the distance from the cut to the head is never less than what a loss costs. -/
theorem the_shown_distance_covers_the_loss (limit : Nat) (events : List Event) :
    (lost (run (some limit) events)).length ≤ (run (some limit) events).head - (run (some limit) events).covered := by
  have sound := run_sound limit events
  refine few_above _ _ sound.falling ?_
  intro version member
  have below := sound.below version member
  omega

/-- A refused writer is admitted again once an image covers more. -/
theorem a_newer_image_reopens_the_writer :
    (run (some 2) [.user, .user, .user]).users = [2, 1] ∧
      (run (some 2) [.user, .user, .user, .certify 2, .observe, .user]).users = [3, 2, 1] := by decide

/-- Without a limit nothing bounds the loss: shipping stops, the writer goes on, and every commit since is gone. -/
theorem without_a_limit_the_loss_grows :
    (lost (run none [.user, .certify 1, .observe, .user, .user, .user])).length = 3 := by decide

/-- A wave that judges each member at the same head, and not after the members before it, exceeds the limit. -/
theorem a_wave_counts_the_members_ahead : admits 0 0 0 1 = true ∧ admits 0 1 0 1 = false := by decide

end RTDB.Writer.RegionExposure
