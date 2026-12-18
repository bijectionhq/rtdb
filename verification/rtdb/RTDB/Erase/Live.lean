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

namespace RTDB.Erase.Live.Archive

/-- Fixed issuer and position. A token identifies either the create-only receipt or
a particular sealed proposal. The digest includes every attempt and puncturing pass.
Membership includes the covered and lost databases. -/
structure Cohort where
  digest : Nat
  members : List Nat
  deadline : Nat
  deriving DecidableEq

structure Review where
  observed : Cohort
  confirmed : Option Nat
  lower : Nat
  images : List Nat

def Ready (current : Cohort) (r : Review) : Prop :=
  r.observed = current ∧ r.confirmed = some current.digest ∧
  current.deadline ≤ r.lower ∧ ∀ db ∈ current.members, db ∈ r.images

/-- Projection on the last materialization that changed the archived cohort.
The last of archive publication and a fact write owns the outstanding review.
A timer for an earlier write can run too. Its final inventory must still match. -/
structure State where
  current : Cohort
  owner : Nat
  due : Nat → Bool
  reviewed : Option Review

def Covered (s : State) : Prop :=
  s.due s.owner = true ∨ ∃ r, s.reviewed = some r ∧ Ready s.current r

def arm (s : State) (key : Nat) : State :=
  { s with due := fun k => if k = key then true else s.due k }

def publish (s : State) (key : Nat) (next : Cohort) : State :=
  if s.due key then { s with owner := key, current := next, reviewed := none } else s

/-- An obsolete claim cannot clear its replacement. A successful visit consumes
its own generation only after materialization and the final joined review. -/
inductive Step : State → State → Prop
  | interrupt (s) : Step s s
  | invite (s key) : Step s (arm s key)
  | materialize (s key next) : Step s (publish s key next)
  | finish (s : State) (key : Nat) (r : Review) (claimed : s.due key = true)
      (accepted : Ready s.current r) :
      Step s { s with due := fun k => if k = key then false else s.due k, reviewed := some r }

theorem preserves {s t : State} (h : Step s t) (prior : Covered s) : Covered t := by
  cases h with
  | interrupt => exact prior
  | invite s key =>
    rcases prior with live | done
    · left
      by_cases same : s.owner = key <;> simp [arm, same, live]
    · exact Or.inr done
  | materialize s key next =>
    by_cases active : s.due key = true
    · left
      simp [publish, active]
    · simpa [publish, active] using prior
  | finish s key r _ accepted => exact Or.inr ⟨r, rfl, accepted⟩

theorem restart_discovery (run : Nat → State) (start : Covered (run 0))
    (steps : ∀ i, Step (run i) (run (i + 1))) (n : Nat)
    (debt : ¬ ∃ r, (run n).reviewed = some r ∧ Ready (run n).current r) :
    (run n).due (run n).owner = true := by
  have invariant : ∀ i, Covered (run i) := by
    intro i
    induction i with
    | zero => exact start
    | succ i ih => exact preserves (steps i) ih
  exact Or.resolve_right (invariant n) debt

theorem early_delivery_or_publisher (s : State) (key : Nat) (next : Cohort) :
    (publish (arm s key) key next).current = next ∧
    (publish (arm s key) key next).due key = true := by
  simp [publish, arm]

/-- A progress visit may leave before an archive only after materializing.
Even a delayed publisher then adds no new fact. If it saw absence, the later
archive inventory contains its fact under the fresh complete listing premise. -/
theorem before_archive {written checked archived listed fact : Nat} {facts : List Nat}
    (materialized : written ≤ checked) (absence : checked < archived) (review : archived ≤ listed)
    (listing : written ≤ listed → fact ∈ facts) : fact ∈ facts :=
  listing (by omega)

theorem stale_review_refused (current : Cohort) (r : Review)
    (changed : r.observed.digest ≠ current.digest ∨ r.observed.members ≠ current.members ∨
      current.deadline > r.lower ∨ r.confirmed ≠ some current.digest ∨
      ∃ db ∈ current.members, db ∉ r.images) : ¬ Ready current r := by
  rintro ⟨same, confirmed, past, covered⟩
  rcases changed with digest | members | early | missing | ⟨db, member, absent⟩
  · exact digest (congrArg Cohort.digest same)
  · exact members (congrArg Cohort.members same)
  · exact Nat.not_lt_of_ge past early
  · exact missing confirmed
  · exact absent (covered db member)

/-- On a stable suffix, project useful actions onto the existing erase rank.
Activation includes opening the proposal and confirming the full regional cut.
A useful lower sample reaches the reader deadline. Each image step discharges
one outstanding member. A final step rereads the cohort and settles the claim.
Interruptions, unrelated Collect visits and unsuccessful service are idle. -/
def visit : Phase → Phase
  | .armed n => .rotated n
  | .rotated n => .clipped n
  | .clipped (n + 1) => .clipped n
  | .clipped 0 => .complete
  | .complete => .complete

theorem useful_decreases (p : Phase) (owed : p ≠ .complete) : Progress p (visit p) := by
  cases p with
  | armed n => exact .rotate n
  | rotated n => exact .clip n
  | clipped n =>
    cases n with
    | zero => exact .receipt
    | succ n => exact .settle n
  | complete => contradiction

theorem completion_after_quiescence (history : Nat → State) (initial : Covered (history 0))
    (events : ∀ i, Step (history i) (history (i+1)))
    (run : Nat → Phase) (dispatch service : Nat → Bool)
    (step : ∀ i, run (i+1) = if dispatch i && service i then visit (run i) else run i)
    (projection : ∀ i, run i = .complete ↔
      ∃ r, (history i).reviewed = some r ∧ Ready (history i).current r)
    (available : ∀ i, (history i).due (history i).owner = true → run i ≠ .complete →
      ∃ j ≥ i, dispatch j = true ∧ service j = true)
    (start : Nat) : ∃ later ≥ start, ∃ r, (history later).reviewed = some r ∧
        Ready (history later).current r := by
  have steps : ∀ i, tick (run i) (run (i+1)) := by
    intro i
    rw [step i]
    split
    · by_cases done : run i = .complete
      · exact Or.inl (by simp [done, visit])
      · exact Or.inr (useful_decreases _ done)
    · exact Or.inl rfl
  by_cases finished : ∃ later, start ≤ later ∧ run later = .complete
  · obtain ⟨later, after, done⟩ := finished
    exact ⟨later, after, (projection later).mp done⟩
  · have pending (i : Nat) (after : start ≤ i) : run i ≠ .complete :=
      fun done => finished ⟨i, after, done⟩
    exfalso
    apply finished
    refine eventually_complete run steps ?_ start
    intro i _
    have debt := pending (max start i) (Nat.le_max_left _ _)
    have live := restart_discovery history initial events (max start i)
      (fun r => debt ((projection _).mpr r))
    obtain ⟨j, later, fired, useful⟩ := available _ live debt
    refine ⟨j+1, by omega, ?_⟩
    rw [Nat.add_sub_cancel, step j, if_pos (by simp [fired, useful])]
    exact useful_decreases _ (pending j (by omega))

theorem consumed_collect_alone :
    let s : State := ⟨⟨1, [7], 10⟩, 0, fun _ => false, none⟩
    ¬ Covered s ∧ Covered (publish (arm s 8) 8 ⟨2, [7, 9], 13⟩) := by
  intro s
  constructor
  · simp [Covered, s]
  · left
    rfl

end RTDB.Erase.Live.Archive
