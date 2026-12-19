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

/-- At one live issuer cut, a new attempt changes the digest, a later regional
confirmation can extend the deadline and a loss link alone can add a member. -/
structure Cohort where
  digest : Nat
  members : List Nat
  deadline : Nat
  deriving DecidableEq

structure Review where
  observed : Cohort
  confirmed : Option Nat
  lower : Nat
  frames : List Nat
  images : List Nat

def Ready (current : Cohort) (r : Review) : Prop :=
  r.observed = current ∧ r.confirmed = some current.digest ∧
  current.deadline ≤ r.lower ∧ ∀ db ∈ current.members, db ∈ r.frames ∧ db ∈ r.images

/-- After the first arm, until exact retirement or settled disposal.
The occurrence may be ready, claimed, backed off or paced after a successful review. -/
structure State where
  current : Cohort
  due : Option Nat
  reviewed : Option Review

def arm (c : Cohort) (generation : Nat) : State :=
  ⟨c, some generation, none⟩

def retimeClaim (s : State) (claim next : Nat) : State :=
  if s.due = some claim then { s with due := some next } else s

def reopen (s : State) (next : Cohort) : State :=
  { s with current := next, reviewed := none }

inductive Step : State → State → Prop
  | interrupt (s) : Step s s
  | retime (s claim next) : Step s (retimeClaim s claim next)
  | change (s next) : Step s (reopen s next)
  | finish (s : State) (claim next : Nat) (r : Review) (claimed : s.due = some claim)
      (accepted : Ready s.current r) :
      Step s { s with due := some next, reviewed := some r }

theorem stale_claim (s : State) (claim next : Nat) (stale : s.due ≠ some claim) :
    retimeClaim s claim next = s := by
  simp [retimeClaim, stale]

theorem preserves {s t : State} (h : Step s t) (prior : ∃ g, s.due = some g) :
    ∃ g, t.due = some g := by
  cases h with
  | interrupt => exact prior
  | retime s claim next =>
    unfold retimeClaim
    split
    · exact ⟨next, rfl⟩
    · exact prior
  | change => exact prior
  | finish s claim next r claimed accepted => exact ⟨next, rfl⟩

theorem restart_discovery (run : Nat → State) (initial : ∃ g, (run 0).due = some g)
    (steps : ∀ i, Step (run i) (run (i + 1))) (n : Nat) :
    ∃ g, (run n).due = some g := by
  induction n with
  | zero => exact initial
  | succ n ih => exact preserves (steps n) ih

theorem loss_after_success (c : Cohort) (r : Review) (accepted : Ready c r)
    (db : Nat) (absent : db ∉ r.frames) :
    let reviewed : State := ⟨c, some 2, some r⟩
    let later := reopen reviewed { c with members := db :: c.members }
    Step (arm c 1) reviewed ∧ Step reviewed later ∧ later.due = some 2 ∧ ¬ Ready later.current r := by
  intro reviewed later
  refine ⟨.finish _ 1 2 r rfl accepted, .change _ _, rfl, ?_⟩
  intro ready
  exact absent (ready.2.2.2 db (by simp [later, reopen])).1

theorem stale_review_refused (current : Cohort) (r : Review)
    (changed : r.observed.digest ≠ current.digest ∨ r.observed.members ≠ current.members ∨
      current.deadline > r.lower ∨ r.confirmed ≠ some current.digest ∨
      ∃ db ∈ current.members, db ∉ r.frames ∨ db ∉ r.images) : ¬ Ready current r := by
  rintro ⟨same, confirmed, past, covered⟩
  rcases changed with digest | members | early | missing | ⟨db, member, absent⟩
  · exact digest (congrArg Cohort.digest same)
  · exact members (congrArg Cohort.members same)
  · exact Nat.not_lt_of_ge past early
  · exact missing confirmed
  · rcases absent with frames | images
    · exact frames (covered db member).1
    · exact images (covered db member).2

/-- On a stable suffix, project useful actions onto the existing erase rank.
Activation includes opening the proposal and confirming the full regional cut.
A useful lower sample reaches the reader deadline. Each frame and image step discharges
one outstanding member. A final step rereads the cohort and retains the paced successor.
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

theorem completion_after_quiescence (history : Nat → State) (initial : ∃ g, (history 0).due = some g)
    (events : ∀ i, Step (history i) (history (i+1)))
    (run : Nat → Phase) (dispatch service : Nat → Bool)
    (step : ∀ i, run (i+1) = if dispatch i && service i then visit (run i) else run i)
    (projection : ∀ i, run i = .complete ↔
      ∃ r, (history i).reviewed = some r ∧ Ready (history i).current r)
    (available : ∀ i, (∃ g, (history i).due = some g) → run i ≠ .complete →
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
    obtain ⟨j, later, fired, useful⟩ := available _ live debt
    refine ⟨j+1, by omega, ?_⟩
    rw [Nat.add_sub_cancel, step j, ite_eq_left (by simp [fired, useful])]
    exact useful_decreases _ (pending j (by omega))

theorem consumed_collect_alone (c next : Cohort) :
    (reopen ⟨c, none, none⟩ next).due = none ∧ (reopen (arm c 1) next).due = some 1 :=
  ⟨rfl, rfl⟩

/-- The queued successor holds the turn even when the act is interrupted.
Only claim advances it. The cut, generation guard and evidence remain separate. -/
def slot (turn width : Nat) := (turn % (2^64)) % width

private theorem reduceStart (a b n : Nat) : (a + b) % n = (a % n + b) % n := by
  rw [Nat.add_mod a b n, Nat.add_mod (a % n) b n, Nat.mod_mod]

private theorem reaches (turn width index : Nat) (inside : index < width) :
    ∃ offset < width, (turn + offset) % width = index := by
  have bound := Nat.mod_lt turn (show 0 < width by omega)
  by_cases ahead : turn % width ≤ index
  · refine ⟨index - turn % width, by omega, ?_⟩
    rw [reduceStart, Nat.add_sub_of_le ahead, Nat.mod_eq_of_lt inside]
  · refine ⟨width - turn % width + index, by omega, ?_⟩
    rw [reduceStart, ← Nat.add_assoc, Nat.add_sub_of_le (Nat.le_of_lt bound),
        Nat.add_mod_left, Nat.mod_eq_of_lt inside]

/-- At most one extra partial round across u64 wrap. The same calculation
applies separately to the missing members and the first ring to close. -/
theorem rotation_reaches (turn width index : Nat) (fits : width ≤ 2^64) (inside : index < width) :
    ∃ offset < 2 * width, slot (turn + offset) width = index := by
  let start := turn % (2^64)
  obtain ⟨offset, short, chosen⟩ := reaches start width index inside
  by_cases room : start + offset < 2^64
  · refine ⟨offset, by omega, ?_⟩
    unfold slot
    rw [reduceStart turn offset, Nat.mod_eq_of_lt room]
    exact chosen
  · have bound : start < 2^64 := Nat.mod_lt _ (by decide)
    refine ⟨2^64 - start + index, by omega, ?_⟩
    unfold slot
    rw [reduceStart turn _ (2^64)]
    change ((start + (2^64 - start + index)) % (2^64)) % width = index
    rw [← Nat.add_assoc, Nat.add_sub_of_le (Nat.le_of_lt bound), Nat.add_mod_left,
        Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le inside fits), Nat.mod_eq_of_lt inside]

/-- The hosted review leads with the current residue and retries the
preceding winning turn on the same freshly enumerated inventory. A collision
at wrap needs only one offer for that residue. This counts only guaranteed
opportunities, even if a different second slot can also be serviced. -/
def paired (service : Nat → Bool) (previous width : Nat) : Bool :=
  service (slot (previous + 1) width) || service (slot previous width)

/-- In an unchanged window a slot reached by the first selection is
offered again on the next claim. Service can fail at either opportunity. -/
theorem paired_rotation (previous width index : Nat) (fits : width ≤ 2^64)
    (inside : index < width) (service : Nat → Nat → Bool)
    (available : ∀ i, i < 2 * width → service i index = true ∨ service (i+1) index = true) :
    ∃ i ≤ 2 * width, paired (service i) (previous + i) width = true := by
  obtain ⟨i, short, chosen⟩ := rotation_reaches (previous + 1) width index fits inside
  rw [show previous + 1 + i = previous + i + 1 by omega] at chosen
  rcases available i short with paid | paid
  · exact ⟨i, by omega, by simp [paired, chosen, paid]⟩
  · refine ⟨i+1, by omega, ?_⟩
    rw [show previous + (i+1) = previous + i + 1 by omega]
    simp [paired, chosen, paid]

/-- At turn six, a newly lost predecessor 77 sorts before the issuer
and the child. Reusing the old index or the old width would miss the child.
The successful invitation does not supply the missing evidence. -/
theorem loss_reorders_offers :
    let before : Cohort := ⟨8, [90, 91], 28⟩
    let after : Cohort := ⟨8, [77, 90, 91], 28⟩
    let work : Review := ⟨before, some 8, 28, [90, 91], [90, 91]⟩
    let useful := fun (i : Nat) => decide (after.members[i]? = some 91)
    slot 5 2 = 1 ∧ slot 5 3 = 2 ∧ useful (slot 6 3) = false ∧
      paired useful 5 3 = true ∧ ¬ Ready after work := by
  intro before after work useful
  refine ⟨by decide, by decide, ?_, ?_, ?_⟩
  · rfl
  · rfl
  · exact stale_review_refused after work (Or.inr (Or.inl (by simp [work, before, after])))

/-- A stuck first arm and an unreachable first ring leave independent
opportunities on the next claim. Neither partial offer passes the barrier. -/
theorem interrupted_rotation :
    let c : Cohort := ⟨8, [77, 90], 28⟩
    let r : Review := ⟨c, some 8, 28, [90], [90]⟩
    slot 2 2 = 0 ∧ slot 3 2 = 1 ∧ slot 4 2 = 0 ∧
      (retimeClaim (arm c 2) 2 3).due = some 3 ∧ ¬ Ready c r := by
  intro c r
  refine ⟨by decide, by decide, by decide, rfl, ?_⟩
  intro ready
  have impossible := (ready.2.2.2 77 (by simp [c])).1
  simp [r] at impossible

end RTDB.Erase.Live.Archive
