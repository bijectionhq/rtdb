import Std

/-!
The opening of a database subscription (`adapter-services/src/cell/heads/route/pool_watch/subscription.rs`).

A subscriber holds everything through its starting cut. The feed serves it only entries after a sampled tail, so the
subscriber also asks for the committed end in a round sent after that sample and reports it when it exceeds the cut
(`subscription/opening.rs` `unreported`). From there it reports a feed entry only past what it already reported
(`subscription/opening.rs` `Reported::report`).

`Sampled` is the premise on the round: every commit is at or below the committed end, or a feed entry after the sample
reaches it. The fresh round discharges the first case for a commit acknowledged before it was sent
(`RTDB.Read.Fresh.CoversAcks`), and the round follows the sample, so any other commit reaches the feed after it.
-/

namespace RTDB.Read.WatchOpening

/-- The position the opening round adds. -/
def unreported (held committed : Nat) : Option Nat :=
  if held < committed then some committed else none

/-- The starting cut and the recorded head are lower bounds, even if a cursor or seal is absent. -/
def headProgress (floor : Nat) (observed : Option Nat) : Nat :=
  max floor (observed.getD floor)

/-- Without a cursor, the reader starts at the current live version unless it asked for this id. -/
def unheldVersion (byId ended : Bool) (version : Nat) : Nat :=
  if byId || ended then 0 else version

def heldVersion (known : Option Nat) (unheld : Nat) : Nat :=
  known.getD unheld

/-- This concerns only the version component of a head.
An advance in committed position can independently require delivery. -/
theorem first_version_owed (byId ended : Bool) (version : Nat) (positive : 0 < version) :
    unreported (heldVersion none (unheldVersion byId ended version)) version = some version ↔
      byId = true ∨ ended = true := by
  cases byId <;> cases ended <;> simp [unreported, heldVersion, unheldVersion, positive]

theorem held_version_not_repeated (version fallback : Nat) :
    unreported (heldVersion (some version) fallback) version = none := by
  simp [unreported, heldVersion]

/-- Both database projections must agree with the database selected by this feed. -/
def cursorScope (cell pool scopeId cutId : Bool) (epoch version : Nat) : Prop :=
  cell = true ∧ pool = true ∧ scopeId = true ∧ cutId = true ∧ 0 < epoch ∧ epoch ≤ version

def headAdvances (prior : Option Nat) (next : Nat) : Prop :=
  ∀ v, prior = some v → v < next

theorem resumed_writer {cell pool scopeId cutId : Bool} {epoch version next : Nat}
    (bound : cursorScope cell pool scopeId cutId epoch version)
    (advance : headAdvances (some version) next) :
    0 < epoch ∧ epoch < next ∧ unreported version next = some next := by
  obtain ⟨_, _, _, _, positive, within⟩ := bound
  have past := advance version rfl
  exact ⟨positive, Nat.lt_of_le_of_lt within past, by simp [unreported, past]⟩

#print axioms resumed_writer

def canAdvance (ended : Option Bool) : Prop := ended ≠ some true

def needsProof (admitted : Option Bool) : Prop := admitted = some false

def reportMissing (absent requested : Bool) : Prop := absent = true ∧ requested = true

/-- A cursor brought by the request carries no proof.
After a checked read, only an explicit absence for a requested id can be disclosed. -/
theorem resumed_exclusion (ended : Option Bool) (absent requested : Bool) :
    canAdvance ended ∧ needsProof (some false) ∧ reportMissing absent requested ↔
      ended ≠ some true ∧ absent = true ∧ requested = true := by
  simp [canAdvance, needsProof, reportMissing]

/-- A commit above both starting positions remains visible through either source of head progress. -/
theorem head_read_reaches (start recorded commit : Nat) (cursor sealEnd : Option Nat)
    (afterStart : start < commit) (afterCursor : cursor.getD start < commit)
    (covered : commit ≤ recorded ∨ commit ≤ sealEnd.getD recorded) :
    unreported (headProgress start cursor) (headProgress recorded sealEnd) =
      some (headProgress recorded sealEnd) := by
  have past : headProgress start cursor < commit := by
    unfold headProgress
    rcases Nat.le_total start (cursor.getD start) with left | right
    · rw [Nat.max_eq_right left]
      exact afterCursor
    · rw [Nat.max_eq_left right]
      exact afterStart
  have within : commit ≤ headProgress recorded sealEnd := by
    rcases covered with head | sealed
    · exact Nat.le_trans head (Nat.le_max_left _ _)
    · exact Nat.le_trans sealed (Nat.le_max_right _ _)
  unfold unreported
  rw [ite_eq_left (Nat.lt_of_lt_of_le past within)]

/-- The feed entries reported by a subscriber that has reported everything through `held`. -/
def follow : Nat → List Nat → List Nat
  | _, [] => []
  | held, entry :: rest => if held < entry then entry :: follow entry rest else follow held rest

/-- Everything one subscription reports from its starting cut. -/
def reports (held committed : Nat) (entries : List Nat) : List Nat :=
  match unreported held committed with
  | some position => position :: follow position entries
  | none => follow held entries

def Sampled (commits : Nat → Prop) (committed : Nat) (entries : List Nat) : Prop :=
  ∀ commit, commits commit → commit ≤ committed ∨ ∃ entry ∈ entries, commit ≤ entry

/-- Every commit past the starting cut is reached by a report. -/
def Covers (commits : Nat → Prop) (held : Nat) (reported : List Nat) : Prop :=
  ∀ commit, commits commit → held < commit → ∃ position ∈ reported, commit ≤ position

theorem follow_past (entries : List Nat) :
    ∀ held, ∀ position ∈ follow held entries, held < position := by
  induction entries with
  | nil => intro held position reported; simp [follow] at reported
  | cons entry rest step =>
    intro held position reported
    by_cases past : held < entry
    · rw [follow, ite_eq_left past] at reported
      rcases List.mem_cons.mp reported with same | later
      · exact same ▸ past
      · exact Nat.lt_trans past (step entry position later)
    · rw [follow, ite_eq_right past] at reported
      exact step held position reported

theorem follow_increases (entries : List Nat) :
    ∀ held, (follow held entries).Pairwise (· < ·) := by
  induction entries with
  | nil => intro held; simp [follow]
  | cons entry rest step =>
    intro held
    by_cases past : held < entry
    · rw [follow, ite_eq_left past]
      exact List.pairwise_cons.mpr ⟨follow_past rest entry, step entry⟩
    · rw [follow, ite_eq_right past]
      exact step held

theorem follow_reaches (entries : List Nat) :
    ∀ held commit, held < commit → (∃ entry ∈ entries, commit ≤ entry) →
      ∃ position ∈ follow held entries, commit ≤ position := by
  induction entries with
  | nil => intro held commit _ reached; obtain ⟨_, member, _⟩ := reached; cases member
  | cons entry rest step =>
    intro held commit after reached
    obtain ⟨later, member, reaches⟩ := reached
    by_cases past : held < entry
    · rw [follow, ite_eq_left past]
      by_cases here : commit ≤ entry
      · exact ⟨entry, List.mem_cons_self, here⟩
      · rcases List.mem_cons.mp member with same | tail
        · exact absurd (same ▸ reaches) here
        · obtain ⟨position, reported, bound⟩ :=
            step entry commit (Nat.lt_of_not_le here) ⟨later, tail, reaches⟩
          exact ⟨position, List.mem_cons_of_mem _ reported, bound⟩
    · rw [follow, ite_eq_right past]
      rcases List.mem_cons.mp member with same | tail
      · exact absurd (Nat.lt_of_lt_of_le after (same ▸ reaches)) past
      · exact step held commit after ⟨later, tail, reaches⟩

theorem reports_behind {held committed : Nat} (behind : held < committed) (entries : List Nat) :
    reports held committed entries = committed :: follow committed entries := by
  simp [reports, unreported, behind]

theorem reports_current {held committed : Nat} (current : ¬ held < committed) (entries : List Nat) :
    reports held committed entries = follow held entries := by
  simp [reports, unreported, current]

/-- A subscription reaches every commit after its starting cut. -/
theorem reports_cover {commits : Nat → Prop} {held committed : Nat} {entries : List Nat}
    (sampled : Sampled commits committed entries) : Covers commits held (reports held committed entries) := by
  intro commit happened after
  by_cases behind : held < committed
  · rw [reports_behind behind]
    by_cases opening : commit ≤ committed
    · exact ⟨committed, List.mem_cons_self, opening⟩
    · obtain ⟨position, reported, bound⟩ := follow_reaches entries committed commit (Nat.lt_of_not_le opening)
        ((sampled commit happened).resolve_left opening)
      exact ⟨position, List.mem_cons_of_mem _ reported, bound⟩
  · rw [reports_current behind]
    refine follow_reaches entries held commit after ((sampled commit happened).resolve_left ?_)
    intro opening
    exact behind (Nat.lt_of_lt_of_le after opening)

/-- Reports strictly increase past the starting cut, so none repeats or goes back. -/
theorem reports_increase (held committed : Nat) (entries : List Nat) :
    (held :: reports held committed entries).Pairwise (· < ·) := by
  by_cases behind : held < committed
  · rw [reports_behind behind]
    refine List.pairwise_cons.mpr ⟨?_, List.pairwise_cons.mpr ⟨follow_past entries committed, follow_increases entries committed⟩⟩
    intro position reported
    rcases List.mem_cons.mp reported with same | later
    · exact same ▸ behind
    · exact Nat.lt_trans behind (follow_past entries committed position later)
  · rw [reports_current behind]
    exact List.pairwise_cons.mpr ⟨follow_past entries held, follow_increases entries held⟩

/-- Control: without the opening round a sampled feed loses a commit made before the sample, on a database that then
stays quiet. -/
theorem feed_alone_misses_a_commit :
    ∃ (commits : Nat → Prop) (held committed : Nat) (entries : List Nat),
      Sampled commits committed entries ∧ ¬ Covers commits held (follow held entries) := by
  refine ⟨(· = 1), 0, 1, [], ?_, ?_⟩
  · intro commit happened
    exact Or.inl (Nat.le_of_eq happened)
  · intro covers
    obtain ⟨position, reported, _⟩ := covers 1 rfl Nat.zero_lt_one
    simp [follow] at reported

def includesDatabase (selected : Option Nat) (database : Nat) : Prop :=
  selected = none ∨ selected = some database

theorem subscription_isolates_database {selected database : Nat}
    (taken : includesDatabase (some selected) database) : selected = database := by
  simpa [includesDatabase] using taken

end RTDB.Read.WatchOpening
