import Std

set_option autoImplicit false

/-!
# A trim leaves every checkpoint that a reader still asks for

The deadline index of a database holds one checkpoint of its declared change interests for each version at which they changed. A restore, a
fork, an image and the successor of a declared loss each ask for the newest checkpoint at or below a version. A checkpoint
that is gone reads as "this database has no change interest", so a reader cannot see the loss.

A trim at a bar keeps the newest checkpoint at or below the bar and every later one
(`RowDeadlineIndex::trim_interest_cuts_below`). It has three callers:

* `RetentionPlan::prepare` and `WriterCore::trim_row_deadline_history`: the bar is the lower of the restorable floor and
  `WriterCore::loss_start`, the version of the newest root that the register publishes.
* `clear_ended_copies`: the bar is the oldest kept root. It lies at or below the newest one, and at or below the floor by
  `RootRetention.anchor_kept`.

A reader is at or above the floor (a restore, a fork and an image are refused below it, `RowDeadlineIndex::inherited` for
the two births) or at the newest registered root (the successor of a declared loss, `durable_point`). That each caller
passes these bars is read in the source; the shell `deletion-sites` fixes the text and the list of callers.
-/

namespace RTDB.Reclaim.CheckpointTrim

/-- `checkpoint` answers a reader at `version`. -/
def Newest (line : Nat → Prop) (version checkpoint : Nat) : Prop :=
  line checkpoint ∧ checkpoint ≤ version ∧ ∀ other, line other → other ≤ version → other ≤ checkpoint

/-- What a trim at `bar` leaves: every checkpoint above it, and the newest one at or below it. -/
def Trim (line : Nat → Prop) (bar checkpoint : Nat) : Prop :=
  line checkpoint ∧ ∀ other, line other → other ≤ bar → other ≤ checkpoint

theorem a_trim_keeps_each_answer (line : Nat → Prop) {bar version : Nat} (above : bar ≤ version) (checkpoint : Nat) :
    Newest (Trim line bar) version checkpoint ↔ Newest line version checkpoint := by
  constructor
  · intro answer
    obtain ⟨⟨held, over⟩, low, top⟩ := answer
    refine ⟨held, low, fun other there under => ?_⟩
    by_cases below : other ≤ bar
    · exact over other there below
    · exact top other ⟨there, fun third _ deep => by omega⟩ under
  · intro answer
    obtain ⟨held, low, top⟩ := answer
    exact ⟨⟨held, fun other there under => top other there (Nat.le_trans under above)⟩, low,
      fun other there under => top other there.1 under⟩

/-- `ever` is each checkpoint that was recorded and `kept` what is stored. `loss` is the version of the newest root that
the register publishes, and `bar` the highest bar of a trim so far. -/
structure State where
  ever : Nat → Prop
  kept : Nat → Prop
  bar : Nat
  floor : Nat
  loss : Nat

def start : State := ⟨fun _ => False, fun _ => False, 0, 0, 0⟩

inductive Step : State → State → Prop where
  /-- A commit lies above the floor. -/
  | record (s : State) (at_ : Nat) (above : s.floor < at_) :
      Step s ⟨fun c => c = at_ ∨ s.ever c, fun c => c = at_ ∨ s.kept c, s.bar, s.floor, s.loss⟩
  | raise (s : State) (floor : Nat) (up : s.floor ≤ floor) : Step s ⟨s.ever, s.kept, s.bar, floor, s.loss⟩
  | register (s : State) (root : Nat) (up : s.loss ≤ root) : Step s ⟨s.ever, s.kept, s.bar, s.floor, root⟩
  | trim (s : State) (bar : Nat) (restorable : bar ≤ s.floor) (durable : bar ≤ s.loss) :
      Step s ⟨s.ever, Trim s.kept bar, max s.bar bar, s.floor, s.loss⟩

inductive Reach : State → Prop where
  | start : Reach start
  | step {s t : State} (past : Reach s) (next : Step s t) : Reach t

structure Holds (s : State) : Prop where
  low : s.bar ≤ s.floor ∧ s.bar ≤ s.loss
  answers : ∀ version, s.bar ≤ version → ∀ c, Newest s.kept version c ↔ Newest s.ever version c
  stored : ∀ c, s.kept c → s.ever c
  later : ∀ c, s.ever c → s.bar < c → s.kept c

theorem record_keeps_answers {s : State} (h : Holds s) {at_ version : Nat} (over : s.bar < at_)
    (high : s.bar ≤ version) (c : Nat) :
    Newest (fun c => c = at_ ∨ s.kept c) version c ↔ Newest (fun c => c = at_ ∨ s.ever c) version c := by
  constructor
  · intro answer
    obtain ⟨held, low, top⟩ := answer
    refine ⟨Or.imp id (h.stored c) held, low, ?_⟩
    intro other there under
    cases there with
    | inl same => exact top other (Or.inl same) under
    | inr there =>
      by_cases deep : s.bar < other
      · exact top other (Or.inr (h.later other there deep)) under
      · cases held with
        | inl same => omega
        | inr kept =>
          by_cases up : s.bar < c
          · omega
          · have old : Newest s.kept s.bar c :=
              ⟨kept, by omega, fun third stands deep' => top third (Or.inr stands) (by omega)⟩
            exact ((h.answers s.bar (Nat.le_refl _) c).mp old).2.2 other there (by omega)
  · intro answer
    obtain ⟨held, low, top⟩ := answer
    refine ⟨?_, low, fun other there under => top other (Or.imp id (h.stored other) there) under⟩
    cases held with
    | inl same => exact Or.inl same
    | inr there =>
      have old : Newest s.ever version c := ⟨there, low, fun other stands under => top other (Or.inr stands) under⟩
      exact Or.inr ((h.answers version high c).mpr old).1

theorem holds_step {s t : State} (h : Holds s) (next : Step s t) : Holds t := by
  cases next with
  | record at_ above =>
    have over : s.bar < at_ := Nat.lt_of_le_of_lt h.low.1 above
    exact ⟨h.low, fun version high c => record_keeps_answers h over high c,
      fun c held => Or.imp id (h.stored c) held,
      fun c held high => Or.imp id (fun there => h.later c there high) held⟩
  | raise floor up => exact ⟨⟨Nat.le_trans h.low.1 up, h.low.2⟩, h.answers, h.stored, h.later⟩
  | register root up => exact ⟨⟨h.low.1, Nat.le_trans h.low.2 up⟩, h.answers, h.stored, h.later⟩
  | trim bar restorable durable =>
    have low : max s.bar bar ≤ s.floor ∧ max s.bar bar ≤ s.loss :=
      ⟨Nat.max_le.mpr ⟨h.low.1, restorable⟩, Nat.max_le.mpr ⟨h.low.2, durable⟩⟩
    refine ⟨low, ?_, fun c held => h.stored c held.1, ?_⟩
    · intro version high c
      have high : max s.bar bar ≤ version := high
      exact (a_trim_keeps_each_answer s.kept (Nat.le_trans (Nat.le_max_right _ _) high) c).trans
        (h.answers version (Nat.le_trans (Nat.le_max_left _ _) high) c)
    · intro c there high
      have high : max s.bar bar < c := high
      have first : s.bar < c := Nat.lt_of_le_of_lt (Nat.le_max_left _ _) high
      have second : bar < c := Nat.lt_of_le_of_lt (Nat.le_max_right _ _) high
      exact ⟨h.later c there first, fun other _ under => by omega⟩

theorem holds {s : State} (reach : Reach s) : Holds s := by
  induction reach with
  | start => exact ⟨⟨Nat.le_refl _, Nat.le_refl _⟩, fun _ _ _ => Iff.rfl, fun _ held => held, fun _ held _ => held⟩
  | step _ next past => exact holds_step past next

/-- A reader at or above the floor, or at or above the newest registered root, gets the checkpoint that it would get if
nothing had ever been trimmed. -/
theorem every_reader_finds_its_checkpoint {s : State} (reach : Reach s) {version : Nat}
    (reader : s.floor ≤ version ∨ s.loss ≤ version) (c : Nat) :
    Newest s.kept version c ↔ Newest s.ever version c := by
  have h := holds reach
  have high : s.bar ≤ version := by
    cases reader with
    | inl restorable => exact Nat.le_trans h.low.1 restorable
    | inr durable => exact Nat.le_trans h.low.2 durable
  exact h.answers version high c

/-! ## Controls -/

/-- Checkpoints at three and at nine. -/
def two (c : Nat) : Prop := c = 3 ∨ c = 9

/-- The trim as it was: at the floor alone. The floor follows the head, so it can pass the newest registered root. The
successor of a declared loss starts at that root, at five, and finds no checkpoint, though one stood at three. -/
theorem a_trim_past_the_newest_root_loses_the_interests :
    Newest two 5 3 ∧ ∀ c, ¬ Newest (Trim two 10) 5 c := by
  refine ⟨⟨Or.inl rfl, by decide, ?_⟩, ?_⟩
  · intro other there under
    cases there with
    | inl same => omega
    | inr same => omega
  · intro c answer
    have low : c ≤ 5 := answer.2.1
    have over : 9 ≤ c := answer.1.2 9 (Or.inr rfl) (by decide)
    omega

/-- Both bounds hold at the trim, and a birth that was prepared at five before the floor rose to ten reads after it. It
finds nothing, so the read must refuse a version below the floor. -/
theorem a_late_birth_below_the_floor_must_be_refused :
    ∃ s, Reach s ∧ s.ever 3 ∧ 5 < s.floor ∧ ∀ c, ¬ Newest s.kept 5 c := by
  have one : Reach _ := .step .start (.record _ 3 (by decide))
  have both : Reach _ := .step one (.record _ 9 (by decide))
  have raised : Reach _ := .step both (.raise _ 10 (by decide))
  have rooted : Reach _ := .step raised (.register _ 10 (by decide))
  refine ⟨_, .step rooted (.trim _ 10 (by decide) (by decide)), Or.inr (Or.inl rfl), by decide, ?_⟩
  intro c answer
  have low : c ≤ 5 := answer.2.1
  have over : 9 ≤ c := answer.1.2 9 (Or.inl rfl) (by decide)
  omega

#print axioms every_reader_finds_its_checkpoint
#print axioms a_trim_past_the_newest_root_loses_the_interests
#print axioms a_late_birth_below_the_floor_must_be_refused

end RTDB.Reclaim.CheckpointTrim
