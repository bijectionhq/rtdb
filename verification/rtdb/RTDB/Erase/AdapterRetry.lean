import Std

namespace RTDB.Erase.AdapterRetry

structure State where
  head : Nat := 0
  floor : Nat := 0
  firstAttempt : Option Nat := none
  receipt : Bool := false
  frame : Bool := false
  scanAvailable : Bool := true
  commits : List Nat := []
  masked : List Nat := []

inductive Scan where
  | found | clear | unknown
  deriving DecidableEq

def maxScanRecords : Nat := 65536

def scanSince (state : State) (start : Nat) : Scan :=
  if start < state.floor ∨ maxScanRecords < state.head - start ∨ state.scanAvailable = false then .unknown
  else if state.commits.any (fun pos => decide (start < pos ∧ pos ≤ state.head)) then .found
  else .clear

inductive Decision where
  | replay | execute | keyExpired
  deriving DecidableEq

def decideRequest (state : State) : Decision :=
  if state.receipt then .replay
  else if state.frame then .keyExpired
  else match state.firstAttempt with
  | none => .execute
  | some start => if scanSince state start = .clear then .execute else .keyExpired

def recordAttempt (state : State) : State :=
  { state with firstAttempt := some (state.firstAttempt.getD state.head) }

def commitErase (state : State) (subjects : List Nat) : State :=
  { recordAttempt state with
    head := state.head + 1
    receipt := true
    commits := (state.head + 1) :: state.commits
    masked := state.masked ++ subjects }

structure Invariant (state : State) : Prop where
  tracked : ∀ pos ∈ state.commits, ∃ start, state.firstAttempt = some start ∧ start < pos ∧ pos ≤ state.head
  attemptWithinHead : ∀ start, state.firstAttempt = some start → start ≤ state.head
  atMostOnce : state.commits.length ≤ 1

theorem record_attempt_keeps_first (state : State) (first : Nat) (recorded : state.firstAttempt = some first) :
    (recordAttempt state).firstAttempt = some first := by
  simp only [recordAttempt, recorded, Option.getD_some]

private theorem record_attempt_preserves {state : State} (sound : Invariant state) :
    Invariant (recordAttempt state) := by
  refine ⟨?_, ?_, sound.atMostOnce⟩
  · intro pos present
    obtain ⟨start, recorded, earlier, bounded⟩ := sound.tracked pos present
    exact ⟨start, record_attempt_keeps_first state start recorded, earlier, bounded⟩
  · intro start recorded
    cases previous : state.firstAttempt with
    | none =>
      have same : state.head = start := by simpa only [recordAttempt, previous, Option.getD_none, Option.some.injEq] using recorded
      exact Nat.le_of_eq same.symm
    | some first =>
      have same : first = start := by simpa only [recordAttempt, previous, Option.getD_some, Option.some.injEq] using recorded
      exact same ▸ sound.attemptWithinHead first previous

theorem committed_without_receipt_expires {state : State} (sound : Invariant state)
    (noReceipt : state.receipt = false) {pos : Nat} (committed : pos ∈ state.commits) :
    decideRequest state = .keyExpired := by
  obtain ⟨start, recorded, earlier, bounded⟩ := sound.tracked pos committed
  have seen : state.commits.any (fun found => decide (start < found ∧ found ≤ state.head)) = true :=
    List.any_eq_true.mpr ⟨pos, committed, decide_eq_true ⟨earlier, bounded⟩⟩
  have denied : scanSince state start ≠ .clear := by
    unfold scanSince
    split
    · decide
    · simp [seen]
  simp only [decideRequest, noReceipt, Bool.false_eq_true, if_false]
  split
  · rfl
  · simp only [recorded, denied, if_false]

theorem uncommitted_attempt_with_complete_suffix_executes (state : State) (start : Nat)
    (noReceipt : state.receipt = false) (noFrame : state.frame = false)
    (recorded : state.firstAttempt = some start) (empty : state.commits = [])
    (complete : ¬ (start < state.floor ∨ maxScanRecords < state.head - start ∨ state.scanAvailable = false)) :
    decideRequest state = .execute := by
  simp [decideRequest, scanSince, noReceipt, noFrame, recorded, empty, complete]

theorem trimmed_attempt_without_receipt_expires (state : State) (start : Nat)
    (noReceipt : state.receipt = false) (noFrame : state.frame = false)
    (recorded : state.firstAttempt = some start) (trimmed : start < state.floor) :
    decideRequest state = .keyExpired := by
  simp [decideRequest, scanSince, noReceipt, noFrame, recorded, trimmed]

/-- Model only, with no product binding: the retired byte-erase retry, which kept a stored
attempt and cleared it by scanning the writer log from it. The scan and its budget were deleted
with the byte adapter erase (9aa3679e45, owner ruling 2026-12-08 "Remove 5, then restate"). A
typed submit's retry is decided by its retained receipt alone, proved by the Verus area
`adapter_submit_judge` (`an_absent_receipt_proceeds` and its siblings over `decide_receipt`). -/
theorem recorded_retry_requires_clear_scan (state : State) (start : Nat)
    (noReceipt : state.receipt = false) (recorded : state.firstAttempt = some start) :
    decideRequest state = .execute ↔ state.frame = false ∧ scanSince state start = .clear := by
  cases frame : state.frame with
  | false =>
    by_cases clear : scanSince state start = .clear
    · simp [decideRequest, noReceipt, recorded, frame, clear]
    · simp [decideRequest, noReceipt, recorded, frame, clear]
  | true => simp [decideRequest, noReceipt, frame]

/-- Model only, with no product binding: the retired byte-erase retry's scan budget. No scan
remains on the typed path (see `recorded_retry_requires_clear_scan`). -/
theorem recorded_retry_past_scan_budget_expires (state : State) (start : Nat)
    (noReceipt : state.receipt = false) (recorded : state.firstAttempt = some start)
    (pastBudget : maxScanRecords < state.head - start) : decideRequest state = .keyExpired := by
  have unknown : scanSince state start = .unknown := by
    unfold scanSince
    rw [if_pos (Or.inr (Or.inl pastBudget))]
  cases frame : state.frame <;> simp [decideRequest, noReceipt, recorded, frame, unknown]

theorem recorded_frame_blocks_execution (state : State)
    (frame : state.frame = true) : decideRequest state ≠ .execute := by
  cases receipt : state.receipt <;> simp [decideRequest, receipt, frame]

theorem execute_requires_no_commit {state : State} (sound : Invariant state)
    (allowed : decideRequest state = .execute) : state.commits = [] := by
  cases commits : state.commits with
  | nil => rfl
  | cons pos rest =>
    have committed : pos ∈ state.commits := commits.symm ▸ List.mem_cons_self
    cases receipt : state.receipt with
    | false =>
      rw [committed_without_receipt_expires sound receipt committed] at allowed
      cases allowed
    | true => simp [decideRequest, receipt] at allowed

private theorem commit_preserves {state : State} {subjects : List Nat} (sound : Invariant state)
    (allowed : decideRequest state = .execute) : Invariant (commitErase state subjects) := by
  have empty := execute_requires_no_commit sound allowed
  have tracked := record_attempt_preserves sound
  have anchor : (recordAttempt state).firstAttempt = some (state.firstAttempt.getD state.head) := rfl
  refine ⟨?_, ?_, ?_⟩
  · intro pos present
    change pos ∈ (state.head + 1) :: state.commits at present
    rw [empty] at present
    have same := List.mem_singleton.mp present
    subst pos
    exact ⟨_, anchor, Nat.lt_succ_of_le (tracked.attemptWithinHead _ anchor), Nat.le_refl _⟩
  · intro start recorded
    exact Nat.le_trans (tracked.attemptWithinHead start recorded) (Nat.le_succ _)
  · change ((state.head + 1) :: state.commits).length ≤ 1
    simp [empty]

inductive Step (before : State) : State → Prop where
  | record : decideRequest before = .execute → Step before (recordAttempt before)
  | append (subjects : List Nat) : decideRequest before = .execute → Step before (commitErase before subjects)
  | expireReceipt : Step before { before with receipt := false }
  | answer : before.commits ≠ [] → Step before { before with frame := true }
  | trim (floor : Nat) : Step before { before with floor }
  | scanAvailability (available : Bool) : Step before { before with scanAvailable := available }
  | advance (head : Nat) : before.head ≤ head → Step before { before with head }

theorem step_preserves {before after : State} (step : Step before after) (sound : Invariant before) :
    Invariant after := by
  cases step with
  | record _ => exact record_attempt_preserves sound
  | append _ allowed => exact commit_preserves sound allowed
  | expireReceipt => exact ⟨sound.tracked, sound.attemptWithinHead, sound.atMostOnce⟩
  | answer _ => exact ⟨sound.tracked, sound.attemptWithinHead, sound.atMostOnce⟩
  | trim _ => exact ⟨sound.tracked, sound.attemptWithinHead, sound.atMostOnce⟩
  | scanAvailability _ => exact ⟨sound.tracked, sound.attemptWithinHead, sound.atMostOnce⟩
  | advance _ ordered =>
    refine ⟨?_, ?_, sound.atMostOnce⟩
    · intro pos present
      obtain ⟨start, recorded, earlier, bounded⟩ := sound.tracked pos present
      exact ⟨start, recorded, earlier, Nat.le_trans bounded ordered⟩
    · intro start recorded
      exact Nat.le_trans (sound.attemptWithinHead start recorded) ordered

inductive History : State → Prop where
  | initial : History {}
  | step {before after : State} : History before → Step before after → History after

theorem history_invariant {state : State} (history : History state) : Invariant state := by
  induction history with
  | initial => constructor <;> simp
  | step _ transition invariant => exact step_preserves transition invariant

theorem at_most_one_erase_per_key {state : State} (history : History state) : state.commits.length ≤ 1 :=
  (history_invariant history).atMostOnce

def visible (state : State) (subject : Nat) : Prop := subject ∉ state.masked

def freshKey (previous : State) : State :=
  { previous with firstAttempt := none, receipt := false, frame := false, commits := [] }

theorem fresh_key_reissue_masks_its_subjects (previous : State) (subjects : List Nat) :
    decideRequest (freshKey previous) = .execute ∧
      ∀ subject ∈ subjects, ¬ visible (commitErase (freshKey previous) subjects) subject := by
  refine ⟨rfl, ?_⟩
  intro subject present stillVisible
  exact stillVisible (List.mem_append_right _ present)

theorem reissue_preserves_visibility_of_already_masked_subjects (previous : State) (subjects : List Nat)
    (covered : ∀ subject ∈ subjects, subject ∈ previous.masked) (subject : Nat) :
    visible (commitErase (freshKey previous) subjects) subject ↔ visible previous subject := by
  change (subject ∉ previous.masked ++ subjects) ↔ subject ∉ previous.masked
  rw [List.mem_append]
  exact not_congr ⟨fun present => present.elim id (covered subject), Or.inl⟩

theorem ignoring_the_attempt_admits_a_second_erase :
    let first := { commitErase {} [7] with receipt := false }
    let ignored := { first with firstAttempt := none }
    decideRequest first = .keyExpired ∧ decideRequest ignored = .execute ∧
      (commitErase ignored [7]).commits.length = 2 := by decide

private def commitBeforeAttempt (state : State) (subjects : List Nat) : State :=
  { commitErase state subjects with firstAttempt := state.firstAttempt }

theorem recording_after_commit_allows_a_crash_to_lose_the_attempt :
    let interrupted := { commitBeforeAttempt {} [7] with receipt := false }
    interrupted.commits.length = 1 ∧ interrupted.firstAttempt = none ∧
      decideRequest interrupted = .execute := by decide

#print axioms record_attempt_keeps_first
#print axioms committed_without_receipt_expires
#print axioms uncommitted_attempt_with_complete_suffix_executes
#print axioms trimmed_attempt_without_receipt_expires
#print axioms recorded_retry_requires_clear_scan
#print axioms recorded_retry_past_scan_budget_expires
#print axioms recorded_frame_blocks_execution
#print axioms at_most_one_erase_per_key
#print axioms fresh_key_reissue_masks_its_subjects
#print axioms reissue_preserves_visibility_of_already_masked_subjects
#print axioms ignoring_the_attempt_admits_a_second_erase
#print axioms recording_after_commit_allows_a_crash_to_lose_the_attempt

end RTDB.Erase.AdapterRetry
