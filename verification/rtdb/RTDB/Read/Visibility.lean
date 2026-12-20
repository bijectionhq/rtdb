import Std

namespace RTDB.Read.Visibility

inductive Winner (Label Version : Type) where
  | absent
  | put (label : Label) (version : Version)
  deriving DecidableEq

def project (version : Version) (allowed : Bool) : Option Version :=
  if allowed then some version else none

def projectWinner (allows : Label → Bool) : Winner Label Version → Option Version
  | .absent => none
  | .put label version => project version (allows label)

def projectState (allows : Label → Bool) (winners : List (Winner Label Version)) : List Version :=
  winners.filterMap (projectWinner allows)

def transitionsFrom [DecidableEq State] (previous : State) : List State → List State
  | [] => []
  | state :: rest =>
    if state = previous then transitionsFrom previous rest
    else state :: transitionsFrom state rest

def projectHistory [DecidableEq Version] (allows : Label → Bool)
    (history : List (List (Winner Label Version))) : List (List Version) :=
  transitionsFrom [] (history.map (projectState allows))

theorem hidden_winner_projects_to_absence (allows : Label → Bool) (label : Label) (version : Version)
    (hidden : allows label = false) :
    projectWinner allows (.put label version) = none := by
  simp [projectWinner, project, hidden]

theorem hidden_payload_noninterference (allows : Label → Bool)
    (preceding remaining : List (Winner Label Version)) (leftLabel rightLabel : Label)
    (left right : Version) (leftHidden : allows leftLabel = false)
    (rightHidden : allows rightLabel = false) :
    projectState allows (preceding ++ .put leftLabel left :: remaining) =
      projectState allows (preceding ++ .put rightLabel right :: remaining) := by
  simp [projectState, projectWinner, project, leftHidden, rightHidden]

theorem transitions_ignore_stutter [DecidableEq State] (preceding remaining : List State)
    (previous state : State) :
    transitionsFrom previous (preceding ++ state :: state :: remaining) =
      transitionsFrom previous (preceding ++ state :: remaining) := by
  induction preceding generalizing previous with
  | nil => by_cases same : state = previous <;> simp [transitionsFrom, same]
  | cons next preceding ih =>
    by_cases same : next = previous <;> simp [transitionsFrom, same, ih]

theorem project_history_ignores_hidden_steps [DecidableEq Version] (allows : Label → Bool)
    (preceding remaining : List (List (Winner Label Version)))
    (before after : List (Winner Label Version))
    (unchanged : projectState allows before = projectState allows after) :
    projectHistory allows (preceding ++ before :: after :: remaining) =
      projectHistory allows (preceding ++ before :: remaining) := by
  simpa [projectHistory, ← unchanged] using
    transitions_ignore_stutter (preceding.map (projectState allows))
      (remaining.map (projectState allows)) [] (projectState allows before)

theorem hidden_winner_closes_visible_row [DecidableEq Version] (allows : Label → Bool)
    (label hiddenLabel : Label) (version hiddenVersion : Version)
    (visible : allows label = true) (hidden : allows hiddenLabel = false) :
    projectHistory allows [[.put label version], [.put hiddenLabel hiddenVersion]] = [[version], []] := by
  simp [projectHistory, projectState, projectWinner, project, transitionsFrom, visible, hidden]

structure Observations (Rows Scores Error Changes : Type) where
  query : Except Error (Rows × Scores)
  changes : Except Error Changes

def observe [DecidableEq Version] (allows : Label → Bool)
    (evaluate : List (List Version) → Observations Rows Scores Error Changes)
    (history : List (List (Winner Label Version))) : Observations Rows Scores Error Changes :=
  evaluate (projectHistory allows history)

theorem label_noninterference [DecidableEq Version] (allows : Label → Bool)
    (evaluate : List (List Version) → Observations Rows Scores Error Changes)
    (left right : List (List (Winner Label Version)))
    (same : projectHistory allows left = projectHistory allows right) :
    observe allows evaluate left = observe allows evaluate right := by
  exact congrArg evaluate same

/- A decision at one cleared, written key may disclose a hidden winner's existence.
   None means refusal. A successful answer reports whether the guard matched. -/
def decideWinner (allows : Label → Bool) (test : Version → Bool) : Winner Label Version → Option Bool
  | .absent => some false
  | .put label version => if allows label then some (test version) else none

theorem hidden_decision_refuses_before_filter (allows : Label → Bool) (test : Version → Bool)
    (label : Label) (hidden : allows label = false) (version : Version) :
    decideWinner allows test (.put label version) = none := by
  simp [decideWinner, hidden]

private def filterFirst (allows : Label → Bool) (test : Version → Bool) :
    Winner Label Version → Option Bool
  | .absent => some false
  | .put label version => if test version then project true (allows label) else some false

theorem filter_first_discloses_hidden_bit :
    let deny := fun (_ : Unit) => false
    let left : Winner Unit Bool := .put () false
    let right : Winner Unit Bool := .put () true
    projectWinner deny left = projectWinner deny right ∧
    decideWinner deny id left = decideWinner deny id right ∧
    filterFirst deny id left ≠ filterFirst deny id right := by
  decide

structure Erasure (Label Target : Type) where
  target : Target
  previouslyVisible : List Label

def projectErasure (allows : Label → Bool) (erasure : Erasure Label Target) : Option Target :=
  project erasure.target (erasure.previouslyVisible.any allows)

theorem hidden_erasure_projects_to_absence (allows : Label → Bool) (erasure : Erasure Label Target)
    (hidden : erasure.previouslyVisible.any allows = false) :
    projectErasure allows erasure = none := by
  simp [projectErasure, project, hidden]

def observeAdmitted [DecidableEq Version] (allows : Label → Bool)
    (evaluate : List (List Version) → List Target → Observations Rows Scores Error Changes)
    (history : List (List (Winner Label Version))) (erasures : List (Erasure Label Target)) :
    Observations Rows Scores Error Changes :=
  evaluate (projectHistory allows history) (erasures.filterMap (projectErasure allows))

theorem hidden_erasure_preserves_admitted_observations [DecidableEq Version] (allows : Label → Bool)
    (evaluate : List (List Version) → List Target → Observations Rows Scores Error Changes)
    (history : List (List (Winner Label Version))) (preceding remaining : List (Erasure Label Target))
    (erasure : Erasure Label Target) (hidden : erasure.previouslyVisible.any allows = false) :
    observeAdmitted allows evaluate history (preceding ++ erasure :: remaining) =
      observeAdmitted allows evaluate history (preceding ++ remaining) := by
  simp [observeAdmitted, hidden_erasure_projects_to_absence allows erasure hidden]

structure LabelledBatch (Label : Type) where
  position : Nat
  labels : List Label

def projectedBatchCount (allows : Label → Bool) (cut : Nat)
    (batches : List (LabelledBatch Label)) : Nat :=
  (batches.filter (fun batch => decide (batch.position ≤ cut) && batch.labels.any allows)).length

theorem projected_batch_count_splits_at_flush (allows : Label → Bool) (cut flushed : Nat)
    (batches : List (LabelledBatch Label)) :
    projectedBatchCount allows cut batches =
      projectedBatchCount allows cut (batches.filter (fun batch => decide (batch.position ≤ flushed))) +
      projectedBatchCount allows cut (batches.filter (fun batch => decide (flushed < batch.position))) := by
  induction batches with
  | nil => simp [projectedBatchCount]
  | cons batch rest prior =>
    by_cases persisted : batch.position ≤ flushed
    · have live : ¬ flushed < batch.position := Nat.not_lt_of_ge persisted
      cases visible : (decide (batch.position ≤ cut) && batch.labels.any allows) <;>
        simp [projectedBatchCount, persisted, live, visible] at * <;> omega
    · have live : flushed < batch.position := Nat.lt_of_not_ge persisted
      cases visible : (decide (batch.position ≤ cut) && batch.labels.any allows) <;>
        simp [projectedBatchCount, persisted, live, visible] at * <;> omega

theorem hidden_batch_preserves_projected_count (allows : Label → Bool) (cut : Nat)
    (batch : LabelledBatch Label) (batches : List (LabelledBatch Label))
    (hidden : batch.labels.any allows = false) :
    projectedBatchCount allows cut (batch :: batches) = projectedBatchCount allows cut batches := by
  simp [projectedBatchCount, hidden]

def projectedCoordinates (allows : Label → Bool) (cut : Nat)
    (batches : List (LabelledBatch Label)) : Nat × Int :=
  let count := projectedBatchCount allows cut batches
  (count, Int.ofNat count)

theorem projected_coordinates_preserved_across_hidden_interval (allows : Label → Bool)
    (first last : Nat) (ordered : first ≤ last) (batches : List (LabelledBatch Label))
    (hidden : ∀ batch ∈ batches,
      first < batch.position → batch.position ≤ last → batch.labels.any allows = false) :
    projectedCoordinates allows last batches = projectedCoordinates allows first batches := by
  have same :
      batches.filter (fun batch => decide (batch.position ≤ last) && batch.labels.any allows) =
        batches.filter (fun batch => decide (batch.position ≤ first) && batch.labels.any allows) := by
    apply List.filter_congr
    intro batch member
    by_cases earlier : batch.position ≤ first
    · have later := Nat.le_trans earlier ordered
      simp [earlier, later]
    · by_cases later : batch.position ≤ last
      · have invisible := hidden batch member (Nat.lt_of_not_ge earlier) later
        simp [earlier, invisible]
      · simp [earlier, later]
  simp [projectedCoordinates, projectedBatchCount, same]

example : projectedCoordinates (fun label => label == (1 : Nat)) 2
    [⟨1, [1]⟩, ⟨2, [1]⟩] ≠ (1, 1) := by decide

example : projectHistory (fun label => label == 1) ([[.put 2 7]] : List (List (Winner Nat Nat))) =
    projectHistory (fun label => label == 1) [] := by decide

example : ([[.put 2 7]] : List (List (Winner Nat Nat))).length ≠ 0 := by decide

/-- For resolved winners, an advisory page test may have false positives.
Coverage must include every allowed label under the same declaration and salt.
This does not license dropping shadowing events before winner resolution. -/
theorem mask_preserves_order (allows : Label → Bool) (candidate : Winner Label Version → Bool)
    (rows : List (Winner Label Version))
    (covers : ∀ l v, Winner.put l v ∈ rows → allows l = true → candidate (.put l v) = true) :
    projectState allows (rows.filter candidate) = projectState allows rows := by
  induction rows with
  | nil => rfl
  | cons row rest ih =>
    have tail := ih (fun l v mem => covers l v (List.mem_cons_of_mem _ mem))
    unfold projectState at tail ⊢
    cases row with
    | absent => cases h : candidate .absent <;> simp [h, projectWinner, tail]
    | put l v =>
      cases h : allows l with
      | false => cases k : candidate (.put l v) <;> simp [k, projectWinner, project, h, tail]
      | true =>
        have keep := covers l v (by simp) h
        simp [keep, tail]

/-- The suffix (including any lookahead) and page are the same in order. -/
theorem mask_preserves_page (allows : Label → Bool) (candidate : Winner Label Version → Bool)
    (rows : List (Winner Label Version)) (offset limit : Nat)
    (covers : ∀ l v, Winner.put l v ∈ rows → allows l = true → candidate (.put l v) = true) :
    let visible := (projectState allows (rows.filter candidate)).drop offset
    let full := (projectState allows rows).drop offset
    (visible.take limit, visible.drop limit) = (full.take limit, full.drop limit) := by
  rw [mask_preserves_order allows candidate rows covers]

/-- Stable compaction of set bits by ordinal, including row-valued nulls.
The mask is computed from the residual before projection. -/
def maskedRows {A B : Type} (test : A → Bool) (project : A → B) (rows : List A) : List B :=
  rows.filterMap fun row => if test row then some (project row) else none

theorem masked_rows_eq {A B : Type} (test : A → Bool) (project : A → B) (rows : List A) :
    maskedRows test project rows = (rows.filter test).map project := by
  unfold maskedRows
  induction rows with
  | nil => rfl
  | cons row rest ih => cases h : test row <;> simp [h, ih]

/-- The primary executor masks resolved winners using the actual clearance.
Unlike a page index, this mask needs no external coverage certificate.
The residual runs before projection and the lookahead stays outside the page. -/
theorem primary_masked_page (allows : Label → Bool) (residual : Version → Bool)
    (pick : Version → Cell) (rows : List (Winner Label Version)) (limit : Nat) :
    let candidate := fun row => (projectWinner allows row).isSome
    let direct := maskedRows residual pick (projectState allows (rows.filter candidate))
    let selected := (projectState allows rows).filter residual
    (direct.take limit, direct.drop limit) =
      ((selected.take limit).map pick, (selected.drop limit).map pick) := by
  dsimp only
  rw [mask_preserves_order allows (fun row => (projectWinner allows row).isSome) rows (by
    intro l v _ visible
    simp [projectWinner, project, visible]), masked_rows_eq]
  simp only [List.map_take, List.map_drop]

theorem incomplete_mask_loses_winner :
    let rows : List (Winner Nat Nat) := [.put 1 7, .put 1 8]
    projectState (· == 1) (rows.filter (fun row => decide (row = .put 1 8))) ≠ projectState (· == 1) rows := by decide

theorem matching_mask_cannot_grant :
    let rows : List (Winner Nat Nat) := [.put 2 7]
    projectState (· == 1) (rows.filter (fun _ => true)) ≠ [7] := by decide

#print axioms primary_masked_page
#print axioms mask_preserves_order
#print axioms mask_preserves_page
#print axioms incomplete_mask_loses_winner
#print axioms matching_mask_cannot_grant

#print axioms hidden_winner_projects_to_absence
#print axioms hidden_payload_noninterference
#print axioms transitions_ignore_stutter
#print axioms project_history_ignores_hidden_steps
#print axioms hidden_winner_closes_visible_row
#print axioms label_noninterference
#print axioms hidden_decision_refuses_before_filter
#print axioms filter_first_discloses_hidden_bit
#print axioms hidden_erasure_projects_to_absence
#print axioms hidden_erasure_preserves_admitted_observations
#print axioms projected_batch_count_splits_at_flush
#print axioms hidden_batch_preserves_projected_count
#print axioms projected_coordinates_preserved_across_hidden_interval

end RTDB.Read.Visibility
