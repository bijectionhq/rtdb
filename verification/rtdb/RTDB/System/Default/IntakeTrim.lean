import RTDB.Reclaim.Log
import RTDB.System.Default.Port

set_option autoImplicit false

namespace RTDB.System.Default

open Core

private def foldedMarks (watermark : Intake.Watermarks) (submitted : List (Intake × Pos)) : Intake.Watermarks :=
  submitted.foldl (fun mark entry => Intake.advance mark entry.1) watermark

private def latestAccepted (watermark : Intake.Watermarks) (submitted : List (Intake × Pos))
    (origin : Src) : Option Coord :=
  ((Intake.accepts watermark submitted).filter (fun entry => entry.1.src == origin)).getLast?.map
    (fun entry => entry.1.coord)

private theorem latest_accepted_is_folded (watermark : Intake.Watermarks) (submitted : List (Intake × Pos))
    (origin : Src) : foldedMarks watermark submitted origin = (latestAccepted watermark submitted origin).or (watermark origin) := by
  induction submitted generalizing watermark with
  | nil => rfl
  | cons submission rest ih =>
    obtain ⟨intake, position⟩ := submission
    by_cases accept : Intake.admissible watermark intake = true
    · have remainder := ih (Intake.advance watermark intake)
      rw [foldedMarks] at remainder ⊢
      simp only [List.foldl_cons, remainder, latestAccepted, Intake.accepts, accept, ite_true, List.filter_cons]
      have sourceMatch : origin = intake.src := by
        cases origin <;> cases intake.src <;> rfl
      subst origin
      simp only [beq_self_eq_true, ite_true, List.getLast?_cons, Option.map_some, Option.some_or]
      have selected : Intake.advance watermark intake intake.src = some intake.coord := by
        unfold Intake.advance
        rw [ite_eq_left accept]
        exact ite_eq_left rfl
      rw [selected]
      generalize (List.filter (fun _ => true)
        (Intake.accepts (Intake.advance watermark intake) rest)).getLast? = entry
      cases entry <;> rfl
    · have unchanged : Intake.advance watermark intake = watermark := by simp [Intake.advance, accept]
      have remainder := ih watermark
      simpa only [foldedMarks, List.foldl_cons, unchanged, latestAccepted, Intake.accepts, accept, Bool.false_eq_true, ite_false] using remainder

private def indexedSubmissions {Value : Type} (history : List (Option (Entry Value))) (start : Nat) :
    List (Intake × Pos) :=
  (history.zipIdx start).filterMap fun (entry, i) => match entry with
    | some (.batch batch) => batch.intake.map (·, i + 1)
    | _ => none

private theorem submission_marks_match_fold {State Value : Type} (logical : Machine State (Batch Value))
    (history : List (Option (Entry Value))) (start : Nat) (state : State × Intake.Watermarks) :
    ((history.filterMap id).foldl (applyEntry (Intake.machine logical)) state).2 =
      foldedMarks state.2 (indexedSubmissions history start) := by
  induction history generalizing start state with
  | nil => rfl
  | cons slot rest ih =>
    cases slot with
    | none => simpa [indexedSubmissions] using ih (start + 1) state
    | some entry =>
      rw [List.filterMap_cons_some (by rfl), List.foldl_cons, ih (start + 1)]
      cases entry <;> try rfl
      rename_i batch
      cases carried : batch.intake with
      | none => simp [indexedSubmissions, applyEntry, Intake.machine, carried]
      | some intake =>
        by_cases accepted : Intake.admissible state.2 intake = true
        · simp [indexedSubmissions, applyEntry, Intake.machine, carried, accepted, foldedMarks]
        · simp [indexedSubmissions, applyEntry, Intake.machine, carried, accepted, Intake.advance, foldedMarks]

/-- The most recent accepted coordinate for a source is the one installed by the native intake fold. -/
theorem source_watermark_matches_intake_fold {State Value : Type} (logical : Machine State (Batch Value))
    (history : List (Option (Entry Value))) (origin : Src) :
    Intake.watermarks logical (history.filterMap id) origin =
      ((Intake.applied history).filter (fun entry => entry.1.src == origin)).getLast?.map (fun entry => entry.1.coord) := by
  unfold Intake.watermarks fold
  change ((history.filterMap id).foldl (applyEntry (Intake.machine logical)) ⟨logical.init, Intake.empty⟩).2 origin = _
  rw [submission_marks_match_fold logical history 0]
  change foldedMarks Intake.empty (indexedSubmissions history 0) origin =
    latestAccepted Intake.empty (indexedSubmissions history 0) origin
  simpa only [Intake.empty, Option.or_none] using
    latest_accepted_is_folded Intake.empty (indexedSubmissions history 0) origin

private def portAtFloor {Value : Type} (view : Log.View (Option (Framed Value))) :
    Log.Port (Option (Framed Value)) :=
  let covered : Log.View (Option (Framed Value)) := ⟨view.history.take view.floor, 0, Nat.zero_le _⟩
  ⟨fun _ => covered, fun _ => ⟨List.prefix_rfl, Nat.le_refl _⟩⟩

private def entriesAtFloor {Value : Type} (view : Log.View (Option (Framed Value))) : List (Option (Entry Value)) :=
  ((portAtFloor view).view 0).history.map (Option.map fun frame => frame.stored.entry)

/-- The source trim bound uses the last admitted source coordinate in the covered replica prefix. -/
def sourceWatermark {Value : Type} (view : Log.View (Option (Framed Value))) : Option Nat :=
  let source := (Intake.applied (entriesAtFloor view)).filter fun admission => admission.1.src == .source
  source.getLast?.map fun admission => Reclaim.sourceCode admission.1.coord

/-- The trim decision and native applied state use one source watermark. -/
theorem source_trim_uses_native_watermark {Value State : Type} (logical : Machine State (Batch Value))
    (view : Log.View (Option (Framed Value))) :
    sourceWatermark view = (Intake.watermarks logical ((entriesAtFloor view).filterMap id) .source).map Reclaim.sourceCode := by
  rw [source_watermark_matches_intake_fold logical (entriesAtFloor view) .source]
  simp [sourceWatermark, Function.comp_def]

private theorem last_source_of_watermark {Value : Type} (view : Log.View (Option (Framed Value)))
    {watermark : Nat} (observed : sourceWatermark view = some watermark) :
    ∃ (intake : Intake) (position : Pos), intake.src = .source ∧
      (intake, position) ∈ Intake.applied (entriesAtFloor view) ∧ Reclaim.sourceCode intake.coord = watermark := by
  unfold sourceWatermark at observed
  dsimp only at observed
  obtain ⟨⟨intake, position⟩, last, value⟩ := Option.map_eq_some_iff.mp observed
  have existsEntry := List.mem_of_getLast? last
  have selected := List.mem_filter.mp existsEntry
  exact ⟨intake, position, beq_iff_eq.mp selected.2, selected.1, value⟩

private theorem intake_at_floor {Value : Type} (view : Log.View (Option (Framed Value)))
    {intake : Intake} {position : Pos} (admitted : (intake, position) ∈ Intake.applied (entriesAtFloor view)) :
    position ≤ view.floor ∧ ∃ (frame : Framed Value) (batch : Batch Value),
      view.history[position - 1]? = some (some frame) ∧
      frame.stored.entry = .batch batch ∧ batch.intake = some intake := by
  obtain ⟨positive, frame, batch, slot, submitted, recorded⟩ :=
    resolved_intake_points_to_batch (portAtFloor view) (time := 0) admitted
  change (view.history.take view.floor)[position - 1]? = some (some frame) at slot
  have index := (List.getElem?_eq_some_iff.mp slot).1
  rw [List.length_take, Nat.min_eq_left view.floor_le_head] at index
  rw [List.getElem?_take, ite_eq_left index] at slot
  have within := Nat.succ_le_of_lt index
  rw [Nat.succ_eq_add_one, Nat.sub_add_cancel (Nat.succ_le_of_lt positive)] at within
  exact ⟨within, frame, batch, slot, submitted, recorded⟩

/-- X25 trim stops at the anchored source watermark and before the first required coordinate. -/
theorem source_trim_uses_covered_coordinate {Value : Type} (view : Log.View (Option (Framed Value)))
    {firstRequired : Option Nat} {through : Nat}
    (allowed : Reclaim.trimBoundSrc (sourceWatermark view) firstRequired = some through) :
    (∃ (intake : Intake) (position : Pos), intake.src = .source ∧
      position ≤ view.floor ∧ through ≤ Reclaim.sourceCode intake.coord ∧
      ∃ (frame : Framed Value) (batch : Batch Value),
        view.history[position - 1]? = some (some frame) ∧
        frame.stored.entry = .batch batch ∧ batch.intake = some intake) ∧
      ∀ retained, firstRequired = some retained → through < retained := by
  obtain ⟨⟨watermark, observed, upper⟩, protects⟩ := Reclaim.trim_bound_src_safe allowed
  obtain ⟨intake, position, source, admitted, written⟩ := last_source_of_watermark view observed
  obtain ⟨covered, batch⟩ := intake_at_floor view admitted
  exact ⟨⟨intake, position, source, covered, written.symm ▸ upper, batch⟩, protects⟩

theorem source_trim_waits_for_replica_coverage :
    let digest : Digest := Vector.replicate 32 0
    let intake : Intake := ⟨.source, ⟨tMin, 7⟩⟩
    let frame : Framed Unit := ⟨2, ⟨digest, none⟩, ⟨.batch ⟨0, [], none, some intake⟩, digest⟩⟩
    let published : List (Option (Framed Unit)) := [none, some frame]
    let before : Log.View (Option (Framed Unit)) := ⟨published, 1, by decide⟩
    let after : Log.View (Option (Framed Unit)) := ⟨published, 2, by decide⟩
    Reclaim.trimBoundSrc (sourceWatermark before) none = none ∧
      Reclaim.trimBoundSrc (sourceWatermark after) none = some 7 := by
  decide

end RTDB.System.Default
