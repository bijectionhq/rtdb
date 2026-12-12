import RTDB.Core.Control
import RTDB.Core.Resolve
import RTDB.Log.Kafka

set_option autoImplicit false

namespace RTDB.System.Default

open Core

private def frameEntry {Value : Type} : Option (Framed Value) → Option (Entry Value) :=
  Option.map fun frame => frame.stored.entry

private theorem barriers_have_no_entries {Value : Type} (fence : Log.Kafka.TermFence) (seen : List Nat) :
    (Log.Kafka.committedFrom fence (seen.map Log.Kafka.Record.barrier)).filterMap
      (frameEntry (Value := Value)) = [] := by
  induction seen with
  | nil => rfl
  | cons term rest ih =>
    simpa [Log.Kafka.committedFrom, Log.Kafka.TermFence.admitRecord, Log.Kafka.Record.project, frameEntry] using ih

/-- Each barrier occupies a broker position and contributes an empty entry to the predecessor fold. -/
theorem prepared_basis_preserved_by_barriers {State Request Value Error : Type}
    (resolver : Resolve.Resolver State Request Value Error) (machine : Machine State (Batch Value))
    (before : List (Log.Kafka.Record (Framed Value))) (seen : List Nat) (requests : List Request)
    {outcome : Resolve.Outcome Value Error}
    (validated : Resolve.validate before.length
      (Resolve.prepare resolver machine ((Log.Kafka.committed before).map frameEntry) requests) = some outcome) :
    outcome = Resolve.resolve resolver
      (fold machine ((Log.Kafka.committed (before ++ seen.map Log.Kafka.Record.barrier)).filterMap frameEntry))
      requests := by
  have basis := Resolve.resolve_serializable resolver machine
    ((Log.Kafka.committed before).map frameEntry) ((Log.Kafka.committed before).map frameEntry)
    requests List.prefix_rfl (by
      simpa [Log.Kafka.committed, Log.Kafka.committedFrom_length] using validated)
  rw [Log.Kafka.committed, Log.Kafka.committedFrom_append, List.filterMap_append,
    barriers_have_no_entries, List.append_nil]
  simpa [List.filterMap_map, Log.Kafka.committed] using basis

def resolvedIntake {Value : Type} (port : Log.Port (Option (Framed Value))) (time : Nat) : List (Intake × Pos) :=
  Intake.applied ((port.view time).history.map frameEntry)

private theorem accepts_prefix (watermark : Intake.Watermarks) (first rest : List (Intake × Pos)) :
    Intake.accepts watermark first <+: Intake.accepts watermark (first ++ rest) := by
  induction first generalizing watermark with
  | nil => simp [Intake.accepts]
  | cons submission first ih =>
    obtain ⟨intake, position⟩ := submission
    by_cases admitted : Intake.admissible watermark intake = true
    · simpa [Intake.accepts, admitted] using ih (Intake.advance watermark intake)
    · simpa [Intake.accepts, admitted] using ih watermark

/-- Redelivery preserves the first admitted coordinate-to-position mapping. -/
theorem resolved_intake_is_stable {Value : Type} (port : Log.Port (Option (Framed Value)))
    {earlier later : Nat} (ordered : earlier ≤ later) :
    resolvedIntake port earlier <+: resolvedIntake port later ∧
      ((resolvedIntake port later).map Prod.fst).Nodup := by
  refine ⟨?_, Intake.source_resolved_at_most_once _⟩
  obtain ⟨suffix, history⟩ := (port.grows ordered).1
  unfold resolvedIntake Intake.applied
  rw [← history]
  simp only [Intake.submissions, List.map_append, List.zipIdx_append, List.filterMap_append]
  exact accepts_prefix _ _ _

private theorem accepts_sublist (watermark : Intake.Watermarks) (submissions : List (Intake × Pos)) :
    List.Sublist (Intake.accepts watermark submissions) submissions := by
  induction submissions generalizing watermark with
  | nil => exact List.Sublist.slnil
  | cons submission rest ih =>
    obtain ⟨intake, position⟩ := submission
    by_cases admitted : Intake.admissible watermark intake = true
    · simpa [Intake.accepts, admitted] using (ih (Intake.advance watermark intake)).cons_cons (intake, position)
    · simpa [Intake.accepts, admitted] using (ih watermark).cons (intake, position)

/-- An accepted source coordinate names the physical slot of a committed batch. -/
theorem resolved_intake_points_to_batch {Value : Type} (port : Log.Port (Option (Framed Value)))
    {time : Nat} {intake : Intake} {position : Pos} (accepted : (intake, position) ∈ resolvedIntake port time) :
    0 < position ∧ ∃ (frame : Framed Value) (batch : Batch Value),
      (port.view time).history[position - 1]? = some (some frame) ∧
      frame.stored.entry = .batch batch ∧ batch.intake = some intake := by
  let records := (port.view time).history
  let entries := records.map frameEntry
  change (intake, position) ∈ Intake.accepts Intake.empty (Intake.submissions entries) at accepted
  have submitted : (intake, position) ∈ Intake.submissions entries := (accepts_sublist _ _).mem accepted
  unfold Intake.submissions at submitted
  obtain ⟨⟨entry, index⟩, indexed, projected⟩ := List.mem_filterMap.mp submitted
  cases entry with
  | none => simp at projected
  | some entry =>
    cases entry <;> try contradiction
    case batch batch =>
      cases includesIntake : batch.intake with
      | none => simp [includesIntake] at projected
      | some found =>
        have coordinate : found = intake ∧ index + 1 = position := by
          simpa only [includesIntake, Option.map_some, Option.some.injEq, Prod.mk.injEq] using projected
        obtain ⟨rfl, rfl⟩ := coordinate
        have getEntry := List.mk_mem_zipIdx_iff_getElem?.mp indexed
        change (records.map frameEntry)[index]? = some (some (Entry.batch batch)) at getEntry
        rw [List.getElem?_map] at getEntry
        cases located : records[index]? with
        | none => simp [located, frameEntry] at getEntry
        | some slot =>
          cases slot with
          | none => simp [located, frameEntry] at getEntry
          | some frame =>
            refine ⟨Nat.zero_lt_succ index, frame, batch, ?_, ?_, includesIntake⟩
            · simpa [records] using located
            · simpa [located, frameEntry] using getEntry

private theorem accepts_in_source_order (watermark : Intake.Watermarks) (submissions : List (Intake × Pos)) :
    (Intake.accepts watermark submissions).Pairwise
      (fun earlier later => earlier.1.src = later.1.src → earlier.1.coord < later.1.coord) := by
  induction submissions generalizing watermark with
  | nil => exact List.Pairwise.nil
  | cons submission rest ih =>
    obtain ⟨intake, position⟩ := submission
    by_cases admitted : Intake.admissible watermark intake = true
    · rw [Intake.accepts, ite_eq_left admitted, List.pairwise_cons]
      refine ⟨?_, ih _⟩
      rintro ⟨later, laterPos⟩ accepted sameSource
      apply Intake.accepts_above (Intake.advance watermark intake) rest later laterPos accepted
      have source : later.src = intake.src := sameSource.symm
      simp [Intake.advance, admitted, source]
    · rw [Intake.accepts, ite_eq_right admitted]
      exact ih watermark

/-- The order of accepted entries is strict within each source. -/
theorem resolved_intake_preserves_source_order {Value : Type} (port : Log.Port (Option (Framed Value)))
    (time : Nat) : (resolvedIntake port time).Pairwise
      (fun earlier later => earlier.1.src = later.1.src → earlier.1.coord < later.1.coord) :=
  accepts_in_source_order _ _

/-- Redelivery at a later published cut resolves to the same broker position. -/
theorem resolved_intake_position_is_unique {Value : Type} (port : Log.Port (Option (Framed Value)))
    {earlier later : Nat} (ordered : earlier ≤ later) {intake : Intake} {first last : Pos}
    (early : (intake, first) ∈ resolvedIntake port earlier) (late : (intake, last) ∈ resolvedIntake port later) :
    first = last := by
  obtain ⟨stable, unique⟩ := resolved_intake_is_stable port ordered
  obtain ⟨i, atFirst⟩ := List.mem_iff_getElem?.mp (stable.sublist.mem early)
  obtain ⟨j, atLast⟩ := List.mem_iff_getElem?.mp late
  have firstSource : ((resolvedIntake port later).map Prod.fst)[i]? = some intake := by
    simp [List.getElem?_map, atFirst]
  have lastSource : ((resolvedIntake port later).map Prod.fst)[j]? = some intake := by
    simp [List.getElem?_map, atLast]
  have same := unique.eq_of_getElem?_eq (List.getElem?_eq_some_iff.mp firstSource).1
    (firstSource.trans lastSource.symm)
  subst j
  exact congrArg Prod.snd (Option.some.inj (atFirst.symm.trans atLast))

/-- Guard validation scans committed frames at their physical predecessor coordinates. -/
theorem guard_checks_actual_committed_slots {Value : Type} (view : Log.View (Option (Framed Value)))
    (projection : Resolve.Guard.TouchProjection) (historyFloor : Pos) (guards : List Resolve.Guard) :
    Resolve.Guard.admitWithEraseRanges projection (view.history.map frameEntry) historyFloor guards = .ok () ↔
      (∀ guard ∈ guards, historyFloor ≤ guard.since ∧ guard.since ≤ view.head) ∧
      ∀ guard ∈ guards, ∀ frame position,
        view.history[position - 1]? = some (some frame) → guard.since < position → position ≤ view.head →
        Resolve.Guard.entryTouchesWithEraseRanges projection guard (some frame.stored.entry) = false := by
  rw [Resolve.guard_exact]
  simp only [List.length_map, List.getElem?_map, Nat.lt_succ_iff, Log.View.head]
  apply and_congr_right
  intro _
  constructor
  · intro guardHolds guard known frame position located after within
    exact guardHolds guard known (some frame.stored.entry) position (by simp [located, frameEntry]) after within
  · intro framesHold guard known entry position projected after within
    cases located : view.history[position - 1]? with
    | none => simp [located] at projected
    | some slot =>
      have agrees : frameEntry slot = entry := by simpa [located] using projected
      rw [← agrees]
      cases slot with
      | none => rfl
      | some frame => exact framesHold guard known frame position located after within

theorem authenticated_erase_range_refuses_an_overlapping_guard :
    let table : TableRef := ⟨"public", "t"⟩
    let range : Resolve.GuardRange := ⟨[4], some [8], by decide_cbv⟩
    let guard : Resolve.Guard := ⟨table, range, 0⟩
    let ownership : Resolve.Guard.TouchProjection := ⟨fun _ _ => [], fun _ => [range]⟩
    let digest : Digest := Vector.replicate 32 0
    let frame : Framed Unit := ⟨1, ⟨digest, none⟩,
      ⟨.batch ⟨1, [.erase ⟨table, []⟩ 1], none, none⟩, digest⟩⟩
    let view : Log.View (Option (Framed Unit)) := ⟨[some frame], 0, Nat.zero_le _⟩
    Resolve.Guard.admitWithEraseRanges ownership (view.history.map frameEntry) 0 [guard] =
      .error (.touched 0 1) := by
  cbv


def catalogAt {Value : Type} (port : Log.Port (Option (Framed Value))) (time : Nat) : Core.Control.Catalog :=
  Core.fold (Core.Control.machine Value) ((port.view time).history.filterMap frameEntry)

private theorem terminal_through_entries {Value : Type} {name : String} {id : Core.Incarnation}
    (entries : List (Core.Entry Value)) (catalog : Core.Control.Catalog)
    (terminal : Core.Control.Terminal catalog name id) :
    Core.Control.Terminal (entries.foldl (Core.applyEntry (Core.Control.machine Value)) catalog) name id := by
  have preservesOps (operations : List (Core.Op Value)) (start : Core.Control.Catalog)
      (retired : Core.Control.Terminal start name id) :
      Core.Control.Terminal (operations.foldl Core.Control.applyOp start) name id := by
    induction operations generalizing start with
    | nil => exact retired
    | cons operation rest ih => exact ih _ (Core.Control.preserves_terminal operation retired)
  induction entries generalizing catalog with
  | nil => exact terminal
  | cons entry rest ih =>
    apply ih
    cases entry with
    | batch batch => exact preservesOps batch.ops catalog terminal
    | _ => exact terminal

/-- A published detach rules out rebinding the same incarnation through the rest of the control history. -/
theorem ordered_detach_is_terminal {Value : Type} (port : Log.Port (Option (Framed Value)))
    {time later : Nat} {name : String} {binding : Core.Control.Binding} {record : Core.Framed Value}
    {batch : Core.Batch Value} {before after : List (Core.Op Value)}
    (committed : (port.view time).history ++ [some record] <+: (port.view later).history)
    (payload : record.stored.entry = .batch batch) (detaches : batch.ops = before ++ .detach name :: after)
    (active : Core.Control.resolve (before.foldl Core.Control.applyOp (catalogAt port time)) name = some binding) :
    Core.Control.Terminal (catalogAt port later) name binding.incarnation := by
  obtain ⟨suffix, history⟩ := committed
  have known := Core.Control.op_fold_tracks_allocations (catalogAt port time) before
    (Core.Control.catalog_tracks_allocations _)
  have terminal := Core.Control.detach_terminal _ name binding after active known
  have applied : Core.Control.Terminal
      (Core.applyEntry (Core.Control.machine Value) (catalogAt port time) (.batch batch))
      name binding.incarnation := by
    simpa [Core.applyEntry, Core.Control.machine, detaches, List.foldl_append,
      Core.Control.applyOp] using terminal
  unfold catalogAt at applied ⊢
  rw [← history]
  simp only [frameEntry, List.filterMap_append, List.filterMap_cons, Option.map_some, List.filterMap_nil,
    payload, Core.fold, List.foldl_append, List.foldl_cons, List.foldl_nil]
  exact terminal_through_entries _ _ applied

end RTDB.System.Default
