import RTDB.Core.Resolve
import RTDB.Core.Values

namespace RTDB.Core.Controls

private def duplicate : Intake := ⟨.source, ⟨0, 7⟩⟩

private def submissions : List (Intake × Pos) := [(duplicate, 2), (duplicate, 4)]

private def counting : Machine Nat (Batch Unit) := ⟨0, fun count _ => count + 1⟩

private def delivery (t : Time) : Entry Unit := .batch ⟨t, [], none, some duplicate⟩

theorem applying_release_as_a_batch_violates_control_invariance :
    let history : List (Entry Unit) := [delivery 0, .release ⟨none, false⟩]
    let mutant := fun (count : Nat) (entry : Entry Unit) =>
      match entry with
      | .release _ => count + 1
      | _ => applyEntry counting count entry
    fold counting history = fold counting (history.filter Entry.isBatch) ∧
      history.foldl mutant counting.init ≠ (history.filter Entry.isBatch).foldl mutant counting.init := by
  exact ⟨control_invariance _ _, by decide⟩

theorem apply_ignoring_intake_hw_duplicates_resolution :
    Intake.accepts Intake.empty submissions = [(duplicate, 2)] ∧
      ¬ (submissions.map Prod.fst).Nodup ∧
      (fold (Intake.machine counting) [delivery 0, delivery 1]).1 = 1 ∧
      fold counting [delivery 0, delivery 1] = 2 := by
  decide

private def resumeAtIntakeWatermark (hw : Intake.Watermarks) : Option Coord := hw .source

theorem resume_from_intake_hw_violates_resume_exact :
    let history := [delivery 0]
    ¬ Intake.ResumesExactly resumeAtIntakeWatermark counting history (Intake.watermarks counting history) := by
  intro history law
  have impossible := law.2 duplicate.coord (by rfl)
  change (some (⟨0, 7⟩ : Coord)) = some ⟨0, 8⟩ at impossible
  exact (by decide : (some (⟨0, 7⟩ : Coord)) ≠ some ⟨0, 8⟩) impossible

theorem fresh_intake_starts_at_the_source_beginning :
    Intake.resumePoint Intake.empty = none := rfl

private def stagedBatch : Batch Unit := ⟨-1, [], none, none⟩

private def stagedDigest : Digest := Vector.replicate 32 0

private def appliedSlot : Option (Entry Unit) := none

theorem staging_keeps_empty_batch_after_the_applied_cut :
    let pipe : Resolve.Pipeline Unit := ⟨[appliedSlot], []⟩
    let ready : Resolve.Staged Unit := ⟨1, stagedDigest, stagedBatch⟩
    let wrong : Resolve.Staged Unit := ⟨0, stagedDigest, stagedBatch⟩
    (pipe.stage wrong).isNone = true ∧
      (pipe.stage ready).map Resolve.Pipeline.applied = some [appliedSlot] ∧
      (pipe.stage ready).map Resolve.Pipeline.resolverView = some [appliedSlot, some (.batch stagedBatch)] := by
  decide

private def guardedTable : TableRef := ⟨"public", "cells"⟩

private def touches : Resolve.Guard.TouchProjection := ⟨fun _ iid => [iid[0]], fun _ => []⟩

private def pointGuard (key : UInt8) (since : Pos) : Resolve.Guard :=
  ⟨guardedTable, ⟨[key], some [key, 0], by
    change (compare [key] [key, 0] == .lt) = true
    simp [compare, List.compareLex, compareOfLessAndEq]⟩, since⟩

private def guardedHistory : List (Option (Entry Unit)) :=
  [none,
   some (.batch ⟨1, [.erase ⟨guardedTable, [Vector.replicate 16 7]⟩ 1], none, none⟩),
   some (.batch ⟨2, [.put guardedTable (Vector.replicate 16 9) ⟨0, 1⟩ ()], none, none⟩)]

theorem guard_ranges_use_unsigned_lexicographic_endpoints :
    let range : Resolve.GuardRange := ⟨[0x7f], some [0x80], rfl⟩
    range.contains [0x7f] = true ∧ range.contains [0x7f, 0xff] = true ∧
      range.contains [0x80] = false ∧ range.contains [0x7e, 0xff] = false := by
  exact ⟨rfl, rfl, rfl, rfl⟩

theorem guards_use_their_own_bases_and_count_erase_touches :
    Resolve.Guard.admitWithEraseRanges touches guardedHistory 1 [pointGuard 7 2, pointGuard 9 3] = .ok () ∧
      Resolve.Guard.admitWithEraseRanges touches guardedHistory 1 [pointGuard 9 2, pointGuard 7 1] = .error (.touched 1 2) ∧
      Resolve.Guard.admitWithEraseRanges touches guardedHistory 1 [pointGuard 7 0] = .error (.basisRetired 0 0 1) ∧
      Resolve.Guard.admitWithEraseRanges touches guardedHistory 1 [pointGuard 9 4] =
        .error (.basisAfterPredecessor 0 4 3) := by
  exact ⟨rfl, rfl, rfl, rfl⟩

theorem erase_touches_the_recorded_range_even_if_no_iid_was_present :
    let projected : Resolve.Guard.TouchProjection :=
      { touches with eraseRanges := fun _ => [⟨[7], some [9], rfl⟩] }
    let history : List (Option (Entry Unit)) :=
      [some (.batch ⟨1, [.erase ⟨guardedTable, []⟩ 0], none, none⟩)]
    Resolve.Guard.admitWithEraseRanges projected history 0 [pointGuard 8 0] = .error (.touched 0 1) ∧
      Resolve.Guard.admitWithEraseRanges projected history 0 [pointGuard 9 0] = .ok () := by
  exact ⟨rfl, rfl⟩

private def counterStep (current : Int64) : Op Int64 → Int64
  | .put _ _ _ value => value
  | _ => current

private def counterPort : Resolve.ProgramPort Int64 Int64 :=
  ⟨fun _ _ => .ok false, fun current _ => .ok (some current), fun _ _ next => next, counterStep⟩

private def counterCell : Resolve.CounterCell := ⟨guardedTable, Vector.replicate 16 7, ⟨0, 1⟩⟩

private def counterWrite (value : Int64) : Op Int64 :=
  .put counterCell.table counterCell.iid counterCell.valid value

theorem inventory_suffix_and_budget (later : Resolve.ProposedOp Int64) (plan image : Nat) :
    let sell := Resolve.ProposedOp.inventory (V := Int64) counterCell [false, false, true] 2
    let bounded : Resolve.ProposedOp Int64 := .assertElse (.boundedAdd counterCell ⟨-1, 1, 2⟩) .empty .empty
    Resolve.runProgram counterPort 2 (.sequence sell later) =
      Resolve.runProgram counterPort 2 (.sequence bounded later) ∧
    Resolve.singleCellBudget 5 (plan + image + 16) plan = some (1, image) ∧
    Resolve.inventoryBudget 5 (plan + image + 16) plan image = some (0, 0) ∧
    Resolve.inventoryBudget 4 (plan + image + 16) plan image = none := by
  intro sell bounded
  refine ⟨Resolve.same_writes_same_suffix counterPort 2 sell bounded later ?_, ?_, ?_, ?_⟩
  · apply Resolve.inventory_as_condition
    · decide
    · intro current read
      change (.ok (some 2) : Except Resolve.ProgramRefusal (Option Int64)) = .ok current at read
      cases read
      exact ⟨by decide, rfl⟩
  · unfold Resolve.singleCellBudget
    split <;> simp <;> omega
  · rw [Resolve.inventory_budget_exact]
    omega
  · simp [Resolve.inventoryBudget, Resolve.singleCellBudget]

theorem inventory_is_not_an_arbitrary_interval :
    let sell : Resolve.ProposedOp Int64 := .inventory counterCell [false, true, false, true] 3
    let bounded : Resolve.ProposedOp Int64 := .assertElse (.boundedAdd counterCell ⟨-1, 0, 3⟩) .empty .empty
    Resolve.runProgram counterPort 2 sell = .ok [] ∧
    Resolve.runProgram counterPort 2 bounded = .ok [counterWrite 1] ∧
    Resolve.runProgram counterPort 4 sell = .error (.counterOutOfBounds counterCell) ∧
    Resolve.runProgram counterPort 4 bounded = .ok [counterWrite 3] := by
  exact ⟨rfl, rfl, rfl, rfl⟩

theorem scaled_overflow_precedes_a_representable_sum :
    Resolve.bindDelta 4611686018427387904 2 = none ∧
    Resolve.fitsInt64 (-9223372036854775808 + 4611686018427387904 * 2) := by
  exact ⟨rfl, by unfold Resolve.fitsInt64; decide⟩

theorem inventory_reserve_at_the_ordered_predecessor :
    let sell : Resolve.ProposedOp Int64 := .inventory counterCell [false, false, true] 2
    Resolve.runProgram counterPort 2 sell = .ok [counterWrite 1] ∧
    Resolve.runProgram counterPort 1 sell = .ok [] ∧
    Resolve.runProgram counterPort 2 (.sequence sell sell) = .ok [counterWrite 1] ∧
    Resolve.runProgram counterPort 3 sell = .error (.counterOutOfBounds counterCell) ∧
    Resolve.runProgram counterPort 1 (.boundedAdd counterCell ⟨-1, 1, 1⟩) =
      .error (.counterOutOfBounds counterCell) := by
  exact ⟨rfl, rfl, rfl, rfl, rfl⟩

theorem inventory_missing_and_unavailable_differ :
    let sell : Resolve.ProposedOp Int64 := .inventory counterCell [false, true] 1
    Resolve.runProgram { counterPort with counter := fun _ _ => .ok none } 1 sell = .ok [] ∧
    Resolve.runProgram { counterPort with counter := fun _ c => .error (.counterUnavailable c) } 1 sell =
      .error (.counterUnavailable counterCell) := by
  exact ⟨rfl, rfl⟩

theorem bounded_add_uses_the_overlay_and_refuses_overflow :
    let add : Resolve.ProposedOp Int64 := .boundedAdd counterCell ⟨1, 0, 2⟩
    let overflow : Resolve.BoundedAdd := ⟨1, Int64.minValue, Int64.maxValue⟩
    Resolve.runProgram counterPort 0 (.sequence add add) = .ok [counterWrite 1, counterWrite 2] ∧
      overflow.apply Int64.maxValue = none := by
  exact ⟨rfl, rfl⟩

theorem failing_assertion_selects_only_the_fallback :
    let primary : Resolve.ProposedOp Int64 := .write (counterWrite 9)
    let fallback : Resolve.ProposedOp Int64 := .boundedAdd counterCell ⟨1, 0, 3⟩
    Resolve.runProgram counterPort 1 (.assertElse (.assertion stagedDigest) primary fallback) =
      .ok [counterWrite 2] := rfl

theorem unavailable_assertion_refuses_the_whole_program :
    let port := { counterPort with holds := fun _ predicate => .error (.assertionUnavailable predicate) }
    let fallback : Resolve.ProposedOp Int64 := .write (counterWrite 2)
    Resolve.runProgram port 1 (.assertElse (.assertion stagedDigest) .empty fallback) =
      .error (.assertionUnavailable stagedDigest) := rfl

theorem bounded_condition_applies_its_delta_only_on_the_primary_branch :
    let condition : Resolve.AlternativeCondition := .boundedAdd counterCell ⟨1, 0, 2⟩
    let primary : Resolve.ProposedOp Int64 := .boundedAdd counterCell ⟨1, 0, 3⟩
    let fallback : Resolve.ProposedOp Int64 := .write (counterWrite 9)
    let program := Resolve.ProposedOp.assertElse condition primary fallback
    Resolve.runProgram counterPort 1 program = .ok [counterWrite 2, counterWrite 3] ∧
      Resolve.runProgram counterPort 2 program = .ok [counterWrite 9] := by
  exact ⟨rfl, rfl⟩

theorem inverted_bounds_refuse_a_bounded_alternative :
    let condition : Resolve.AlternativeCondition := .boundedAdd counterCell ⟨1, 2, 0⟩
    let fallback : Resolve.ProposedOp Int64 := .write (counterWrite 9)
    Resolve.runProgram counterPort 1 (.assertElse condition .empty fallback) =
      .error (.counterOutOfBounds counterCell) := rfl

private def secondCounterCell : Resolve.CounterCell :=
  { counterCell with iid := Vector.replicate 16 8 }

private def pairedCounters : Resolve.ProgramPort (Int64 × Int64) Int64 where
  holds := fun _ _ => .ok false
  counter := fun (first, second) cell =>
    .ok (some (if cell.iid = counterCell.iid then first else second))
  counterValue := fun _ _ value => value
  apply := fun current op => match op with
    | .put _ iid _ value =>
      if iid = counterCell.iid then (value, current.2) else (current.1, value)
    | _ => current

private def counterGroup : Resolve.BoundedAddGroup where
  adds := [(counterCell, ⟨1, 0, 9⟩), (secondCounterCell, ⟨2, 0, 3⟩)]
  nonempty := by simp
  distinct := by decide

theorem a_counter_group_prepends_every_write_or_only_runs_the_fallback :
    let primary : Resolve.ProposedOp Int64 := .boundedAdd counterCell ⟨1, 0, 9⟩
    let fallback : Resolve.ProposedOp Int64 := .boundedAdd counterCell ⟨7, 0, 9⟩
    let program := Resolve.ProposedOp.assertElse (.boundedAddGroup counterGroup) primary fallback
    let second : Op Int64 := .put secondCounterCell.table secondCounterCell.iid secondCounterCell.valid 3
    Resolve.runProgram pairedCounters (1, 1) program = .ok [counterWrite 2, second, counterWrite 3] ∧
      Resolve.runProgram pairedCounters (1, 2) program = .ok [counterWrite 8] := by
  exact ⟨rfl, rfl⟩

theorem a_counter_group_checks_later_evidence_after_a_bound_miss :
    let port : Resolve.ProgramPort (Int64 × Int64) Int64 :=
      { pairedCounters with
        counter := fun state cell =>
          if cell.iid = secondCounterCell.iid then
            .error (.counterUnavailable cell)
          else
            pairedCounters.counter state cell }
    let fallback : Resolve.ProposedOp Int64 := .write (counterWrite 9)
    Resolve.runProgram port (9, 0) (.assertElse (.boundedAddGroup counterGroup) .empty fallback) =
      .error (.counterUnavailable secondCounterCell) := rfl

theorem an_assertion_group_checks_later_evidence_after_a_false_predicate :
    let unavailable : Digest := Vector.replicate 32 1
    let group : Resolve.AssertionGroup := ⟨[stagedDigest, unavailable], by simp⟩
    let port := { counterPort with holds := fun _ predicate =>
      if predicate = unavailable then .error (.assertionUnavailable predicate) else .ok false }
    let fallback : Resolve.ProposedOp Int64 := .write (counterWrite 9)
    Resolve.runProgram port 0 (.assertElse (.assertAll group) .empty fallback) =
      .error (.assertionUnavailable unavailable) := rfl

/-! Bounded-add controls. Retired with 2507734570; BoundedAdd has no floor or crossing:
`eligibility_from_the_evolving_state_changes_the_result` (eligibility read from the evolving state) and, in
`RTDB.Core.Resolve`, `the_downward_crossing_mutant_emits_a_put` (a direction-blind crossing). -/

private def clampAdd : Resolve.CounterAdd := ⟨counterCell, 1, 0, 5, .clamp⟩

private def refuseAdd : Resolve.CounterAdd := ⟨counterCell, 1, 0, 5, .refuse⟩

theorem field_prefix_determines_charges_and_counter_output :
    let step := Resolve.fieldThenAdd counterPort 4 counterCell ⟨1, 0, 5⟩
    let absent := { counterPort with counter := fun _ _ => .ok none }
    Resolve.fieldThenAdd absent 4 counterCell ⟨1, 0, 5⟩ clampAdd = (1, .error (.counterOutOfBounds counterCell)) ∧
    step refuseAdd = (2, .error (.counterOutOfBounds counterCell)) ∧
    step clampAdd = (2, .ok ⟨[counterWrite 5], [⟨1, 0⟩]⟩) ∧
    Resolve.fieldThenAdd counterPort 5 counterCell ⟨0, 0, 5⟩ clampAdd =
      (2, .ok ⟨[counterWrite 5], [⟨1, 0⟩]⟩) := by
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- Two clamping adds of 1 from 4 under the maximum 5: the second reads the first's write and records 0; the
mutant that judges headroom on the predecessor 4 (`view.row` for `overlay.row`) records 1 again. -/
theorem headroom_on_the_predecessor_changes_the_result :
    (Resolve.runProgramWithResults counterPort 4
        (.sequence (.boundedAdd 0 clampAdd) (.boundedAdd 1 clampAdd))).map Resolve.Run.results =
      .ok [⟨0, 1⟩, ⟨1, 0⟩] ∧
      (Resolve.addStep counterPort 4 1 clampAdd).map Resolve.Run.results = .ok [⟨1, 1⟩] := by
  exact ⟨rfl, rfl⟩

/-- Two refusing adds of 1 from 4 under the maximum 5: the second overflows the evolving 5 and refuses the
batch; judged on the predecessor 4 it would apply and write 5 again. -/
theorem refusal_on_the_predecessor_admits_an_overflow :
    Resolve.runProgramWithResults counterPort 4
        (.sequence (.boundedAdd 0 refuseAdd) (.boundedAdd 1 refuseAdd)) =
      .error (.counterOutOfBounds counterCell) ∧
      Resolve.addStep counterPort 4 1 refuseAdd = .ok ⟨[counterWrite 5], [⟨1, 1⟩]⟩ := by
  exact ⟨rfl, rfl⟩

/-- A clamping add at its maximum on a present row records a zero result and writes nothing; the mutant that
records only nonzero deltas (`if delta != 0 { adds.push(..) }`) records no result. -/
theorem a_zero_delta_is_recorded_without_a_write :
    Resolve.addStep counterPort 5 0 clampAdd = .ok ⟨[], [⟨0, 0⟩]⟩ := rfl

/-- Inverted bounds refuse; without the check a clamping add with `min = 5 > max = 0` at 0 records a zero
result. -/
theorem inverted_bounds_without_the_check_are_admitted :
    Resolve.addStep counterPort 0 0 ⟨counterCell, 1, 5, 0, .clamp⟩ = .error (.counterOutOfBounds counterCell) ∧
      Resolve.saturatingDelta 0 1 5 0 = 0 := by
  exact ⟨rfl, rfl⟩

/-- The committed frame ran at 4 and recorded a delta of 1; recomputing at the retry head 5 gives 0, so replay
must return the recorded results. -/
theorem recomputing_results_at_the_retry_head_differs :
    let frame : Resolve.CommittedFrame Int64 Int64 := ⟨4, .boundedAdd 0 clampAdd, ⟨[counterWrite 5], [⟨0, 1⟩]⟩⟩
    frame.Recorded counterPort ∧ Resolve.replayOutcomes frame = [⟨0, 1⟩] ∧
      (Resolve.runProgramWithResults counterPort 5 frame.program).map Resolve.Run.results = .ok [⟨0, 0⟩] := by
  exact ⟨rfl, rfl, rfl⟩

private def counterMachine : Machine Int64 (Batch Int64) :=
  ⟨0, fun current batch => batch.ops.foldl counterStep current⟩

private def validationHistory : List (Option (Entry Int64)) := [some (.batch ⟨41, [], none, none⟩), none]

theorem validation_only_returns_the_confirmed_cut_without_a_batch :
    let candidate := Resolve.prepareSubmissionWithEraseRanges counterPort counterMachine touches validationHistory 0 42
      (some ⟨"principal", "validate"⟩) (.guardsOnly [pointGuard 7 1])
    candidate = .ok (.validated ⟨2, some 41, 42⟩) ∧
      candidate.map Resolve.PreparedSubmission.batch? = .ok none := by
  exact ⟨rfl, rfl⟩

theorem write_free_fallback_preserves_the_unassigned_time :
    let program := Resolve.ProposedOp.assertElse (.assertion stagedDigest) (.write (counterWrite 9)) .empty
    Resolve.prepareSubmissionWithEraseRanges counterPort counterMachine touches [none] 0 42 none (.guardedWrite [] program) =
      .ok (.validated ⟨1, none, 42⟩) := rfl

theorem keyed_empty_fallback_records_the_decision :
    let program := Resolve.ProposedOp.assertElse (.assertion stagedDigest) (.write (counterWrite 9)) .empty
    let ticket : RetryKey := ⟨"principal", "fallback"⟩
    let selected := Resolve.prepareSubmissionWithEraseRanges counterPort counterMachine touches [none] 0 42
      (some ticket) (.guardedWrite [] program)
    selected.map Resolve.PreparedSubmission.batch? = .ok (some ⟨42, [], some ticket, none⟩) := rfl

theorem empty_writes_do_not_determine_receipt_results :
    let empty := Resolve.runProgramWithResults counterPort 5 (.proposed .empty)
    let clamped := Resolve.runProgramWithResults counterPort 5 (.boundedAdd 0 clampAdd)
    empty.map Resolve.Run.writes = clamped.map Resolve.Run.writes ∧
      empty.map Resolve.Run.results ≠ clamped.map Resolve.Run.results := by
  exact ⟨rfl, by intro same; cases same⟩

theorem selected_refusal_precedes_even_an_empty_keyed_receipt :
    let ticket : RetryKey := ⟨"principal", "conditional"⟩
    let prepare := fun (program : Resolve.ProposedOp Int64) =>
      Resolve.prepareSubmissionWithEraseRanges counterPort counterMachine touches [none] 0 42
        (some ticket) (.guardedWrite [] program)
    prepare (.assertElse (.assertion stagedDigest) .empty .reject) = .error (.program .assertionFailed) ∧
      (prepare (.assertElse (.assertion stagedDigest) .reject .empty)).map Resolve.PreparedSubmission.batch? =
        .ok (some ⟨42, [], some ticket, none⟩) := by
  exact ⟨rfl, rfl⟩

theorem validation_resend_checks_the_new_confirmed_prefix :
    let submission := Resolve.Submission.guardsOnly (V := Int64) [pointGuard 7 1]
    let retry := some (⟨"principal", "validate"⟩ : RetryKey)
    let changed := validationHistory ++ [some (.batch ⟨43, [counterWrite 9], none, none⟩)]
    Resolve.prepareSubmissionWithEraseRanges counterPort counterMachine touches validationHistory 0 42 retry submission =
      .ok (.validated ⟨2, some 41, 42⟩) ∧
    Resolve.prepareSubmissionWithEraseRanges counterPort counterMachine touches changed 0 42 retry submission =
      .error (.guard (.touched 0 3)) := by
  exact ⟨rfl, rfl⟩

theorem signed_iid_comparison_inverts_the_unsigned_boundary :
    Values.arrowWordBefore 0#64 0x8000000000000000#64 ∧
      (0#64).slt 0x8000000000000000#64 = false := by
  unfold Values.arrowWordBefore
  decide

theorem iid_leaf_comparison_uses_head_order_and_descending_row :
    Values.arrowRowBefore 0#64 1#64 0#64 0#64 0 0 ∧
      ¬ Values.arrowRowBefore 1#64 0#64 0#64 0#64 0 0 ∧
      Values.arrowRowBefore 0#64 0#64 0#64 0#64 1 0 ∧
      ¬ Values.arrowRowBefore 0#64 0#64 0#64 0#64 0 1 ∧
      Values.iidRowRank [] 1 < Values.iidRowRank [] 0 := by
  unfold Values.arrowRowBefore Values.arrowWordBefore
  decide

private def redacted : Resolve.Receipt.State Unit := fun _ => some (.redacted 3 10)

private def ticket : Resolve.Receipt.Ticket := ⟨⟨"principal", "retry"⟩, 10⟩

private def redactedRetryClaimsSuccess (body : Digest) : Resolve.Receipt.Decision Unit :=
  match Resolve.Receipt.answer redacted ticket 9 body with
  | .unverifiable pos => .original pos ()
  | decision => decision

theorem redacted_retry_claims_success_violates_definite_refusal :
    ¬ Resolve.Receipt.RetryUnverifiableDefinite redactedRetryClaimsSuccess
      (Resolve.Receipt.record redacted ticket 9) redacted 3 := by
  intro law
  have impossible := (law stagedDigest).1
  change Resolve.Receipt.Decision.original 3 () = Resolve.Receipt.Decision.unverifiable 3 at impossible
  cases impossible

open Resolve.Maude in
theorem blind_resolution_loses_an_increment : ∃ s, Reachable .blind s ∧ s.revision ≠ s.value := by
  let p : Stage := ⟨0, 1⟩
  let a := setPending init .left (some p)
  let b := setPending a .right (some p)
  let c := setPending { b with revision := 1, value := 1 } .left none
  let d := setPending { c with revision := 2, value := 1 } .right none
  have first : Step .blind init a := .stage _ _ rfl (by intro h; cases h)
  have second : Step .blind a b := .stage _ _ rfl (by intro h; cases h)
  have third : Step .blind b c := .commit b .left p rfl (Or.inl rfl)
  have fourth : Step .blind c d := .commit c .right p rfl (Or.inl rfl)
  exact ⟨d, .next (.next (.next (.next .initial first) second) third) fourth, by decide⟩

end RTDB.Core.Controls
