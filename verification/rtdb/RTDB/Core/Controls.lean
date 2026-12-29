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
    let bounded : Resolve.ProposedOp Int64 := .atomicAdd counterCell ⟨-1, 1, 2⟩
    Resolve.runProgram counterPort 2 (.sequence sell later) =
      Resolve.runProgram counterPort 2 (.sequence bounded later) ∧
    Resolve.singleCellBudget 5 (plan + image + 16) plan = some (1, image) ∧
    Resolve.inventoryBudget 5 (plan + image + 16) plan image = some (0, 0) ∧
    Resolve.inventoryBudget 4 (plan + image + 16) plan image = none := by
  intro sell bounded
  refine ⟨Resolve.same_writes_same_suffix counterPort 2 sell bounded later ?_, ?_, ?_, ?_⟩
  · rfl
  · unfold Resolve.singleCellBudget
    split <;> simp <;> omega
  · rw [Resolve.inventory_budget_exact]
    omega
  · simp [Resolve.inventoryBudget, Resolve.singleCellBudget]

theorem inventory_is_not_an_arbitrary_interval :
    let sell : Resolve.ProposedOp Int64 := .inventory counterCell [false, true, false, true] 3
    let bounded : Resolve.ProposedOp Int64 := .atomicAdd counterCell ⟨-1, 0, 3⟩
    Resolve.runProgram counterPort 2 sell = .ok [] ∧
    Resolve.runProgram counterPort 2 bounded = .ok [counterWrite 1] ∧
    Resolve.runProgram counterPort 4 sell = .error (.counterOutOfBounds counterCell) ∧
    Resolve.runProgram counterPort 4 bounded = .ok [counterWrite 3] := by
  exact ⟨rfl, rfl, rfl, rfl⟩

theorem scaled_overflow_precedes_a_representable_sum :
    Resolve.bindDelta 4611686018427387904 2 = none ∧
    (let sum := Int64.minValue.toInt + 4611686018427387904 * 2
     Int64.minValue.toInt ≤ sum ∧ sum ≤ Int64.maxValue.toInt) := by
  exact ⟨rfl, by decide⟩

theorem inventory_reserve_at_the_ordered_predecessor :
    let sell : Resolve.ProposedOp Int64 := .inventory counterCell [false, false, true] 2
    Resolve.runProgram counterPort 2 sell = .ok [counterWrite 1] ∧
    Resolve.runProgram counterPort 1 sell = .ok [] ∧
    Resolve.runProgram counterPort 2 (.sequence sell sell) = .ok [counterWrite 1] ∧
    Resolve.runProgram counterPort 3 sell = .error (.counterOutOfBounds counterCell) ∧
    Resolve.runProgram counterPort 1 (.atomicAdd counterCell ⟨-1, 1, 1⟩) =
      .error (.counterOutOfBounds counterCell) := by
  exact ⟨rfl, rfl, rfl, rfl, rfl⟩

theorem inventory_missing_and_unavailable_differ :
    let sell : Resolve.ProposedOp Int64 := .inventory counterCell [false, true] 1
    Resolve.runProgram { counterPort with counter := fun _ _ => .ok none } 1 sell = .ok [] ∧
    Resolve.runProgram { counterPort with counter := fun _ c => .error (.counterUnavailable c) } 1 sell =
      .error (.counterUnavailable counterCell) := by
  exact ⟨rfl, rfl⟩

theorem atomic_add_checks_the_first_sum_only_after_a_successful_read :
    let missing := { counterPort with counter := fun _ _ => .ok none }
    let add : Resolve.ProposedOp Int64 := .atomicAdd counterCell ⟨2, 2, 5⟩
    Resolve.runProgram missing 7 add = .ok [counterWrite 2] ∧
    Resolve.runProgram missing 7 (.atomicAdd counterCell ⟨1, 2, 5⟩) =
      .error (.counterOutOfBounds counterCell) ∧
    Resolve.runProgram { counterPort with counter := fun _ c => .error (.counterUnavailable c) } 7 add =
      .error (.counterUnavailable counterCell) := by
  exact ⟨rfl, rfl, rfl⟩

theorem atomic_add_uses_the_overlay_and_refuses_overflow :
    let add : Resolve.ProposedOp Int64 := .atomicAdd counterCell ⟨1, 0, 2⟩
    let overflow : Resolve.AtomicAdd := ⟨1, Int64.minValue, Int64.maxValue⟩
    Resolve.runProgram counterPort 0 (.sequence add add) = .ok [counterWrite 1, counterWrite 2] ∧
      overflow.apply Int64.maxValue = none := by
  exact ⟨rfl, rfl⟩

private def counterMachine : Machine Int64 (Batch Int64) :=
  ⟨0, fun current batch => batch.ops.foldl counterStep current⟩

private def validationHistory : List (Option (Entry Int64)) := [some (.batch ⟨41, [], none, none⟩), none]

theorem validation_only_returns_the_confirmed_cut_without_a_batch :
    let candidate := Resolve.prepareSubmissionWithEraseRanges counterPort counterMachine touches validationHistory 0 42
      (some ⟨"principal", "validate"⟩) (.guardsOnly [pointGuard 7 1])
    candidate = .ok (.validated ⟨2, some 41, 42⟩) ∧
      candidate.map Resolve.PreparedSubmission.batch? = .ok none := by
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
