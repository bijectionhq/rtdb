import RTDB.Core.Resolve
import RTDB.System.Default.History

set_option autoImplicit false

namespace RTDB.System.Default

open Compose

private def entriesAt {Value : Type} (part : Kafka.Partition Value) (position : Nat) :
    List (Option (Core.Entry Value)) :=
  (part.view.history.take position).map (Option.map fun frame => frame.stored.entry)

private theorem observed_cut_length {Value : Type} (part : Kafka.Partition Value)
    {caller : SessionId} {epoch position atRequest invocation : Nat}
    (confirmed : part.observed caller (.head epoch position atRequest true invocation)) :
    (entriesAt part position).length = position := by
  obtain ⟨_, positive, _, atBarrier, _⟩ := confirmed
  have found := (List.getElem?_eq_some_iff.mp atBarrier).1
  have within : position ≤ part.view.history.length := by
    change position ≤ (Log.Kafka.committed part.raw.history).length
    simp only [Log.Kafka.committed, Log.Kafka.committedFrom_length, Kafka.Partition.raw, Kafka.Produced.records_length]
    omega
  simp [entriesAt, Nat.min_eq_left within]

/-- A write-free validation returns the confirmed broker cut and its last recorded batch time. -/
theorem guard_only_reports_the_broker_cut {Value State : Type} (part : Kafka.Partition Value)
    {caller : SessionId} {epoch position atRequest invocation : Nat}
    (confirmed : part.observed caller (.head epoch position atRequest true invocation))
    (resolver : Core.Resolve.ProgramPort State Value) (fold : Core.Machine State (Core.Batch Value))
    (projection : Core.Resolve.Guard.TouchProjection) (historyFloor : Nat) (requested : Core.Time)
    (key : Option Core.RetryKey) (guards : List Core.Resolve.Guard)
    (admitted : Core.Resolve.Guard.admitWithEraseRanges projection (entriesAt part position) historyFloor guards = .ok ()) :
    let history := entriesAt part position
    let validation : Core.Resolve.Validation := ⟨position, Core.Resolve.lastBatchTime history, requested⟩
    Core.Resolve.prepareSubmissionWithEraseRanges resolver fold projection history historyFloor requested key (.guardsOnly guards) =
      .ok (.validated validation) ∧ (Core.Resolve.PreparedSubmission.validated (V := Value) validation).batch? = none := by
  have exactCut :=
    (Core.Resolve.guards_only_validated_after_range_admission resolver fold projection
      (entriesAt part position) historyFloor requested key guards).mpr admitted
  rw [observed_cut_length part confirmed] at exactCut
  exact ⟨exactCut, Core.Resolve.validation_has_no_batch _⟩

/-- A guarded program whose selected branch is empty validates at the same broker cut. -/
theorem write_free_selection_reports_the_broker_cut {Value State : Type} (part : Kafka.Partition Value)
    {caller : SessionId} {epoch position atRequest invocation : Nat}
    (confirmed : part.observed caller (.head epoch position atRequest true invocation))
    (resolver : Core.Resolve.ProgramPort State Value) (fold : Core.Machine State (Core.Batch Value))
    (projection : Core.Resolve.Guard.TouchProjection) (historyFloor : Nat) (requested : Core.Time)
    (key : Option Core.RetryKey) (guards : List Core.Resolve.Guard) (program : Core.Resolve.ProposedOp Value)
    (admitted : Core.Resolve.Guard.admitWithEraseRanges projection (entriesAt part position) historyFloor guards = .ok ())
    (noWrites : Core.Resolve.runProgram resolver
      (Core.fold fold ((entriesAt part position).filterMap id)) program = .ok []) :
    let history := entriesAt part position
    let validation : Core.Resolve.Validation := ⟨position, Core.Resolve.lastBatchTime history, requested⟩
    Core.Resolve.prepareSubmissionWithEraseRanges resolver fold projection history historyFloor requested key (.guardedWrite guards program) =
      .ok (.validated validation) ∧ (Core.Resolve.PreparedSubmission.validated (V := Value) validation).batch? = none := by
  have exactCut := Core.Resolve.write_free_selection_validates_after_range_admission resolver fold projection
    (entriesAt part position) historyFloor requested key guards program admitted noWrites
  rw [observed_cut_length part confirmed] at exactCut
  exact ⟨exactCut, Core.Resolve.validation_has_no_batch _⟩

/-- If preparation succeeds at the physical predecessor and the effective frame carries that batch,
its position and operations agree with the preparation. -/
theorem prepared_kafka_batch_uses_its_physical_predecessor {Value State : Type}
    (part : Kafka.Partition Value) (cut : Nat) (resolver : Core.Resolve.ProgramPort State Value)
    (fold : Core.Machine State (Core.Batch Value)) (projection : Core.Resolve.Guard.TouchProjection)
    (historyFloor : Nat) (requested : Core.Time) (key : Option Core.RetryKey) (guards : List Core.Resolve.Guard)
    (program : Core.Resolve.ProposedOp Value) {position : Nat} {frame : Core.Framed Value}
    {prepared : { batch : Core.Batch Value // batch.ops ≠ [] }}
    (located : part.view.history[cut]? = some (some frame))
    (chosen : frame.stored.entry = .batch prepared.val)
    (resolved : Core.Resolve.prepareSubmissionWithEraseRanges resolver fold projection (entriesAt part cut)
      historyFloor requested key (.guardedWrite guards program) = .ok (.writes position prepared)) :
    let history := entriesAt part cut
    frame.pos = position ∧
      Core.Resolve.Guard.admitWithEraseRanges projection history historyFloor guards = .ok () ∧
      ∃ operations, Core.Resolve.runProgram resolver (Core.fold fold (history.filterMap id)) program = .ok operations ∧
        frame.stored.entry = .batch ⟨requested, operations, key, none⟩ := by
  have found := (List.getElem?_eq_some_iff.mp located).1
  have length : (entriesAt part cut).length = cut := by
    simp [entriesAt, Nat.min_eq_left (Nat.le_of_lt found)]
  have placed := kafka_frame_uses_physical_index part cut located
  unfold Core.Resolve.prepareSubmissionWithEraseRanges at resolved
  simp only [Core.Resolve.Submission.guards] at resolved
  cases admitted : Core.Resolve.Guard.admitWithEraseRanges projection (entriesAt part cut) historyFloor guards with
  | error reason => simp [admitted, Except.mapError, Bind.bind, Except.bind] at resolved
  | ok accepted =>
    cases accepted
    cases evaluated : Core.Resolve.runProgram resolver (Core.fold fold ((entriesAt part cut).filterMap id)) program with
    | error reason => simp [admitted, evaluated, Except.mapError, Bind.bind, Except.bind] at resolved
    | ok operations =>
      cases operations with
      | nil => simp [admitted, evaluated, Except.mapError, Bind.bind, Except.bind, Pure.pure, Except.pure] at resolved
      | cons first rest =>
        simp [admitted, evaluated, Except.mapError, Bind.bind, Except.bind, Pure.pure, Except.pure] at resolved
        obtain ⟨positionAgrees, batchAgrees⟩ := resolved
        exact ⟨placed.trans (length.symm ▸ positionAgrees), admitted, first :: rest,
          evaluated, by simpa [← batchAgrees] using chosen⟩

theorem consecutive_adds_use_the_last_effective_value_before_a_barrier :
    let caller : SessionId := ⟨1, 1⟩
    let digest : Core.Digest := Vector.replicate 32 0
    let cell : Core.Resolve.CounterCell := ⟨⟨"public", "counters"⟩, Vector.replicate 16 7, ⟨0, 1⟩⟩
    let write (value : Int64) := Core.Op.put cell.table cell.iid cell.valid value
    let apply (state : Int64) : Core.Op Int64 → Int64
      | .put _ _ _ value => value
      | _ => state
    let resolver : Core.Resolve.ProgramPort Int64 Int64 :=
      ⟨fun _ _ => .ok false, fun state _ => .ok (some state), fun _ _ next => next, apply⟩
    let fold : Core.Machine Int64 (Core.Batch Int64) := ⟨0, fun state batch => batch.ops.foldl apply state⟩
    let add : Core.Resolve.ProposedOp Int64 := .boundedAdd cell ⟨1, 0, 3⟩
    let makeFrame (position : Nat) (entry : Core.Entry Int64) : Core.Framed Int64 :=
      ⟨position, ⟨digest, none⟩, ⟨entry, digest⟩⟩
    let batch : Core.Batch Int64 := ⟨2, [write 2, write 3], none, none⟩
    let part : Kafka.Partition Int64 := ⟨[.claim caller 1 .none 0 (makeFrame 1 (.claim ⟨1, .writer⟩)),
      .write caller 1 0 0 (makeFrame 2 (.batch ⟨1, [write 1], none, none⟩)), .barrier caller 1 2 0,
      .write caller 1 1 0 (makeFrame 4 (.batch batch))], 0, by decide⟩
    let program := Core.Resolve.ProposedOp.sequence add add
    let projection : Core.Resolve.Guard.TouchProjection := ⟨fun _ iid => [iid[0]], fun _ => []⟩
    Core.Resolve.runProgram resolver (Core.fold fold ((entriesAt part 1).filterMap id)) program = .ok [write 1, write 2] ∧
      Core.Resolve.runProgram resolver (Core.fold fold ((entriesAt part 3).filterMap id)) program = .ok batch.ops ∧
      Core.Resolve.prepareSubmissionWithEraseRanges resolver fold projection (entriesAt part 3) 0 2 none
        (.guardedWrite [] program) = .ok (.writes 4 ⟨batch, by simp [batch]⟩) ∧
      part.view.history[3]? = some (some (makeFrame 4 (.batch batch))) := by
  exact ⟨rfl, rfl, rfl, rfl⟩

end RTDB.System.Default
