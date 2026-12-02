import RTDB.Core.Resolve
import RTDB.System.Compose.Kafka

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

end RTDB.System.Default
