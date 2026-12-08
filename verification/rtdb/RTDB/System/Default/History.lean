import RTDB.Core.History.Time
import RTDB.Read.Visibility
import RTDB.System.Default.Port
import RTDB.System.Compose.Kafka
import RTDB.System.Execution.ErasureRead
import RTDB.Writer.Kafka

set_option autoImplicit false

namespace RTDB.System.Default

open Compose

private theorem committed_frame_uses_physical_index {Value : Type}
    (entries : List (Kafka.Produced Value)) (fence : Log.Kafka.TermFence) (first index : Nat)
    {frame : Core.Framed Value}
    (present : (Log.Kafka.committedFrom fence (Kafka.Produced.records entries first))[index]? = some (some frame)) :
    frame.pos = first + index := by
  induction entries generalizing fence first index with
  | nil => simp [Kafka.Produced.records, Log.Kafka.committedFrom] at present
  | cons next rest ih =>
    change (Log.Kafka.committedFrom fence
      (next.record first :: Kafka.Produced.records rest (first + 1)))[index]? = some (some frame) at present
    cases admitted : fence.admitRecord (next.record first) with
    | mk fenceAfter verdict =>
      rw [Log.Kafka.committedFrom, admitted] at present
      cases index with
      | zero =>
        have original : (next.record first).project verdict = some frame := Option.some.inj present
        cases next <;> cases verdict <;> simp [Kafka.Produced.record, Log.Kafka.Record.project] at original
        all_goals rw [← original]; simp
      | succ index =>
        have position := ih fenceAfter (first + 1) index (by simpa only [List.getElem?_cons_succ] using present)
        rw [position]
        exact Nat.add_right_comm _ _ _

/-- The broker, including inert slots, determines the positions of read-back frames. -/
theorem kafka_frame_uses_physical_index {Value : Type} (part : Kafka.Partition Value)
    (index : Nat) {frame : Core.Framed Value}
    (present : part.view.history[index]? = some (some frame)) : frame.pos = index + 1 := by
  have position := committed_frame_uses_physical_index part.history .initial 1 index present
  exact position.trans (Nat.add_comm _ _)

private theorem kafka_effective_values {Value : Type} (fence : Log.Kafka.TermFence)
    (raw : List (Log.Kafka.Record Value)) :
    (Writer.Kafka.effFrom fence raw).map Writer.Kafka.Effective.value =
      (Log.Kafka.committedFrom fence raw).filterMap id := by
  induction raw generalizing fence with
  | nil => rfl
  | cons record rest ih =>
    have unchanged : fence.admitRecord (Writer.Kafka.tag record) = fence.admitRecord record := by
      cases record <;> rfl
    cases admitted : fence.admitRecord record with
    | mk next verdict =>
      simp only [Writer.Kafka.effFrom, List.map_cons, Log.Kafka.committedFrom, unchanged, admitted,
        List.filterMap_cons]
      have restAgrees := ih next
      unfold Writer.Kafka.effFrom at restAgrees
      cases record <;> cases verdict <;>
        simp [Writer.Kafka.tag, Log.Kafka.Record.project, restAgrees]

/-- The non-inert Kafka slots follow W6's ordered, gap-free effective tenure sequence. -/
theorem kafka_effective_history {Value : Type} (run : Run (machine (Kafka.backend Value)))
    (db : DatabaseId) (time : Nat) :
    let raw := ((run.state time).log db).raw.history
    let effective := Writer.Kafka.eff raw
    effective.map Writer.Kafka.Effective.value =
      (((run.state time).database db).journal.view.history.filterMap id) ∧
      effective.Pairwise (fun a b => a.term ≤ b.term) ∧
      ∀ term, let sequence := Writer.Kafka.sequences term effective
        sequence = List.range' 0 sequence.length := by
  exact ⟨kafka_effective_values _ _, Writer.Kafka.eff_epochs_sorted _,
    Writer.Kafka.tenure_contiguous_gapfree _⟩

theorem accepted_source_coordinate_matches_the_kafka_slot {Value : Type}
    (run : Run (machine (Kafka.backend Value))) (db : DatabaseId) (time : Nat)
    {intake : Core.Intake} {position : Core.Pos}
    (accepted : (intake, position) ∈ resolvedIntake (logPort run db (Kafka.journal_grows run db)) time) :
    ∃ (frame : Core.Framed Value) (batch : Core.Batch Value),
      ((run.state time).database db).journal.view.history[position - 1]? = some (some frame) ∧
      frame.pos = position ∧ frame.stored.entry = .batch batch ∧ batch.intake = some intake := by
  obtain ⟨positive, frame, batch, atSlot, entry, recorded⟩ := resolved_intake_points_to_batch _ accepted
  have actual := kafka_frame_uses_physical_index ((run.state time).log db) (position - 1) atSlot
  exact ⟨frame, batch, atSlot, actual.trans (Nat.sub_add_cancel (Nat.succ_le_of_lt positive)), entry, recorded⟩

theorem using_raw_kafka_time_can_distinguish_scoped_receipts :
    let caller : SessionId := ⟨1, 1⟩
    let digest : Core.Digest := Vector.replicate 32 0
    let atSlot (position : Nat) (entry : Core.Entry Nat) : Core.Framed Nat :=
      ⟨position, ⟨digest, none⟩, ⟨entry, digest⟩⟩
    let batch (time : Int) (label : Nat) (iidByte : UInt8) : Core.Entry Nat :=
      let iid := Vector.replicate 16 iidByte
      .batch ⟨time, [.put ⟨"public", "items"⟩ iid ⟨0, 1⟩ label], none, none⟩
    let part (suffix : List (Kafka.Produced Nat)) : Kafka.Partition Nat :=
      ⟨.claim caller 1 .none 0 (atSlot 1 (.claim ⟨1, .writer⟩)) ::
        .write caller 1 0 0 (atSlot 2 (batch 10 1 0)) :: suffix, 0, Nat.zero_le _⟩
    let baseline := part [.write caller 1 1 0 (atSlot 3 (batch 20 1 1))]
    let withHidden := part [.write caller 1 1 0 (atSlot 3 (batch 20 2 2)),
      .write caller 1 2 0 (atSlot 4 (batch 21 1 1))]
    let labelled (journal : Kafka.Partition Nat) : List (Read.Visibility.LabelledBatch Nat) :=
      journal.view.history.filterMap fun slot => do
        let frame ← slot
        let .batch content := frame.stored.entry | none
        let labels := content.ops.filterMap fun
          | .put _ _ _ label => some label
          | _ => none
        pure ⟨frame.pos, labels⟩
    Core.History.Time.assign none (some 10) (.observed 20) = .ok 20 ∧
      Core.History.Time.assign none (some 20) (.observed 20) = .ok 21 ∧
      Read.Visibility.projectedCoordinates (· == 1) 3 (labelled baseline) = (2, 2) ∧
      Read.Visibility.projectedCoordinates (· == 1) 4 (labelled withHidden) = (2, 2) ∧
      Execution.recordedTimeThrough baseline.view 3 = 20 ∧
      Execution.recordedTimeThrough withHidden.view 4 = 21 := by
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩

end RTDB.System.Default
