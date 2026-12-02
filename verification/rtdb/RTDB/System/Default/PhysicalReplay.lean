import RTDB.Recovery.Cursor
import RTDB.System.Default.History

set_option autoImplicit false

namespace RTDB.System.Default

open Compose

private def applyKafkaSlot {Value Output : Type} (fold : Core.Machine Output (Core.Batch Value)) (state : Output)
    (slot : Database.Slot Value) : Output :=
  slot.elim state fun frame => Core.applyEntry fold state frame.stored.entry

private theorem fold_kafka_slots {Value Output : Type} (fold : Core.Machine Output (Core.Batch Value))
    (history : List (Database.Slot Value)) :
    history.foldl (applyKafkaSlot fold) fold.init =
      Core.fold fold (history.filterMap fun slot => slot.map (·.stored.entry)) := by
  rw [Core.fold, List.foldl_filterMap]
  congr 1
  funext state slot
  cases slot <;> rfl

/-- Successful replay of matching broker slots agrees with the reference at its resulting physical cut. -/
theorem kafka_cursor_replay_agrees_at_its_physical_cut {Value Output : Type} (part : Kafka.Partition Value)
    (fold : Core.Machine Output (Core.Batch Value)) {before after : Recovery.Cursor.Folded Output}
    (available : before.cut ≤ part.view.head)
    (verified : before.value = Core.fold fold ((part.view.history.take before.cut).filterMap
      fun slot => slot.map (·.stored.entry)))
    (frames : List (Recovery.Cursor.Frame (Database.Slot Value)))
    (exactSlots : ∀ frame ∈ frames, part.view.history[frame.atPosition - 1]? = some frame.entry)
    (applied : Recovery.Cursor.replay (applyKafkaSlot fold) before frames = .ok after) :
    after.cut ≤ part.view.head ∧ after.value = Core.fold fold ((part.view.history.take after.cut).filterMap
      fun slot => slot.map (·.stored.entry)) := by
  have agrees := Recovery.Cursor.replay_exact (applyKafkaSlot fold) fold.init part.view.history before after frames
    ⟨available, verified.trans (fold_kafka_slots fold _).symm⟩ exactSlots applied
  exact ⟨agrees.1, agrees.2.trans (fold_kafka_slots fold _)⟩

theorem physical_replay_skips_a_reported_match_and_refuses_a_reported_mismatch :
    let caller : SessionId := ⟨1, 1⟩
    let digest : Core.Digest := Vector.replicate 32 0
    let makeFrame (position : Nat) (entry : Core.Entry Unit) : Core.Framed Unit :=
      ⟨position, ⟨digest, none⟩, ⟨entry, digest⟩⟩
    let first := makeFrame 2 (.batch ⟨1, [], none, none⟩)
    let last := makeFrame 4 (.batch ⟨2, [], none, none⟩)
    let part : Kafka.Partition Unit := ⟨[.claim caller 1 .none 0 (makeFrame 1 (.claim ⟨1, .writer⟩)),
      .write caller 1 0 0 first, .barrier caller 1 2 0, .write caller 1 1 0 last], 0, by decide⟩
    let fold : Core.Machine Nat (Core.Batch Unit) := ⟨0, fun count _ => count + 1⟩
    let original : Recovery.Cursor.Frame (Database.Slot Unit) := ⟨2, some first, true, none⟩
    let repeated := { original with extendsTip := false, matchesOverlap := some true }
    let tampered := { repeated with matchesOverlap := some false }
    let tail : List (Recovery.Cursor.Frame (Database.Slot Unit)) := [⟨3, none, true, none⟩, ⟨4, some last, true, none⟩]
    part.view.history[2]? = some none ∧
      Recovery.Cursor.replay (applyKafkaSlot fold) ⟨1, 0⟩ (original :: repeated :: tail) = .ok ⟨4, 2⟩ ∧
      Recovery.Cursor.replay (applyKafkaSlot fold) ⟨1, 0⟩ (original :: tampered :: tail) = .error .regressed := by
  exact ⟨rfl, rfl, rfl⟩

/-- The replay window compares a retained decoded Kafka slot to the delivered value. -/
def retainedKafkaOverlap {Value : Type} [DecidableEq Value] (part : Kafka.Partition Value)
    (position : Core.Pos) (delivered : Database.Slot Value) : Option Bool :=
  if part.view.floor < position then
    (part.view.history[position - 1]?).map fun recorded => decide (recorded = delivered)
  else none

theorem kafka_retained_match_skips_overlap {Value : Type} [DecidableEq Value] (part : Kafka.Partition Value)
    {position cut : Core.Pos} {record : Database.Slot Value} (retained : part.view.floor < position)
    (atSlot : part.view.history[position - 1]? = some record) (applied : position ≤ cut) (extendsTip : Bool) :
    Recovery.Cursor.stepCut cut position extendsTip (retainedKafkaOverlap part position record) = .ok cut := by
  have positive : position ≠ 0 := Nat.ne_of_gt (Nat.lt_of_le_of_lt (Nat.zero_le _) retained)
  rw [retainedKafkaOverlap, ite_eq_left retained, atSlot]
  simp only [Option.map_some, decide_true]
  rw [Recovery.Cursor.stepCut, Recovery.Cursor.decide_skip_preserves_overlap cut position extendsTip positive applied]

theorem kafka_retained_mismatch_refuses_overlap {Value : Type} [DecidableEq Value] (part : Kafka.Partition Value)
    {position cut : Core.Pos} {record delivered : Database.Slot Value} (retained : part.view.floor < position)
    (atSlot : part.view.history[position - 1]? = some record) (applied : position ≤ cut)
    (changed : record ≠ delivered) (extendsTip : Bool) :
    Recovery.Cursor.stepCut cut position extendsTip (retainedKafkaOverlap part position delivered) = .error .regressed := by
  rw [retainedKafkaOverlap, ite_eq_left retained, atSlot]
  simp only [Option.map_some, decide_eq_false changed]
  rw [Recovery.Cursor.stepCut, Recovery.Cursor.rewrite_detected_window cut position extendsTip applied]

theorem trimmed_kafka_overlap_is_unavailable {Value : Type} [DecidableEq Value] (part : Kafka.Partition Value)
    {position : Core.Pos} (removed : position ≤ part.view.floor) (delivered : Database.Slot Value) :
    retainedKafkaOverlap part position delivered = none := by
  simp [retainedKafkaOverlap, Nat.not_lt_of_ge removed]

theorem changing_the_header_of_a_retained_duplicate_is_refused :
    let caller : SessionId := ⟨1, 1⟩
    let digest : Core.Digest := Vector.replicate 32 0
    let frame : Core.Framed Unit := ⟨1, ⟨digest, none⟩, ⟨.claim ⟨1, .writer⟩, digest⟩⟩
    let changed := { frame with header := ⟨digest, some 1⟩ }
    let records := [Kafka.Produced.claim caller 1 .none 0 frame]
    let live : Kafka.Partition Unit := ⟨records, 0, by decide⟩
    let trimmed : Kafka.Partition Unit := ⟨records, 1, by decide⟩
    Recovery.Cursor.stepCut 1 1 true (retainedKafkaOverlap live 1 (some frame)) = .ok 1 ∧
      Recovery.Cursor.stepCut 1 1 true (retainedKafkaOverlap live 1 (some changed)) = .error .regressed ∧
      retainedKafkaOverlap trimmed 1 (some changed) = none := by
  exact ⟨rfl, rfl, rfl⟩

end RTDB.System.Default
