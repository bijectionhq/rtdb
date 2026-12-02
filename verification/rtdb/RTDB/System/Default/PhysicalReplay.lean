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

end RTDB.System.Default
