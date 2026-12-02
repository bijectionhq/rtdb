import RTDB.Recovery.Cursor
import RTDB.System.Default.History

set_option autoImplicit false

namespace RTDB.System.Default

open Compose

private def announcePosition {Value : Type} (slot : Database.Slot Value) : Option Core.Pos :=
  slot.bind fun frame => if frame.stored.entry.isAnnounce then some frame.pos else none

def expectedReplayHeader {Value : Type} (part : Kafka.Partition Value) (codec : Core.ChainCodec)
    (db : DatabaseId) (cut : Core.Pos) : Core.Header :=
  let slots := part.view.history.take cut
  ⟨Core.chain codec db (slots.filterMap (Option.map Core.Framed.stored)),
    (slots.filterMap announcePosition).getLast?⟩

/-- An inert broker slot advances the physical cut without advancing the effective chain or replay marker. -/
theorem inert_kafka_slot_keeps_replay_header {Value : Type} (part : Kafka.Partition Value)
    (codec : Core.ChainCodec) (db : DatabaseId) (cut : Core.Pos) (inert : part.view.history[cut]? = some none) :
    expectedReplayHeader part codec db (cut + 1) = expectedReplayHeader part codec db cut := by
  simp [expectedReplayHeader, List.take_add_one, inert, announcePosition]

/-- An effective Announce updates the replay marker to its broker position. -/
theorem kafka_announce_sets_physical_replay_marker {Value : Type} (part : Kafka.Partition Value)
    (codec : Core.ChainCodec) (db : DatabaseId) (cut : Core.Pos) {frame : Core.Framed Value}
    (located : part.view.history[cut]? = some (some frame)) (announces : frame.stored.entry.isAnnounce = true) :
    (expectedReplayHeader part codec db (cut + 1)).replayFrom = some (cut + 1) := by
  have position := kafka_frame_uses_physical_index part cut located
  simp [expectedReplayHeader, List.take_add_one, located, announcePosition, announces, position]

/-- The cursor accepts an effective frame at the immediately following physical slot exactly when its header matches. -/
theorem kafka_replays_next_effective_frame_with_exact_header {Value : Type} (part : Kafka.Partition Value)
    (codec : Core.ChainCodec) (db : DatabaseId) (cut : Core.Pos) {frame : Core.Framed Value}
    (located : part.view.history[cut]? = some (some frame)) :
    Recovery.Cursor.decide cut frame.pos (decide (frame.header = expectedReplayHeader part codec db cut)) none = .apply ↔
      frame.header = expectedReplayHeader part codec db cut := by
  rw [Recovery.Cursor.decide_apply_iff, kafka_frame_uses_physical_index part cut located]
  simp

theorem kafka_replay_refuses_a_mismatched_header {Value : Type} (part : Kafka.Partition Value)
    (codec : Core.ChainCodec) (db : DatabaseId) (cut : Core.Pos) {frame : Core.Framed Value}
    (located : part.view.history[cut]? = some (some frame)) (changed : frame.header ≠ expectedReplayHeader part codec db cut) :
    Recovery.Cursor.stepCut cut frame.pos (decide (frame.header = expectedReplayHeader part codec db cut)) none =
      .error .regressed := by
  have next : ¬ cut + 1 ≤ cut := Nat.not_succ_le_self _
  rw [kafka_frame_uses_physical_index part cut located]
  simp [Recovery.Cursor.stepCut, Recovery.Cursor.decide, next, changed]

theorem a_barrier_keeps_the_announce_position_and_chain :
    let caller : SessionId := ⟨1, 1⟩
    let db : DatabaseId := ⟨Vector.replicate 32 0⟩
    let initial : Core.Digest := Vector.replicate 32 0
    let checkpoint : Core.Digest := Vector.replicate 32 1
    let codec : Core.ChainCodec := ⟨fun _ => initial, fun _ stored => stored⟩
    let claim : Core.Framed Unit := ⟨1, ⟨initial, none⟩, ⟨.claim ⟨1, .writer⟩, initial⟩⟩
    let announce : Core.Announce := ⟨1, initial, 1, [], initial, initial⟩
    let marker : Core.Framed Unit := ⟨2, ⟨initial, none⟩, ⟨.announce announce, checkpoint⟩⟩
    let stale : Core.Framed Unit := ⟨4, ⟨checkpoint, none⟩, ⟨.batch ⟨6, [], none, none⟩, initial⟩⟩
    let part : Kafka.Partition Unit := ⟨[.claim caller 1 .none 0 claim,
      .write caller 1 0 0 marker, .barrier caller 1 2 0, .write caller 1 1 0 stale], 0, by decide⟩
    expectedReplayHeader part codec db 3 = ⟨checkpoint, some 2⟩ ∧
      part.view.history[3]? = some (some stale) ∧
      Recovery.Cursor.stepCut 3 stale.pos (decide (stale.header = expectedReplayHeader part codec db 3)) none =
        .error .regressed := by
  exact ⟨rfl, rfl, by cbv⟩

end RTDB.System.Default
