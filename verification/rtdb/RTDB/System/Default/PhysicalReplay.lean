import RTDB.Recovery.Cursor
import RTDB.System.Default.ReplayHeader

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

private def makeKafkaReplayFrame {Value : Type} (part : Kafka.Partition Value) (codec : Core.ChainCodec)
    (db : DatabaseId) (item : Database.Slot Value × Nat) : Recovery.Cursor.Frame (Database.Slot Value) :=
  let (slot, index) := item
  ⟨index + 1, slot, slot.elim true (fun frame => decide (frame.header = expectedReplayHeader part codec db index)), none⟩

/-- Enumerate a retained page’s decoded slots and record whether each effective header matches. -/
def kafkaPageFrames {Value : Type} {part : Kafka.Partition Value} (page : Log.Page part.view)
    (codec : Core.ChainCodec) (db : DatabaseId) : List (Recovery.Cursor.Frame (Database.Slot Value)) :=
  (page.records.zipIdx page.after).map (makeKafkaReplayFrame part codec db)

private theorem kafka_page_frames_match_the_journal {Value : Type} {part : Kafka.Partition Value}
    (page : Log.Page part.view) (codec : Core.ChainCodec) (db : DatabaseId)
    {frame : Recovery.Cursor.Frame (Database.Slot Value)} (inPage : frame ∈ kafkaPageFrames page codec db) :
    part.view.history[frame.atPosition - 1]? = some frame.entry := by
  obtain ⟨⟨slot, index⟩, included, rfl⟩ := List.mem_map.mp inPage
  obtain ⟨lt, found⟩ := List.mk_mem_zipIdx_iff_le_and_getElem?_sub.mp included
  simp only [Log.Page.records, List.getElem?_take, List.getElem?_drop] at found
  split at found
  · simpa [makeKafkaReplayFrame, Nat.add_sub_of_le lt] using found
  · contradiction

private theorem indexed_kafka_replay_classifies {Value Output : Type} (part : Kafka.Partition Value)
    (codec : Core.ChainCodec) (db : DatabaseId) (fold : Core.Machine Output (Core.Batch Value))
    (slots : List (Database.Slot Value)) (start : Nat) (before : Recovery.Cursor.Folded Output)
    (atStart : before.cut = start) :
    let frames := (slots.zipIdx start).map (makeKafkaReplayFrame part codec db)
    let result := Recovery.Cursor.replay (applyKafkaSlot fold) before frames
    if frames.all (·.extendsTip) then
      ∃ after, result = .ok after ∧ after.cut = start + slots.length
    else result = .error .regressed := by
  induction slots generalizing start before with
  | nil => exact ⟨before, rfl, by simpa using atStart⟩
  | cons slot remaining ih =>
    let input := makeKafkaReplayFrame part codec db (slot, start)
    let tail := (remaining.zipIdx (start + 1)).map (makeKafkaReplayFrame part codec db)
    let next : Recovery.Cursor.Folded Output := ⟨start + 1, applyKafkaSlot fold before.value slot⟩
    change if (input :: tail).all (·.extendsTip) then
        ∃ after, Recovery.Cursor.replay (applyKafkaSlot fold) before (input :: tail) = .ok after ∧
          after.cut = start + (slot :: remaining).length
      else Recovery.Cursor.replay (applyKafkaSlot fold) before (input :: tail) = .error .regressed
    have verdict : Recovery.Cursor.decide before.cut input.atPosition input.extendsTip input.matchesOverlap =
        (if input.extendsTip then .apply else .regressed) := by
      simp [input, makeKafkaReplayFrame, Recovery.Cursor.decide, atStart, Nat.not_succ_le_self]
    by_cases ready : input.extendsTip = true
    · have advanced : Recovery.Cursor.step (applyKafkaSlot fold) before input = .ok next := by
        rw [Recovery.Cursor.step, verdict, ite_eq_left ready]
        rfl
      have remainder := ih (start + 1) next rfl
      have lengthEq : start + 1 + remaining.length = start + (slot :: remaining).length := by
        simp only [List.length_cons]
        omega
      simpa only [List.all_cons, ready, Bool.true_and, Recovery.Cursor.replay, List.foldlM_cons, Bind.bind,
        Except.bind, advanced, lengthEq] using remainder
    · have refused : Recovery.Cursor.step (applyKafkaSlot fold) before input = .error .regressed := by
        rw [Recovery.Cursor.step, verdict, ite_eq_right ready]
      simp [List.all_cons, ready, Recovery.Cursor.replay, List.foldlM_cons, Bind.bind, Except.bind, refused]

def replayKafkaPage {Value Output : Type} {part : Kafka.Partition Value} (page : Log.Page part.view)
    (codec : Core.ChainCodec) (db : DatabaseId) (fold : Core.Machine Output (Core.Batch Value))
    (before : Recovery.Cursor.Folded Output) : Except Recovery.Cursor.Decision (Recovery.Cursor.Folded Output) :=
  Recovery.Cursor.replay (applyKafkaSlot fold) before (kafkaPageFrames page codec db)

/-- From a certified state at the page’s starting cut, matching headers install its exact reference prefix.
A mismatched header refuses the page. -/
theorem kafka_retained_page_replay_refines_reference {Value Output : Type} {part : Kafka.Partition Value}
    (page : Log.Page part.view) (codec : Core.ChainCodec) (db : DatabaseId)
    (fold : Core.Machine Output (Core.Batch Value)) (before : Recovery.Cursor.Folded Output)
    (atStart : before.cut = page.after)
    (certified : before.value = Core.fold fold ((part.view.history.take page.after).filterMap
      fun slot => slot.map (·.stored.entry))) :
    let result := replayKafkaPage page codec db fold before
    if (kafkaPageFrames page codec db).all (·.extendsTip) then
      ∃ after, result = .ok after ∧ after.cut = page.through ∧
        after.value = Core.fold fold ((part.view.history.take page.through).filterMap
          fun slot => slot.map (·.stored.entry))
    else result = .error .regressed := by
  have classified := indexed_kafka_replay_classifies part codec db fold page.records page.after before atStart
  change (if (kafkaPageFrames page codec db).all (·.extendsTip) then
    ∃ final, replayKafkaPage page codec db fold before = .ok final ∧ final.cut = page.after + page.records.length
    else replayKafkaPage page codec db fold before = .error .regressed) at classified
  rw [Log.page_length, Nat.add_sub_of_le page.ordered] at classified
  dsimp only
  split
  next ready =>
    rw [ite_eq_left ready] at classified
    obtain ⟨after, installed, atEnd⟩ := classified
    have available : before.cut ≤ part.view.head := atStart ▸ (Nat.le_trans page.ordered page.available)
    have exactReplay := kafka_cursor_replay_agrees_at_its_physical_cut part fold available (atStart ▸ certified)
      (kafkaPageFrames page codec db) (fun _ inPage => kafka_page_frames_match_the_journal page codec db inPage) installed
    exact ⟨after, installed, atEnd, atEnd ▸ exactReplay.2⟩
  next corrupt =>
    rw [ite_eq_right corrupt] at classified
    exact classified

theorem retained_page_checks_the_header_after_an_inert_slot :
    let caller : SessionId := ⟨1, 1⟩
    let db : DatabaseId := ⟨Vector.replicate 32 0⟩
    let digest : Core.Digest := Vector.replicate 32 0
    let codec : Core.ChainCodec := ⟨fun _ => digest, fun _ stored => stored⟩
    let claim : Core.Framed Unit := ⟨1, ⟨digest, none⟩, ⟨.claim ⟨1, .writer⟩, digest⟩⟩
    let first : Core.Framed Unit := ⟨2, ⟨digest, none⟩, ⟨.batch ⟨1, [], none, none⟩, digest⟩⟩
    let last : Core.Framed Unit := ⟨4, ⟨digest, none⟩, ⟨.batch ⟨2, [], none, none⟩, digest⟩⟩
    let changed := { last with header := ⟨digest, some 3⟩ }
    let makePartition (record : Core.Framed Unit) : Kafka.Partition Unit :=
      ⟨[.claim caller 1 .none 0 claim, .write caller 1 0 0 first, .barrier caller 1 2 0,
        .write caller 1 1 0 record], 0, Nat.zero_le _⟩
    let makePage (record : Core.Framed Unit) : Log.Page (makePartition record).view :=
      ⟨1, 4, Nat.zero_le _, by decide, Nat.le_refl 4⟩
    let fold : Core.Machine Nat (Core.Batch Unit) := ⟨0, fun count _ => count + 1⟩
    replayKafkaPage (makePage last) codec db fold ⟨1, 0⟩ = .ok ⟨4, 2⟩ ∧
      replayKafkaPage (makePage changed) codec db fold ⟨1, 0⟩ = .error .regressed := by
  exact ⟨rfl, rfl⟩

end RTDB.System.Default
