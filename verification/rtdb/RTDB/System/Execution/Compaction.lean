import RTDB.Repr.Catalog.Representation
import RTDB.System.Compose.Deployment
import Logkeeper.Fold

set_option autoImplicit false

namespace RTDB.System.Execution

open Compose RTDB.Repr

/-- The pieces one physical slot contributes at its position: its batch's, decoded there. -/
def physicalEntry {Value Image : Type} (decode : Nat → Core.Batch Value → List (Piece Image))
    (position : Nat) (slot : Database.Slot Value) : List (Piece Image) :=
  match Core.frameEntry slot with
  | some (Core.Entry.batch batch) => decode position batch
  | _ => []

/-- The pieces of the slots read from position `first`: Logkeeper's positional fold of `physicalEntry`. -/
def physicalPieces {Value Image : Type} (decode : Nat → Core.Batch Value → List (Piece Image))
    (first : Nat) (slots : List (Database.Slot Value)) : List (Piece Image) :=
  Logkeeper.Fold.positions (physicalEntry decode) first slots

/-- `physicalPieces` is `Logkeeper.Fold.positions`; its append law is the positional fold's. -/
theorem physicalPieces_reads {Value Image : Type} (decode : Nat → Core.Batch Value → List (Piece Image)) :
    Logkeeper.Fold.ReadsFrom (physicalEntry decode) (physicalPieces decode) :=
  fun _ _ => rfl

private theorem physical_piece_source {Value Image : Type}
    {decode : Nat → Core.Batch Value → List (Piece Image)}
    {first : Nat} {slots : List (Database.Slot Value)} {piece : Piece Image}
    (present : piece ∈ physicalPieces decode first slots) :
    ∃ position frame batch, first ≤ position ∧ slots[position - first]? = some (some frame) ∧
      frame.stored.entry = .batch batch ∧ piece ∈ decode position batch := by
  obtain ⟨⟨slot, position⟩, indexed, included⟩ := List.mem_flatMap.mp present
  obtain ⟨within, stored⟩ := List.mem_zipIdx_iff_le_and_getElem?_sub.mp indexed
  cases slot with
  | none =>
    change piece ∈ [] at included
    simp at included
  | some frame =>
    change piece ∈ (match some frame.stored.entry with
      | some (Core.Entry.batch batch) => decode position batch | _ => []) at included
    split at included
    · rename_i batch entry
      exact ⟨position, frame, batch, within, stored, Option.some.inj entry, included⟩
    · simp at included

theorem projected_pieces_have_physical_positions {Value Image : Type}
    {decode : Nat → Core.Batch Value → List (Piece Image)}
    (positioned : ∀ position batch, ∀ piece ∈ decode position batch, piece.event.pos = position)
    {first : Nat} {slots : List (Database.Slot Value)} {piece : Piece Image}
    (present : piece ∈ physicalPieces decode first slots) :
    first ≤ piece.event.pos ∧ piece.event.pos < first + slots.length := by
  obtain ⟨position, _, batch, within, stored, _, included⟩ := physical_piece_source present
  rw [positioned position batch piece included]
  have offset := (List.getElem?_eq_some_iff.mp stored).1
  omega

theorem compaction_event_uses_recorded_commit {Value Image : Type}
    {decode : Nat → Core.Batch Value → List (Piece Image)}
    (coordinates : ∀ position batch, ∀ piece ∈ decode position batch,
      piece.event.pos = position ∧ piece.event.prec.system = batch.t_c)
    {first : Nat} {slots : List (Database.Slot Value)} {piece : Piece Image}
    (present : piece ∈ physicalPieces decode first slots) :
    ∃ frame batch, first ≤ piece.event.pos ∧ slots[piece.event.pos - first]? = some (some frame) ∧
      frame.stored.entry = .batch batch ∧ piece.event.prec.system = batch.t_c := by
  obtain ⟨position, frame, batch, within, stored, entry, included⟩ := physical_piece_source present
  obtain ⟨aligned, recorded⟩ := coordinates position batch piece included
  exact ⟨frame, batch, aligned.symm ▸ within, aligned.symm ▸ stored, entry, recorded⟩

def compactionDenotation {Value Image : Type} (decode : Nat → Core.Batch Value → List (Piece Image))
    (view : Log.View (Database.Slot Value)) : Den Image :=
  den (physicalPieces decode 1 view.history)

structure CatalogAt {Value Image : Type} (view : Log.View (Database.Slot Value))
    (decode : Nat → Core.Batch Value → List (Piece Image)) (contents : Catalog.File → List (Piece Image)) where
  catalog : Catalog.TableCat
  tail : List (Piece Image)
  floor : PointTrace.Floor
  applied : Catalog.AppliedTrace contents catalog tail floor view.head (compactionDenotation decode view)

/-- Rereads at a fixed cut preserve masked winners over a published compaction trace. -/
theorem compacted_reread_preserves_winners {Value Image : Type} {backend : Backend Value}
    (run : Run (machine backend)) (db : DatabaseId) (grows : JournalGrows run db)
    {decode : Nat → Core.Batch Value → List (Piece Image)} {contents : Catalog.File → List (Piece Image)}
    (positioned : ∀ position batch, ∀ piece ∈ decode position batch, piece.event.pos = position)
    {before after : Nat} (ordered : before ≤ after)
    (first : CatalogAt ((run.state before).database db).journal.view decode contents)
    (next : CatalogAt ((run.state after).database db).journal.view decode contents)
    (point : PointTrace.Point)
    (observed : point.seen = ((run.state before).database db).journal.view.head)
    (admitted : first.floor.admits ((run.state before).database db).journal.view.head point)
    (stillAdmitted : next.floor.admits ((run.state after).database db).journal.view.head
      { point with seen := ((run.state after).database db).journal.view.head })
    (untouched : ∀ marker,
      (compactionDenotation decode ((run.state after).database db).journal.view).erases marker →
        marker.iid = point.iid → marker.pos ≤ point.seen) :
    let reread := { point with seen := ((run.state after).database db).journal.view.head }
    let earlierView := Catalog.represented contents first.catalog first.tail
    let laterView := Catalog.represented contents next.catalog next.tail
    ∀ event, point.wins earlierView event ↔ reread.wins laterView event := by
  let oldLog := ((run.state before).database db).journal.view
  let newLog := ((run.state after).database db).journal.view
  have extended : oldLog.history <+: newLog.history := ((logPort run db grows).grows ordered).1
  obtain ⟨suffix, history⟩ := extended
  let prior := compactionDenotation decode oldLog
  let afterPrior := den (physicalPieces decode (1 + oldLog.head) suffix)
  have projection : compactionDenotation decode newLog = prior.join afterPrior := by
    unfold compactionDenotation
    rw [← history, (physicalPieces_reads decode).append, den_add]
    rfl
  have nextTrace := next.applied
  change Catalog.AppliedTrace contents next.catalog next.tail next.floor newLog.head
    (compactionDenotation decode newLog) at nextTrace
  rw [projection] at nextTrace
  have advance : point.seen ≤ newLog.head := by
    change point.seen = oldLog.head at observed
    rw [observed, Log.View.head, Log.View.head, ← history, List.length_append]
    exact Nat.le_add_right _ _
  have atPoint : point.cut ≤ oldLog.head := observed ▸ admitted.2.2.2.1
  have beforeSeen (marker : Event Image) (earlier : prior.erases marker) : marker.pos ≤ point.seen := by
    obtain ⟨_, piece, present, rfl⟩ := earlier
    have bound := (projected_pieces_have_physical_positions positioned present).2
    rw [observed]
    change piece.event.pos ≤ oldLog.history.length
    omega
  have followingPos (piece : Piece Image) (present : piece ∈ physicalPieces decode (1 + oldLog.head) suffix) :
      oldLog.head < piece.event.pos := by
    have bound := (projected_pieces_have_physical_positions positioned present).1
    omega
  have writesAfter (event : Event Image) (later : afterPrior.writes point.valid event) : point.cut < event.pos := by
    obtain ⟨_, piece, present, rfl, _⟩ := later
    exact Nat.lt_of_le_of_lt atPoint (followingPos piece present)
  have erasesAfter (event : Event Image) (later : afterPrior.erases event) : oldLog.head < event.pos := by
    obtain ⟨_, piece, present, rfl⟩ := later
    exact followingPos piece present
  apply Catalog.catalog_substitution_preserves_winners point newLog.head contents first.catalog next.catalog
    first.tail next.tail prior afterPrior first.floor next.floor oldLog.head newLog.head
    first.applied nextTrace admitted stillAdmitted advance beforeSeen writesAfter
    (fun event erased => Nat.lt_of_le_of_lt atPoint (erasesAfter event erased))
  intro marker erased iid _
  have member : (compactionDenotation decode newLog).erases marker := by
    rw [projection]
    exact Or.inr erased
  have earlier := untouched marker member iid
  rw [observed] at earlier
  exact False.elim (Nat.not_lt_of_ge earlier (erasesAfter marker erased))

private def fixturePieces (position : Nat) (batch : Core.Batch Unit) : List (Piece Unit) :=
  [⟨⟨0, position, ⟨batch.t_c, 0⟩, ⟨0, 1⟩, .put ()⟩, ⟨0, 1⟩,
    fun _ => ⟨Int.le_refl _, Int.le_refl _⟩, by simp [Repr.Op.isErase]⟩]

theorem inert_slot_keeps_compaction_commit_coordinates :
    let digest : Core.Digest := Vector.replicate 32 0
    let iid : Core.Iid := Vector.replicate 16 0
    let batch : Core.Batch Unit := ⟨7, [.put ⟨"public", "events"⟩ iid ⟨0, 1⟩ ()], none, none⟩
    let frame : Core.Framed Unit := ⟨2, ⟨digest, none⟩, ⟨.batch batch, digest⟩⟩
    (physicalPieces fixturePieces 1 [none, some frame]).map
      (fun piece => (piece.event.pos, piece.event.prec.system)) = [(2, 7)] := rfl

end RTDB.System.Execution
