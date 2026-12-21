import RTDB.Repr.Catalog.RangeRefinement
import RTDB.System.Compose.Deployment
import RTDB.System.Execution.ErasureRead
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
  obtain ⟨position, slot, within, stored, included⟩ := (physicalPieces_reads decode).mem.mp present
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

/-- The suffix starts after the physical head, including any inert slots.
Strict time order is needed only for batches, and comes from the extended history. -/
theorem physical_suffix_precedes {Value Image : Type}
    {prior later : Log.View (Database.Slot Value)}
    {decode : Nat → Core.Batch Value → List (Piece Image)}
    (suffix : List (Database.Slot Value)) (extended : prior.history ++ suffix = later.history)
    (valid : Core.WF (later.history.filterMap Core.frameEntry))
    (coordinates : ∀ position batch, ∀ piece ∈ decode position batch,
      piece.event.pos = position ∧ piece.event.prec.system = batch.t_c)
    (floor : PointTrace.Floor) (bounded : floor.position ≤ prior.head)
    (timed : floor.system ≤ recordedTimeThrough later floor.position) :
    floor.precedes (physicalPieces decode (1 + prior.head) suffix) := by
  intro piece member
  obtain ⟨frame, batch, afterHead, stored, entry, recorded⟩ :=
    compaction_event_uses_recorded_commit coordinates member
  have beyond : floor.position < piece.event.pos := by omega
  have located : later.history[piece.event.pos - 1]? = some (some frame) := by
    rw [← extended, List.getElem?_append_right
      (show prior.history.length ≤ piece.event.pos - 1 by
        change prior.head ≤ piece.event.pos - 1
        omega)]
    change suffix[piece.event.pos - 1 - prior.head]? = _
    rw [show piece.event.pos - 1 - prior.head = piece.event.pos - (1 + prior.head) by omega]
    exact stored
  have aligned := batch_time_matches_physical_cut later floor.position valid
    (show 0 < piece.event.pos by omega) located entry
  refine ⟨beyond, ?_⟩
  rw [recorded]
  exact Int.lt_of_le_of_lt timed (Int.lt_of_not_ge fun early => Nat.not_lt_of_ge (aligned.mp early) beyond)

/-- Start from an unflushed journal without assuming a catalog correspondence. -/
def CatalogAt.unflushed {Value Image : Type} (view : Log.View (Database.Slot Value))
    (decode : Nat → Core.Batch Value → List (Piece Image))
    (contents : Catalog.File → List (Piece Image)) (floor : PointTrace.Floor) :
    CatalogAt view decode contents where
  catalog := {}
  tail := physicalPieces decode 1 view.history
  floor := floor
  applied := Catalog.AppliedTrace.start {} _ floor view.head

/-- The selected files and absorbed tail are determined by the actual publication.
An ordinary merge keeps markers, including those from outside the planning cut. -/
def CatalogAt.merge {Value Image : Type} {view : Log.View (Database.Slot Value)}
    {decode : Nat → Core.Batch Value → List (Piece Image)}
    {contents : Catalog.File → List (Piece Image)} (first : CatalogAt view decode contents)
    (publication : Catalog.Publication) (position : Nat) (next : Catalog.TableCat)
    (planned : publication.base ≤ view.head)
    (applied : Catalog.publish first.catalog position publication = (next, .applied))
    (kept : Catalog.CoversPieces (publication.outputs.flatMap contents)
      (PointTrace.clipStream first.floor [] (Catalog.inputs contents first.catalog publication first.tail)))
    (origin : Catalog.CoversPieces (Catalog.inputs contents first.catalog publication first.tail)
      (publication.outputs.flatMap contents)) : CatalogAt view decode contents where
  catalog := next
  tail := first.tail.filter (fun piece => !Catalog.absorbedBy publication.tail piece)
  floor := first.floor
  applied := Catalog.AppliedTrace.publication first.applied publication position [] planned (by simp)
    applied (by simpa [maskBeforeAll] using kept) origin

/-- Appending the actual retry prefix gives the same winners as folding from genesis.
A newly observed erase may change both answers. -/
theorem CatalogAt.retry_after_suffix {Value Image : Type}
    {prior later : Log.View (Database.Slot Value)}
    {decode : Nat → Core.Batch Value → List (Piece Image)}
    {contents : Catalog.File → List (Piece Image)}
    (first : CatalogAt prior decode contents)
    (suffix : List (Database.Slot Value)) (extended : prior.history ++ suffix = later.history)
    (valid : Core.WF (later.history.filterMap Core.frameEntry))
    (coordinates : ∀ position batch, ∀ piece ∈ decode position batch,
      piece.event.pos = position ∧ piece.event.prec.system = batch.t_c)
    (bounded : first.floor.position ≤ prior.head)
    (timed : first.floor.system ≤ recordedTimeThrough later first.floor.position) :
    PointTrace.SameAfterFloor first.floor later.head
      ((Catalog.represented contents first.catalog first.tail).join
        (den (physicalPieces decode (1 + prior.head) suffix)))
      (compactionDenotation decode later) := by
  have future := physical_suffix_precedes (prior := prior) (later := later) suffix extended valid
    coordinates first.floor bounded timed
  have same := (Catalog.applied_trace_preserves_admitted_points first.applied).append _ future
  have grows : prior.head ≤ later.head := by
    rw [Log.View.head, Log.View.head, ← extended, List.length_append]
    exact Nat.le_add_right _ _
  have split : compactionDenotation decode later =
      (compactionDenotation decode prior).join (den (physicalPieces decode (1 + prior.head) suffix)) := by
    unfold compactionDenotation
    rw [← extended, (physicalPieces_reads decode).append, den_add]
    rfl
  rw [split]
  exact same.advance (Nat.le_refl _) (Int.le_refl _) grows

/-- A retained row (including its original coordinate and image) is observable exactly
when the physical history produces it. A winning delete contributes no put. -/
theorem CatalogAt.retry_row_iff {Value Image : Type}
    {prior later : Log.View (Database.Slot Value)}
    {decode : Nat → Core.Batch Value → List (Piece Image)}
    {contents : Catalog.File → List (Piece Image)}
    (first : CatalogAt prior decode contents)
    (suffix : List (Database.Slot Value)) (extended : prior.history ++ suffix = later.history)
    (valid : Core.WF (later.history.filterMap Core.frameEntry))
    (coordinates : ∀ position batch, ∀ piece ∈ decode position batch,
      piece.event.pos = position ∧ piece.event.prec.system = batch.t_c)
    (bounded : first.floor.position ≤ prior.head)
    (timed : first.floor.system ≤ recordedTimeThrough later first.floor.position)
    (proper : ∀ position batch, ∀ piece ∈ decode position batch, piece.span.lower ≤ piece.span.upper)
    (cut : Nat) (cap : Int) (probe : Range.Probe Image)
    (admitted : first.floor.admits later.head ⟨cut, later.head, probe.iid, cap, probe.system, probe.valid⟩)
    (addressable : probe.system < Core.tMax) :
    probe.winningPut ((Catalog.represented contents first.catalog first.tail).join
      (den (physicalPieces decode (1 + prior.head) suffix))) cut later.head cap ↔
    probe.observed (Core.Temporal.admittedRows
      ((physicalPieces decode 1 later.history).map Refinement.referenceEvent)
      ⟨recordedTimeThrough later cut, recordedTimeThrough later later.head, cap⟩) := by
  have aligned : Refinement.Aligned (physicalPieces decode 1 later.history) (recordedTimeThrough later) := by
    intro piece member position
    obtain ⟨frame, batch, positive, stored, entry, recorded⟩ :=
      compaction_event_uses_recorded_commit coordinates member
    rw [recorded]
    exact batch_time_matches_physical_cut later position valid positive stored entry
  have spans : ∀ piece ∈ physicalPieces decode 1 later.history, piece.span.lower ≤ piece.span.upper := by
    intro piece member
    obtain ⟨position, _, batch, _, _, _, included⟩ := physical_piece_source member
    exact proper position batch piece included
  have same := (first.retry_after_suffix suffix extended valid coordinates bounded timed).observe admitted
  rw [Range.range_row_coverage_factors _ _ _ _ admitted.2.2.2.1 _ probe aligned spans addressable]
  constructor
  · rintro ⟨event, coord, put, wins⟩
    exact ⟨event, coord, put, (same event).mp wins⟩
  · rintro ⟨event, coord, put, wins⟩
    exact ⟨event, coord, put, (same event).mpr wins⟩

/-- The fork may keep its own backing while a pending read still needs an older
cut on the parent. Advancing either coordinate independently can expire that read. -/
theorem fork_and_pending_reader_require_distinct_cuts :
    let fork : PointTrace.Point := ⟨2, 4, 7, 21, 20, 0⟩
    let pending : PointTrace.Point := ⟨1, 4, 7, 41, 15, 0⟩
    let held : PointTrace.Floor := ⟨1, 10⟩
    let raised : PointTrace.Floor := ⟨2, 20⟩
    held.admits 4 fork ∧ held.admits 4 pending ∧ raised.admits 4 fork ∧
      ¬ raised.admits 4 pending ∧ ¬ held.admits 5 pending ∧
      ¬ ({ held with system := 20 }).admits 4 pending ∧
      ¬ ({ held with position := 2 }).admits 4 pending := by
  simp [PointTrace.Floor.admits] <;> omega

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
