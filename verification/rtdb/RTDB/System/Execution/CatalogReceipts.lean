import RTDB.Repr.Catalog
import RTDB.System.Compose.Database
import Logkeeper.Fold

set_option autoImplicit false

namespace RTDB.System.Execution

open RTDB.Repr

private theorem new_receipt_requires_applied_publication {catalog : Catalog.TableCat}
    {position origin : Nat} {record : Catalog.Record} {publication : Catalog.Publication}
    (receipt : (origin, publication) ∈ (Catalog.step catalog position record).1.applied) :
    (origin, publication) ∈ catalog.applied ∨
      (origin = position ∧ record = .publication publication ∧ Catalog.decide catalog position publication = .applied) := by
  cases record with
  | publication current =>
    change (origin, publication) ∈ (Catalog.publish catalog position current).1.applied at receipt
    rw [Catalog.publish_spec] at receipt
    split at receipt
    next accepted =>
      rcases List.mem_cons.mp receipt with same | prior
      · obtain ⟨rfl, rfl⟩ := Prod.mk.inj same
        exact .inr ⟨rfl, rfl, accepted⟩
      · exact .inl prior
    next => exact .inl receipt
  | noteErase => exact .inl receipt
  | noteFloor _ => exact .inl receipt

private theorem fold_receipt_origin {start : Catalog.TableCat} {records : List (Nat × Catalog.Record)}
    {position : Nat} {publication : Catalog.Publication}
    (receipt : (position, publication) ∈ (Catalog.foldCatalog start records).applied) :
    (position, publication) ∈ start.applied ∨
      ∃ before after, records = before ++ (position, .publication publication) :: after ∧
        Catalog.decide (Catalog.foldCatalog start before) position publication = .applied := by
  induction records generalizing start with
  | nil => exact .inl receipt
  | cons next rest ih =>
    rcases ih (start := (Catalog.step start next.1 next.2).1) receipt with current | ⟨before, after, found, accepted⟩
    · rcases new_receipt_requires_applied_publication current with prior | ⟨atPosition, operation, accepted⟩
      · exact .inl prior
      · exact .inr ⟨[], rest, congrArg (· :: rest) (Prod.ext atPosition.symm operation), atPosition ▸ accepted⟩
    · exact .inr ⟨next :: before, after, congrArg (next :: ·) found, accepted⟩

private theorem returned_receipt_is_in_catalog {catalog : Catalog.TableCat} {publication : Catalog.Publication}
    {position : Nat} (receipt : Catalog.appliedAt catalog publication = some position) :
    (position, publication) ∈ catalog.applied := by
  unfold Catalog.appliedAt at receipt
  cases result : catalog.applied.find? (fun entry => entry.2 == publication) with
  | none => simp [result] at receipt
  | some entry =>
    have located := List.mem_of_find?_eq_some result
    have atPosition : entry.1 = position := by simpa [result] using receipt
    have equal : (entry.2 == publication) = true := List.find?_some (p := fun (item : Nat × Catalog.Publication) => item.2 == publication) result
    have samePublication : entry.2 = publication := beq_iff_eq.mp equal
    have same : entry = (position, publication) := Prod.ext atPosition samePublication
    exact same ▸ located

/-- The catalog records one physical slot contributes at its position. -/
def catalogEntry {Value : Type} (decode : Core.Entry Value → List Catalog.Record)
    (position : Nat) (slot : Compose.Database.Slot Value) : List (Nat × Catalog.Record) :=
  match slot with
  | none => []
  | some frame => (decode frame.stored.entry).map (position, ·)

/-- The catalog records of the slots read from position `first`: Logkeeper's positional fold of `catalogEntry`. -/
def catalogRecords {Value : Type} (decode : Core.Entry Value → List Catalog.Record)
    (first : Nat) (slots : List (Compose.Database.Slot Value)) : List (Nat × Catalog.Record) :=
  Logkeeper.Fold.positions (catalogEntry decode) first slots

/-- `catalogRecords` is `Logkeeper.Fold.positions`; its append law is the positional fold's. -/
theorem catalogRecords_reads {Value : Type} (decode : Core.Entry Value → List Catalog.Record) :
    Logkeeper.Fold.ReadsFrom (catalogEntry decode) (catalogRecords decode) :=
  fun _ _ => rfl

/-- A receipt comes from the supplied checkpoint or a publication applied in the decoded suffix at its physical slot. -/
theorem catalog_receipt_comes_from_checkpoint_or_physical_publication {Value : Type}
    {view : Log.View (Compose.Database.Slot Value)}
    (page : Log.Page view) (checkpoint : Catalog.Checkpoint)
    (decode : Core.Entry Value → List Catalog.Record) (publicationOf : Core.Publication → Option Catalog.Publication)
    (faithful : ∀ entry publication, Catalog.Record.publication publication ∈ decode entry →
      ∃ source, entry = .publish source ∧ publicationOf source = some publication)
    {publication : Catalog.Publication} {position : Nat}
    (receipt : Catalog.appliedAt
      (Catalog.foldCatalog (Catalog.restore checkpoint) (catalogRecords decode (page.after + 1) page.records))
      publication = some position) :
    (position, publication) ∈ (Catalog.restore checkpoint).applied ∨
      ∃ frame source, page.after < position ∧ position ≤ page.through ∧
        view.history[position - 1]? = some (some frame) ∧ frame.stored.entry = .publish source ∧
        publicationOf source = some publication ∧
        ∃ before after, catalogRecords decode (page.after + 1) page.records =
          before ++ (position, .publication publication) :: after ∧
          Catalog.decide (Catalog.foldCatalog (Catalog.restore checkpoint) before) position publication = .applied := by
  rcases fold_receipt_origin (returned_receipt_is_in_catalog receipt) with fromCheckpoint | ⟨before, after, cut, applied⟩
  · exact .inl fromCheckpoint
  have member : (position, Catalog.Record.publication publication) ∈ catalogRecords decode (page.after + 1) page.records := by
    rw [cut]
    exact List.mem_append_right _ List.mem_cons_self
  obtain ⟨⟨slot, assigned⟩, indexed, included⟩ := List.mem_flatMap.mp member
  obtain ⟨start, stored⟩ := List.mem_zipIdx_iff_le_and_getElem?_sub.mp indexed
  cases slot with
  | none =>
    change (position, Catalog.Record.publication publication) ∈ [] at included
    simp at included
  | some frame =>
    change _ ∈ List.map (assigned, ·) (decode frame.stored.entry) at included
    obtain ⟨record, offered, equal⟩ := List.mem_map.mp included
    obtain ⟨samePosition, rfl⟩ := Prod.mk.inj equal
    subst assigned
    obtain ⟨source, entry, lowered⟩ := faithful frame.stored.entry publication offered
    have offset := (List.getElem?_eq_some_iff.mp stored).1
    have enough : position - (page.after + 1) < page.through - page.after := by
      simpa only [Log.page_length] using offset
    have actual : view.history[position - 1]? = some (some frame) := by
      unfold Log.Page.records at stored
      rw [List.getElem?_take, ite_eq_left enough, List.getElem?_drop] at stored
      rw [show page.after + (position - (page.after + 1)) = position - 1 by omega] at stored
      exact stored
    exact .inr ⟨frame, source, start, by omega, actual, entry, lowered, before, after, cut, applied⟩


private theorem projected_record_position {Value : Type} {decode : Core.Entry Value → List Catalog.Record}
    {first : Nat} {slots : List (Compose.Database.Slot Value)} {record : Nat × Catalog.Record}
    (present : record ∈ catalogRecords decode first slots) : first ≤ record.1 ∧ record.1 < first + slots.length := by
  obtain ⟨⟨slot, assigned⟩, indexed, included⟩ := List.mem_flatMap.mp present
  obtain ⟨starts, stored⟩ := List.mem_zipIdx_iff_le_and_getElem?_sub.mp indexed
  cases slot with
  | none => exact False.elim (List.not_mem_nil included)
  | some frame =>
    obtain ⟨effect, _, rfl⟩ := List.mem_map.mp included
    have bound := (List.getElem?_eq_some_iff.mp stored).1
    exact ⟨starts, by dsimp at *; omega⟩

private theorem unique_middle {Item : Type} {middle : Item} {left right before after : List Item}
    (earliest : middle ∉ left) (latest : middle ∉ right)
    (same : left ++ middle :: right = before ++ middle :: after) : left = before := by
  induction left generalizing before with
  | nil =>
    cases before with
    | nil => rfl
    | cons other before =>
      have tail := (List.cons.inj same).2
      exact False.elim (latest (tail ▸ List.mem_append_right _ List.mem_cons_self))
  | cons other left ih =>
    cases before with
    | nil =>
      have head := (List.cons.inj same).1
      exact False.elim (earliest (head ▸ List.mem_cons_self))
    | cons another before =>
      obtain ⟨rfl, tail⟩ := List.cons.inj same
      exact congrArg (other :: ·) (ih (fun found => earliest (List.mem_cons_of_mem _ found)) tail)

/-- A receipt from an atomic suffix publication is checked against the exact earlier replay slots. -/
theorem catalog_receipt_uses_its_physical_predecessor {Value : Type}
    {view : Log.View (Compose.Database.Slot Value)} (page : Log.Page view) (checkpoint : Catalog.Checkpoint)
    (decode : Core.Entry Value → List Catalog.Record) (publicationOf : Core.Publication → Option Catalog.Publication)
    (faithful : ∀ entry publication, Catalog.Record.publication publication ∈ decode entry →
      ∃ source, entry = .publish source ∧ publicationOf source = some publication)
    (atomic : ∀ source publication, publicationOf source = some publication →
      decode (.publish source) = [.publication publication])
    {publication : Catalog.Publication} {position : Nat}
    (receipt : Catalog.appliedAt
      (Catalog.foldCatalog (Catalog.restore checkpoint) (catalogRecords decode (page.after + 1) page.records))
      publication = some position) :
    (position, publication) ∈ (Catalog.restore checkpoint).applied ∨
      ∃ frame source, page.after < position ∧ position ≤ page.through ∧
        view.history[position - 1]? = some (some frame) ∧ frame.stored.entry = .publish source ∧
        publicationOf source = some publication ∧
        Catalog.decide (Catalog.foldCatalog (Catalog.restore checkpoint)
          (catalogRecords decode (page.after + 1) (page.records.take (position - (page.after + 1)))))
          position publication = .applied := by
  rcases catalog_receipt_comes_from_checkpoint_or_physical_publication page checkpoint decode publicationOf
    faithful receipt with inCheckpoint | ⟨frame, source, afterAnchor, through, slot, entry, lowered, before, after, cut, applied⟩
  · exact .inl inCheckpoint
  refine .inr ⟨frame, source, afterAnchor, through, slot, entry, lowered, ?_⟩
  let offset := position - (page.after + 1)
  let earlier := page.records.take offset
  let later := page.records.drop (offset + 1)
  have within : offset < page.records.length := by rw [Log.page_length]; dsimp [offset]; omega
  have actual : page.records[offset]? = some (some frame) := by
    unfold Log.Page.records
    rw [List.getElem?_take, ite_eq_left (Log.page_length page ▸ within), List.getElem?_drop]
    rw [show page.after + offset = position - 1 by dsimp [offset]; omega]
    exact slot
  have actualValue : page.records[offset] = some frame := (List.getElem?_eq_some_iff.mp actual).2
  have physicalSplit : page.records = earlier ++ some frame :: later := by
    dsimp [earlier, later]
    rw [← actualValue, ← List.drop_eq_getElem_cons within, List.take_append_drop]
  have earlierLength : earlier.length = offset := by simp [earlier, Nat.min_eq_left (Nat.le_of_lt within)]
  have middlePos : page.after + 1 + earlier.length = position := by rw [earlierLength]; dsimp [offset]; omega
  have decodedSplit : catalogRecords decode (page.after + 1) page.records =
      catalogRecords decode (page.after + 1) earlier ++ (position, .publication publication) ::
        catalogRecords decode (position + 1) later := by
    conv => lhs; rw [physicalSplit, (catalogRecords_reads decode).append, middlePos]
    simp [catalogRecords, Logkeeper.Fold.positions, catalogEntry, List.zipIdx_cons, entry,
      atomic source publication lowered]
  have samePrefix := unique_middle
    (fun present => Nat.not_lt_of_ge (Nat.le_of_eq middlePos) (projected_record_position present).2)
    (fun present => Nat.not_succ_le_self position (projected_record_position present).1)
    (decodedSplit.symm.trans cut)
  rw [← samePrefix] at applied
  exact applied

private def fixturePublication : Catalog.Publication :=
  ⟨0, [], some ⟨0, 1⟩, [], none, none⟩

private def fixtureDecode : Core.Entry Unit → List Catalog.Record
  | .publish _ => [.publication fixturePublication]
  | _ => []

theorem receipt_keeps_publication_slot_through_retirement :
    let digest : Core.Digest := Vector.replicate 32 0
    let table : Core.TableRef := ⟨"public", "people"⟩
    let source : Core.Publication := ⟨table, 0, [], some (0, 1), [], none, none⟩
    let apply : Core.Framed Unit := ⟨3, ⟨digest, none⟩, ⟨.publish source, digest⟩⟩
    let view : Log.View (Compose.Database.Slot Unit) := ⟨[none, none, some apply], 1, by decide⟩
    let page : Log.Page view := ⟨1, 3, by decide, by decide, by decide⟩
    let published := Catalog.foldCatalog {} (catalogRecords fixtureDecode (page.after + 1) page.records)
    let catalog := Catalog.restore (Catalog.checkpoint (Catalog.retire published 4))
    Catalog.appliedAt catalog fixturePublication = some 3 ∧ catalog.retired = some 4 ∧
      Catalog.decide (Catalog.foldCatalog {} (catalogRecords fixtureDecode (page.after + 1) (page.records.take 1)))
        3 fixturePublication = .applied := by
  exact ⟨rfl, rfl, rfl⟩

end RTDB.System.Execution
