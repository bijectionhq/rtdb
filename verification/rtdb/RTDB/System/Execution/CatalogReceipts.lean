import RTDB.Repr.Catalog
import RTDB.System.Compose.Database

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
  | retireTable =>
    change (origin, publication) ∈ (Catalog.retire catalog position).applied at receipt
    unfold Catalog.retire at receipt
    split at receipt <;> exact .inl receipt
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

def catalogRecords {Value : Type} (decode : Core.Entry Value → List Catalog.Record)
    (first : Nat) (slots : List (Compose.Database.Slot Value)) : List (Nat × Catalog.Record) :=
  (slots.zipIdx first).flatMap fun (slot, position) =>
    match slot with
    | none => []
    | some frame => (decode frame.stored.entry).map (position, ·)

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

private def fixturePublication : Catalog.Publication :=
  ⟨0, [], some ⟨0, 1⟩, [], none, none⟩

private def fixtureDecode : Core.Entry Unit → List Catalog.Record
  | .publish _ => [.publication fixturePublication]
  | .batch batch => batch.ops.filterMap fun
    | .dropTable _ => some .retireTable
    | _ => none
  | _ => []

theorem receipt_keeps_publication_slot_through_retirement :
    let digest : Core.Digest := Vector.replicate 32 0
    let table : Core.TableRef := ⟨"public", "people"⟩
    let source : Core.Publication := ⟨table, 0, [], some (0, 1), [], none, none⟩
    let apply : Core.Framed Unit := ⟨3, ⟨digest, none⟩, ⟨.publish source, digest⟩⟩
    let retire : Core.Framed Unit := ⟨4, ⟨digest, none⟩, ⟨.batch ⟨9, [.dropTable table], none, none⟩, digest⟩⟩
    let view : Log.View (Compose.Database.Slot Unit) := ⟨[none, none, some apply, some retire], 1, by decide⟩
    let page : Log.Page view := ⟨1, 4, by decide, by decide, by decide⟩
    let catalog := Catalog.foldCatalog {} (catalogRecords fixtureDecode (page.after + 1) page.records)
    Catalog.appliedAt catalog fixturePublication = some 3 ∧ catalog.retired = some 4 := by
  exact ⟨rfl, rfl⟩

end RTDB.System.Execution
