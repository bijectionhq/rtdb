import RTDB.Link.Generated
import RTDB.Read.EpochFold

/-! What an entry of a committed record advances. `value/src/epochs/advance_step.rs` `advances_catalog`, `advances_erasure`,
`advances_domain` and `raise` are the contracts of the functions that `StructuralMask::record_row` and
`StructuralEpochs::advance` call (Verus area `epoch_step`), and here they are the rules under which
`RTDB.Read.EpochSlice.whole_unchanged` and `slice_unchanged` are proved.

`tx/src/record_effect/kind.rs` `change_of`, `unnamed`, `stages`, `ledger_of` and `entry_of` are the contracts of
`EffectKind::row_change`, `ends_unnamed_rows`, `stages_row`, `ledger_part` and `epoch_entry` (Verus area `effect_kind`), and here the rules of `RTDB.Read.EpochFold`. -/

namespace RTDB.Link.epoch_step

def entryOf : RTDB.Read.EpochSlice.Entry → Entry
  | .defines => .Defines
  | .places => .Places
  | .row => .Row
  | .unnamed => .Unnamed
  | .erases => .Erases
  | .closes => .Closes
  | .keeps => .Keeps

theorem link_advances_catalog (entry : RTDB.Read.EpochSlice.Entry) :
    advances_catalog (entryOf entry) ↔ RTDB.Read.EpochSlice.advancesCatalog entry = true := by
  cases entry <;> simp [advances_catalog, entryOf, RTDB.Read.EpochSlice.advancesCatalog]

theorem link_advances_erasure (entry : RTDB.Read.EpochSlice.Entry) (gates : Bool) :
    advances_erasure (entryOf entry) gates ↔ RTDB.Read.EpochSlice.advancesErasure gates entry = true := by
  cases entry <;> simp [advances_erasure, entryOf, RTDB.Read.EpochSlice.advancesErasure]

theorem link_advances_domain (entry : RTDB.Read.EpochSlice.Entry) (partitioned keyed valued : Bool) :
    advances_domain (entryOf entry) partitioned keyed valued ↔
      RTDB.Read.EpochSlice.advancesDomain partitioned keyed valued entry = true := by
  cases entry <;> cases partitioned <;> cases keyed <;> cases valued <;>
    simp [advances_domain, entryOf, RTDB.Read.EpochSlice.advancesDomain]

theorem link_raise (epoch : Nat) (moved : Bool) : raise epoch moved = RTDB.Read.EpochSlice.raise epoch moved := by
  cases moved <;> simp [raise, RTDB.Read.EpochSlice.raise, RTDB.Read.EpochSlice.limit]

def kindOf : RTDB.Read.EpochFold.Kind → EffectKind
  | .put => .Put
  | .delete => .Delete
  | .deletePlaced => .DeletePlaced
  | .erase => .Erase
  | .eraseIid => .EraseIid
  | .eraseVersions => .EraseVersions
  | .familyErase => .FamilyErase
  | .rowsOwed => .RowsOwed
  | .countGroup => .CountGroup
  | .censusIndex => .CensusIndex
  | .foldExpired => .FoldExpired
  | .place => .Place
  | .heldCopies => .HeldCopies
  | .bindingPremise => .BindingPremise
  | .lineageAttach => .LineageAttach

/-- Every effect of the record is one that the theorem speaks of. -/
theorem every_kind_is_named (kind : EffectKind) : ∃ k, kindOf k = kind := by
  cases kind with
  | Put => exact ⟨.put, rfl⟩
  | Delete => exact ⟨.delete, rfl⟩
  | DeletePlaced => exact ⟨.deletePlaced, rfl⟩
  | Erase => exact ⟨.erase, rfl⟩
  | EraseIid => exact ⟨.eraseIid, rfl⟩
  | EraseVersions => exact ⟨.eraseVersions, rfl⟩
  | FamilyErase => exact ⟨.familyErase, rfl⟩
  | RowsOwed => exact ⟨.rowsOwed, rfl⟩
  | CountGroup => exact ⟨.countGroup, rfl⟩
  | CensusIndex => exact ⟨.censusIndex, rfl⟩
  | FoldExpired => exact ⟨.foldExpired, rfl⟩
  | Place => exact ⟨.place, rfl⟩
  | HeldCopies => exact ⟨.heldCopies, rfl⟩
  | BindingPremise => exact ⟨.bindingPremise, rfl⟩
  | LineageAttach => exact ⟨.lineageAttach, rfl⟩

def rowChangeOf : RTDB.Read.EpochFold.RowChange → RowChange
  | .slice => .Slice
  | .row => .Row
  | .versions => .Versions

theorem link_change_of (kind : RTDB.Read.EpochFold.Kind) :
    change_of (kindOf kind) = (RTDB.Read.EpochFold.changeOf kind).map rowChangeOf := by
  cases kind <;>
    (dsimp only [change_of, kindOf, RTDB.Read.EpochFold.changeOf, Option.map, rowChangeOf];
     simp only [or_true, or_false, ite_true, ite_false])

theorem link_unnamed (kind : RTDB.Read.EpochFold.Kind) :
    unnamed (kindOf kind) ↔ RTDB.Read.EpochFold.unnamed kind = true := by
  cases kind <;> simp [unnamed, kindOf, RTDB.Read.EpochFold.unnamed]

theorem link_stages (kind : RTDB.Read.EpochFold.Kind) :
    stages (kindOf kind) ↔ RTDB.Read.EpochFold.stagesRow kind = true := by
  cases kind <;> simp [stages, kindOf, RTDB.Read.EpochFold.stagesRow]

def ledgerPartOf : RTDB.Read.EpochFold.LedgerPart → LedgerPart
  | .keeps => .Keeps
  | .closes => .Closes
  | .versions => .Versions
  | .places => .Places

theorem link_ledger_of (kind : RTDB.Read.EpochFold.Kind) (marks : Bool) :
    ledger_of (kindOf kind) marks = ledgerPartOf (RTDB.Read.EpochFold.ledgerPart marks kind) := by
  cases kind <;> cases marks <;> simp [ledger_of, kindOf, ledgerPartOf, RTDB.Read.EpochFold.ledgerPart]

theorem link_entry_of (kind : RTDB.Read.EpochFold.Kind) (marks keyed : Bool) :
    entry_of (kindOf kind) marks keyed = entryOf (RTDB.Read.EpochFold.entryOf marks keyed kind) := by
  cases kind <;> cases marks <;> cases keyed <;> simp [entry_of, kindOf, entryOf, RTDB.Read.EpochFold.entryOf]

#print axioms link_advances_catalog
#print axioms link_advances_erasure
#print axioms link_advances_domain
#print axioms link_raise
#print axioms link_change_of
#print axioms link_unnamed
#print axioms link_stages
#print axioms link_ledger_of
#print axioms link_entry_of

end RTDB.Link.epoch_step
