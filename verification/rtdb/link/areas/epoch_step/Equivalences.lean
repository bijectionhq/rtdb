import RTDB.Link.Generated
import RTDB.Read.EpochFold

/-! What an entry of a committed record advances. `domain/src/table_versions/advance_step.rs` `advances_catalog`, `advances_erasure`,
`advances_table` and `raise` are the contracts of the functions that `VersionMask::record` and
`TableVersions::advance` call (Verus area `epoch_step`), and here they are the rules under which
`RTDB.Read.EpochSlice.whole_unchanged` is stated.

`tx/src/record_effect/kind.rs` `change_of`, `unnamed`, `stages`, `ledger_of`, `entry_of`, `erasing` and `passes_a_suspension` are the contracts of
`EffectKind::row_change`, `ends_unnamed_rows`, `stages_row`, `ledger_part`, `version_entry`, `erases` and the negation of `commits_beyond_erasure` (Verus area `effect_kind`), and here the rules of `RTDB.Read.EpochFold`. -/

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

theorem link_advances_table (entry : RTDB.Read.EpochSlice.Entry) :
    advances_table (entryOf entry) ↔ RTDB.Read.EpochSlice.advancesTable entry = true := by
  cases entry <;> simp [advances_table, entryOf, RTDB.Read.EpochSlice.advancesTable]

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

theorem link_erasing (kind : RTDB.Read.EpochFold.Kind) :
    erasing (kindOf kind) ↔ RTDB.Read.EpochFold.erasing kind = true := by
  cases kind <;> simp [erasing, unnamed, kindOf, RTDB.Read.EpochFold.erasing]

theorem link_passes_a_suspension (kind : RTDB.Read.EpochFold.Kind) :
    passes_a_suspension (kindOf kind) ↔ RTDB.Read.EpochFold.passesSuspension kind = true := by
  cases kind <;> simp [passes_a_suspension, erasing, unnamed, kindOf, RTDB.Read.EpochFold.passesSuspension]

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
#print axioms link_advances_table
#print axioms link_raise
#print axioms link_change_of
#print axioms link_unnamed
#print axioms link_erasing
#print axioms link_passes_a_suspension
#print axioms RTDB.Read.EpochFold.suspension_admits_only_erasure_and_its_counts
#print axioms link_stages
#print axioms link_ledger_of
#print axioms link_entry_of

end RTDB.Link.epoch_step
