import RTDB.Link.Generated
import RTDB.Writer.PlacedDelete

/-! `value/src/id/placing.rs` `placing` and `keying`, the contracts of `locality` and `keyed` in Verus area `row_placing`,
are Lean `RTDB.Writer.PlacedKeys.rowIid` and `keyPlaced`. `addressing`, the contract of `addressed`, is the choice that
`PlacedDelete.keyPlacedDelete` makes before it notes the row. The two derivations of an iid stay parameters. -/

namespace RTDB.Link.row_placing

open RTDB.Writer.PlacedKeys
open RTDB.Writer.PlacedDelete (PlacedRow noteKeyed keyPlacedDelete)

variable {Id Place Iid : Type}

def byOf : Placement Id Place → PlacedBy
  | .home => .Home
  | .byId _ => .Id
  | .byColumn _ _ => .Column

/-- The value that a write's cells hold in the column that places the table. -/
def heldOf : Placement Id Place → Option (Cells Id) → Option Id
  | .home, _ => none
  | .byId _, _ => none
  | .byColumn column _, cells => cells.bind fun written => written.locality column

def placeOf : Placement Id Place → Id → Option Place
  | .home, _ => none
  | .byId place, value => some (place value)
  | .byColumn _ place, value => some (place value)

/-- The iid that `row_iid` takes from the value that places the row. -/
def iidAt (iids : Iids Id Place Iid) (placement : Placement Id Place) (id : Id) : Locality Id → Option Iid
  | .Home => some (iids.home id)
  | .At value => (placeOf placement value).map fun place => iids.placed place id
  | .Missing => none

theorem link_placing [Nonempty Id] (iids : Iids Id Place Iid) (placement : Placement Id Place) (id : Id)
    (cells : Option (Cells Id)) :
    iidAt iids placement id (placing (byOf placement) id (heldOf placement cells)) = rowIid iids placement id cells := by
  cases placement with
  | home => rfl
  | byId place => rfl
  | byColumn column place =>
    cases found : cells.bind (fun written => written.locality column) <;>
      simp [placing, byOf, heldOf, iidAt, placeOf, rowIid, found]

theorem link_keying (iids : Iids Id Place Iid) (placement : Placement Id Place) (id : Id)
    (cells : Option (Cells Id)) :
    (match keying (byOf placement) cells.isSome with
      | .Nothing => some none
      | .Refused => none
      | .Row => (rowIid iids placement id cells).map some) = keyPlaced iids placement id cells := by
  cases placement with
  | home => rfl
  | byId place => rfl
  | byColumn column place => cases cells <;> simp [keying, byOf, keyPlaced]

/-- The iid at the locality value that a delete names. -/
def namedAt (iids : Iids Id Place Iid) (placement : Placement Id Place) (id : Id) (locality : Option Id) : Option Iid :=
  locality.bind fun value => (placeOf placement value).map fun place => iids.placed place id

theorem link_addressing [Nonempty Iid] [DecidableEq Iid] (iids : Iids Id Place Iid) (placement : Placement Id Place)
    (id : Id) (locality : Option Id) (row : Option (PlacedRow Iid)) :
    (match addressing (byOf placement) (namedAt iids placement id locality) (row.map (·.iid)) with
      | .ById => (match keyPlaced iids placement id none with
        | none => none
        | some none => some (none, row)
        | some (some iid) => (noteKeyed row iid .other).map fun keyed => (none, some keyed))
      | .At iid => (noteKeyed row iid .delete).map fun keyed => (some iid, some keyed)
      | .Refused => none) = keyPlacedDelete iids placement id locality row := by
  cases placement with
  | home => rfl
  | byId place => rfl
  | byColumn column place =>
    cases locality <;> cases row <;> simp [addressing, byOf, namedAt, placeOf, keyPlacedDelete]

#print axioms link_placing
#print axioms link_keying
#print axioms link_addressing

end RTDB.Link.row_placing
