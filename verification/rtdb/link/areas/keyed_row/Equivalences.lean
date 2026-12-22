import RTDB.Link.Generated
import RTDB.Writer.PlacedDelete

/-! `tx/src/transact/keyed_row.rs` `noted`, the contract of `note` in Verus area `keyed_row`, is Lean
`RTDB.Writer.PlacedDelete.noteKeyed`. -/

namespace RTDB.Link.keyed_row

open RTDB.Writer

variable {Iid : Type} [Nonempty Iid] [DecidableEq Iid]

def writeOf : PlacedDelete.PlacedWrite → PlacedWrite
  | .put => .Put
  | .delete => .Delete
  | .other => .Other

def rowOf (row : PlacedDelete.PlacedRow Iid) : PlacedRow Iid := ⟨row.iid, row.deleted, row.vacated⟩

theorem link_noted (row : Option (PlacedDelete.PlacedRow Iid)) (iid : Iid) (write : PlacedDelete.PlacedWrite) :
    noted (row.map rowOf) iid (writeOf write) = (PlacedDelete.noteKeyed row iid write).map rowOf := by
  cases row with
  | none => cases write <;> simp [noted, PlacedDelete.noteKeyed, writeOf, rowOf]
  | some held =>
    obtain ⟨at_, deleted, vacated⟩ := held
    by_cases same : at_ = iid
    · subst same
      cases write <;> simp [noted, PlacedDelete.noteKeyed, writeOf, rowOf]
    · cases write <;> cases deleted <;> cases vacated <;>
        simp [noted, PlacedDelete.noteKeyed, writeOf, rowOf, same]

#print axioms link_noted

end RTDB.Link.keyed_row
