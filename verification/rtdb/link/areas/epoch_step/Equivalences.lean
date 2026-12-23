import RTDB.Link.Generated
import RTDB.Read.EpochSlice

/-! What an entry of a committed record advances. `value/src/epochs/advance_step.rs` `advances_catalog`, `advances_erasure`,
`advances_domain` and `raise` are the contracts of the functions that `StructuralMask::record_row` and
`StructuralEpochs::advance` call (Verus area `epoch_step`), and here they are the rules under which
`RTDB.Read.EpochSlice.whole_unchanged` and `slice_unchanged` are proved. -/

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

#print axioms link_advances_catalog
#print axioms link_advances_erasure
#print axioms link_advances_domain
#print axioms link_raise

end RTDB.Link.epoch_step
