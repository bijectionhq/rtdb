import RTDB.Link.Generated
import RTDB.Writer.RetainedRelease

/-! `tx/src/replay/rows_below.rs` `removed`, the contract of `rows_below` in Verus area `retained_rows`, is Lean
`RTDB.Writer.RetainedRelease.Prefix.removed`. -/

namespace RTDB.Link.retained_rows

open RTDB.Writer.RetainedRelease

theorem link_removed (p : Prefix) (base : Nat) :
    removed p.floor base p.rows.length = (p.removed base : Int) := by
  unfold removed Prefix.removed
  split
  · omega
  · split <;> omega

#print axioms link_removed

end RTDB.Link.retained_rows
