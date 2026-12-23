import RTDB.Link.Generated
import RTDB.Read.JoinPages

/-! `index/src/spatial/leaf_range.rs` `settles_spec`, the contract of `settles` in Verus area `leaf_cover`, is
`RTDB.Read.JoinPages.settles`. -/

namespace RTDB.Link.leaf_cover

open RTDB.Read

theorem link_settles_spec (reached : Bool) (lookahead : Option Bool) :
    settles_spec reached lookahead ↔ JoinPages.settles reached lookahead = true := by
  cases lookahead <;> simp [settles_spec, JoinPages.settles]

#print axioms link_settles_spec

end RTDB.Link.leaf_cover
