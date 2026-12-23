import RTDB.Link.Generated
import RTDB.Erase.PunctureCover

/-! `keys/src/keyrings/ggm/apart.rs` `disjoint`, over which Verus area `puncture_cover` states what `apart` accepts, is Lean
`RTDB.Erase.PunctureCover.Disjoint` on the leaf ranges of two subtrees. -/

namespace RTDB.Link.puncture_cover

open RTDB.Erase.PunctureCover

/-- The leaves of a subtree, as `ggm::path::leaves` answers them. -/
def leavesOf (s : Subtree) : Leaves := ⟨s.width * s.pre, s.width * s.pre + s.width⟩

theorem link_disjoint (a b : Subtree) : disjoint (leavesOf a) (leavesOf b) ↔ Disjoint a b := by
  simp only [disjoint, leavesOf, Disjoint]

#print axioms link_disjoint

end RTDB.Link.puncture_cover
