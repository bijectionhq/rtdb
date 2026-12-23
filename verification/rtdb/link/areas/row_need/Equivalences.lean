import RTDB.Link.Generated
import RTDB.Query.Semantics

namespace RTDB.Link.row_need

/-- `row_need::beneath_selection` is `Needed.beneathSelection`. -/
theorem link_beneath_selection (needed : RTDB.Query.Semantics.Needed) :
    RTDB.Link.row_need.beneath_selection needed = RTDB.Query.Semantics.Needed.beneathSelection needed := by
  cases needed <;> rfl

/-- `row_need::drops_order` is `Needed.dropsOrder`. -/
theorem link_drops_order (needed : RTDB.Query.Semantics.Needed) :
    RTDB.Link.row_need.drops_order needed = RTDB.Query.Semantics.Needed.dropsOrder needed := by
  cases needed <;> simp [RTDB.Link.row_need.drops_order, RTDB.Query.Semantics.Needed.dropsOrder]

/-- `row_need::drops_limit` is `Needed.dropsLimit`. -/
theorem link_drops_limit (needed : RTDB.Query.Semantics.Needed) (skips takes : Bool) :
    RTDB.Link.row_need.drops_limit needed skips takes = RTDB.Query.Semantics.Needed.dropsLimit needed skips takes := by
  cases needed <;> cases skips <;> cases takes <;>
    simp [RTDB.Link.row_need.drops_limit, RTDB.Query.Semantics.Needed.dropsLimit]

/-- `row_need::bounds_fuse` is `boundsFuse`. -/
theorem link_bounds_fuse (outer inner counted : Bool) :
    RTDB.Link.row_need.bounds_fuse outer inner counted = RTDB.Query.Semantics.boundsFuse outer inner counted := by
  cases outer <;> cases inner <;> cases counted <;>
    simp [RTDB.Link.row_need.bounds_fuse, RTDB.Query.Semantics.boundsFuse]

#print axioms link_beneath_selection
#print axioms link_drops_order
#print axioms link_drops_limit
#print axioms link_bounds_fuse

end RTDB.Link.row_need
