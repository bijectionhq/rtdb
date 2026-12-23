import RTDB.Link.Generated
import RTDB.Reclaim.UnreadDisposal

/-! Which segment holds an uncovered position. `log/src/unread/descent.rs` `holds`, under which `descend` answers a segment,
is Lean `UnreadDisposal.Chain.Segment.holds`. -/

namespace RTDB.Link.unread_descent

open RTDB.Reclaim.UnreadDisposal

theorem link_holds (segment : Chain.Segment) (position : Nat) :
    holds segment.first segment.last position ↔ segment.holds position := by
  simp only [holds, Chain.Segment.holds]

#print axioms link_holds

end RTDB.Link.unread_descent
