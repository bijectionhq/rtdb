import RTDB.Link.Generated
import RTDB.Cell.HeldRoutes

namespace RTDB.Link.held_routes

open RTDB.Cell

theorem link_cut (offset entries limit : Int) :
    cut offset entries limit = HeldRoutes.pageEnd offset entries limit := by
  unfold cut HeldRoutes.pageEnd
  split <;> omega

#print axioms link_cut

theorem link_covers_next (start cursor listed : Nat) :
    covers_next start cursor listed ↔ HeldRoutes.coversNext start cursor listed := by
  unfold covers_next HeldRoutes.coversNext
  omega

def refusalOf : HeldRoutes.Refusal → HeldRefusal
  | .expired floor => .Expired floor
  | .ahead => .Ahead

theorem link_refusal_applies (start cursor : Nat) (refusal : HeldRoutes.Refusal) :
    refusal_applies start cursor (refusalOf refusal) ↔ HeldRoutes.refusalApplies start cursor refusal := by
  cases refusal <;> simp only [refusal_applies, refusalOf, HeldRoutes.refusalApplies] <;> omega

#print axioms link_covers_next
#print axioms link_refusal_applies

end RTDB.Link.held_routes
