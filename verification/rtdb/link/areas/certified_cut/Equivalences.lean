import RTDB.Link.Generated
import RTDB.System.RegionReturn

namespace RTDB.Link.certified_cut

open RTDB.System.RegionReturn

theorem link_one_opening {α : Type} (held : List α) :
    one_opening (!held.isEmpty) (!held.tail.isEmpty) ↔ uniqueOpening held := by
  cases held with
  | nil => simp [one_opening, uniqueOpening]
  | cons first rest => cases rest <;> simp [one_opening, uniqueOpening]

theorem link_settled_time (covered bucket now : Int) :
    settled_time covered bucket now ↔ settledAt covered bucket now := by
  simp [settled_time, settledAt]

#print axioms link_one_opening
#print axioms link_settled_time

end RTDB.Link.certified_cut
