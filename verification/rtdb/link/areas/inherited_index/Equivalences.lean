import RTDB.Link.Generated
import RTDB.Recovery.InheritedIndex

namespace RTDB.Link.inherited_index

theorem link_covered (recorded : Option Bool) :
    covered recorded ↔ RTDB.Recovery.InheritedIndex.complete recorded false = true := by
  cases recorded with
  | none => simp [covered, RTDB.Recovery.InheritedIndex.complete]
  | some value => cases value <;> simp [covered, RTDB.Recovery.InheritedIndex.complete]

#print axioms link_covered

end RTDB.Link.inherited_index
