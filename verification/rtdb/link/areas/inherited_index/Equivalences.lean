import RTDB.Link.Generated
import RTDB.Recovery.InheritedIndex

namespace RTDB.Link.inherited_index

theorem link_entries_complete (recorded : Option Bool) (filtered : Bool) :
    entries_complete recorded filtered ↔
      RTDB.Recovery.InheritedIndex.complete recorded filtered = true := by
  cases recorded with
  | none => cases filtered <;> simp [entries_complete, RTDB.Recovery.InheritedIndex.complete]
  | some value => cases value <;> cases filtered <;> simp [entries_complete, RTDB.Recovery.InheritedIndex.complete]

#print axioms link_entries_complete

end RTDB.Link.inherited_index
