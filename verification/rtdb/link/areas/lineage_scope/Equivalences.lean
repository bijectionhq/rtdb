import RTDB.Link.Generated
import RTDB.Erase.Scope

namespace RTDB.Link.lineage_scope

open RTDB.Erase.Scope

theorem link_reaches (recorded : Option Bool) :
    reaches recorded ↔ placePossible recorded := by
  rcases recorded with _ | (_ | _) <;> simp [reaches, placePossible]

theorem link_row_reached_spec (found : Option Bool) :
    row_reached_spec found ↔ rowNamed found := by
  rcases found with _ | (_ | _) <;> simp [row_reached_spec, rowNamed]

theorem link_row (home placed : Bool) :
    row home placed ↔ rowMatches home placed := by
  simp [row, rowMatches]

#print axioms link_reaches
#print axioms link_row_reached_spec
#print axioms link_row

end RTDB.Link.lineage_scope
