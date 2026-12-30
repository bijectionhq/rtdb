import RTDB.Link.Generated
import RTDB.Read.Visibility

namespace RTDB.Link.label_projection

open RTDB.Read.Visibility (ReadScope TableSight scopeFor allowsLabel)

theorem link_project {Version : Type} [Nonempty Version] (winner : Version) (canRead : Bool) :
    project winner canRead = RTDB.Read.Visibility.project winner canRead := by
  cases canRead <;> rfl

#print axioms link_project

end RTDB.Link.label_projection
