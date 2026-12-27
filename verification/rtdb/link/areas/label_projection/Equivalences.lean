import RTDB.Link.Generated
import RTDB.Read.Visibility

namespace RTDB.Link.label_projection

open RTDB.Read.Visibility (ReadScope TableSight scopeFor allowsLabel)

def readerOf : ReadScope → Reader
  | .publicOnly => .Public
  | .unrestricted => .Everything
  | .scoped => .ByLabel

def reachOf : TableSight → ScopeReach
  | .all => .Whole
  | .none => .Hidden
  | .labels => .ByLabel

theorem link_reach_spec (reader : ReadScope) (governed : Bool) :
    reach_spec (readerOf reader) governed = reachOf (scopeFor reader governed) := by
  cases reader <;> cases governed <;> simp [reach_spec, readerOf, reachOf, scopeFor]

theorem link_admits_spec (sight : TableSight) (named held : Bool) :
    admits_spec (reachOf sight) named held ↔ allowsLabel sight named held = true := by
  cases sight <;> cases named <;> cases held <;> simp [admits_spec, reachOf, allowsLabel]

#print axioms link_reach_spec
#print axioms link_admits_spec

theorem link_project {Version : Type} [Nonempty Version] (winner : Version) (canRead : Bool) :
    project winner canRead = RTDB.Read.Visibility.project winner canRead := by
  cases canRead <;> rfl

end RTDB.Link.label_projection
