import RTDB.Link.Generated
import RTDB.Read.Visibility

namespace RTDB.Link.label_projection

open RTDB.Read.Visibility (ReadScope TableSight scopeFor allowsLabel)

def readerOf : ReadScope → Reader
  | .publicOnly => .Public
  | .unrestricted => .Everything
  | .scoped => .ByLabel

def sightOf : TableSight → Sight
  | .all => .Whole
  | .none => .Hidden
  | .labels => .ByLabel

theorem link_sight_spec (reader : ReadScope) (governed : Bool) :
    sight_spec (readerOf reader) governed = sightOf (scopeFor reader governed) := by
  cases reader <;> cases governed <;> simp [sight_spec, readerOf, sightOf, scopeFor]

theorem link_admits_spec (sight : TableSight) (named held : Bool) :
    admits_spec (sightOf sight) named held ↔ allowsLabel sight named held = true := by
  cases sight <;> cases named <;> cases held <;> simp [admits_spec, sightOf, allowsLabel]

#print axioms link_sight_spec
#print axioms link_admits_spec

theorem link_project {Version : Type} [Nonempty Version] (winner : Version) (canRead : Bool) :
    project winner canRead = RTDB.Read.Visibility.project winner canRead := by
  cases canRead <;> rfl

end RTDB.Link.label_projection
