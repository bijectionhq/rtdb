import RTDB.Link.Generated
import RTDB.Query.Scoping

namespace RTDB.Link.sql_scoping

/-- `scoping::scoping` is `Scoping.scoping`, the decision `resolve_innermost` is proved over. -/
theorem link_scoping (lookup : RTDB.Query.Scoping.Lookup) :
    RTDB.Link.sql_scoping.scoping lookup = RTDB.Query.Scoping.scoping lookup := by
  cases lookup <;> rfl

end RTDB.Link.sql_scoping
