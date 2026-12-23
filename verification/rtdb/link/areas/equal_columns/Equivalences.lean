import RTDB.Link.Generated
import RTDB.Query.Relational

namespace RTDB.Link.equal_columns

/-- `equal_columns::relabel` is `Relational.relabel`. -/
theorem link_relabel (label source target : Int) :
    RTDB.Link.equal_columns.relabel label source target = RTDB.Query.Relational.relabel label source target := by
  simp [RTDB.Link.equal_columns.relabel, RTDB.Query.Relational.relabel]

#print axioms link_relabel

end RTDB.Link.equal_columns
