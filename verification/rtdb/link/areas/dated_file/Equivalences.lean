import RTDB.Link.Generated
import RTDB.Read.FileReach

namespace RTDB.Link.dated_file

/-- `reach_step::meets`, the contract of `may_show`, is `FileReach.meets`. -/
theorem link_meets (validFrom validTo startFrom date lo hi since till : Int) :
    RTDB.Link.dated_file.meets validFrom validTo startFrom date lo hi since till ↔
      RTDB.Read.FileReach.meets validFrom validTo startFrom date lo hi since till := by
  rfl

/-- `reach_step::supersedes`, the contract of `may_supersede`, is `FileReach.Supersedes`. -/
theorem link_supersedes (newest oldest : Int) (stale : Bool) :
    RTDB.Link.dated_file.supersedes newest oldest stale ↔ RTDB.Read.FileReach.Supersedes newest oldest stale := by
  rfl

#print axioms link_meets
#print axioms link_supersedes

end RTDB.Link.dated_file
