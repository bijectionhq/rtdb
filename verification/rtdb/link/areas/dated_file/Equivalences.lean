import RTDB.Link.Generated
import RTDB.Read.FileReach

namespace RTDB.Link.dated_file

/-- `reach_step::meets`, the contract of `may_show`, is `FileReach.meets`. -/
theorem link_meets (validFrom validTo startFrom date lo hi since till : Int) :
    RTDB.Link.dated_file.meets validFrom validTo startFrom date lo hi since till ↔
      RTDB.Read.FileReach.meets validFrom validTo startFrom date lo hi since till := by
  rfl

#print axioms link_meets

end RTDB.Link.dated_file
