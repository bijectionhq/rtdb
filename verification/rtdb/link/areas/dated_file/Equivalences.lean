import RTDB.Link.Generated
import RTDB.Read.DatedFile
import RTDB.Read.FileReach

namespace RTDB.Link.dated_file

/-- `reach_step::meets`, the contract of `may_show`, is `FileReach.meets`. -/
theorem link_meets (validFrom validTo startFrom date lo hi since till : Int) :
    RTDB.Link.dated_file.meets validFrom validTo startFrom date lo hi since till ↔
      RTDB.Read.FileReach.meets validFrom validTo startFrom date lo hi since till := by
  simp only [RTDB.Link.dated_file.meets, RTDB.Read.FileReach.meets, and_assoc]

/-- `reach_step::supersedes`, the contract of `may_supersede`, is `FileReach.Supersedes`. -/
theorem link_supersedes (newest oldest : Int) (stale : Bool) :
    RTDB.Link.dated_file.supersedes newest oldest stale ↔ RTDB.Read.FileReach.Supersedes newest oldest stale := by
  rfl

/-- `dated_file::holds`, the contract of `may_hold`, is `DatedFile.MayHold`. -/
theorem link_holds (date : Option Int) (floor : Int) :
    RTDB.Link.dated_file.holds date floor ↔ RTDB.Read.DatedFile.MayHold date floor := by
  cases date <;> simp [RTDB.Link.dated_file.holds, RTDB.Read.DatedFile.MayHold]

/-- `dated_file::last_end` is `DatedFile.Cell.lastEnd`. -/
theorem link_last_end (c : RTDB.Read.DatedFile.Cell) :
    RTDB.Link.dated_file.last_end c.hi c.closed = c.lastEnd := by
  unfold RTDB.Link.dated_file.last_end RTDB.Read.DatedFile.Cell.lastEnd
  split <;> omega

#print axioms link_meets
#print axioms link_supersedes
#print axioms link_holds
#print axioms link_last_end

end RTDB.Link.dated_file
