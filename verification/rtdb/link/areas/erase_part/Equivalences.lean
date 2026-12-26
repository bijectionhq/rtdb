import RTDB.Link.Generated
import RTDB.Erase.PartRead

namespace RTDB.Link.erase_part

open RTDB.Erase

theorem link_image_required_spec (copies hold : Bool) :
    image_required_spec copies hold ↔ PartRead.imageRequired copies hold := by
  cases copies <;> cases hold <;> simp [image_required_spec, PartRead.imageRequired]

theorem link_may_limit_history_spec (changed system : Bool) :
    may_limit_history_spec changed system ↔ PartRead.mayLimitHistory changed system := by
  cases changed <;> cases system <;> simp [may_limit_history_spec, PartRead.mayLimitHistory]

theorem link_row_complete_spec (named loaded beyond : Nat) :
    row_complete_spec named loaded beyond ↔ PartRead.rowComplete named loaded beyond := by
  simp [row_complete_spec, PartRead.rowComplete]

#print axioms link_image_required_spec
#print axioms link_may_limit_history_spec
#print axioms link_row_complete_spec

end RTDB.Link.erase_part
