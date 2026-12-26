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

theorem link_remove_posting_spec (remaining : Option Bool) :
    remove_posting_spec remaining ↔ PartRead.removePosting remaining := by
  cases remaining with
  | none => simp [remove_posting_spec, PartRead.removePosting]
  | some carried => cases carried <;> simp [remove_posting_spec, PartRead.removePosting]

#print axioms link_remove_posting_spec
#print axioms link_image_required_spec
#print axioms link_may_limit_history_spec
#print axioms link_row_complete_spec

end RTDB.Link.erase_part
