import RTDB.Link.Generated
import RTDB.Repr.FoldPresence

namespace RTDB.Link.fold_presence

open RTDB.Repr

theorem link_limit_known (envelope tag : Bool) :
    limit_known envelope tag ↔ FoldPresence.limitKnown envelope tag := by
  cases envelope <;> cases tag <;>
    simp [limit_known, FoldPresence.limitKnown]

theorem link_span_known (start endTag : Bool) :
    span_known start endTag ↔ FoldPresence.spanKnown start endTag := by
  cases start <;> cases endTag <;>
    simp [span_known, FoldPresence.spanKnown]

theorem link_range_known (lower upper time : Bool) :
    range_known lower upper time ↔ FoldPresence.rangeKnown lower upper time := by
  cases lower <;> cases upper <;> cases time <;>
    simp [range_known, FoldPresence.rangeKnown]

theorem link_mark_complete (t v o : Bool) :
    mark_complete t v o ↔ FoldPresence.markComplete t v o := by
  cases t <;> cases v <;> cases o <;>
    simp [mark_complete, FoldPresence.markComplete, FoldPresence.classify]

theorem link_mark_absent (t v o : Bool) :
    mark_absent t v o ↔ FoldPresence.markAbsent t v o := by
  cases t <;> cases v <;> cases o <;>
    simp [mark_absent, FoldPresence.markAbsent, FoldPresence.classify]

#print axioms link_limit_known
#print axioms link_span_known
#print axioms link_range_known
#print axioms link_mark_complete
#print axioms link_mark_absent

end RTDB.Link.fold_presence
