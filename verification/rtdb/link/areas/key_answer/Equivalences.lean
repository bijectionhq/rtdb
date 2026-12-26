import RTDB.Link.Generated
import RTDB.Cell.Receipts

namespace RTDB.Link.key_answer

open RTDB.Cell.Receipts

theorem link_discloses (proved here : Bool) :
    discloses proved here ↔ mayTell proved here := by
  cases proved <;> cases here <;> simp [discloses, mayTell]

theorem link_reads_pool (proved bound : Bool) :
    reads_pool proved bound ↔ readsPool proved bound := by
  cases proved <;> cases bound <;> simp [reads_pool, readsPool]

theorem link_grant_permits (coverage : Option Bool) :
    grant_permits coverage ↔ mayBind coverage := by
  cases coverage with
  | none => simp [grant_permits, mayBind]
  | some covered => cases covered <;> simp [grant_permits, mayBind]

#print axioms link_discloses
#print axioms link_reads_pool
#print axioms link_grant_permits

end RTDB.Link.key_answer
