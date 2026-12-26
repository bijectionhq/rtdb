import RTDB.Link.Generated
import RTDB.Erase.Outstanding

namespace RTDB.Link.erase_outstanding

open RTDB.Erase

theorem link_read_late_roots (count : Nat) :
    read_late_roots count ↔ Outstanding.NeedsReview count := by
  simp [read_late_roots, Outstanding.NeedsReview]

theorem link_database_owes_root_flag (disposed judged : Bool) :
    database_owes_root_flag disposed judged ↔ Outstanding.RootOwed disposed judged := by
  cases disposed <;> cases judged <;> simp [database_owes_root_flag, Outstanding.RootOwed]

theorem link_resolve_late_spec {T D E : Type} [Nonempty T] [Nonempty D] [Nonempty E]
    (since : T) (reading : Except E (Option D)) :
    resolve_late_spec since reading = Outstanding.lateDebt since reading := by
  cases reading with
  | error => rfl
  | ok record => cases record <;> rfl

#print axioms link_read_late_roots
#print axioms link_database_owes_root_flag
#print axioms link_resolve_late_spec
#print axioms Outstanding.omission_requires_disposal
#print axioms Outstanding.a_live_copy_keeps_its_date

end RTDB.Link.erase_outstanding
