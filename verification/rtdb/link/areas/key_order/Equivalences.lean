import RTDB.Link.Generated
import RTDB.Query.Relational

namespace RTDB.Link.key_order

/-- `key_order::by_rank` is `Relational.byRank`: ranks that differ decide, equal ones defer to the family. -/
theorem link_by_rank (left right : Nat) :
    RTDB.Link.key_order.by_rank left right = RTDB.Query.Relational.byRank left right := by
  rfl

/-- `key_order::by_absence` is `Relational.byAbsence`. -/
theorem link_by_absence (nullsFirst leftAbsent rightAbsent : Bool) :
    RTDB.Link.key_order.by_absence nullsFirst leftAbsent rightAbsent
      = RTDB.Query.Relational.byAbsence nullsFirst leftAbsent rightAbsent := by
  cases nullsFirst <;> cases leftAbsent <;> cases rightAbsent <;> rfl

/-- `key_order::directed` is `Relational.directed`. -/
theorem link_directed (descending : Bool) (order : Ordering) :
    RTDB.Link.key_order.directed descending order = RTDB.Query.Relational.directed descending order := by
  cases descending <;> cases order <;> rfl

end RTDB.Link.key_order
