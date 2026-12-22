import RTDB.Link.Generated
import RTDB.Query.Relational

namespace RTDB.Link.key_order

/-- `key_order::by_rank` is `Relational.byRank`: ranks that differ decide, equal ones defer to the family. -/
theorem link_by_rank (left right : UInt8) :
    RTDB.Link.key_order.by_rank left right = RTDB.Query.Relational.byRank left.toNat right.toNat := by
  unfold RTDB.Link.key_order.by_rank RTDB.Link.key_order.rank_order RTDB.Query.Relational.byRank
  have h1 : (left < right) ↔ (left.toNat < right.toNat) := UInt8.lt_iff_toNat_lt
  have h2 : (right < left) ↔ (right.toNat < left.toNat) := UInt8.lt_iff_toNat_lt
  simp [h1, h2]

/-- `key_order::by_absence` is `Relational.byAbsence`. -/
theorem link_by_absence (nullsFirst leftAbsent rightAbsent : Bool) :
    RTDB.Link.key_order.by_absence nullsFirst leftAbsent rightAbsent
      = RTDB.Query.Relational.byAbsence nullsFirst leftAbsent rightAbsent := by
  cases nullsFirst <;> cases leftAbsent <;> cases rightAbsent <;>
    simp [RTDB.Link.key_order.by_absence, RTDB.Link.key_order.absence_order, RTDB.Query.Relational.byAbsence]

/-- `key_order::directed` is `Relational.directed`. -/
theorem link_directed (descending : Bool) (order : Ordering) :
    RTDB.Link.key_order.directed descending order = RTDB.Query.Relational.directed descending order := by
  cases descending <;> cases order <;>
    simp [RTDB.Link.key_order.directed, RTDB.Link.key_order.directed_order, RTDB.Link.key_order.reversed,
      RTDB.Query.Relational.directed, Ordering.swap]

#print axioms link_by_rank
#print axioms link_by_absence
#print axioms link_directed

end RTDB.Link.key_order
