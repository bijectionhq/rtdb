import RTDB.Core.Resolve
import RTDB.Query.ByteKeyRange
import RTDB.Read.Changes

set_option autoImplicit false

namespace RTDB.System.Execution

def guardRange (range : Query.ByteKeyRange)
    (ordered : (range.end.all fun stop => compare range.start stop == .lt) = true) : Core.Resolve.GuardRange :=
  ⟨range.start, range.end, ordered⟩

/-- Range reads and Changes select keys from the same half-open byte interval. -/
theorem byte_range_read_selects_changes_keys (range : Query.ByteKeyRange) (key : Query.ByteKey) :
    Read.Changes.contains ⟨range.start, range.end⟩ key = range.contains key := by
  obtain ⟨start, finish⟩ := range
  have swap := Std.OrientedOrd.eq_swap (a := start) (b := key)
  cases finish with
  | none =>
    cases seen : compare key start <;>
      simp [Read.Changes.contains, Read.Changes.before, Query.ByteKeyRange.contains, swap, seen, Ordering.swap]
  | some stop =>
    cases seen : compare key start <;> cases bound : compare key stop <;>
      simp [Read.Changes.contains, Read.Changes.before, Query.ByteKeyRange.contains, swap, seen, bound, Ordering.swap]

/-- Validated byte ranges have the same endpoints for a read and a commit guard. -/
theorem byte_range_read_selects_guard_keys (range : Query.ByteKeyRange) (key : Query.ByteKey)
    (ordered : (range.end.all fun stop => compare range.start stop == .lt) = true) :
    (guardRange range ordered).contains key = range.contains key := by
  obtain ⟨start, finish⟩ := range
  cases finish with
  | none =>
    cases seen : compare start key <;> simp [guardRange, Core.Resolve.GuardRange.contains,
      Query.ByteKeyRange.contains, seen]
  | some stop =>
    cases seen : compare start key <;> cases bound : compare key stop <;>
      simp [guardRange, Core.Resolve.GuardRange.contains, Query.ByteKeyRange.contains, seen, bound]

theorem ordered_range_returns_the_guard_selection {Value : Type}
    (snapshot : List (Query.ByteKey × Value)) (range : Query.ByteKeyRange) (descending : Bool)
    (ordered : (range.end.all fun stop => compare range.start stop == .lt) = true) :
    (Query.rangeRead snapshot range descending).Perm
      (snapshot.filter (fun row => (guardRange range ordered).contains row.1)) := by
  have same : (fun row : Query.ByteKey × Value => (guardRange range ordered).contains row.1) =
      fun row => range.contains row.1 := by
    funext row
    exact byte_range_read_selects_guard_keys range row.1 ordered
  rw [same]
  exact (Query.range_ordered snapshot range descending).1

theorem authenticated_erase_range_overlaps_the_same_changes_range (left right : Core.Resolve.GuardRange) :
    left.overlaps right = Read.Changes.intersects ⟨left.start, left.stop⟩ ⟨right.start, right.stop⟩ :=
  rfl

theorem adjacent_byte_ranges_are_disjoint :
    let first : Core.Resolve.GuardRange := ⟨[1], some [2], by decide_cbv⟩
    let next : Core.Resolve.GuardRange := ⟨[2], some [3], by decide_cbv⟩
    first.overlaps next = false ∧ Read.Changes.intersects ⟨[1], some [2]⟩ ⟨[2], some [3]⟩ = false := by
  decide_cbv

end RTDB.System.Execution
