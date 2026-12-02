import RTDB.Core.Resolve
import RTDB.Query.ByteKeyRange
import RTDB.Read.Changes
import RTDB.System.Compose.ByteRange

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

/-- At a retained cut, the composed read returns exactly the rows selected by the matching guard interval. -/
theorem composed_range_agrees_with_guard_at_cut {Value Row : Type} {backend : Compose.Backend Value}
    (run : Compose.Run (Compose.machine backend)) (db : Compose.DatabaseId) (time : Nat)
    (fold : Core.Machine (Compose.ByteSnapshot Row) (Core.Batch Value))
    {historyFloor : Core.Pos}
    (cut : Compose.RetainedCut ((run.state time).database db).journal.view historyFloor)
    (range : Query.ByteKeyRange) (descending : Bool)
    (ordered : (range.end.all fun stop => compare range.start stop == .lt) = true) :
    let rows := Compose.rangeRead run db time fold cut range descending
    let snapshot := Compose.byteSnapshot run db time fold cut
    (∀ key row, (key, row) ∈ rows ↔
      (guardRange range ordered).contains key = true ∧ snapshot[key]? = some row) ∧
      rows.Pairwise (fun left right =>
        if descending then compare right.1 left.1 = .lt else compare left.1 right.1 = .lt) := by
  obtain ⟨_, directions⟩ := Compose.range_ordered run db time fold cut range descending
  refine ⟨?_, directions⟩
  intro key row
  rw [byte_range_read_selects_guard_keys range key ordered]
  cases descending <;> simp [Compose.rangeRead, Compose.byteRangeRows, and_comm]

end RTDB.System.Execution
