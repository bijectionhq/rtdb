import RTDB.Query.ByteKeyRange
import RTDB.System.Compose.Deployment

set_option autoImplicit false

namespace RTDB.System.Compose

open Query (ByteKey ByteKeyRange)

abbrev ByteSnapshot (Row : Type) := Std.TreeMap ByteKey Row

structure RetainedCut {Slot : Type} (view : Log.View Slot) (historyFloor : Core.Pos) where
  through : Core.Pos
  retained : historyFloor ≤ through
  published : through ≤ view.head

def byteSnapshot {Value Row : Type} {backend : Backend Value} (run : Run (machine backend))
    (db : DatabaseId) (time : Nat) (fold : Core.Machine (ByteSnapshot Row) (Core.Batch Value))
    {historyFloor : Core.Pos} (cut : RetainedCut ((run.state time).database db).journal.view historyFloor) :
    ByteSnapshot Row :=
  Database.foldedAt ((run.state time).database db) cut.through fold

def byteRangeRows {Row : Type} (snapshot : ByteSnapshot Row) (range : ByteKeyRange)
    (descending : Bool) : List (ByteKey × Row) :=
  let selected := snapshot.toList.filter fun row => range.contains row.1
  if descending then selected.reverse else selected

def rangeRead {Value Row : Type} {backend : Backend Value} (run : Run (machine backend))
    (db : DatabaseId) (time : Nat) (fold : Core.Machine (ByteSnapshot Row) (Core.Batch Value))
    {historyFloor : Core.Pos} (cut : RetainedCut ((run.state time).database db).journal.view historyFloor)
    (range : ByteKeyRange) (descending : Bool) : List (ByteKey × Row) :=
  byteRangeRows (byteSnapshot run db time fold cut) range descending

private theorem byteRangeRows_membership {Row : Type} (snapshot : ByteSnapshot Row) (range : ByteKeyRange)
    (descending : Bool) (key : ByteKey) (row : Row) :
    (key, row) ∈ byteRangeRows snapshot range descending ↔
      range.contains key = true ∧ snapshot[key]? = some row := by
  cases descending <;> simp [byteRangeRows, and_comm]

private theorem byteRangeRows_strict {Row : Type} (snapshot : ByteSnapshot Row) (range : ByteKeyRange)
    (descending : Bool) :
    (byteRangeRows snapshot range descending).Pairwise fun a b =>
      if descending then compare b.1 a.1 = .lt else compare a.1 b.1 = .lt := by
  have asc := snapshot.ordered_keys_toList.filter (fun row => range.contains row.1)
  cases descending
  · exact asc
  · exact List.pairwise_reverse.mpr asc

private theorem contains_iff_bounds (range : ByteKeyRange) (key : ByteKey) :
    range.contains key = true ↔ compare range.start key ≠ .gt ∧
      ∀ upper, range.end = some upper → compare key upper = .lt := by
  cases lower : compare range.start key <;> cases upper : range.end <;>
    simp [ByteKeyRange.contains, lower, upper]

/-- The selected rows and their order refer to the same committed cut in either deployment mode. -/
theorem range_ordered {Value Row : Type} {backend : Backend Value} (run : Run (machine backend))
    (db : DatabaseId) (time : Nat) (fold : Core.Machine (ByteSnapshot Row) (Core.Batch Value))
    {historyFloor : Core.Pos} (cut : RetainedCut ((run.state time).database db).journal.view historyFloor)
    (range : ByteKeyRange) (descending : Bool) :
    let rows := rangeRead run db time fold cut range descending
    let snapshot := byteSnapshot run db time fold cut
    (∀ key row, (key, row) ∈ rows ↔
      (compare range.start key ≠ .gt ∧ ∀ upper, range.end = some upper → compare key upper = .lt) ∧
      snapshot[key]? = some row) ∧
      rows.Pairwise (fun a b => if descending then compare b.1 a.1 = .lt else compare a.1 b.1 = .lt) :=
  ⟨fun key row => (byteRangeRows_membership _ range descending key row).trans
      (and_congr (contains_iff_bounds range key) Iff.rfl),
    byteRangeRows_strict _ range descending⟩

theorem range_stable_at_cut {Value Row : Type} {backend : Backend Value} (run : Run (machine backend))
    (db : DatabaseId) (fold : Core.Machine (ByteSnapshot Row) (Core.Batch Value)) (growth : JournalGrows run db)
    {earlier later firstFloor lastFloor : Nat} (ordered : earlier ≤ later)
    (first : RetainedCut ((run.state earlier).database db).journal.view firstFloor)
    (last : RetainedCut ((run.state later).database db).journal.view lastFloor)
    (same : first.through = last.through) (range : ByteKeyRange) (descending : Bool) :
    rangeRead run db earlier fold first range descending = rangeRead run db later fold last range descending := by
  obtain ⟨suffix, extendsLog⟩ := ((logPort run db growth).grows ordered).1
  change ((run.state earlier).database db).journal.view.history ++ suffix =
    ((run.state later).database db).journal.view.history at extendsLog
  simp only [rangeRead, byteSnapshot, Database.foldedAt, ← same, ← extendsLog,
    List.take_append_of_le_length first.published]

theorem compare_byte_key_cons (a b : UInt8) (left right : ByteKey) :
    compare (a :: left) (b :: right) =
      if a < b then .lt else if b < a then .gt else compare left right := by
  rw [List.compare_cons_cons]
  change (compareOfLessAndEq a b).then (compare left right) = _
  rcases Std.lt_trichotomy a b with lower | rfl | higher
  · simp [compareOfLessAndEq, lower]
  · simp [compareOfLessAndEq, UInt8.lt_irrefl]
  · have notLower : ¬ a < b := UInt8.lt_asymm higher
    have different : a ≠ b := fun same => by subst b; exact UInt8.lt_irrefl _ higher
    simp [compareOfLessAndEq, notLower, different, higher]

private def sample : ByteSnapshot Nat :=
  (((∅ : ByteSnapshot Nat).insert [255] 3).insert [128, 0] 2).insert [128] 1

example : (byteRangeRows sample ⟨[128], some [255]⟩ false).map Prod.snd = [1, 2] := by decide_cbv

example : (byteRangeRows sample ⟨[128], none⟩ true).map Prod.snd = [3, 2, 1] := by decide_cbv

theorem membership_is_independent_of_direction {Value Row : Type} {backend : Backend Value}
    (run : Run (machine backend)) (db : DatabaseId) (time : Nat)
    (fold : Core.Machine (ByteSnapshot Row) (Core.Batch Value))
    {floor : Core.Pos} (cut : RetainedCut ((run.state time).database db).journal.view floor)
    (range : Query.ByteKeyRange) (first next : Bool) (entry : Query.ByteKey × Row) :
    entry ∈ rangeRead run db time fold cut range first ↔
      entry ∈ rangeRead run db time fold cut range next :=
  ((range_ordered run db time fold cut range first).1 entry.1 entry.2).trans
    ((range_ordered run db time fold cut range next).1 entry.1 entry.2).symm

end RTDB.System.Compose
