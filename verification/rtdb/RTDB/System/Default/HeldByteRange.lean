import RTDB.System.Compose.ByteRange

set_option autoImplicit false

/-! The retained byte-range boundary exposed by the default execution
contract. A held observation uses the original committed coordinate of its
certified cut. Direction changes the order of the enumeration. Journal
extension preserves the whole enumeration at that same retained cut. -/

namespace RTDB.System.Default.HeldByteRange

open Compose (Backend DatabaseId JournalGrows Run machine)

abbrev ByteSnapshot := Compose.ByteSnapshot
abbrev RetainedCut := @Compose.RetainedCut
abbrev byteSnapshot := @Compose.byteSnapshot
abbrev rangeRead := @Compose.rangeRead

theorem snapshot_matches_fold {Value Row : Type} {backend : Backend Value}
    (run : Run (machine backend)) (db : DatabaseId) (time : Nat)
    (fold : Core.Machine (ByteSnapshot Row) (Core.Batch Value))
    {floor : Core.Pos} (cut : RetainedCut ((run.state time).database db).journal.view floor) :
    byteSnapshot run db time fold cut =
      Compose.Database.foldedAt ((run.state time).database db) cut.through fold := rfl

theorem range_ordered {Value Row : Type} {backend : Backend Value}
    (run : Run (machine backend)) (db : DatabaseId) (time : Nat)
    (fold : Core.Machine (ByteSnapshot Row) (Core.Batch Value))
    {floor : Core.Pos} (cut : RetainedCut ((run.state time).database db).journal.view floor)
    (range : Query.ByteKeyRange) (descending : Bool) :
    let rows := rangeRead run db time fold cut range descending
    let snapshot := byteSnapshot run db time fold cut
    (∀ key row, (key, row) ∈ rows ↔
      (compare range.start key ≠ .gt ∧ ∀ upper, range.end = some upper → compare key upper = .lt) ∧
      snapshot[key]? = some row) ∧
      rows.Pairwise (fun a b => if descending then compare b.1 a.1 = .lt else compare a.1 b.1 = .lt) :=
  Compose.range_ordered run db time fold cut range descending

theorem range_stable_at_cut {Value Row : Type} {backend : Backend Value}
    (run : Run (machine backend)) (db : DatabaseId)
    (fold : Core.Machine (ByteSnapshot Row) (Core.Batch Value)) (growth : JournalGrows run db)
    {earlier later firstFloor lastFloor : Nat} (ordered : earlier ≤ later)
    (first : RetainedCut ((run.state earlier).database db).journal.view firstFloor)
    (last : RetainedCut ((run.state later).database db).journal.view lastFloor)
    (same : first.through = last.through) (range : Query.ByteKeyRange) (descending : Bool) :
    rangeRead run db earlier fold first range descending = rangeRead run db later fold last range descending :=
  Compose.range_stable_at_cut run db fold growth ordered first last same range descending

theorem membership_is_independent_of_direction {Value Row : Type} {backend : Backend Value}
    (run : Run (machine backend)) (db : DatabaseId) (time : Nat)
    (fold : Core.Machine (ByteSnapshot Row) (Core.Batch Value))
    {floor : Core.Pos} (cut : RetainedCut ((run.state time).database db).journal.view floor)
    (range : Query.ByteKeyRange) (first next : Bool) (entry : Query.ByteKey × Row) :
    entry ∈ rangeRead run db time fold cut range first ↔
      entry ∈ rangeRead run db time fold cut range next :=
  ((range_ordered run db time fold cut range first).1 entry.1 entry.2).trans
    ((range_ordered run db time fold cut range next).1 entry.1 entry.2).symm

end RTDB.System.Default.HeldByteRange
