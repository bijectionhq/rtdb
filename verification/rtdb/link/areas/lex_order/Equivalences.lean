import RTDB.Link.Generated
import RTDB.Query.Relational
import RTDB.System.Execution.ByteRange

namespace RTDB.Link.lex_order

open RTDB.Query.Relational (bytesBefore)

/-- `lex::precedes` is `Relational.bytesBefore`. Verus `lex::before_is_precedes` proves `precedes` is `lex::before`,
the order `lex::compare` and every comparator proved against `before` decide, so byte order is one proved order
from the production comparator to the Lean law (`Relational.chunkDifference_sign` reads its sign). -/
theorem link_precedes : ∀ left right : List UInt8,
    RTDB.Link.lex_order.precedes left right ↔ bytesBefore left right
  | [], right => by
    rw [RTDB.Link.lex_order.precedes]
    cases right <;> simp [bytesBefore]
  | _ :: _, [] => by
    rw [RTDB.Link.lex_order.precedes]
    simp [bytesBefore]
  | first :: left, second :: right => by
    have ih := link_precedes left right
    rw [RTDB.Link.lex_order.precedes]
    simp [seqIndex, bytesBefore, ih]

/-- The first differing byte or the shorter prefix also decides the order of byte lists. -/
theorem bytes_before_compare : ∀ left right : List UInt8,
    bytesBefore left right ↔ compare left right = .lt
  | [], right => by
    cases right <;> simp [bytesBefore, compare, List.compareLex]
  | _ :: _, [] => by
    simp [bytesBefore, compare, List.compareLex]
  | a :: left, b :: right => by
    have step : a < b ↔ a.toNat < b.toNat := UInt8.lt_iff_toNat_lt
    rw [bytesBefore, ← step, bytes_before_compare left right, RTDB.System.Compose.compare_byte_key_cons]
    rcases Std.lt_trichotomy a b with lower | rfl | higher
    · simp [lower]
    · simp [UInt8.lt_irrefl]
    · have notLower : ¬ a < b := UInt8.lt_asymm higher
      have different : a ≠ b := fun same => by subst b; exact UInt8.lt_irrefl _ higher
      simp [notLower, different, higher]

theorem below_stop_iff (key : List UInt8) (stop : Option (List UInt8)) :
    below_stop key stop ↔ stop.all (RTDB.Read.Changes.before key) = true := by
  cases stop <;>
    simp [below_stop, link_precedes, bytes_before_compare, Option.all, RTDB.Read.Changes.before]

/-- Owned capability ranges and borrowed feed ranges admit the same point touch. -/
theorem link_selects_key (start : List UInt8) (stop : Option (List UInt8)) (key : List UInt8) :
    selects_key start stop key ↔ RTDB.Read.Changes.contains ⟨start, stop⟩ key = true := by
  simp only [selects_key, link_precedes, bytes_before_compare, below_stop_iff]
  cases order : compare key start <;>
    simp [RTDB.Read.Changes.contains, RTDB.Read.Changes.before, order]

/-- Strict upper bounds exclude a touch that starts at the other range's end. -/
theorem link_crosses_ranges (left : List UInt8) (leftStop : Option (List UInt8))
    (right : List UInt8) (rightStop : Option (List UInt8)) :
    crosses_ranges left leftStop right rightStop ↔
      RTDB.Read.Changes.intersects ⟨left, leftStop⟩ ⟨right, rightStop⟩ = true := by
  simp [crosses_ranges, below_stop_iff, RTDB.Read.Changes.intersects]

theorem guard_selects_the_same_key (range : RTDB.Query.ByteKeyRange) (key : RTDB.Query.ByteKey)
    (ordered : (range.end.all fun stop => compare range.start stop == .lt) = true) :
    selects_key range.start range.end key ↔
      (RTDB.System.Execution.guardRange range ordered).contains key = true := by
  rw [link_selects_key, RTDB.System.Execution.byte_range_read_selects_changes_keys range key,
    RTDB.System.Execution.byte_range_read_selects_guard_keys range key ordered]

theorem guard_overlaps_the_same_range (left right : RTDB.Core.Resolve.GuardRange) :
    crosses_ranges left.start left.stop right.start right.stop ↔ left.overlaps right = true := by
  rw [link_crosses_ranges, RTDB.System.Execution.authenticated_erase_range_overlaps_the_same_changes_range]

/-- Bounding both ends inside one fixed-width directory excludes all other directories.
Verus `ordered_number::bounded_object_read` specializes this predicate to the 42-byte database
prefix and the shortest hexadecimal sequence of a decoded physical key. -/
theorem bounded_directory_selection (owner candidate start stop key : List UInt8)
    (width : owner.length = candidate.length) :
    selects_key (owner ++ start) (some (owner ++ stop)) (candidate ++ key) ↔
      owner = candidate ∧ selects_key start (some stop) key := by
  simp only [link_selects_key]
  induction owner generalizing candidate with
  | nil =>
    cases candidate with
    | nil => simp
    | cons => simp at width
  | cons x xs ih =>
    cases candidate with
    | nil => simp at width
    | cons y ys =>
      have shorter : xs.length = ys.length := by simpa using width
      rcases Std.lt_trichotomy y x with lower | rfl | higher
      · have different : x ≠ y := fun same => by subst x; exact UInt8.lt_irrefl _ lower
        simp only [RTDB.Read.Changes.contains, RTDB.Read.Changes.before, Option.all,
          List.cons_append, RTDB.System.Compose.compare_byte_key_cons]
        simp [lower, different]
      · simpa [RTDB.Read.Changes.contains, RTDB.Read.Changes.before, Option.all,
          RTDB.System.Compose.compare_byte_key_cons, UInt8.lt_irrefl] using ih ys shorter
      · have different : x ≠ y := fun same => by subst x; exact UInt8.lt_irrefl _ higher
        have notLower : ¬ y < x := UInt8.lt_asymm higher
        simp only [RTDB.Read.Changes.contains, RTDB.Read.Changes.before, Option.all,
          List.cons_append, RTDB.System.Compose.compare_byte_key_cons]
        simp [notLower, higher, different]

#print axioms link_precedes
#print axioms bytes_before_compare
#print axioms below_stop_iff
#print axioms link_selects_key
#print axioms link_crosses_ranges
#print axioms guard_selects_the_same_key
#print axioms guard_overlaps_the_same_range
#print axioms bounded_directory_selection

end RTDB.Link.lex_order
