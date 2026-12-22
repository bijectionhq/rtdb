import RTDB.Link.Generated
import RTDB.Recovery.CanonicalPages

/-! `format/src/magic.rs` `format_of`, the contract of `detect_format` in Verus area `data_format`, is Lean
`RTDB.Recovery.CanonicalPages.formatOf`. -/

namespace RTDB.Link.data_format

open RTDB.Recovery

theorem parquet_iff (lead : List UInt8) : names_parquet lead ↔ lead.take 4 = CanonicalPages.parquetMagic := by
  match lead with
  | [] => simp [names_parquet, CanonicalPages.parquetMagic]
  | [_] => simp [names_parquet, CanonicalPages.parquetMagic]
  | [_, _] => simp [names_parquet, CanonicalPages.parquetMagic]
  | [_, _, _] => simp [names_parquet, CanonicalPages.parquetMagic]
  | _ :: _ :: _ :: _ :: rest =>
    have long : (4 : Int) ≤ (rest.length : Int) + 1 + 1 + 1 + 1 := by omega
    simp [names_parquet, CanonicalPages.parquetMagic, seqIndex, long, and_assoc]

theorem arrow_iff (lead : List UInt8) : names_arrow lead ↔ lead.take 6 = CanonicalPages.arrowMagic := by
  match lead with
  | [] => simp [names_arrow, CanonicalPages.arrowMagic]
  | [_] => simp [names_arrow, CanonicalPages.arrowMagic]
  | [_, _] => simp [names_arrow, CanonicalPages.arrowMagic]
  | [_, _, _] => simp [names_arrow, CanonicalPages.arrowMagic]
  | [_, _, _, _] => simp [names_arrow, CanonicalPages.arrowMagic]
  | [_, _, _, _, _] => simp [names_arrow, CanonicalPages.arrowMagic]
  | _ :: _ :: _ :: _ :: _ :: _ :: rest =>
    have long : (6 : Int) ≤ (rest.length : Int) + 1 + 1 + 1 + 1 + 1 + 1 := by omega
    simp [names_arrow, CanonicalPages.arrowMagic, seqIndex, long, and_assoc]

def formatOf : CanonicalPages.DataFormat → DataFormat
  | .arrowIpc => .ArrowIpc
  | .parquet => .Parquet

theorem link_format_of (lead : List UInt8) :
    format_of lead = (CanonicalPages.formatOf lead).map formatOf := by
  unfold format_of CanonicalPages.formatOf
  by_cases parquet : lead.take 4 = CanonicalPages.parquetMagic
  · rw [ite_eq_left ((parquet_iff lead).mpr parquet), ite_eq_left parquet]
    rfl
  · rw [ite_eq_right (fun named => parquet ((parquet_iff lead).mp named)), ite_eq_right parquet]
    by_cases arrow : lead.take 6 = CanonicalPages.arrowMagic
    · rw [ite_eq_left ((arrow_iff lead).mpr arrow), ite_eq_left arrow]
      rfl
    · rw [ite_eq_right (fun named => arrow ((arrow_iff lead).mp named)), ite_eq_right arrow]
      rfl

#print axioms link_format_of

end RTDB.Link.data_format
