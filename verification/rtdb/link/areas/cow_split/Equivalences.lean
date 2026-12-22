import RTDB.Link.Generated
import RTDB.Repr.CowSplit

/-! The width the copy-on-write writer cuts its runs at (`rust/crates/cow-tree/src/split_step.rs`) is
`RTDB.Repr.CowSplit.splitWidth`, which `splitWidth_eq` writes as Bijection's `Theory.CowLayout.splitWidth`. The writer
cuts with `cut_balanced`, whose page sizes are `balanced_size`, `RTDB.Repr.CowSplit.balancedSize` (Verus area
`cow_split`). -/

namespace RTDB.Link.cow_split

theorem link_rounded_up (count max : Nat) :
    rounded_up count max = RTDB.Repr.CowSplit.ceilDiv count max := by
  unfold rounded_up RTDB.Repr.CowSplit.ceilDiv
  rfl

theorem link_page_total (count max : Nat) :
    page_total count max = RTDB.Repr.CowSplit.pageTotal count max := by
  unfold page_total RTDB.Repr.CowSplit.pageTotal
  rw [link_rounded_up]

theorem link_split_width (count max : Nat) :
    split_width count max = RTDB.Repr.CowSplit.splitWidth count max := by
  unfold split_width RTDB.Repr.CowSplit.splitWidth
  rw [link_page_total, link_rounded_up]

theorem link_balanced_size (count max page : Nat) :
    balanced_size count max page = RTDB.Repr.CowSplit.balancedSize count max page := by
  unfold balanced_size RTDB.Repr.CowSplit.balancedSize
  rw [link_page_total]

#print axioms link_rounded_up
#print axioms link_page_total
#print axioms link_split_width
#print axioms link_balanced_size

end RTDB.Link.cow_split
