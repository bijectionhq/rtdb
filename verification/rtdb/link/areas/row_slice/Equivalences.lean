import RTDB.Link.Generated
import RTDB.Query.Semantics

/-! The numbers of `LIMIT` and `OFFSET` over one page. `query-operators/src/row_slice.rs` states the contract of
`RowSlice::take` with the original four functions (Verus area `row_slice`). They are the ones of `Semantics.slice_is_a_range`,
which cuts a slice out of a page, and of `Semantics.slice_append`, which goes on to the next page.
List cursors use the exclusive end of the range in `Semantics.slice_by_end`. -/

namespace RTDB.Link.row_slice

open RTDB.Query

theorem link_skip_pages (offset : Nat) :
    skip_pages offset ↔ Semantics.askToSkip offset = true := by
  simp [skip_pages, Semantics.askToSkip]

theorem link_may_pass (offset rows : Nat) :
    may_pass offset rows ↔ Semantics.mayPass offset rows = true := by
  simp [may_pass, Semantics.mayPass]

theorem link_less (count gone : Nat) : less count gone = Semantics.offsetAfter count gone := by
  unfold less Semantics.offsetAfter
  split
  · omega
  · rw [asNatural_of_nonneg _ (by omega)]
    omega

theorem link_slice_start (offset len : Nat) : slice_start offset len = Semantics.sliceStart offset len := by
  unfold slice_start Semantics.sliceStart
  split <;> omega

theorem link_page_end_spec (offset width len : Nat) :
    page_end_spec offset width len = Semantics.sliceEnd offset width len := by
  unfold page_end_spec Semantics.sliceEnd
  split <;> omega

theorem link_slice_length (offset : Nat) (fetch : Option Nat) (len : Nat) :
    slice_length offset fetch len = Semantics.sliceLength offset fetch len := by
  have rest : less len offset = len - offset := link_less len offset
  cases fetch with
  | none => simp only [slice_length, Semantics.sliceLength, rest]
  | some count =>
    simp only [slice_length, Semantics.sliceLength, rest]
    split <;> omega

theorem link_fetch_after (offset : Nat) (fetch : Option Nat) (len : Nat) :
    fetch_after offset fetch len = Semantics.fetchAfter offset fetch len := by
  have rest : less len offset = len - offset := link_less len offset
  cases fetch with
  | none => rfl
  | some count =>
    have left : less count (len - offset) = count - (len - offset) := link_less count (len - offset)
    simp only [fetch_after, Semantics.fetchAfter, Option.map_some, rest, left]

#print axioms link_less
#print axioms link_skip_pages
#print axioms link_may_pass
#print axioms link_slice_start
#print axioms link_page_end_spec
#print axioms link_slice_length
#print axioms link_fetch_after

end RTDB.Link.row_slice
