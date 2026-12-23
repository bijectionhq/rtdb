import RTDB.Link.Generated
import RTDB.Read.OrderedPostings

/-! What a comparison leaves of a column in a typed seek. Verus `seek_window` proves that the byte range of
`seek/window.rs` `of` holds exactly the keys that every comparison leaves, and
`OrderedPostings.a_seek_loses_no_row` reads that such a window holds each row the filter selects. -/

namespace RTDB.Link.ordered_postings

/-- `seek::window::leaves` is `OrderedPostings.leaves`. -/
theorem link_leaves (relation : RTDB.Query.Relational.Comparison) (order : Ordering) :
    RTDB.Link.ordered_postings.leaves relation order = RTDB.Read.OrderedPostings.leaves relation order := by
  cases relation <;> cases order <;>
    simp [RTDB.Link.ordered_postings.leaves, RTDB.Link.ordered_postings.holds, RTDB.Read.OrderedPostings.leaves,
      RTDB.Query.Relational.Comparison.holds]

#print axioms link_leaves

end RTDB.Link.ordered_postings
