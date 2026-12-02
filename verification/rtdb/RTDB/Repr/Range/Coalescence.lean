import RTDB.Repr.Range.Normal
import RTDB.Core.Temporal.Segments

namespace RTDB.Repr.Range

open RTDB.Core.Temporal.Segments

theorem coalesced_segments_equal_when_their_coverage_agrees (left right : List Segment)
    (leftOrder : left.Pairwise fun a b => a.1.hi ≤ b.1.lo)
    (rightOrder : right.Pairwise fun a b => a.1.hi ≤ b.1.lo)
    (leftProper : ∀ segment ∈ left, segment.1.lo < segment.1.hi)
    (rightProper : ∀ segment ∈ right, segment.1.lo < segment.1.hi)
    (same : ∀ valid label, covered valid label left ↔ covered valid label right) :
    coalesce left = coalesce right :=
  canonical_segments_are_determined_by_coverage _ _
    (coalesceNormal left leftOrder leftProper) (coalesceNormal right rightOrder rightProper)
    (fun valid label => (coalesceCovered left leftOrder leftProper valid label).trans
      ((same valid label).trans (coalesceCovered right rightOrder rightProper valid label).symm))

#print axioms coalesced_segments_equal_when_their_coverage_agrees

end RTDB.Repr.Range
