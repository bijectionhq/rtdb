import RTDB.Link.Generated
import RTDB.Repr.Layout.LiveRowAddress

namespace RTDB.Link.live_row_address

private theorem indexed_chunk [Nonempty Row] (chunks : List (Nat × Row)) (index : Int)
    (nonnegative : 0 ≤ index) (present : index.toNat < chunks.length) :
    seqIndex chunks index = chunks[index.toNat] := by
  rw [seqIndex, ite_eq_left nonnegative, List.getElem?_eq_getElem present]
  rfl

theorem link_ordered_starts [Nonempty Row] (chunks : List (Nat × Row)) :
    ordered_starts chunks ↔ RTDB.Repr.Layout.LiveRowAddress.startsAreOrdered chunks := by
  unfold ordered_starts RTDB.Repr.Layout.LiveRowAddress.startsAreOrdered
  rw [List.pairwise_iff_getElem]
  constructor
  · intro order i j presentI presentJ smaller
    have prior := order (i : Int) (j : Int) (by omega)
    rw [indexed_chunk chunks _ (by omega) (by simpa using presentI),
      indexed_chunk chunks _ (by omega) (by simpa using presentJ)] at prior
    simpa using prior
  · intro order i j ⟨nonnegative, smaller, present⟩
    have presentI : i.toNat < chunks.length := by omega
    have presentJ : j.toNat < chunks.length := by omega
    rw [indexed_chunk chunks _ nonnegative presentI, indexed_chunk chunks _ (by omega) presentJ]
    exact order i.toNat j.toNat presentI presentJ (by omega)

#print axioms link_ordered_starts

end RTDB.Link.live_row_address
