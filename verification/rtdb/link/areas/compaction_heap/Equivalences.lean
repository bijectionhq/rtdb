import RTDB.Link.Generated
import RTDB.Repr.Heap

namespace RTDB.Link.compaction_heap

private theorem indexed_head [Nonempty Item] (active : List Item) (index : Int)
    (nonnegative : 0 ≤ index) (present : index.toNat < active.length) :
    seqIndex active index = active[index.toNat] := by
  rw [seqIndex, ite_eq_left nonnegative, List.getElem?_eq_getElem present]
  rfl

theorem link_all_heads [Nonempty Item] (active : List Item) (acceptable : Item → Bool) :
    all_heads active acceptable ↔ RTDB.Repr.Heap.everyHead active (fun head => acceptable head = true) := by
  unfold all_heads RTDB.Repr.Heap.everyHead
  constructor
  · intro checked candidate held
    obtain ⟨index, present, same⟩ := List.getElem_of_mem held
    have inside : (index : Int) < (active.length : Int) := by omega
    have each := checked (index : Int) ⟨by omega, inside⟩
    rw [indexed_head active _ (by omega) (by simpa using present)] at each
    have observed : acceptable active[index] = true := by simpa using each
    exact same ▸ observed
  · intro checked index ⟨nonnegative, inside⟩
    have present : index.toNat < active.length := by omega
    rw [indexed_head active index nonnegative present]
    exact checked _ (List.getElem_mem present)

#print axioms link_all_heads

end RTDB.Link.compaction_heap
