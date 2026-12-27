import RTDB.Link.Generated
import RTDB.Repr.Layout.LeafRuns
import RTDB.Repr.Layout.OrderedRead

namespace RTDB.Link.trie_leaf_merge

open RTDB.Repr.Layout

theorem link_ordered (rows : List Nat) (rank : Nat → Int) (nonnegative : ∀ row, 0 ≤ rank row) :
    ordered rows rank ↔ LeafRuns.ordered (fun row => (rank row).toNat) rows := by
  unfold ordered LeafRuns.ordered
  rw [List.pairwise_iff_getElem]
  simp only [LeafRuns.rowLE, decide_eq_true_eq]
  constructor
  · intro order i j presentI presentJ smaller
    have prior := order (i : Int) (j : Int) (by omega)
    rw [seqIndex_eq rows _ (by omega) (by simpa using presentI),
      seqIndex_eq rows _ (by omega) (by simpa using presentJ)] at prior
    simp at prior
    omega
  · intro order i j bounds
    rcases bounds with ⟨nonnegativeI, smaller, presentJ⟩
    have presentI : i.toNat < rows.length := by omega
    have last : j.toNat < rows.length := by omega
    have prior := order i.toNat j.toNat presentI last (by omega)
    rw [seqIndex_eq rows _ nonnegativeI presentI, seqIndex_eq rows _ (by omega) last]
    have firstRank := nonnegative rows[i.toNat]
    have lastRank := nonnegative rows[j.toNat]
    have weakOrder : rank rows[i.toNat] ≤ rank rows[j.toNat] := by omega
    exact weakOrder

/-- `leaf_le`, the contract of `compare_row_keys`, is the order that `OrderedRead.leaf_merge_unique` merges by. -/
theorem link_leaf_le (leftIid leftRow rightIid rightRow : Nat) :
    leaf_le leftIid leftRow rightIid rightRow ↔
      OrderedRead.leafOrder.le (leftIid, leftRow) (rightIid, rightRow) = true := by
  simp only [leaf_le, OrderedRead.leafOrder, Bool.or_eq_true, Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq] <;>
    omega

/-- The pending sort treats two keys as equal exactly when the merge can take either one first. -/
theorem link_leaf_tie (leftIid leftRow rightIid rightRow : Nat) :
    leaf_tie leftIid leftRow rightIid rightRow ↔
      OrderedRead.leafOrder.le (leftIid, leftRow) (rightIid, rightRow) = true ∧
      OrderedRead.leafOrder.le (rightIid, rightRow) (leftIid, leftRow) = true := by
  simp only [leaf_tie, OrderedRead.leafOrder, Bool.or_eq_true, Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq] <;>
    omega

#print axioms link_ordered
#print axioms link_leaf_le
#print axioms link_leaf_tie

end RTDB.Link.trie_leaf_merge
