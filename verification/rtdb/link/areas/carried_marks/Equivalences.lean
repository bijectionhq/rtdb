import RTDB.Link.Generated
import RTDB.Writer.FoldedCount

/-! `log/src/signed_time/carried_marks.rs` `covering`, the contract of `covers` in Verus area `carried_marks`, is Lean
`RTDB.Writer.FoldedCount.covers`. -/

namespace RTDB.Link.carried_marks

open RTDB.Writer

theorem index_at (marks : List Nat) (n : Nat) (inside : n < marks.length) :
    seqIndex marks (n : Int) = marks[n] := by
  simp [seqIndex, inside]

theorem link_covering (first last : Nat) (p : FoldedCount.Pending) :
    covering p.carried first last ↔ FoldedCount.covers first last p = true := by
  simp only [FoldedCount.covers, List.any_eq_true, Bool.and_eq_true, decide_eq_true_eq]
  constructor
  · intro ⟨i, held⟩
    have low : 0 ≤ i := by omega
    obtain ⟨n, rfl⟩ := Int.eq_ofNat_of_zero_le low
    have inside : n < p.carried.length := by omega
    have same := index_at p.carried n inside
    exact ⟨p.carried[n], List.getElem_mem inside, by omega, by omega⟩
  · intro ⟨x, there, low, high⟩
    obtain ⟨n, inside, same⟩ := List.getElem_of_mem there
    have here := index_at p.carried n inside
    exact ⟨(n : Int), by omega⟩

#print axioms link_covering

end RTDB.Link.carried_marks
