import RTDB.Link.Generated
import RTDB.Read.PageBuilder

/-! The leaves that a flush writes cut the rows of the table. `format/src/trie/walk_step.rs` lists them. -/

namespace RTDB.Link.trie_insert

private theorem in_a_run (runs : List (List Nat)) (row : Nat) :
    (∃ i : Int, (0 ≤ i ∧ i < (runs.length : Int)) ∧ List.Mem row (seqIndex runs i)) ↔ ∃ run ∈ runs, row ∈ run := by
  constructor
  · rintro ⟨i, ⟨low, high⟩, has⟩
    have inside : i.toNat < runs.length := by omega
    rw [seqIndex, ite_eq_left low, List.getElem?_eq_getElem inside] at has
    exact ⟨runs[i.toNat], List.getElem_mem inside, has⟩
  · rintro ⟨run, member, has⟩
    obtain ⟨n, inside, same⟩ := List.getElem_of_mem member
    refine ⟨(n : Int), ⟨by omega, by omega⟩, ?_⟩
    rw [seqIndex, ite_eq_left (Int.natCast_nonneg n), Int.toNat_natCast, List.getElem?_eq_getElem inside]
    show row ∈ runs[n]
    rw [same]
    exact has

theorem link_cuts (runs : List (List Nat)) (rows : List Nat) :
    cuts runs rows ↔ RTDB.Read.PageBuilder.Cuts runs rows := by
  unfold cuts RTDB.Read.PageBuilder.Cuts
  constructor
  · intro held row
    exact Iff.trans (held row) (in_a_run runs row)
  · intro held row
    exact Iff.trans (held row) (in_a_run runs row).symm

#print axioms link_cuts

end RTDB.Link.trie_insert
