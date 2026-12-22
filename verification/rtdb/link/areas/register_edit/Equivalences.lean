import RTDB.Link.Generated
import RTDB.System.Multi.RegisteredDrop

/-! The contract of `RootRegister::edited` over the covered cuts. An entry of
the Lean register stands for its cut, so the generated definition on two lists
of cuts is `Kept` on the two lists of entries. -/

namespace RTDB.Link.register_edit

open RTDB.System.Multi.RegisteredDrop

theorem indexed (cuts : List Nat) {index : Int} (nonnegative : 0 ≤ index)
    (present : index.toNat < cuts.length) : seqIndex cuts index = cuts[index.toNat] := by
  rw [seqIndex, ite_eq_left nonnegative, List.getElem?_eq_getElem present]
  rfl

theorem link_cuts_kept {D : Type} (old next : List (Entry D)) :
    cuts_kept (old.map Entry.cut) (next.map Entry.cut) ↔
      Kept (fun e => e ∈ old) (fun e => e ∈ next) := by
  unfold cuts_kept
  constructor
  · intro contract e there
    obtain ⟨i, bound, same⟩ := List.mem_iff_getElem.mp there
    have inside : i < (old.map Entry.cut).length := by
      rw [List.length_map]
      exact bound
    obtain ⟨j, ⟨nonnegative, below⟩, beyond⟩ :=
      contract (i : Int) ⟨Int.natCast_nonneg _, Int.ofNat_lt.mpr inside⟩
    have present : j.toNat < (next.map Entry.cut).length := by omega
    have within : j.toNat < next.length := by
      rw [List.length_map] at present
      exact present
    have held := indexed (old.map Entry.cut) (index := (i : Int)) (Int.natCast_nonneg _)
      (by rw [Int.toNat_natCast]; exact inside)
    rw [held, indexed (next.map Entry.cut) nonnegative present,
      List.getElem_map, List.getElem_map] at beyond
    refine ⟨next[j.toNat], List.getElem_mem within, ?_⟩
    rw [← same]
    exact beyond
  · intro contract i range
    obtain ⟨nonnegative, below⟩ := range
    have inside : i.toNat < (old.map Entry.cut).length := by omega
    have bound : i.toNat < old.length := by
      rw [List.length_map] at inside
      exact inside
    obtain ⟨further, there, beyond⟩ := contract old[i.toNat] (List.getElem_mem bound)
    obtain ⟨j, within, same⟩ := List.mem_iff_getElem.mp there
    have present : j < (next.map Entry.cut).length := by
      rw [List.length_map]
      exact within
    refine ⟨(j : Int), ⟨Int.natCast_nonneg _, Int.ofNat_lt.mpr present⟩, ?_⟩
    have kept := indexed (next.map Entry.cut) (index := (j : Int)) (Int.natCast_nonneg _)
      (by rw [Int.toNat_natCast]; exact present)
    rw [indexed (old.map Entry.cut) nonnegative inside, kept,
      List.getElem_map, List.getElem_map]
    rw [← same] at beyond
    exact beyond

#print axioms link_cuts_kept

end RTDB.Link.register_edit
