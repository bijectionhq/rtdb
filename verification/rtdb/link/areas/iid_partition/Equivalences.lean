import RTDB.Link.Generated
import RTDB.Repr.Layout.WirePaths

namespace RTDB.Link.iid_partition

open RTDB.Repr.Layout.WirePaths

theorem link_valid_path (bytes : List UInt8) :
    valid_path bytes ↔ boundedEncodedPath (bytes.map UInt8.toNat) := by
  rw [bounded_encoded_path_iff]
  unfold valid_path
  simp only [List.length_map, List.forall_mem_iff_forall_getElem, List.getElem_map]
  constructor
  · rintro ⟨length, digits⟩
    refine ⟨length, fun index bound => ?_⟩
    have legal := digits (index : Int) ⟨Int.natCast_nonneg _, Int.ofNat_lt.mpr bound⟩
    rw [seqIndex, ite_eq_left (Int.natCast_nonneg _), Int.toNat_natCast,
      List.getElem?_eq_getElem bound] at legal
    exact UInt8.lt_iff_toNat_lt.mp legal
  · rintro ⟨length, digits⟩
    refine ⟨length, fun index ⟨nonnegative, bound⟩ => ?_⟩
    have present : index.toNat < bytes.length := by omega
    rw [seqIndex, ite_eq_left nonnegative, List.getElem?_eq_getElem present]
    exact UInt8.lt_iff_toNat_lt.mpr (digits index.toNat present)

#print axioms link_valid_path

end RTDB.Link.iid_partition
