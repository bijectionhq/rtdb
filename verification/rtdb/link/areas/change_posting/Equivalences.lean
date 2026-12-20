import RTDB.Link.Generated
import RTDB.Core.ChangePosting

namespace RTDB.Link.change_posting

open RTDB.Core.ChangePosting

theorem link_ordered_spec (xs : Bytes) : ordered_spec xs = ordered xs := by
  induction xs with
  | nil => rw [ordered_spec]; rfl
  | cons x xs ih =>
    rw [ordered_spec, ordered]
    by_cases zero : x = 0 <;> simp [seqIndex, zero, ih]

private theorem clip_byte (n : Nat) :
    UInt8.ofNat (clipUnsigned 8 (n : Int)) = UInt8.ofNat (n % 256) := by
  have eq : clipUnsigned 8 (n : Int) = n % 256 := by
    change ((n : Int) % 256).toNat = _
    omega
  rw [eq]

theorem link_position_spec (p : Nat) : position_spec p = stamp p := by
  simp only [position_spec, clip_byte, stamp, unsigned, Nat.div_div_eq_div_mul]
  rfl

theorem link_changes_key_spec (place : Bytes) (position : Nat) (id : Bytes) :
    changes_key_spec place position id = key place position id := by
  rw [changes_key_spec, link_ordered_spec, link_position_spec, key, List.append_assoc]

theorem link_published_spec {Table : Type} [Nonempty Table] (changes : Table) (place : Bytes)
    (position : Nat) (id storage : Bytes) (index : Table) (posted row atPlace : Bytes) :
    published_spec changes place position id storage index posted row atPlace ↔
      published changes place position id storage index posted row atPlace := by
  simp only [published_spec, published_iff, link_changes_key_spec, and_assoc]

end RTDB.Link.change_posting
