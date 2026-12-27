import RTDB.Link.Generated
import RTDB.Recovery.CanonicalPages

/-! `scalar/src/varint.rs` `bytes`, which Verus area `varint` proves that `append` writes and that `consume` reads back, is
Lean `RTDB.Recovery.CanonicalPages.varintBytes`. Lean writes a byte as a natural. -/

namespace RTDB.Link.canonical_number

open RTDB.Recovery

theorem byte_value (n : Nat) (small : n < 256) : (UInt8.ofNat (clipUnsigned 8 (n : Int))).toNat = n := by
  rw [clipUnsigned_nat 8 n (by omega), UInt8.toNat_ofNat']
  omega

theorem link_bytes (n : Nat) : (bytes n).map UInt8.toNat = CanonicalPages.varintBytes n := by
  induction n using Nat.strongRecOn with
  | ind n shorter =>
    rw [bytes, CanonicalPages.varintBytes]
    by_cases small : n < 128
    · have last := byte_value n (by omega)
      simp [small, last]
    · have low := byte_value (128 + n % 128) (by omega)
      push_cast at low
      simp [small, low, shorter (n / 128) (by omega)]

#print axioms link_bytes

end RTDB.Link.canonical_number
