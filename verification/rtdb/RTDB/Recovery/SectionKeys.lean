import Std

/-! The section codec uses one byte for a field number and its wire type.
The low three bits select a number or a length-delimited value. -/

set_option autoImplicit false

namespace RTDB.Recovery.SectionKeys

def numberKey (n : UInt8) : UInt8 := UInt8.ofNat (8 * n.toNat)
def bytesKey (n : UInt8) : UInt8 := UInt8.ofNat (8 * n.toNat + 2)
def truth (b : Bool) : Nat := b.toNat

/-- On the supported range the key recovers both the field and the wire type. -/
theorem recover (n : UInt8) (small : n.toNat ≤ 15) :
    (numberKey n).toNat / 8 = n.toNat ∧ (numberKey n).toNat % 8 = 0 ∧
    (bytesKey n).toNat / 8 = n.toNat ∧ (bytesKey n).toNat % 8 = 2 := by
  simp only [numberKey, bytesKey, UInt8.toNat_ofNat']
  omega

theorem distinct (a b : UInt8) : numberKey a ≠ bytesKey b := by
  intro h
  have eq := congrArg UInt8.toNat h
  simp only [numberKey, bytesKey, UInt8.toNat_ofNat'] at eq
  omega

theorem canonical_bool (n : Nat) : (∃ b, truth b = n) ↔ n = 0 ∨ n = 1 := by
  simp [Bool.exists_bool, truth, eq_comm]

end RTDB.Recovery.SectionKeys
