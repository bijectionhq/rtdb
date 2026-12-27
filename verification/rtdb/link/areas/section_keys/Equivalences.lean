import RTDB.Link.Generated
import RTDB.Recovery.SectionKeys

namespace RTDB.Link.section_keys

open RTDB.Recovery.SectionKeys

theorem link_number_key (n : UInt8) : number_key n = numberKey n := by
  apply UInt8.toNat_inj.mp
  simp only [number_key, numberKey, UInt8.toNat_ofNat', clipUnsigned]
  omega

theorem link_bytes_key (n : UInt8) : bytes_key n = bytesKey n := by
  apply UInt8.toNat_inj.mp
  simp only [bytes_key, bytesKey, UInt8.toNat_ofNat', clipUnsigned]
  omega

theorem link_truth (held : Bool) : truth held = RTDB.Recovery.SectionKeys.truth held := by
  cases held <;> rfl

#print axioms link_number_key
#print axioms link_bytes_key
#print axioms link_truth

end RTDB.Link.section_keys
