import RTDB.Link.Generated
import RTDB.Query.BinaryLike

namespace RTDB.Link.binary_like

theorem link_percent_spec (token : UInt8) :
    percent_spec token ↔ RTDB.Query.BinaryLike.isPercent token := by
  rfl

theorem link_consumes_spec (token byte : UInt8) :
    consumes_spec token byte ↔ RTDB.Query.BinaryLike.consumesByte token byte := by
  rfl

theorem empty_pattern_tail (pattern : List UInt8) :
    RTDB.Query.BinaryLike.matchesBytes pattern [] ↔ ∀ token ∈ pattern, percent_spec token := by
  simp only [RTDB.Query.BinaryLike.empty_iff, link_percent_spec]

#print axioms link_percent_spec
#print axioms link_consumes_spec
#print axioms empty_pattern_tail

end RTDB.Link.binary_like
