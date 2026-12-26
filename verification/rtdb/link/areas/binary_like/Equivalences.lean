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

open RTDB.Query.BinaryLike in
theorem byte_step (token byte : UInt8) (pattern input : List UInt8) :
    matchesBytes (token :: pattern) (byte :: input) ↔
      (percent_spec token ∧
        (matchesBytes pattern (byte :: input) ∨ matchesBytes (token :: pattern) input)) ∨
      (consumes_spec token byte ∧ matchesBytes pattern input) := by
  rw [link_percent_spec, link_consumes_spec]
  exact cons_iff token byte pattern input

#print axioms link_percent_spec
#print axioms link_consumes_spec
#print axioms empty_pattern_tail
#print axioms byte_step

end RTDB.Link.binary_like
