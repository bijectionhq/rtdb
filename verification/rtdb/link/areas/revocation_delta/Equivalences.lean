import RTDB.Link.Generated
import RTDB.Read.RevocationDelta

namespace RTDB.Link.revocation_delta

theorem link_preserves (observed : Option Bool) :
    preserves observed ↔ RTDB.Read.RevocationDelta.preserved observed := by
  cases observed with
  | none => simp [preserves, RTDB.Read.RevocationDelta.preserved]
  | some value => cases value <;> simp [preserves, RTDB.Read.RevocationDelta.preserved]

#print axioms link_preserves

end RTDB.Link.revocation_delta
