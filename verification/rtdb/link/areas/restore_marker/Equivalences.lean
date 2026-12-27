import RTDB.Link.Generated
import RTDB.Read.RestoreMarker

namespace RTDB.Link.restore_marker

theorem link_restored_spec (cap position : Option Nat) (time : Option Int) :
    restored_spec cap position time = RTDB.Read.RestoreMarker.decode cap position time := by
  cases cap <;> cases position <;> rfl

#print axioms link_restored_spec

end RTDB.Link.restore_marker
