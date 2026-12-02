import RTDB.Link.Generated
import RTDB.Read.Fresh

namespace RTDB.Link.replica_admission

theorem link_confirm_barrier (appendedAt readAt : Nat) (exactFrame : Bool) :
    confirm_barrier appendedAt readAt exactFrame = RTDB.Read.Fresh.confirmBarrier appendedAt readAt exactFrame := by
  simp [confirm_barrier, RTDB.Read.Fresh.confirmBarrier, and_assoc]

end RTDB.Link.replica_admission
