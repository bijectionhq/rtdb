import RTDB.Link.Generated
import RTDB.Read.Fresh

namespace RTDB.Link.replica_admission

theorem link_confirm_barrier (appendedAt readAt : Nat) (exactFrame : Bool) :
    confirm_barrier appendedAt readAt exactFrame = RTDB.Read.Fresh.confirmBarrier appendedAt readAt exactFrame := by
  by_cases positive : 0 < appendedAt <;> by_cases matched : appendedAt = readAt <;>
    cases exactFrame <;> simp [confirm_barrier, RTDB.Read.Fresh.confirmBarrier, *]

end RTDB.Link.replica_admission
