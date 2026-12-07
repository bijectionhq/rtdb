import RTDB.Link.Generated
import RTDB.Read.Fresh
import RTDB.Log.Kafka

namespace RTDB.Link.replica_admission

theorem link_confirm_barrier (appendedAt readAt : Nat) (exactFrame : Bool) :
    confirm_barrier appendedAt readAt exactFrame = RTDB.Read.Fresh.confirmBarrier appendedAt readAt exactFrame := by
  by_cases positive : 0 < appendedAt <;> by_cases matched : appendedAt = readAt <;>
    cases exactFrame <;> simp [confirm_barrier, RTDB.Read.Fresh.confirmBarrier, *]

theorem link_fences_superseded (highest observed : Int) :
    fences_superseded highest observed ↔ RTDB.Log.Kafka.staleTerm highest observed :=
  Iff.rfl

end RTDB.Link.replica_admission
