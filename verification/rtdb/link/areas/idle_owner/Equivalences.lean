import RTDB.Link.Generated
import RTDB.Cell.IdleOwner

namespace RTDB.Link.idle_owner

open RTDB.Cell

theorem link_idle_request_spec (terminal : Bool) (home after applied through : Nat) :
    idle_request_spec terminal home after applied through ↔ IdleOwner.eligible terminal home after applied through := by
  cases terminal <;> simp [idle_request_spec, IdleOwner.eligible, and_assoc]

theorem link_idle_advance_spec (applied : Nat) (mark : Option Nat) :
    idle_advance_spec applied mark ↔ IdleOwner.advances applied mark := by
  cases mark <;> simp [idle_advance_spec, IdleOwner.advances]

theorem link_idle_retry_spec (peerIo : Bool) (tried attempts : Nat) :
    idle_retry_spec peerIo tried attempts ↔ IdleOwner.mayRetry peerIo tried attempts := by
  cases peerIo <;> simp [idle_retry_spec, IdleOwner.mayRetry] <;> omega

#print axioms link_idle_request_spec
#print axioms link_idle_advance_spec
#print axioms link_idle_retry_spec

end RTDB.Link.idle_owner
