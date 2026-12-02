import RTDB.Link.Generated
import RTDB.Core.Resolve

namespace RTDB.Link.idempotency_window

open RTDB.Core (Digest Pos Time)
open RTDB.Core.Resolve.Receipt (State Ticket admit retry_unverifiable_definite)

theorem link_redacted_retry {Value : Type} (state : State Value) (ticket : Ticket) (t : Time)
    (position : Pos) (expires : Time) (body : Digest)
    (stored : state ticket.key = some (.redacted position expires)) (within : t < expires) :
    redacted_retry none ↔ admit state ticket t body = .unverifiable position := by
  have outcome := (retry_unverifiable_definite state ticket t stored within body).1
  simp [redacted_retry, outcome]

end RTDB.Link.idempotency_window
