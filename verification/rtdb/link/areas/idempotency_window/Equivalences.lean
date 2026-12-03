import RTDB.Link.Generated
import RTDB.Core.Resolve
import RTDB.Core.History.Time

namespace RTDB.Link.idempotency_window

open RTDB.Core (Digest Pos Time)
open RTDB.Core.Resolve.Receipt (State Ticket admit retry_unverifiable_definite)

theorem link_redacted_retry {Value : Type} (state : State Value) (ticket : Ticket) (t : Time)
    (position : Pos) (expires : Time) (outcome : Value) (body : Digest)
    (stored : state ticket.key = some (.redacted position expires outcome)) (within : t < expires) :
    redacted_retry none ↔ admit state ticket t body = .unverifiable position := by
  have refused := (retry_unverifiable_definite state ticket t stored within body).1
  simp [redacted_retry, refused]

theorem link_advance_retry_clock (previous appended : Int) :
    advance_retry_clock previous appended = RTDB.Core.History.Time.retryClock previous appended := by
  change (if previous < appended then appended else previous) = max previous appended
  by_cases advances : previous < appended
  · rw [ite_eq_left advances, Int.max_eq_right (Int.le_of_lt advances)]
  · rw [ite_eq_right advances, Int.max_eq_left (Int.not_lt.mp advances)]

end RTDB.Link.idempotency_window
