import RTDB.Link.Generated
import RTDB.Query.Relational

namespace RTDB.Link.lex_order

open RTDB.Query.Relational (bytesBefore)

/-- `lex::precedes` is `Relational.bytesBefore`. Verus `lex::before_is_precedes` proves `precedes` is `lex::before`,
the order `lex::compare` and every comparator proved against `before` decide, so byte order is one proved order
from the production comparator to the Lean law (`Relational.chunkDifference_sign` reads its sign). -/
theorem link_precedes : ∀ left right : List UInt8,
    RTDB.Link.lex_order.precedes left right ↔ bytesBefore left right
  | [], right => by
    rw [RTDB.Link.lex_order.precedes]
    cases right <;> simp [bytesBefore]
  | _ :: _, [] => by
    rw [RTDB.Link.lex_order.precedes]
    simp [bytesBefore]
  | first :: left, second :: right => by
    have ih := link_precedes left right
    rw [RTDB.Link.lex_order.precedes]
    simp [seqIndex, bytesBefore, ih]

#print axioms link_precedes

end RTDB.Link.lex_order
