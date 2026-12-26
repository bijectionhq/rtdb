import RTDB.Link.Generated
import RTDB.Read.RowPrecedence

namespace RTDB.Link.row_precedence

theorem link_follows (heldTime : Int) (heldBucket heldOrdinal : Nat)
    (time : Int) (bucket ordinal : Nat) :
    follows heldTime heldBucket heldOrdinal time bucket ordinal ↔
      RTDB.Read.RowPrecedence.later heldTime heldBucket heldOrdinal time bucket ordinal := by
  rfl

#print axioms link_follows

end RTDB.Link.row_precedence
