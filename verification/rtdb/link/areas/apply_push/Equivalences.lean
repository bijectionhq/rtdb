import RTDB.Link.Generated
import RTDB.Query.OuterJoin

namespace RTDB.Link.apply_push

/-- `apply_push::selection_moves` is `ApplyKind.selectionMoves`. -/
theorem link_selection_moves (kind : RTDB.Query.OuterJoin.ApplyKind) (outer : Bool) :
    RTDB.Link.apply_push.selection_moves kind outer = RTDB.Query.OuterJoin.ApplyKind.selectionMoves kind outer := by
  cases kind <;> cases outer <;>
    simp [RTDB.Link.apply_push.selection_moves, RTDB.Query.OuterJoin.ApplyKind.selectionMoves]

#print axioms link_selection_moves

end RTDB.Link.apply_push
