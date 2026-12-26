import RTDB.Link.Generated
import RTDB.Query.OuterJoin

namespace RTDB.Link.join_push

/-- `join_push::null_extends` is `OuterJoin.nullExtends`. -/
theorem link_null_extends (preserved : RTDB.Query.OuterJoin.Preserved) (left : Bool) :
    RTDB.Link.join_push.null_extends preserved left = RTDB.Query.OuterJoin.nullExtends preserved left := by
  cases preserved <;> cases left <;>
    simp [RTDB.Link.join_push.null_extends, RTDB.Link.join_push.null_extended, RTDB.Query.OuterJoin.nullExtends]

/-- `join_push::pushes_into` is `OuterJoin.pushesInto`. -/
theorem link_pushes_into (preserved : RTDB.Query.OuterJoin.Preserved) (left : Bool) :
    RTDB.Link.join_push.pushes_into preserved left = RTDB.Query.OuterJoin.pushesInto preserved left := by
  cases preserved <;> cases left <;>
    simp [RTDB.Link.join_push.pushes_into, RTDB.Link.join_push.null_extended, RTDB.Query.OuterJoin.pushesInto, RTDB.Query.OuterJoin.nullExtends]

/-- `join_push::condition_pushes_into` is `OuterJoin.conditionPushesInto`. -/
theorem link_condition_pushes_into (preserved : RTDB.Query.OuterJoin.Preserved) (left : Bool) :
    RTDB.Link.join_push.condition_pushes_into preserved left =
      RTDB.Query.OuterJoin.conditionPushesInto preserved left := by
  cases preserved <;> cases left <;>
    simp [RTDB.Link.join_push.condition_pushes_into, RTDB.Link.join_push.null_extended, RTDB.Query.OuterJoin.nullExtends,
      RTDB.Query.OuterJoin.pushesInto, RTDB.Query.OuterJoin.conditionPushesInto]

/-- `join_push::preserved` is `JoinKind.preserved`. -/
theorem link_preserved (kind : RTDB.Query.OuterJoin.JoinKind) :
    RTDB.Link.join_push.preserved kind = RTDB.Query.OuterJoin.JoinKind.preserved kind := by
  cases kind <;> rfl

/-- `join_push::condition_keeps` is `JoinKind.conditionKeeps`. -/
theorem link_condition_keeps (kind : RTDB.Query.OuterJoin.JoinKind) :
    RTDB.Link.join_push.condition_keeps kind = RTDB.Query.OuterJoin.JoinKind.conditionKeeps kind := by
  cases kind <;> rfl

/-- `join_push::extends_side` is `JoinKind.extendsSide`. -/
theorem link_extends_side (kind : RTDB.Query.OuterJoin.JoinKind) (left : Bool) :
    RTDB.Link.join_push.extends_side kind left = RTDB.Query.OuterJoin.JoinKind.extendsSide kind left := by
  cases kind <;> cases left <;>
    simp [RTDB.Link.join_push.extends_side, RTDB.Link.join_push.preserved_of, RTDB.Link.join_push.null_extended,
      RTDB.Query.OuterJoin.nullExtends, RTDB.Query.OuterJoin.JoinKind.extendsSide, RTDB.Query.OuterJoin.JoinKind.preserved]

/-- `join_push::selection_moves` is `JoinKind.selectionMoves`. -/
theorem link_selection_moves (kind : RTDB.Query.OuterJoin.JoinKind) (left : Bool) :
    RTDB.Link.join_push.selection_moves kind left = RTDB.Query.OuterJoin.JoinKind.selectionMoves kind left := by
  cases kind <;> cases left <;>
    simp [RTDB.Link.join_push.selection_moves, RTDB.Link.join_push.preserved_of, RTDB.Link.join_push.null_extended,
      RTDB.Query.OuterJoin.nullExtends, RTDB.Query.OuterJoin.pushesInto, RTDB.Query.OuterJoin.JoinKind.selectionMoves,
      RTDB.Query.OuterJoin.JoinKind.preserved]

/-- `join_push::condition_moves` is `JoinKind.conditionMoves`. -/
theorem link_condition_moves (kind : RTDB.Query.OuterJoin.JoinKind) (left : Bool) :
    RTDB.Link.join_push.condition_moves kind left = RTDB.Query.OuterJoin.JoinKind.conditionMoves kind left := by
  cases kind <;> cases left <;>
    simp [RTDB.Link.join_push.condition_moves, RTDB.Link.join_push.condition_kept_of, RTDB.Link.join_push.preserved_of,
      RTDB.Link.join_push.null_extended, RTDB.Query.OuterJoin.nullExtends, RTDB.Query.OuterJoin.pushesInto,
      RTDB.Query.OuterJoin.conditionPushesInto, RTDB.Query.OuterJoin.JoinKind.conditionMoves, RTDB.Query.OuterJoin.JoinKind.conditionKeeps,
      RTDB.Query.OuterJoin.JoinKind.preserved]

/-- `join_push::filter_passes` is `JoinKind.filterPasses`. -/
theorem link_filter_passes (kind : RTDB.Query.OuterJoin.JoinKind) (left : Bool) :
    RTDB.Link.join_push.filter_passes kind left = RTDB.Query.OuterJoin.JoinKind.filterPasses kind left := by
  cases kind <;> cases left <;>
    simp [RTDB.Link.join_push.filter_passes, RTDB.Query.OuterJoin.JoinKind.filterPasses]

/-- `join_push::of_mark` is `JoinKind.ofMark`. -/
theorem link_of_mark (negated : Bool) :
    RTDB.Link.join_push.of_mark negated = RTDB.Query.OuterJoin.JoinKind.ofMark negated := by
  cases negated <;> rfl

/-- `join_push::mark_joins` is `markJoins`. -/
theorem link_mark_joins (negated certain : Bool) :
    RTDB.Link.join_push.mark_joins negated certain = RTDB.Query.OuterJoin.markJoins negated certain := by
  cases negated <;> cases certain <;>
    simp [RTDB.Link.join_push.mark_joins, RTDB.Query.OuterJoin.markJoins]

theorem link_inherits_equalities (kind : RTDB.Query.OuterJoin.JoinKind) :
    RTDB.Link.join_push.inherits_equalities kind ↔ kind.inheritsEqualities = true := by
  cases kind <;> simp [RTDB.Link.join_push.inherits_equalities, RTDB.Query.OuterJoin.JoinKind.inheritsEqualities]

#print axioms link_null_extends
#print axioms link_inherits_equalities
#print axioms link_pushes_into
#print axioms link_condition_pushes_into
#print axioms link_preserved
#print axioms link_condition_keeps
#print axioms link_extends_side
#print axioms link_selection_moves
#print axioms link_condition_moves
#print axioms link_filter_passes
#print axioms link_of_mark
#print axioms link_mark_joins

end RTDB.Link.join_push
