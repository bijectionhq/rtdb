import RTDB.Link.Generated
import RTDB.Query.OuterJoin

namespace RTDB.Link.join_push

/-- `join_push::null_extends` is `OuterJoin.nullExtends`. -/
theorem link_null_extends (preserved : RTDB.Query.OuterJoin.Preserved) (left : Bool) :
    RTDB.Link.join_push.null_extends preserved left = RTDB.Query.OuterJoin.nullExtends preserved left := by
  cases preserved <;> cases left <;> rfl

/-- `join_push::pushes_into` is `OuterJoin.pushesInto`. -/
theorem link_pushes_into (preserved : RTDB.Query.OuterJoin.Preserved) (left : Bool) :
    RTDB.Link.join_push.pushes_into preserved left = RTDB.Query.OuterJoin.pushesInto preserved left := by
  cases preserved <;> cases left <;> rfl

/-- `join_push::condition_pushes_into` is `OuterJoin.conditionPushesInto`. -/
theorem link_condition_pushes_into (preserved : RTDB.Query.OuterJoin.Preserved) (left : Bool) :
    RTDB.Link.join_push.condition_pushes_into preserved left =
      RTDB.Query.OuterJoin.conditionPushesInto preserved left := by
  cases preserved <;> cases left <;> rfl

#print axioms link_null_extends
#print axioms link_pushes_into
#print axioms link_condition_pushes_into

end RTDB.Link.join_push
