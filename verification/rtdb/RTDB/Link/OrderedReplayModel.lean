import Std

namespace RTDB.Link.OrderedReplayModel

/-- Ignore an empty block before the first pending block.
Consume a pending block only when its coordinate and positive row count match. -/
def classifyBlock (next : Option (Int × Option Int)) (block rows : Int) : Option Bool :=
  match next with
  | none => if rows = 0 then some false else none
  | some (expectedBlock, expectedRows) =>
    if rows = 0 ∧ block < expectedBlock then some false
    else if block = expectedBlock ∧ 0 < rows ∧ expectedRows = some rows then some true
    else none

def inventoryCovered (exhausted : Bool) (observed expected : Int) : Prop :=
  exhausted = true ∧ observed = expected

end RTDB.Link.OrderedReplayModel
