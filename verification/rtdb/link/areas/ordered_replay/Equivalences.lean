import RTDB.Link.Generated
import RTDB.Link.OrderedReplayModel

namespace RTDB.Link.ordered_replay

theorem link_classify_replay_block (next : Option (Int × Option Int)) (block rows : Int) :
    classify_replay_block next block rows = OrderedReplayModel.classifyBlock next block rows := by
  cases next with
  | none => simp [classify_replay_block, OrderedReplayModel.classifyBlock, optionNone]
  | some pair =>
    rcases pair with ⟨expectedBlock, expectedRows⟩
    by_cases empty : rows = 0
    · subst rows
      simp [classify_replay_block, OrderedReplayModel.classifyBlock, optionNone, optionValue]
    · simp [classify_replay_block, OrderedReplayModel.classifyBlock, empty, eq_comm, and_left_comm]

theorem link_replay_complete (exhausted : Bool) (observed expected : Int) :
    replay_complete exhausted observed expected ↔
      OrderedReplayModel.inventoryCovered exhausted observed expected := by
  rfl

#print axioms link_classify_replay_block
#print axioms link_replay_complete

end RTDB.Link.ordered_replay
