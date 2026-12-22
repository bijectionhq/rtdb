import RTDB.Link.Generated
import RTDB.System.SuccessorCut

/-! A writer's acknowledged end. `writer/src/pipeline/writer/stages/publish_order.rs` `ack_move`, the step
`ConfirmedNow::acknowledge` takes (Verus area `retained_watch_ack`), is Lean `RTDB.System.SuccessorCut.ackMove`; Verus
`acked_end` is its left fold, as Lean `ackedEnd` is the left fold of `ackMove`, so `final_acknowledgement` in both
speaks of one end. -/

namespace RTDB.Link.acknowledged_end

open RTDB.System

theorem link_ack_move (epoch prior : Nat) (serving : Option Nat) (through groupEpoch : Nat) :
    ack_move epoch prior serving through groupEpoch =
      SuccessorCut.ackMove epoch prior (SuccessorCut.AckStep.mk serving through groupEpoch) := by
  unfold ack_move SuccessorCut.ackMove
  (repeat' split) <;> simp_all

#print axioms link_ack_move

/-- The left fold of the linked step is Lean's `ackedEnd`: Verus `acked_end` folds `ack_move` over its run from the
last step back, which is the same left fold. -/
theorem link_acked_end (start epoch : Nat) (run : List SuccessorCut.AckStep) :
    run.foldl (fun prior step => ack_move epoch prior step.serving step.through step.epoch) start =
      SuccessorCut.ackedEnd start epoch run := by
  unfold SuccessorCut.ackedEnd
  congr 1
  funext prior step
  exact link_ack_move epoch prior step.serving step.through step.epoch

#print axioms link_acked_end

end RTDB.Link.acknowledged_end
