import RTDB.Link.Generated
import RTDB.Writer.CutAdmission
import RTDB.Writer.AppendWitness

/-! How a submission meets the flush cut in flight. `writer/src/pipeline/writer/cut_action.rs`
`cut_action`, the contract of `CutAction::classify` in Verus area `retained_watch_ack`, is Lean
`RTDB.Writer.CutAdmission.classify`; the enums map one to one. -/

namespace RTDB.Link.cut_action

open RTDB.Writer

def kindOf : CutAdmission.Kind → CutSubmissionKind
  | .shutdownOrMove => .ShutdownOrMove
  | .barrierAfterCut => .BarrierAfterCut
  | .erasureWrite => .ErasureWrite
  | .checkpointSensitiveControl => .CheckpointSensitiveControl
  | .other => .Other

def phaseOf : CutAdmission.Phase → CutPhase
  | .idle => .Idle
  | .files => .Files
  | .checkpoint => .Checkpoint

def actionOf : CutAdmission.Action → CutAction
  | .abortAndWithdrawWaiting => .AbortAndWithdrawWaiting
  | .drainBeforeDispatch => .DrainBeforeDispatch
  | .proceedConcurrently => .ProceedConcurrently

theorem link_cut_action (kind : CutAdmission.Kind) (phase : CutAdmission.Phase) :
    cut_action (kindOf kind) (phaseOf phase) = actionOf (CutAdmission.classify kind phase) := by
  cases kind <;> cases phase <;> rfl

#print axioms link_cut_action

/-! When a write takes the append's witness interval as its commit time: `writer/src/pipeline/writer/witness_time.rs`
`witness_time`, the contract of `WitnessTime::of`, is Lean `RTDB.Writer.AppendWitness.time`; times are the signed
`Timestamp` values. -/

def timeOf : AppendWitness.Time → WitnessTime
  | .refused => .Refused
  | .open => .Open
  | .keyedAtLower => .KeyedAtLower

theorem link_witness_time (before horizon : Option Int) (lower ceiling : Int) :
    witness_time before horizon lower ceiling = timeOf (AppendWitness.time before horizon lower ceiling) := by
  cases before <;> cases horizon <;>
    simp only [witness_time, witness_horizon, AppendWitness.time, AppendWitness.timeUnder,
      AppendWitness.unwitnessed] <;>
    (repeat' split) <;> first | rfl | (exfalso; omega)

#print axioms link_witness_time

end RTDB.Link.cut_action
