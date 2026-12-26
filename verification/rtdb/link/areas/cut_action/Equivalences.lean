import RTDB.Link.Generated
import RTDB.Writer.CutAdmission
import RTDB.Writer.AppendWitness
import RTDB.System.Compose.ProductionSteps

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

/-! The phase machine: `cut_next`, the contract of `CutPhase::next`, is Lean `RTDB.Writer.CutAdmission.next`. -/

def eventOf : CutAdmission.Event -> CutEvent
  | .begin => .Begin
  | .advance => .Advance
  | .handoff => .Handoff
  | .retire => .Retire

theorem link_cut_next (phase : CutAdmission.Phase) (event : CutAdmission.Event) :
    cut_next (phaseOf phase) (eventOf event) = (CutAdmission.next phase event).map phaseOf := by
  cases phase <;> cases event <;> rfl

#print axioms link_cut_next

/-- The deployed cut step runs `cut_next`: a production cut move (`Compose.ProductionSteps.Moves.cut`) takes the cut
to the phase `cut_next` admits for its event. -/
theorem production_cut_step {Value : Type} {backend : RTDB.System.Compose.Backend Value}
    {d e : RTDB.System.Compose.ProductionSteps.Deployed backend} {node : RTDB.System.Compose.NodeId}
    {db : RTDB.System.Compose.DatabaseId} {ev : CutAdmission.Event}
    (moved : RTDB.System.Compose.ProductionSteps.Moves d (.cut node db ev) e) :
    cut_next (phaseOf (d.cuts node db)) (eventOf ev) = some (phaseOf (e.cuts node db)) := by
  cases moved with
  | cut _ stepped => simp [link_cut_next, stepped]

#print axioms production_cut_step

/-! When a write takes the append's witness interval as its commit time: `writer/src/pipeline/writer/witness_time.rs`
`witness_time`, the contract of `WitnessTime::of`, is Lean `RTDB.Writer.AppendWitness.time`; times are the signed
`Timestamp` values. -/

def timeOf : AppendWitness.Time → WitnessTime
  | .refused => .Refused
  | .open => .Open
  | .keyedAtLower => .KeyedAtLower

theorem link_may_probe_spec (ordinary publication fence rawStart rawEnd effectiveStart : Bool) :
    may_probe_spec ordinary publication fence rawStart rawEnd effectiveStart ↔
      AppendWitness.mayProbe ordinary publication fence rawStart rawEnd effectiveStart := by
  simp [may_probe_spec, AppendWitness.mayProbe, and_assoc]

theorem link_receipt_absent_spec {T E : Type} [Nonempty T] [Nonempty E]
    (lookup : Except E (Option T)) :
    receipt_absent_spec lookup ↔ AppendWitness.receiptAbsent lookup := by
  cases lookup with
  | error => simp [receipt_absent_spec, AppendWitness.receiptAbsent]
  | ok row => cases row <;> simp [receipt_absent_spec, AppendWitness.receiptAbsent]

theorem link_witness_time (before horizon : Option Int) (lower ceiling : Int) :
    witness_time before horizon lower ceiling = timeOf (AppendWitness.time before horizon lower ceiling) := by
  cases before with
  | none =>
    cases horizon with
    | none => rfl
    | some h =>
      simp only [witness_time, witness_horizon, AppendWitness.time, AppendWitness.timeUnder, AppendWitness.unwitnessed]
      by_cases h1 : (-9223372036854775808 : Int) < lower ∧ ceiling < h <;> simp [h1, timeOf]
  | some b =>
    simp only [witness_time, AppendWitness.time]
    by_cases hb : b ≤ ceiling
    · simp [hb, timeOf]
    · simp only [hb, ↓reduceIte]
      cases horizon with
      | none => rfl
      | some h =>
        simp only [witness_horizon, AppendWitness.timeUnder, AppendWitness.unwitnessed]
        by_cases h1 : (-9223372036854775808 : Int) < lower ∧ ceiling < h <;> simp [h1, timeOf]

#print axioms link_witness_time
#print axioms link_may_probe_spec
#print axioms link_receipt_absent_spec
#print axioms AppendWitness.open_time_requires_a_miss

end RTDB.Link.cut_action
