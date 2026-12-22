/-! How a submission meets the flush cut in flight.

`writer/src/pipeline/writer/cut_action.rs` `CutAction::classify` (Verus area `retained_watch_ack`, link area
`cut_action`). A cut uploads its files, then the checkpoint naming them. A shutdown or move aborts it; a barrier
drains it; an erasing write or a control that changes what a checkpoint holds (floor raise, key reclamation, lineage
masks) drains only a checkpoint upload; everything else proceeds beside it.

The law the writer run relies on: no submission that changes a checkpoint's contents is dispatched while that
checkpoint uploads (`checkpoint_sees_no_concurrent_change`), and the decision is not trivially conservative: outside a
checkpoint upload such a submission proceeds (`erasure_proceeds_beside_files`). -/

set_option autoImplicit false

namespace RTDB.Writer.CutAdmission

inductive Phase where
  | idle
  | files
  | checkpoint
  deriving DecidableEq, Repr

inductive Kind where
  | shutdownOrMove
  | barrierAfterCut
  | erasureWrite
  | checkpointSensitiveControl
  | other
  deriving DecidableEq, Repr

inductive Action where
  | abortAndWithdrawWaiting
  | drainBeforeDispatch
  | proceedConcurrently
  deriving DecidableEq, Repr

/-- Whether a submission of `kind` changes what a checkpoint holds. -/
def Kind.changesCheckpoint : Kind → Bool
  | .erasureWrite | .checkpointSensitiveControl => true
  | _ => false

def classify (kind : Kind) (phase : Phase) : Action :=
  match kind with
  | .shutdownOrMove => .abortAndWithdrawWaiting
  | .barrierAfterCut => .drainBeforeDispatch
  | .erasureWrite | .checkpointSensitiveControl =>
    match phase with
    | .checkpoint => .drainBeforeDispatch
    | .idle | .files => .proceedConcurrently
  | .other => .proceedConcurrently

/-- A submission that changes what a checkpoint holds never runs beside a checkpoint upload. -/
theorem checkpoint_sees_no_concurrent_change {kind : Kind} (changes : kind.changesCheckpoint = true) :
    classify kind .checkpoint ≠ .proceedConcurrently := by
  cases kind <;> simp_all [Kind.changesCheckpoint, classify]

/-- Only a shutdown or move aborts the cut. -/
theorem aborts_iff (kind : Kind) (phase : Phase) :
    classify kind phase = .abortAndWithdrawWaiting ↔ kind = .shutdownOrMove := by
  cases kind <;> cases phase <;> simp [classify]

/-- A barrier never runs beside a cut. -/
theorem barrier_drains (phase : Phase) : classify .barrierAfterCut phase = .drainBeforeDispatch := rfl

/-- Fault control: the drain is confined to the checkpoint upload; an erasing write proceeds beside a file upload. -/
theorem erasure_proceeds_beside_files : classify .erasureWrite .files = .proceedConcurrently := rfl

end RTDB.Writer.CutAdmission
