/-! How a submission meets the flush cut in flight.

`writer/src/pipeline/writer/cut_action.rs` `CutAction::classify` (Verus area `retained_watch_ack`, link area
`cut_action`). A cut uploads its files, then the checkpoint naming them. A shutdown or move aborts it; a barrier
drains it; an erasing write or a control that changes what a checkpoint holds (floor raise, key reclamation, lineage
masks) drains only a checkpoint upload; everything else proceeds beside it.

The law the writer run relies on: no submission that changes a checkpoint's contents is dispatched while that
checkpoint uploads (`checkpoint_sees_no_concurrent_change`), and the decision is not trivially conservative: outside a
checkpoint upload such a submission proceeds (`erasure_proceeds_beside_files`).

The phase moves only by `next` (Rust `cut_next`, the contract of `CutPhase::next`): a cut begins its files in an idle
slot, advances to or within the checkpoint that names them, hands off to a successor's files while its segments drop,
or retires. The writer run begins a cut only through the idle slot `CutPhase::next` admits at `begin`, so a begin never
replaces a cut in flight (`begin_iff_idle`). Over every run from an idle slot, a checkpoint follows the files of its
own cut: a files phase lies after the run's last idle phase (`checkpoint_follows_files`). -/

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

/-! ## The phase machine -/

inductive Event where
  | begin
  | advance
  | handoff
  | retire
  deriving DecidableEq, Repr

/-- The phase after `event`, or `none` where the step is not one of a cut's. -/
def next (phase : Phase) (event : Event) : Option Phase :=
  match event with
  | .begin =>
    match phase with
    | .idle => some .files
    | .files | .checkpoint => none
  | .advance =>
    match phase with
    | .idle => none
    | .files | .checkpoint => some .checkpoint
  | .handoff =>
    match phase with
    | .checkpoint => some .files
    | .idle | .files => none
  | .retire => some .idle

/-- A begin is admitted exactly in an idle slot. -/
theorem begin_iff_idle (phase : Phase) : (next phase .begin).isSome = true ↔ phase = .idle := by
  cases phase <;> simp [next]

/-- A checkpoint is entered only from its files or an earlier checkpoint step. -/
theorem checkpoint_from {phase : Phase} {event : Event} (stepped : next phase event = some .checkpoint) :
    phase = .files ∨ phase = .checkpoint := by
  cases phase <;> cases event <;> simp [next] at stepped ⊢

/-- Files are entered only by a begin in an idle slot or by a hand-off from a checkpoint step. -/
theorem files_from {phase : Phase} {event : Event} (stepped : next phase event = some .files) :
    (phase = .idle ∧ event = .begin) ∨ (phase = .checkpoint ∧ event = .handoff) := by
  cases phase <;> cases event <;> simp [next] at stepped ⊢

/-- The phases a run visited, newest first, from an idle slot by the steps of `next`. -/
inductive Reachable : List Phase → Prop where
  | start : Reachable [.idle]
  | step {phase after : Phase} {earlier : List Phase} (event : Event) :
      Reachable (phase :: earlier) → next phase event = some after → Reachable (after :: phase :: earlier)

/-- Whether a files phase lies in `history` (newest first) after its last idle phase. -/
def filesSinceIdle : List Phase → Bool
  | [] => false
  | .idle :: _ => false
  | .files :: _ => true
  | .checkpoint :: earlier => filesSinceIdle earlier

/-- Every checkpoint a run reaches follows the files of its own cut: between the run's last idle phase and the
checkpoint lies a files phase. -/
theorem checkpoint_follows_files {history earlier : List Phase} (run : Reachable history)
    (top : history = .checkpoint :: earlier) : filesSinceIdle earlier = true := by
  induction run generalizing earlier with
  | start => cases top
  | @step phase after before event _ stepped ih =>
    cases top
    rcases checkpoint_from stepped with rfl | rfl
    · rfl
    · simpa [filesSinceIdle] using ih (earlier := before) rfl

/-- The law is not vacuous: a run from an idle slot reaches a checkpoint, through its files. -/
theorem checkpoint_reachable : Reachable [.checkpoint, .files, .idle] :=
  .step .advance (.step .begin .start rfl) rfl

/-- Fault control: an idle slot never advances, and a checkpoint straight after it would have no files since the
last idle phase. -/
theorem checkpoint_without_files_refused : next .idle .advance = none ∧ filesSinceIdle [.idle] = false :=
  ⟨rfl, rfl⟩

end RTDB.Writer.CutAdmission
