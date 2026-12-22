#![allow(unexpected_cfgs)]

//! How a submission meets the flush cut in flight.
//!
//! A cut uploads the files of its tables first ([`CutPhase::Files`]), then the checkpoint that names them
//! ([`CutPhase::Checkpoint`]). The writer run classifies every submission against the phase ([`CutAction::classify`]):
//! a shutdown or a move aborts the cut and withdraws what waits on it; a barrier (a flush, a park, an after-cut
//! publication, idle owner time, a receipt witness) drains the cut before it runs; a write that erases and a control
//! that changes what a checkpoint holds (a floor raise, key reclamation, lineage masks) drain only a checkpoint upload,
//! so the checkpoint never names state such a submission changed beside it (`checkpoint_sees_no_concurrent_change`);
//! every other submission proceeds beside the cut. Verus area `retained_watch_ack` checks `classify` against
//! [`cut_action`]; link area `cut_action` proves it equal to Lean `RTDB.Writer.CutAdmission.classify`.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the cut in flight is uploading.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum CutPhase {
    Idle,
    Files,
    Checkpoint,
}

/// How a submission bears on a cut.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum CutSubmissionKind {
    ShutdownOrMove,
    BarrierAfterCut,
    ErasureWrite,
    CheckpointSensitiveControl,
    Other,
}

/// What the writer run does with a submission while a cut is in flight.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum CutAction {
    AbortAndWithdrawWaiting,
    DrainBeforeDispatch,
    ProceedConcurrently,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The action for `kind` in `phase`.
pub open spec fn cut_action(kind: CutSubmissionKind, phase: CutPhase) -> CutAction {
    match kind {
        CutSubmissionKind::ShutdownOrMove => CutAction::AbortAndWithdrawWaiting,
        CutSubmissionKind::BarrierAfterCut => CutAction::DrainBeforeDispatch,
        CutSubmissionKind::ErasureWrite | CutSubmissionKind::CheckpointSensitiveControl => match phase {
            CutPhase::Checkpoint => CutAction::DrainBeforeDispatch,
            _ => CutAction::ProceedConcurrently,
        },
        CutSubmissionKind::Other => CutAction::ProceedConcurrently,
    }
}

/// A submission that changes what a checkpoint holds never runs beside a checkpoint upload, and a barrier never runs
/// beside any cut.
pub proof fn checkpoint_sees_no_concurrent_change(kind: CutSubmissionKind, phase: CutPhase)
    ensures
        (kind is ErasureWrite || kind is CheckpointSensitiveControl) && phase is Checkpoint
            ==> cut_action(kind, phase) is DrainBeforeDispatch,
        kind is BarrierAfterCut ==> cut_action(kind, phase) is DrainBeforeDispatch,
        kind is ShutdownOrMove <==> cut_action(kind, phase) is AbortAndWithdrawWaiting,
{
}

} // verus!

impl CutAction {
    /// The action for `kind` in `phase` ([`cut_action`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == cut_action(kind, phase),
    ))]
    pub(super) fn classify(kind: CutSubmissionKind, phase: CutPhase) -> Self {
        match kind {
            CutSubmissionKind::ShutdownOrMove => Self::AbortAndWithdrawWaiting,
            CutSubmissionKind::BarrierAfterCut => Self::DrainBeforeDispatch,
            CutSubmissionKind::ErasureWrite | CutSubmissionKind::CheckpointSensitiveControl => match phase {
                CutPhase::Checkpoint => Self::DrainBeforeDispatch,
                CutPhase::Idle | CutPhase::Files => Self::ProceedConcurrently,
            },
            CutSubmissionKind::Other => Self::ProceedConcurrently,
        }
    }
}
