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
//!
//! The phase itself moves only by the steps of [`cut_next`]: a cut begins its files in an idle slot
//! ([`CutEvent::Begin`]), advances to or within the checkpoint that names them ([`CutEvent::Advance`]), hands off to a
//! successor's files while the log is trimmed ([`CutEvent::Handoff`]), or retires ([`CutEvent::Retire`]). The writer run
//! begins a cut only through an idle slot made by [`CutPhase::next`] at `Begin`, so a cut in flight is never replaced.
//! Lean `RTDB.Writer.CutAdmission.checkpoint_follows_files` proves from these steps that every checkpoint a run reaches
//! follows the files of its own cut: a files phase lies after the run's last idle phase.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the cut in flight is uploading.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: cut_action
pub(super) enum CutPhase {
    Idle,
    Files,
    Checkpoint,
}

/// How a submission bears on a cut.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: cut_action
pub(super) enum CutSubmissionKind {
    ShutdownOrMove,
    BarrierAfterCut,
    ErasureWrite,
    CheckpointSensitiveControl,
    Other,
}

/// What the writer run does with a submission while a cut is in flight.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: cut_action
pub(super) enum CutAction {
    AbortAndWithdrawWaiting,
    DrainBeforeDispatch,
    ProceedConcurrently,
}

/// A step of a cut's life.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: cut_action
pub(super) enum CutEvent {
    /// A new cut begins uploading its files.
    Begin,
    /// The cut's files or a checkpoint step finished, and a checkpoint step follows.
    Advance,
    /// The cut's trim finished beside a successor that already began uploading its files.
    Handoff,
    /// The cut is done, needed nothing more, failed or was aborted.
    Retire,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The action for `kind` in `phase`.
// lean-link: cut_action = RTDB.Writer.CutAdmission.classify
pub(super) open spec fn cut_action(kind: CutSubmissionKind, phase: CutPhase) -> CutAction {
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
pub(super) proof fn checkpoint_sees_no_concurrent_change(kind: CutSubmissionKind, phase: CutPhase)
    ensures
        (kind is ErasureWrite || kind is CheckpointSensitiveControl) && phase is Checkpoint
            ==> cut_action(kind, phase) is DrainBeforeDispatch,
        kind is BarrierAfterCut ==> cut_action(kind, phase) is DrainBeforeDispatch,
        kind is ShutdownOrMove <==> cut_action(kind, phase) is AbortAndWithdrawWaiting,
{
}

/// The phase after `event` in `phase`, or `None` where the step is not one of a cut's.
// lean-link: cut_action = RTDB.Writer.CutAdmission.next
pub(super) open spec fn cut_next(phase: CutPhase, event: CutEvent) -> Option<CutPhase> {
    match event {
        CutEvent::Begin => match phase {
            CutPhase::Idle => Some(CutPhase::Files),
            _ => None,
        },
        CutEvent::Advance => match phase {
            CutPhase::Idle => None,
            _ => Some(CutPhase::Checkpoint),
        },
        CutEvent::Handoff => match phase {
            CutPhase::Checkpoint => Some(CutPhase::Files),
            _ => None,
        },
        CutEvent::Retire => Some(CutPhase::Idle),
    }
}

/// A checkpoint is entered only from its files or an earlier checkpoint step, files only by a begin in an idle slot or
/// a hand-off, and a begin is admitted exactly in an idle slot.
pub(super) proof fn checkpoint_follows_files(phase: CutPhase, event: CutEvent)
    ensures
        cut_next(phase, event) == Some(CutPhase::Checkpoint) ==> !(phase is Idle),
        cut_next(phase, event) == Some(CutPhase::Files)
            ==> (phase is Idle && event is Begin) || (phase is Checkpoint && event is Handoff),
        event is Begin ==> (cut_next(phase, event) is Some <==> phase is Idle),
{
}

} // verus!

impl CutPhase {
    /// The phase after `event` ([`cut_next`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == cut_next(self, event),
    ))]
    pub(super) fn next(self, event: CutEvent) -> Option<Self> {
        match event {
            CutEvent::Begin => match self {
                Self::Idle => Some(Self::Files),
                Self::Files | Self::Checkpoint => None,
            },
            CutEvent::Advance => match self {
                Self::Idle => None,
                Self::Files | Self::Checkpoint => Some(Self::Checkpoint),
            },
            CutEvent::Handoff => match self {
                Self::Checkpoint => Some(Self::Files),
                Self::Idle | Self::Files => None,
            },
            CutEvent::Retire => Some(Self::Idle),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CutSubmissionKind {
    /// The kind of a write. Only one that erases bears on a checkpoint.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == if erases { Self::ErasureWrite } else { Self::Other },
    ))]
    pub(super) fn of_write(erases: bool) -> Self {
        if erases { Self::ErasureWrite } else { Self::Other }
    }

    /// The kind of a control, where `edits_checkpoint` says that it changes what a checkpoint reads.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == if edits_checkpoint { Self::CheckpointSensitiveControl } else { Self::Other },
    ))]
    pub(super) fn of_control(edits_checkpoint: bool) -> Self {
        if edits_checkpoint { Self::CheckpointSensitiveControl } else { Self::Other }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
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
