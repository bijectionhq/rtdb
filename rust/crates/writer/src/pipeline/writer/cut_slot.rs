//! The slot of the flush cut in flight: the step that runs, the phase it has in the cut machine, and what follows it.
//!
//! `verification/verus/cut_attempt` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::cut_action::{CutEvent, CutPhase};
#[cfg(verus_keep_ghost)]
use super::cut_action::cut_next;
use super::cut_attempt::{CutIntake, closes_intake};
#[cfg(verus_keep_ghost)]
use super::cut_attempt::closed;

/// The step of a cut that runs. `E` is the append authority that it captured, `F` the upload of its files and `C` a step of
/// its checkpoint.
///
/// The actor owns all workers through cancellation, including a successor upload that runs beside its predecessor's scan of
/// segments.
pub(super) enum CutTask<E, F, C> {
    Files { epoch: E, task: F },
    Checkpoint { epoch: E, task: C, intake: CutIntake },
}

/// What a finished cut step leads to, named by its step of the cut machine: the next checkpoint step, the successor's files
/// after a segment drop, or nothing.
pub(super) enum CutStep<T> {
    Advance(T),
    Handoff(T),
    Retire,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<E, F, C> CutTask<E, F, C> {
    pub(super) open spec fn at(self) -> CutPhase {
        if self is Files { CutPhase::Files } else { CutPhase::Checkpoint }
    }

    pub(super) open spec fn blocks(self, done: bool) -> bool {
        match self {
            Self::Files { .. } => done,
            Self::Checkpoint { intake, .. } => closed(intake, done),
        }
    }
}

impl<T> CutStep<T> {
    pub(super) open spec fn kind(self) -> CutEvent {
        if self is Advance { CutEvent::Advance } else if self is Handoff { CutEvent::Handoff } else { CutEvent::Retire }
    }

    pub(super) open spec fn follower(self) -> Option<T> {
        match self {
            Self::Advance(task) => Some(task),
            Self::Handoff(task) => Some(task),
            Self::Retire => None,
        }
    }

    /// The cut machine takes this step from `prior`.
    pub(super) open spec fn admitted(self, prior: Option<CutPhase>) -> bool {
        match prior {
            Some(prior) => cut_next(prior, self.kind()) is Some,
            None => false,
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E, F, C> CutTask<E, F, C> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at()))]
    pub(super) fn phase(&self) -> CutPhase {
        match self {
            Self::Files { .. } => CutPhase::Files,
            Self::Checkpoint { .. } => CutPhase::Checkpoint,
        }
    }

    /// Whether the cut keeps fresh submissions out, where `done` says that the task of its step has finished. A finished step
    /// does, even if the submission channel stays readable, and so does the last retention search, which fresh deadline writes
    /// could displace again and again.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.blocks(done)))]
    pub(super) fn blocks_intake(&self, done: bool) -> bool {
        match self {
            Self::Files { .. } => closes_intake(CutIntake::Concurrent, done),
            Self::Checkpoint { intake, .. } => closes_intake(*intake, done),
        }
    }
}

/// The phase of the cut that a slot holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match upload {
    None => CutPhase::Idle,
    Some(task) => task.at(),
}))]
pub(super) fn cut_phase<E, F, C>(upload: Option<&CutTask<E, F, C>>) -> CutPhase {
    match upload {
        None => CutPhase::Idle,
        Some(task) => task.phase(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> CutStep<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.kind()))]
    fn event(&self) -> CutEvent {
        match self {
            Self::Advance(_) => CutEvent::Advance,
            Self::Handoff(_) => CutEvent::Handoff,
            Self::Retire => CutEvent::Retire,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.follower()))]
    pub(super) fn task(self) -> Option<T> {
        match self {
            Self::Advance(task) => Some(task),
            Self::Handoff(task) => Some(task),
            Self::Retire => None,
        }
    }

    /// A checkpoint step that follows, if there is one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match task {
        Some(task) => Self::Advance(task),
        None => Self::Retire,
    }))]
    pub(super) fn advance(task: Option<T>) -> Self {
        match task {
            Some(task) => Self::Advance(task),
            None => Self::Retire,
        }
    }

    /// The task that the slot holds after this step of a cut that was in `prior`, and the event of that. A step that the cut
    /// machine refuses ends the cut, so no task runs in a phase that the machine does not reach.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.admitted(prior) ==> out == (self.follower(), self.kind()),
        !self.admitted(prior) ==> out == (None::<T>, CutEvent::Retire),
    ))]
    pub(super) fn taken(self, prior: Option<CutPhase>) -> (Option<T>, CutEvent) {
        let event = self.event();
        let admitted = match prior {
            Some(prior) => prior.next(event).is_some(),
            None => false,
        };
        if admitted { (self.task(), event) } else { (None, CutEvent::Retire) }
    }
}
