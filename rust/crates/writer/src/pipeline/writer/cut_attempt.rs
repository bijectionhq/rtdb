//! How often a checkpoint is prepared again, and when it closes intake.
//!
//! Fresh writes that move the head while a checkpoint is prepared send it back for another attempt. Its last search for
//! what the checkpoint retains therefore runs with intake closed, so no write can displace it. A scan of dropped
//! segments follows a published root, so no count refuses it. `verification/verus/cut_attempt` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The step that a checkpoint takes next.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CheckpointWork {
    /// Writes the catalog image.
    Image,
    /// Searches for what the checkpoint retains.
    Retention,
    /// Looks for the segments that the published root lets go.
    Segments,
}

/// Whether writes go on beside a checkpoint step.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CutIntake {
    /// Until the step has finished.
    Concurrent,
    /// Not at all.
    FinalRetention,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The intake beside `work` at its `attempt`, counted from zero, or `None` where `limit` attempts were overtaken.
pub(super) open spec fn intake_of(attempt: usize, limit: usize, work: CheckpointWork) -> Option<CutIntake> {
    if attempt >= limit && !(work is Segments) {
        None
    } else if attempt + 1 == limit && work is Retention {
        Some(CutIntake::FinalRetention)
    } else {
        Some(CutIntake::Concurrent)
    }
}

pub(super) open spec fn closed(intake: CutIntake, finished: bool) -> bool {
    finished || intake is FinalRetention
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == intake_of(attempt, limit, work)))]
pub(super) fn checkpoint_intake(attempt: usize, limit: usize, work: CheckpointWork) -> Option<CutIntake> {
    let last = attempt < limit && limit - attempt == 1;
    match work {
        CheckpointWork::Segments => Some(CutIntake::Concurrent),
        CheckpointWork::Image => if attempt < limit { Some(CutIntake::Concurrent) } else { None },
        CheckpointWork::Retention => if last {
            Some(CutIntake::FinalRetention)
        } else if attempt < limit {
            Some(CutIntake::Concurrent)
        } else {
            None
        },
    }
}

/// Whether a cut step stops fresh submissions. A finished step does, so that its end is heard before more writes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == closed(intake, finished)))]
pub(super) fn closes_intake(intake: CutIntake, finished: bool) -> bool {
    match intake {
        CutIntake::Concurrent => finished,
        CutIntake::FinalRetention => true,
    }
}
