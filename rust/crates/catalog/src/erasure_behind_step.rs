//! What the removal job does when an evaluation takes a database from one stage to another.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::erasure_stage_step::ErasureStage;

/// The verdict of one evaluation, which the removal job acts on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ErasureStep {
    /// The stage did not change.
    Held(ErasureStage),
    /// The database fell behind its deadlines: the job raises its `erasure-behind` alert and reprioritizes.
    Alerted,
    /// Reprioritization failed: writes are refused from here.
    Throttled,
    /// What could be read is inside the deadlines again and some table could not be read: only writes to a table that was unread
    /// when the throttle ended stay refused.
    Eased,
    /// The projection is inside the deadlines again: reprioritization and any throttle end.
    Recovered,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn order(stage: ErasureStage) -> int {
    match stage {
        ErasureStage::OnTrack => 0,
        ErasureStage::Reprioritized => 1,
        ErasureStage::Throttled => 2,
    }
}

/// The verdict of a change of stage.
pub open spec fn entry(before: ErasureStage, after: ErasureStage) -> ErasureStep {
    match after {
        ErasureStage::OnTrack => ErasureStep::Recovered,
        ErasureStage::Throttled => ErasureStep::Throttled,
        ErasureStage::Reprioritized => if order(before) < order(after) { ErasureStep::Alerted } else { ErasureStep::Eased },
    }
}

pub open spec fn verdict(before: ErasureStage, after: ErasureStage) -> ErasureStep {
    if before == after { ErasureStep::Held(after) } else { entry(before, after) }
}

}

/// The stage of a database that no job has evaluated.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is OnTrack))]
pub(super) fn first_stage() -> ErasureStage {
    ErasureStage::OnTrack
}

/// How far the removal has gone, as a number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == order(stage)))]
pub(super) fn rank(stage: ErasureStage) -> u8 {
    match stage {
        ErasureStage::OnTrack => 0,
        ErasureStage::Reprioritized => 1,
        ErasureStage::Throttled => 2,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> before == after))]
pub(super) fn is_held(before: ErasureStage, after: ErasureStage) -> bool {
    rank(before) == rank(after)
}

/// Whether the job runs its rewrites ahead of every other job.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(stage is OnTrack)))]
pub(super) fn runs_ahead(stage: ErasureStage) -> bool {
    rank(stage) > 0
}

/// What the job does on entering `after` from another stage.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == entry(before, after)))]
pub(super) fn entered(before: ErasureStage, after: ErasureStage) -> ErasureStep {
    match after {
        ErasureStage::OnTrack => ErasureStep::Recovered,
        ErasureStage::Throttled => ErasureStep::Throttled,
        ErasureStage::Reprioritized => if rank(before) == 0 { ErasureStep::Alerted } else { ErasureStep::Eased },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == verdict(before, after)))]
pub(super) fn step_between(before: ErasureStage, after: ErasureStage) -> ErasureStep {
    if is_held(before, after) { ErasureStep::Held(after) } else { entered(before, after) }
}
