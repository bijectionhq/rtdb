//! What the writer does with the files of a derived job once the catalog at the head has judged them.
//!
//! `verification/verus/derived_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The root that the job was planned at, against the newest published one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PlanningRoot {
    /// The record stays valid across roots.
    Unbound,
    /// This writer knows no root to plan at.
    Unknown,
    Moved,
    Same,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum DerivedStep {
    /// Check the objects and the lease, then append the record.
    Publish,
    /// Answer the judgement. Nothing is appended.
    Answer,
    /// The erase rewrite has no sketches at this position, so it is prepared again.
    SketchesMoved,
    NoWriter,
    /// The offload is planned again at the newest root.
    RootMoved,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn derived(applied: bool, lacks_sketches: bool, root: PlanningRoot) -> DerivedStep {
    if !applied {
        DerivedStep::Answer
    } else if lacks_sketches {
        DerivedStep::SketchesMoved
    } else {
        match root {
            PlanningRoot::Unknown => DerivedStep::NoWriter,
            PlanningRoot::Moved => DerivedStep::RootMoved,
            PlanningRoot::Unbound | PlanningRoot::Same => DerivedStep::Publish,
        }
    }
}

} // verus!

/// Whether the judgement made while the job was prepared still stands. `exact` says that the head is still the one it was
/// made at, and the horizons are the compaction horizon then and now.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (exact && prepared_horizon == horizon)))]
pub(super) fn keeps_judgement(exact: bool, prepared_horizon: i64, horizon: i64) -> bool {
    exact && prepared_horizon == horizon
}

/// `applied` says that the catalog at the head takes the record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == derived(applied, lacks_sketches, root)))]
pub(super) fn derived_step(applied: bool, lacks_sketches: bool, root: PlanningRoot) -> DerivedStep {
    if !applied { return DerivedStep::Answer; }
    if lacks_sketches { return DerivedStep::SketchesMoved; }
    match root {
        PlanningRoot::Unknown => DerivedStep::NoWriter,
        PlanningRoot::Moved => DerivedStep::RootMoved,
        PlanningRoot::Unbound | PlanningRoot::Same => DerivedStep::Publish,
    }
}
