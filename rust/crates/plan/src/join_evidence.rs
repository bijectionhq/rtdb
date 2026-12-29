//! Join build-side evidence produced by optimization and carried by physical plans.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the physical planner chose a join build input.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinBuildReason { SmallerInput, KnownInput, StableTie, UnknownInputs, ExistingOrder }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JoinPlanEvidence {
    pub build_left: bool,
    pub build_rows: Option<u64>,
    pub probe_rows: Option<u64>,
    pub reason: JoinBuildReason,
}
