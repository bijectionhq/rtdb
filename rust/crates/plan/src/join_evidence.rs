//! Join build-side evidence produced by optimization and carried by physical plans.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the physical planner chose a join build input.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum JoinBuildReason { SmallerInput, KnownInput, StableTie, UnknownInputs, ExistingOrder }

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct JoinPlanEvidence {
    pub build_left: bool,
    pub build_rows: Option<u64>,
    pub probe_rows: Option<u64>,
    pub reason: JoinBuildReason,
}
