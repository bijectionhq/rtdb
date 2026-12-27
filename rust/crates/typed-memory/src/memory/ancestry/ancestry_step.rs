//! Which byte tells the derivation of a position what took it, and whether the position has a time.
//!
//! `verification/verus/w38_c03_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// No two takings share a byte, so a value names one of them.
pub(super) open spec fn told(taken: Taken) -> int {
    match taken {
        Taken::Decided { alternative: None } => 0,
        Taken::Decided { alternative: Some(false) } => 1,
        Taken::Decided { alternative: Some(true) } => 2,
        Taken::Resolved => 3,
        Taken::Restored => 4,
        Taken::Control => 5,
    }
}

}

/// What took a position, without what it names.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Taken {
    /// A decision. `alternative` says which arm applied, if one did.
    Decided { alternative: Option<bool> },
    Resolved,
    Restored,
    Control,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == told(taken)))]
pub(super) fn tag(taken: Taken) -> u8 {
    match taken {
        Taken::Decided { alternative } => match alternative {
            None => 0,
            Some(alternative) => if alternative { 2 } else { 1 },
        },
        Taken::Resolved => 3,
        Taken::Restored => 4,
        Taken::Control => 5,
    }
}

/// The byte before a time. A position without one is told from a position at the epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if timed { 1u8 } else { 0u8 })))]
pub(super) fn time_tag(timed: bool) -> u8 {
    if timed { 1 } else { 0 }
}
