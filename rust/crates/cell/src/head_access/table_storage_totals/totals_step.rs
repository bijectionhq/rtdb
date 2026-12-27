//! Which head the totals are of, what time it is read at, and what a moved head makes of a read.
//!
//! `verification/verus/w18_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a read of a head has to say to its caller.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum HeadFate {
    Here,
    /// Another pool holds it, whatever else the head says.
    Moved,
    Ended,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn later(one: i64, other: i64) -> i64 { if one >= other { one } else { other } }

}

/// Only a sealed head at the origin can supply totals from an empty birth image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (sealed && position == 0)))]
pub(super) fn inspect_birth_step(position: u64, sealed: bool) -> bool {
    position == 0 && sealed
}

/// Whether the head is the one that was asked for. Without a version every head is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (expected is None || expected == Some(version))))]
pub(super) fn is_asked_head(expected: Option<u64>, version: u64) -> bool {
    match expected {
        Some(asked) => asked == version,
        None => true,
    }
}

/// The time of a read of a recorded head: that of the keepers, and never before the moment of its totals.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == later(keepers, totals), out >= keepers, out >= totals))]
pub(super) fn read_time(keepers: i64, totals: i64) -> i64 {
    if keepers >= totals { keepers } else { totals }
}

/// Whether the head stood still during a read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> before == after))]
pub(super) fn stood_still(before: u64, after: u64) -> bool {
    before == after
}

/// What became of a head. A move is told before an end, since the route of a moved head names its new pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Moved <==> elsewhere, out is Ended <==> !elsewhere && ended, out is Here <==> !elsewhere && !ended,
))]
pub(super) fn head_fate(elsewhere: bool, ended: bool) -> HeadFate {
    if elsewhere {
        HeadFate::Moved
    } else if ended {
        HeadFate::Ended
    } else {
        HeadFate::Here
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn only_a_sealed_origin_needs_its_birth_image() {
        assert!(super::inspect_birth_step(0, true));
        assert!(!super::inspect_birth_step(1, true));
        assert!(!super::inspect_birth_step(0, false));
    }
}
