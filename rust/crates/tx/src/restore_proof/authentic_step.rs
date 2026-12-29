//! Which cut a restore proof without a frame may name, and which one a signed frame may.
//!
//! `verification/verus/w38_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn empty(version: u64, timed: bool) -> bool {
    version == 0 && !timed
}

pub(super) open spec fn framed(version: u64) -> bool {
    version != 0
}

}

/// Genesis stands for the cut before the first commit, which has no time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == empty(version, timed),
))]
pub(super) fn is_empty_cut(version: u64, timed: bool) -> bool {
    version == 0 && !timed
}

/// A frame commits at least one version, so no frame ends at the empty cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == framed(version),
))]
pub(super) fn may_have_frame(version: u64) -> bool {
    version != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (child_matches && match point {
        Some(pair) => pair == (version, time),
        None => version == 0 && time is None,
    }),
))]
pub(super) fn birth_matches(child_matches: bool, point: Option<(u64, Option<i64>)>, version: u64, time: Option<i64>) -> bool {
    child_matches && match point {
        Some((cut, stamp)) => cut == version && stamp == time,
        None => is_empty_cut(version, time.is_some()),
    }
}

/// The encoded opening is compared only after its digest matches.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (opening == Some(true)),
))]
pub(super) fn cut_frame_matches(opening: Option<bool>) -> bool {
    match opening { Some(equal) => equal, None => false }
}
