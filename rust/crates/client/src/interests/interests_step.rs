//! When the stream of a hub still counts, and what its followers know.
//!
//! `verification/verus/w39_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn current(open: Option<u64>, run: u64) -> bool {
    open == Some(run)
}

pub(super) open spec fn recovered(stood: Option<u128>, standing: u128) -> bool {
    stood is Some && stood->Some_0 >= standing
}

}

/// Whether the stream that is open belongs to this run. A stream of an earlier run tells of a cursor that is gone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> current(open, run)))]
pub(super) fn is_current(open: Option<u64>, run: u64) -> bool {
    match open {
        Some(held) => held == run,
        None => false,
    }
}

/// Whether the end of a stream that stood this long is a new outage, with all of its sends. One that never stood is not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> recovered(stood, standing)))]
pub(super) fn is_new_outage(stood: Option<u128>, standing: u128) -> bool {
    match stood {
        Some(nanos) => nanos >= standing,
        None => false,
    }
}

/// The version that a follower knows every change up to. Without a seat it knows of none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    covered matches Some(version) ==> out == version,
    covered is None ==> out == 0,
))]
pub(super) fn known_through(covered: Option<u64>) -> u64 {
    match covered {
        Some(version) => version,
        None => 0,
    }
}
