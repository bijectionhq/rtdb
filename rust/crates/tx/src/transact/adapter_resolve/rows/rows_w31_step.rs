//! Which stored versions a guard judges, and how far back it may look.
//!
//! `verification/verus/w31_c09_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A whole-row mask needs a whole-row entry.
/// A version mask needs an exact entry that names its mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        versioned ==> (out <==> exact == Some(true)),
        !versioned ==> (out <==> exact is None),
))]
pub(crate) fn same_mask(versioned: bool, exact: Option<bool>) -> bool {
    match exact {
        None => !versioned,
        Some(found) => versioned && found,
    }
}

/// How a stored version stands to the generation of its table.
pub(crate) enum Standing {
    Current,
    /// An earlier generation of the table wrote it.
    Superseded,
    /// The version does not say when it was written.
    Untold,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn stands(generation: u64, written: Option<u64>) -> Standing {
    if generation == 0 {
        Standing::Current
    } else {
        match written {
            None => Standing::Untold,
            Some(at) => if at < generation { Standing::Superseded } else { Standing::Current },
        }
    }
}

pub(crate) open spec fn later(at: Option<u64>, than: u64) -> bool {
    match at { Some(at) => at > than, None => false }
}

pub(crate) open spec fn held_micros(micros: u128) -> int {
    if micros <= i64::MAX { micros as int } else { i64::MAX as int }
}

}

/// A table in its first generation takes every version. A later one takes a version only by the position that wrote it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stands(generation, written),
))]
pub(crate) fn standing_in(generation: u64, written: Option<u64>) -> Standing {
    if generation == 0 {
        return Standing::Current;
    }
    match written {
        None => Standing::Untold,
        Some(at) => if at < generation { Standing::Superseded } else { Standing::Current },
    }
}

/// Whether an erase has a position after `than`. One without a position on this history has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == later(at, than),
))]
pub(crate) fn erased_after(at: Option<u64>, than: u64) -> bool {
    match at {
        Some(at) => at > than,
        None => false,
    }
}

/// The readable window in microseconds. One that no timestamp can span counts as the longest that one can.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == held_micros(micros),
))]
pub(crate) fn window_micros(micros: u128) -> i64 {
    if micros <= i64::MAX as u128 { micros as i64 } else { i64::MAX }
}
