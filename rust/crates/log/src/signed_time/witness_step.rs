//! How the keeper time evidence of one append joins what earlier appends showed.
//!
//! A keeper's clock may lag another's, so a later quorum can read an earlier instant. The lower end of the raw readings
//! never falls for that (`joined`), and the upper end never lies below it. The upper end of a widened witness covers every
//! reading of its round, each moved later by the most that its clock may be behind (`raised`, taken once per reading from
//! the witness's own lower end). `verification/verus/witness_floor` mounts this file; there is no Lean rule.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    /// A reading `at` of a clock that may be `behind` microseconds late, moved later by that much. A bound past the signed
    /// range counts as its end, and so does an instant past it.
    pub open spec fn latest(at: i64, behind: u64) -> int {
        let most = if behind > i64::MAX { i64::MAX as int } else { behind as int };
        if at + most > i64::MAX { i64::MAX as int } else { at + most }
    }
}

/// The span `(lo, hi)` of the raw readings after an append whose quorum read `now`, where the appends before it showed
/// `held`: `lo` is the later of the two, and `hi` is the new one unless it lies below `lo`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        held is None ==> out == now,
        held matches Some(held) ==> {
            &&& out.0 == if held.0 > now.0 { held.0 } else { now.0 }
            &&& out.1 == if now.1 > out.0 { now.1 } else { out.0 }
        },
))]
pub fn joined(held: Option<(i64, i64)>, now: (i64, i64)) -> (i64, i64) {
    match held {
        None => now,
        Some((floor, _)) => {
            let lo = if floor > now.0 { floor } else { now.0 };
            (lo, if now.1 > lo { now.1 } else { lo })
        }
    }
}

/// The upper end `held` after one more reading `at` of a clock that may be `behind` microseconds late.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= held,
        out >= latest(at, behind),
        out == held || out == latest(at, behind),
))]
pub fn raised(held: i64, at: i64, behind: u64) -> i64 {
    let most = if behind > i64::MAX as u64 { i64::MAX } else { behind as i64 };
    let end = if at > i64::MAX - most { i64::MAX } else { at + most };
    if end > held { end } else { held }
}
