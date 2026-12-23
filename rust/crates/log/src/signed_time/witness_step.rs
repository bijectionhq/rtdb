//! How the keeper time evidence of one append joins what earlier appends showed.
//!
//! A keeper's clock may lag another's, so a later quorum can read an earlier instant. The lower end of the raw readings
//! never falls for that (`joined`), and the upper end never lies below it. The upper end of a widened witness covers every
//! reading of its round, each moved later by the most that its clock may be behind (`raised`, taken once per reading from
//! the witness's own lower end). A round of `KeeperTime` meets the floor that an earlier round left (`floor`), and its upper
//! end rises to that floor (`enclosing`).
//!
//! One law holds for all of them: a reported bound is never tighter than what the evidence shows. A floor is one that some
//! round read, so its span ended at or after it, and an upper end is at or above every one that the evidence gave.
//! `verification/verus/witness_floor` mounts this file. Lean `RecordedTime.keeperAdvance` is the rule of `floor` and
//! `enclosing`.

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

    /// The floor of a round that read `fresh`, met with the floor an earlier round left.
    // lean-link: keeper_advance = RTDB.System.Assumptions.keeperAdvance
    pub open spec fn merged(retained: Option<int>, fresh: int) -> int {
        match retained {
            Some(prior) => if prior >= fresh { prior } else { fresh },
            None => fresh,
        }
    }

    /// The upper end of a round whose floor is `lower`.
    // lean-link: keeper_advance = RTDB.System.Assumptions.keeperAdvance
    pub open spec fn enclosed(lower: int, upper: int) -> int {
        if upper >= lower { upper } else { lower }
    }

    /// The floor that an earlier round left, if its clock policy covers the one asked for.
    pub open spec fn usable(held: Option<i64>, covers: bool) -> Option<int> {
        match held {
            Some(prior) if covers => Some(prior as int),
            _ => None,
        }
    }

    /// The bounds `(lower, upper)` are true of a span that began at `began` and ended at `ended`.
    pub open spec fn bounds(span: (i64, i64), began: int, ended: int) -> bool {
        span.0 <= ended && began <= span.1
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

/// The floor of a round that read `fresh`, where an earlier round left `held` under a policy that `covers` the one asked
/// for or not, and whether `held` stays the retained floor. A floor under a narrower policy says nothing here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == merged(usable(held, covers), fresh as int),
        out.1 <==> (usable(held, covers) matches Some(prior) && prior >= fresh),
))]
pub fn floor(held: Option<i64>, covers: bool, fresh: i64) -> (i64, bool) {
    match held {
        Some(prior) if covers && prior >= fresh => (prior, true),
        _ => (fresh, false),
    }
}

/// The upper end of a round whose floor is `lower`. Every span of the round began at or before `upper`, so a later end stays
/// true of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == enclosed(lower as int, upper as int)))]
pub fn enclosing(lower: i64, upper: i64) -> i64 {
    if upper >= lower { upper } else { lower }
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
