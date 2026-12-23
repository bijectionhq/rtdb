//! The verdict on a live witness, from the evidence of every owner at one cut.
//!
//! `verification/verus/live_verdict` mounts this file and proves [`judged`] equal to `verdict`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the owners observed of one witness since its cut.
#[derive(Clone, Copy)]
pub(crate) struct Observed {
    /// The earliest definition, erase or restore that makes the witness stale. An owner may see one past the judged cut.
    pub(crate) conflict: Option<u64>,
    /// The first commit, router change or epoch change that the footprint rechecks.
    pub(crate) change: Option<u64>,
    /// Whether the clock alone moved a window total by now.
    pub(crate) lapsed: bool,
    /// When the first row that the witness read expires.
    pub(crate) expiry: Option<i64>,
    /// When the clock moves a window total next.
    pub(crate) due: Option<i64>,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum Verdict {
    /// The commit that invalidated the witness, or the judged cut where only the clock did.
    Invalidated(u64),
    /// The time to judge the witness again, if one is known.
    Stable(Option<i64>),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn sooner(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(if x <= y { x } else { y }),
        (Some(x), None) => Some(x),
        (None, other) => other,
    }
}

/// A conflict comes first, then the change that caused the invalidation, then the clock.
pub(crate) open spec fn verdict(seen: Observed, now: i64, through: u64) -> Verdict {
    if let Some(at) = seen.conflict {
        Verdict::Invalidated(if at <= through { at } else { through })
    } else if let Some(at) = seen.change {
        Verdict::Invalidated(at)
    } else if seen.lapsed || (seen.expiry matches Some(at) && at <= now) {
        Verdict::Invalidated(through)
    } else {
        Verdict::Stable(sooner(seen.expiry, seen.due))
    }
}

} // verus!

/// The verdict at the cut `through`, whose time is `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == verdict(seen, now, through)))]
pub(crate) fn judged(seen: Observed, now: i64, through: u64) -> Verdict {
    if let Some(at) = seen.conflict {
        return Verdict::Invalidated(if at <= through { at } else { through });
    }
    if let Some(at) = seen.change { return Verdict::Invalidated(at); }
    let expired = match seen.expiry {
        Some(at) => at <= now,
        None => false,
    };
    if seen.lapsed || expired { return Verdict::Invalidated(through); }
    Verdict::Stable(match (seen.expiry, seen.due) {
        (Some(expiry), Some(due)) => Some(if expiry <= due { expiry } else { due }),
        (Some(expiry), None) => Some(expiry),
        (None, due) => due,
    })
}
