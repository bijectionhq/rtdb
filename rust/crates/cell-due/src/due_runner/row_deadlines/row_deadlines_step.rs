//! Pure decisions for the copies of row deadlines that a head names.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a head keeps no copy in its pool. A database without a deadline has no names to read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(armed > 0 || pending > 0),
))]
pub(super) fn names_nothing(armed: usize, pending: usize) -> bool {
    armed == 0 && pending == 0
}

/// Whether every copy was cleared, this one too.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (before && cleared),
))]
pub(super) fn all_gone(before: bool, cleared: bool) -> bool {
    before && cleared
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> more_pages || !cleared))]
pub(super) fn review_complete(cleared: bool, more_pages: bool) -> bool {
    cleared && !more_pages
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AppendReview {
    Keep,
    Settle,
    Inspect,
}

/// A pending append must settle before inspection. An ended head cannot settle one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Inspect <==> !pending,
        out is Keep <==> pending && ended,
        out is Settle <==> pending && !ended,
))]
pub(super) fn review_append(pending: bool, ended: bool) -> AppendReview {
    if !pending { AppendReview::Inspect } else if ended { AppendReview::Keep } else { AppendReview::Settle }
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum FireSite {
    CheckRoute,
    Ended,
    Here,
}

/// Even an ended head outside this pool needs the route check before the source retires its invitation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is CheckRoute <==> !local,
        out is Ended <==> local && ended,
        out is Here <==> local && !ended,
))]
pub(super) fn fire_site(local: bool, ended: bool) -> FireSite {
    if !local { FireSite::CheckRoute } else if ended { FireSite::Ended } else { FireSite::Here }
}
