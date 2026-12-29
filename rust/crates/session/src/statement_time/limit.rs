//! When the time of a statement has run out. Verus area `session_values`, where a tick is a number of nanoseconds.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use super::{Duration, Tick};

/// The instant that a statement may run to.
#[derive(Clone, Copy)]
pub(super) struct Limit(Option<Tick>);

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

impl Limit {
    pub(super) closed spec fn ends(self) -> Option<Tick> { self.0 }
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Limit {
    /// `None` is no limit, and so is one that ends after every instant this host can name.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures 
        limit is None ==> out.ends() is None,
        limit matches Some(limit) ==> out.ends() == now.after(limit),
    ))]
    pub(super) fn of(limit: Option<Duration>, now: Tick) -> Self {
        match limit {
            Some(limit) => Self(now.checked_add(limit)),
            None => Self(None),
        }
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.ends()))]
    pub(super) fn end(self) -> Option<Tick> { self.0 }

    /// Whether the time has run out at `now`. At its last instant it has.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures 
        out == (self.ends() matches Some(end) && end.0 <= now.0),
    ))]
    pub(super) fn lapsed(self, now: Tick) -> bool {
        match self.0 {
            Some(end) => end.saturating_duration_since(now).is_zero(),
            None => false,
        }
    }
}

/// Elapsed time explains a cancellation only when the outcome of an earlier write is settled.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out <==> cancelled && !prior_use_unknown,
))]
pub(super) fn report_timeout(prior_use_unknown: bool, cancelled: bool) -> bool {
    !prior_use_unknown && cancelled
}
