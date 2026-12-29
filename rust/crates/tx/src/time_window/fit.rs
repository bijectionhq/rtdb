#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The instant `at` lies at or past the window's end.
// lean-link: window_opening = RTDB.Writer.Window.Window.expired
pub open spec fn ended(before: Option<Timestamp>, at: Timestamp) -> bool {
    match before {
        Some(end) => end.0 <= at.0,
        None => false,
    }
}

} // verus!

/// How an instant sits against a window.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WindowFit {
    /// The instant lies in the window: the grant stands.
    Inside,
    /// The instant lies before `not_before`: the window has not opened on the line.
    Early,
    /// The instant lies at or past `before`: no instant of the window is possible any more.
    Late,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for WindowFit {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == WindowFit::Inside))]
    fn default() -> Self { Self::Inside }
}

/// The half-open window `[not_before, before)` of a submission; an absent bound is open.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct TimeWindow {
    pub not_before: Option<Timestamp>,
    pub before: Option<Timestamp>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for TimeWindow {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.not_before.is_none(),
        out.before.is_none(),
    ))]
    fn default() -> Self { Self::OPEN }
}

impl TimeWindow {
    /// No bound: every instant fits.
    #[cfg_attr(verus_keep_ghost, verus_verify)]
    pub const OPEN: Self = Self { not_before: None, before: None };

    /// Where `at` sits against the window. The late side wins where the bounds cross: no instant of an empty window
    /// is possible.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out == WindowFit::Late) == ended(self.before, at),
            (out == WindowFit::Early) == (!ended(self.before, at) && (self.not_before matches Some(b) && at.0 < b.0)),
    ))]
    pub fn fit(self, at: Timestamp) -> WindowFit {
        match (self.before, self.not_before) {
            (Some(before), _) if at.0 >= before.0 => WindowFit::Late,
            (_, Some(not_before)) if at.0 < not_before.0 => WindowFit::Early,
            _ => WindowFit::Inside,
        }
    }
}
