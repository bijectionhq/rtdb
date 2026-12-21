#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How an instant sits against a window.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Default, PartialEq, Eq))]
pub enum WindowFit {
    /// The instant lies in the window: the grant stands.
    #[cfg_attr(not(verus_keep_ghost), default)]
    Inside,
    /// The instant lies before `not_before`: the window has not opened on the line.
    Early,
    /// The instant lies at or past `before`: no instant of the window is possible any more.
    Late,
}

/// The half-open window `[not_before, before)` of a submission; an absent bound is open.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Default, PartialEq, Eq))]
pub struct TimeWindow {
    pub not_before: Option<Timestamp>,
    pub before: Option<Timestamp>,
}

impl TimeWindow {
    /// No bound: every instant fits.
    #[cfg_attr(verus_keep_ghost, verus_verify)]
    pub const OPEN: Self = Self { not_before: None, before: None };

    /// Where `at` sits against the window. The late side wins where the bounds cross: no instant of an empty window
    /// is possible.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out == WindowFit::Late) == (self.before matches Some(b) && b.0 <= at.0),
            (out == WindowFit::Early) == (!(self.before matches Some(b) && b.0 <= at.0)
                && (self.not_before matches Some(b) && at.0 < b.0)),
    ))]
    pub fn fit(self, at: Timestamp) -> WindowFit {
        match (self.before, self.not_before) {
            (Some(before), _) if at.0 >= before.0 => WindowFit::Late,
            (_, Some(not_before)) if at.0 < not_before.0 => WindowFit::Early,
            _ => WindowFit::Inside,
        }
    }
}
