//! The window of history time in which a submission may be ordered.
//!
//! `verification/verus/adapter_submit_judge` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use super::window_step::{window_lower, window_upper};
use super::window_step::{WindowBounds, WindowSide, judge_window, valid_between};

/// One non-empty witnessed history-time window `[not_before, before)`.
///
/// [`HistoryWindow::between`] and [`HistoryWindow::from_bounds`] build no empty or inverted window.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize)))]
pub enum HistoryWindow {
    NotBefore(Timestamp),
    Before(Timestamp),
    Between { not_before: Timestamp, before: Timestamp },
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn micros(bound: Option<Timestamp>) -> Option<i64> {
    match bound {
        Some(at) => Some(at.0),
        None => None,
    }
}

pub open spec fn lower(window: HistoryWindow) -> Option<i64> {
    match window {
        HistoryWindow::NotBefore(at) => Some(at.0),
        HistoryWindow::Before(_) => None,
        HistoryWindow::Between { not_before, before: _ } => Some(not_before.0),
    }
}

pub open spec fn upper(window: HistoryWindow) -> Option<i64> {
    match window {
        HistoryWindow::NotBefore(_) => None,
        HistoryWindow::Before(at) => Some(at.0),
        HistoryWindow::Between { not_before: _, before } => Some(before.0),
    }
}

/// `assigned` lies before the window.
pub open spec fn early(window: HistoryWindow, assigned: Timestamp) -> bool {
    lower(window) matches Some(from) && assigned.0 < from
}

/// `assigned` lies at the end of the window or after it.
pub open spec fn late(window: HistoryWindow, assigned: Timestamp) -> bool {
    upper(window) matches Some(end) && end <= assigned.0
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HistoryWindow {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures window_lower(out) == lower(self), window_upper(out) == upper(self)))]
    pub fn bounds(self) -> WindowBounds {
        match self {
            Self::NotBefore(not_before) => WindowBounds::NotBefore(not_before.0),
            Self::Before(before) => WindowBounds::Before(before.0),
            Self::Between { not_before, before } => WindowBounds::Between { not_before: not_before.0, before: before.0 },
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is None <==> not_before.0 >= before.0,
            out matches Some(window) ==> lower(window) == Some(not_before.0) && upper(window) == Some(before.0),
    ))]
    pub fn between(not_before: Timestamp, before: Timestamp) -> Option<Self> {
        if valid_between(not_before.0, before.0) { Some(Self::Between { not_before, before }) } else { None }
    }

    /// No window where neither bound is given, and a refusal where no time lies between the two.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Err <==> (not_before matches Some(from) && before matches Some(to) && from.0 >= to.0),
            out matches Ok(None) ==> not_before is None && before is None,
            out matches Ok(Some(window)) ==> !(not_before is None && before is None)
                && lower(window) == micros(not_before) && upper(window) == micros(before),
    ))]
    pub fn from_bounds(not_before: Option<Timestamp>, before: Option<Timestamp>) -> Result<Option<Self>, &'static str> {
        match (not_before, before) {
            (None, None) => Ok(None),
            (Some(not_before), None) => Ok(Some(Self::NotBefore(not_before))),
            (None, Some(before)) => Ok(Some(Self::Before(before))),
            (Some(not_before), Some(before)) => match Self::between(not_before, before) {
                Some(window) => Ok(Some(window)),
                None => Err("HistoryWindow requires not_before < before"),
            },
        }
    }

    /// The window's exclusive upper bound, when it has one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures micros(out) == upper(self)))]
    pub fn before(self) -> Option<Timestamp> {
        match self {
            Self::NotBefore(_) => None,
            Self::Before(before) | Self::Between { before, .. } => Some(before),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out matches Err(WindowSide::Early)) <==> early(self, assigned),
            (out matches Err(WindowSide::Late)) <==> (late(self, assigned) && !early(self, assigned)),
    ))]
    pub fn judge(self, assigned: Timestamp) -> Result<(), WindowSide> {
        judge_window(self.bounds(), assigned.0)
    }
}
