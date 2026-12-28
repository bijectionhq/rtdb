//! From when until when a row counts in a live total.
//!
//! A subscriber keeps a total and folds later changes into it. Time alone also changes it: a row enters a window that moves with
//! the clock, leaves it, or expires. Each row is scheduled once for both ends, so a wrong end is a wrong total that no
//! commit repairs. The Verus area is `summary_stay`.

#![allow(unexpected_cfgs)]

use rtdb_index::section::{ValidSlice, clock_at_valid_boundary};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The valid time that a total reads: a window that stands, or the one instant that moves with the clock and was this one at
/// the start.
#[derive(Clone, Copy)]
pub(super) enum SummaryWindow {
    Fixed(ValidSlice),
    Moving(i64),
}

/// A moving instant starts at the lower bound. A fixed window keeps both bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    moving ==> out == SummaryWindow::Moving(valid.from),
    !moving ==> out == SummaryWindow::Fixed(valid),
))]
pub(super) fn summary_window(valid: ValidSlice, moving: bool) -> SummaryWindow {
    if moving { SummaryWindow::Moving(valid.from) } else { SummaryWindow::Fixed(valid) }
}

/// `from` is absent where the row counts already, and `until` where the clock never removes it.
#[derive(Clone, Copy)]
pub(super) struct Stay {
    pub from: Option<i64>,
    pub until: Option<i64>,
}

pub(super) enum KeptBoundaryAction {
    Ignore,
    AdmitNow(u64),
    ScheduleFuture(i64, u64),
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a total over `window`, begun at `start`, counts the row at `clock`. A row without bounds is valid from the time
/// that it was written, and a window that stands takes it as it is.
pub(super) open spec fn counted(
    window: SummaryWindow, start: int, bounds: Option<(ValidSlice, i64)>, written: i64, clock: int,
) -> bool {
    &&& bounds matches Some((_, expires)) ==> (expires < i64::MAX ==> clock < expires)
    &&& match window {
        SummaryWindow::Fixed(window) => bounds matches Some((slice, _)) ==> {
            &&& slice.from < slice.to && window.from < window.to
            &&& slice.from < window.to && window.from < slice.to
        },
        SummaryWindow::Moving(valid_at) => {
            let now = valid_at + (clock - start);
            match bounds { Some((slice, _)) => slice.from <= now < slice.to, None => written <= now }
        },
    }
}

/// The clock and its valid instant stay below the greatest instant, which stands for no end.
pub(super) open spec fn reached(window: SummaryWindow, start: int, clock: int) -> bool {
    &&& start <= clock < i64::MAX
    &&& window matches SummaryWindow::Moving(valid_at) ==> valid_at + (clock - start) < i64::MAX
}

pub(super) open spec fn lasts(stay: Stay, clock: int) -> bool {
    &&& stay.from matches Some(from) ==> from <= clock
    &&& stay.until matches Some(until) ==> clock < until
}

pub(super) open spec fn kept_at(action: KeptBoundaryAction, clock: int) -> int {
    match action {
        KeptBoundaryAction::Ignore => 0,
        KeptBoundaryAction::AdmitNow(rows) => rows as int,
        KeptBoundaryAction::ScheduleFuture(at, rows) => if at <= clock { rows as int } else { 0 },
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (one.from < one.to && other.from < other.to && one.from < other.to && other.from < one.to),
))]
fn overlap(one: ValidSlice, other: ValidSlice) -> bool {
    one.from < one.to && other.from < other.to && one.from < other.to && other.from < one.to
}

/// When the row counts from `time` on, `None` where it never does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None ==> forall|clock: int| time <= clock && #[trigger] reached(window, start as int, clock)
        ==> !counted(window, start as int, bounds, written, clock),
    out matches Some(stay) ==> {
        &&& forall|clock: int| time <= clock && #[trigger] reached(window, start as int, clock)
            ==> counted(window, start as int, bounds, written, clock) == lasts(stay, clock)
        &&& stay.from matches Some(from) ==> time < from
        &&& stay.until matches Some(until) ==> time < until
        &&& stay.from is Some && stay.until is Some ==> stay.from->0 < stay.until->0
        &&& bounds is None ==> stay.until is None
    },
))]
pub(super) fn stay(
    window: SummaryWindow, start: i64, bounds: Option<(ValidSlice, i64)>, written: i64, time: i64,
) -> Option<Stay> {
    let (slice, expires) = match bounds {
        Some(bounds) => bounds,
        None => (ValidSlice { from: written, to: i64::MAX }, i64::MAX),
    };
    let (enters, leaves) = match window {
        SummaryWindow::Fixed(window) => {
            if bounds.is_some() && !overlap(slice, window) { return None; }
            (None, None)
        }
        SummaryWindow::Moving(valid_at) => {
            if slice.to <= valid_at { return None; }
            let enters = clock_at_valid_boundary(start, valid_at, slice.from);
            if slice.from > valid_at && enters.is_none() { return None; }
            (enters, clock_at_valid_boundary(start, valid_at, slice.to))
        }
    };
    let expiry = if expires < i64::MAX { Some(expires) } else { None };
    let until = match (leaves, expiry) {
        (Some(leaves), Some(expiry)) => Some(if expiry < leaves { expiry } else { leaves }),
        (Some(leaves), None) => Some(leaves),
        (None, expiry) => expiry,
    };
    if let Some(until) = until {
        let never_enters = match enters { Some(enters) => until <= enters, None => false };
        if until <= time || never_enters { return None; }
    }
    let from = match enters {
        Some(enters) => if enters > time { Some(enters) } else { None },
        None => None,
    };
    Some(Stay { from, until })
}

/// A kept count enters once, at the same clock as an unbounded row written at `written`.
#[cfg_attr(verus_keep_ghost, verus_spec(action => ensures
    action matches KeptBoundaryAction::AdmitNow(n) ==> in_keys && 0 < n && n == rows,
    action matches KeptBoundaryAction::ScheduleFuture(at, n) ==> in_keys && 0 < n && n == rows && time < at,
    forall|clock: int| time <= clock && #[trigger] reached(window, start as int, clock)
        ==> kept_at(action, clock) == if in_keys && counted(window, start as int, None, written, clock) {
            rows as int
        } else { 0 },
))]
pub(super) fn kept_boundary_action(
    window: SummaryWindow, start: i64, written: i64, time: i64, rows: u64, in_keys: bool,
) -> KeptBoundaryAction {
    if rows == 0 || !in_keys { return KeptBoundaryAction::Ignore; }
    match stay(window, start, None, written, time) {
        None => KeptBoundaryAction::Ignore,
        Some(stay) => match stay.from {
            None => KeptBoundaryAction::AdmitNow(rows),
            Some(at) => KeptBoundaryAction::ScheduleFuture(at, rows),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(window: SummaryWindow, slice: Option<(i64, i64, i64)>, time: i64) -> Option<(Option<i64>, Option<i64>)> {
        stay(window, 100, slice.map(|(from, to, expires)| (ValidSlice { from, to }, expires)), 12, time)
            .map(|stay| (stay.from, stay.until))
    }

    #[test]
    fn a_row_counts_between_its_two_ends() {
        let moving = SummaryWindow::Moving(10);
        assert_eq!(at(moving, Some((15, 20, i64::MAX)), 100), Some((Some(105), Some(110))));
        assert_eq!(at(moving, Some((15, 20, 107)), 105), Some((None, Some(107))));
        assert_eq!(at(moving, Some((15, 20, 105)), 100), None);
        assert_eq!(at(moving, Some((5, 10, i64::MAX)), 100), None);
        assert_eq!(at(moving, None, 100), Some((Some(102), None)));
        let fixed = SummaryWindow::Fixed(ValidSlice { from: 0, to: 10 });
        assert_eq!(at(fixed, Some((9, 20, 130)), 100), Some((None, Some(130))));
        assert_eq!(at(fixed, Some((10, 20, 130)), 100), None);
        assert_eq!(at(fixed, None, 100), Some((None, None)));
    }
}
