//! The time window a submission carries, and the instant the sequencer fills within it (SHARD-v2 §6, R55).
//!
//! A submission names an admitted window `[not_before, before)`, never an instant. The store picks the instant: the
//! sequencer assigns `t` at grant, the earliest the line allows (V11: non-decreasing, ties ordered by version; the
//! sequencer still emits strictly increasing microseconds, so N = 1 bytes are unchanged), and every
//! acceptance-relative term of the decision is filled from that `t`: validity, expiry and `valid_at` defaults all read
//! the granted time, never a requested one. No caller-supplied instant exists to replan against.
//!
//! [`TimeWindow::fit`] is the one place a window is judged against an instant. Where no instant of the window is
//! possible, because the line's current time already lies at or past `before` (or, for a window that has not opened,
//! before `not_before`), the grant carries the typed [`WindowFit`] and the decision refuses with the matching kind:
//! `Late` is [`crate::errors::WINDOW_EXPIRED`] for a plain write and `OutsideWindow(Late)` for a typed submission,
//! `Early` is `OutsideWindow(Early)`. A cross-shard coordinator reads the verdict off its grant and ends the
//! transaction as a `Refuse` without reading any peer.

use std::time::Duration;

use rtdb_typed::submit::HistoryWindow;
use rtdb_value::error::Anomaly;
use rtdb_value::timestamp::Timestamp;

use crate::model::GuardedWrite;

/// Checks a request's lower window bound `not_before` against the keeper-witnessed lower bound `witnessed_lo`.
///
/// Returns `Some(retry_after)` (`not_before - witnessed_lo`) when `witnessed_lo < not_before`, admitting only when
/// `witnessed_lo >= not_before`. Because the writer's witnessed grant assigns at least `witnessed.upper() >= witnessed.lower()`,
/// a committed write is never before `not_before`.
pub fn check_not_before(not_before: Option<Timestamp>, witnessed_lo: Timestamp) -> Option<Duration> {
    let start = not_before?;
    (witnessed_lo < start).then(|| {
        let delay = u64::try_from(start.0.saturating_sub(witnessed_lo.0)).unwrap_or(0);
        Duration::from_micros(delay)
    })
}

/// Non-terminal `Busy` refusal returned when `witnessed_lo < not_before`.
pub fn window_pending(retry_after: Duration) -> Anomaly {
    Anomaly::from_code(crate::errors::WINDOW_PENDING, "The transaction window has not opened")
        .with_retry_after(retry_after)
}

/// How an instant sits against a window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum WindowFit {
    /// The instant lies in the window: the grant stands.
    #[default]
    Inside,
    /// The instant lies before `not_before`: the window has not opened on the line.
    Early,
    /// The instant lies at or past `before`: no instant of the window is possible any more.
    Late,
}

/// The half-open window `[not_before, before)` of a submission; an absent bound is open.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TimeWindow {
    pub not_before: Option<Timestamp>,
    pub before: Option<Timestamp>,
}

impl TimeWindow {
    /// No bound: every instant fits.
    pub const OPEN: Self = Self { not_before: None, before: None };

    /// The window `request` is granted within. A typed submission's `within` is judged at the granted instant, both
    /// bounds. A plain write's `before` is judged at it too; its `not_before` is judged on the keepers' witnessed lower
    /// bound by the decision (Pass E-window, `NotYet`), not on the instant, so it is left out here.
    pub fn of(request: &GuardedWrite) -> Self {
        match request.adapter_submit().and_then(|(_, submit)| submit.within) {
            Some(HistoryWindow::NotBefore(not_before)) => Self { not_before: Some(not_before), before: None },
            Some(HistoryWindow::Before(before)) => Self { not_before: None, before: Some(before) },
            Some(HistoryWindow::Between { not_before, before }) => Self { not_before: Some(not_before), before: Some(before) },
            None => Self { not_before: None, before: request.window.before },
        }
    }

    /// Where `at` sits against the window. The late side wins where the bounds cross: no instant of an empty window
    /// is possible.
    pub fn fit(self, at: Timestamp) -> WindowFit {
        if self.before.is_some_and(|before| at >= before) {
            WindowFit::Late
        } else if self.not_before.is_some_and(|not_before| at < not_before) {
            WindowFit::Early
        } else {
            WindowFit::Inside
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transact::{Effects, Window};

    const WINDOW: TimeWindow = TimeWindow { not_before: Some(Timestamp(100)), before: Some(Timestamp(200)) };

    fn plain(window: Window) -> GuardedWrite {
        GuardedWrite {
            key: rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), require: Vec::new(), window, guards: Vec::new(), then: Effects::default(),
            otherwise: Effects::default(), requires: Vec::new(), adapter: None, request_digest: None, request_memory: None, client_admission_tag: None, write_admission: None,
            anchor: rtdb_value::id::Place::Home,
        }
    }

    #[test]
    fn a_window_is_half_open_and_an_open_bound_admits_everything() {
        assert_eq!(WINDOW.fit(Timestamp(99)), WindowFit::Early);
        assert_eq!(WINDOW.fit(Timestamp(100)), WindowFit::Inside);
        assert_eq!(WINDOW.fit(Timestamp(199)), WindowFit::Inside);
        assert_eq!(WINDOW.fit(Timestamp(200)), WindowFit::Late);
        assert_eq!(TimeWindow::OPEN.fit(Timestamp(i64::MIN)), WindowFit::Inside);
        assert_eq!(TimeWindow::OPEN.fit(Timestamp(i64::MAX)), WindowFit::Inside);
    }

    #[test]
    fn the_late_side_wins_where_the_bounds_cross() {
        let crossed = TimeWindow { not_before: Some(Timestamp(300)), before: Some(Timestamp(200)) };
        assert_eq!(crossed.fit(Timestamp(250)), WindowFit::Late);
    }

    #[test]
    fn a_plain_write_s_window_is_its_before_and_leaves_not_before_to_the_witnessed_bound() {
        assert_eq!(TimeWindow::of(&plain(Window::default())), TimeWindow::OPEN);
        let bounded = plain(Window { not_before: Some(Timestamp(10)), before: Some(Timestamp(50)) });
        assert_eq!(TimeWindow::of(&bounded), TimeWindow { not_before: None, before: Some(Timestamp(50)) });
    }
}
