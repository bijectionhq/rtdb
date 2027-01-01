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

use rtdb_submit::submit::HistoryWindow;
use rtdb_value::error::Anomaly;
use rtdb_value::timestamp::Timestamp;

use crate::model::GuardedWrite;

/// Checks a request's lower window bound `not_before` against the keeper-witnessed lower bound `witnessed_lo`.
///
/// Returns `Some(retry_after)` (`not_before - witnessed_lo`) when `witnessed_lo < not_before`, admitting only when
/// `witnessed_lo >= not_before`. Because the writer's witnessed grant assigns at least `witnessed.upper() >= witnessed.lower()`,
/// a committed write is never before `not_before`.
pub fn check_not_before(not_before: Option<Timestamp>, witnessed_lo: Timestamp) -> Option<Duration> {
    opening::opening_wait(not_before.map(|at| at.0), witnessed_lo.0).map(Duration::from_micros)
}

/// Whether `[not_before, before)` holds no instant because its bounds cross.
pub(crate) fn is_empty(not_before: Option<Timestamp>, before: Option<Timestamp>) -> bool {
    opening::bounds_cross(not_before.map(|at| at.0), before.map(|at| at.0))
}

/// Non-terminal `Busy` refusal returned when `witnessed_lo < not_before`.
pub fn window_pending(retry_after: Duration) -> Anomaly {
    Anomaly::from_code(crate::errors::WINDOW_PENDING, "The transaction window has not opened")
        .with_retry_after(retry_after)
}

/// The stamp an erase decided at `time` takes under the decision's keeper witness, whose upper bound is `ceiling`:
/// Logkeeper's origin ([`rtdb_domain::lapse::stamp`], Lean `Logkeeper.WitnessedTime.Stamp.assign`). An erase is admitted
/// only when its time is that ceiling, so its `t_e` carries the ceiling it was assigned under and every cutoff armed from
/// it (the in-flight deadline, the acknowledgement bound, the legal erase-by bound) is judged from a bounded origin:
/// never early (`Stamp.cutoff_not_early`), never later than the ceiling plus its length (`Stamp.cutoff_bounded`).
///
/// The grant assigns at or above the ceiling. Where a predecessor, a census moment, an ordering sample or a hint pushed
/// it above, the erase is refused non-terminally ([`crate::errors::ERASE_STAMP_PENDING`], retried after the excess on a
/// later witness): a fast host clock costs liveness, never the bound (`Origin.Independence.hostAssign_cutoff_late`).
/// A decision with no ceiling, or below it, was not granted at a witness and refuses
/// ([`crate::errors::ERASE_UNWITNESSED`]): a `t_e` below the ceiling could expire early
/// (`Origin.Independence.floorAssign_cutoff_early`).
pub fn erase_stamp(time: Timestamp, ceiling: Option<Timestamp>) -> Result<rtdb_domain::lapse::Stamp, Anomaly> {
    let Some(ceiling) = ceiling else { return Err(unwitnessed()) };
    match rtdb_domain::lapse::stamp(Some(ceiling), time) {
        Some(stamp) if opening::agrees(time.0, ceiling.0, stamp.time(), stamp.ceiling()) => Ok(stamp),
        Some(_) => Err(unwitnessed()),
        None => Err(stamp_pending(time, ceiling)),
    }
}

fn unwitnessed() -> Anomaly {
    Anomaly::from_code(crate::errors::ERASE_UNWITNESSED,
        "An erase is admitted only at its keeper-witnessed ceiling, and this decision was not granted there")
}

/// The refusal of an erase whose time is above its ceiling, which a witness after the excess can answer.
fn stamp_pending(time: Timestamp, ceiling: Timestamp) -> Anomaly {
    match opening::opening_wait(Some(time.0), ceiling.0) {
        Some(excess) => Anomaly::from_code(crate::errors::ERASE_STAMP_PENDING,
            "An erase's time passed its keeper-witnessed ceiling: it waits for a later witness")
            .with_retry_after(Duration::from_micros(excess)),
        None => unwitnessed(),
    }
}

/// The legal deadline of an erase stamped at `t_e` under `bound`: the one arming rule
/// ([`rtdb_domain::erasure_time::legal_erase_by_bound`], `rtdb_domain::lapse::arm`, Logkeeper `Stamp.arm`). Refuses
/// [`crate::errors::ERASE_BY_UNARMED`] where it would pass the timestamp range: an erase owes a deadline it can state, so
/// it is not admitted with none, and never with a saturated one (Phase 20 G3).
pub fn erase_by(t_e: Timestamp, bound: Duration) -> Result<Timestamp, Anomaly> {
    rtdb_domain::erasure_time::legal_erase_by_bound(t_e, bound).ok_or_else(|| Anomaly::from_code(
        crate::errors::ERASE_BY_UNARMED, "An erase's legal deadline would pass the timestamp range: it is refused, not saturated",
    ))
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fit;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod opening;
pub use fit::{TimeWindow, WindowFit};
pub(crate) use opening::resolution_deadline;

impl TimeWindow {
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transact::{Effects, Window};

    const WINDOW: TimeWindow = TimeWindow { not_before: Some(Timestamp(100)), before: Some(Timestamp(200)) };

    #[test]
    fn a_typed_grant_observes_the_predecessor_and_excludes_the_upper_endpoint() {
        use crate::system_time::{TimeRefusal, TimeReq};
        use crate::transact::GrantedTime;

        let grant = GrantedTime {
            predecessor: Some(Timestamp(199)),
            request: TimeReq::Observed(100),
            lead: None,
        };
        let assigned = grant.assigned().unwrap();
        assert_eq!(assigned, Timestamp(200));
        assert_eq!(WINDOW.fit(assigned), WindowFit::Late);
        let last = GrantedTime { predecessor: Some(Timestamp(i64::MAX - 1)), ..grant };
        assert_eq!(last.assigned(), Err(TimeRefusal::Exhausted));
    }

    #[test]
    fn pending_window_names_the_exact_delay_across_the_epoch() {
        let lower = Timestamp::MIN;
        assert_eq!(check_not_before(Some(Timestamp::MAX), lower), Some(Duration::from_micros(u64::MAX)));
        assert_eq!(check_not_before(Some(Timestamp(3)), Timestamp(-5)), Some(Duration::from_micros(8)));
        assert_eq!(check_not_before(Some(lower), lower), None);
        assert_eq!(check_not_before(Some(lower), Timestamp::MAX), None);
        assert_eq!(check_not_before(None, lower), None);
    }

    fn plain(window: Window) -> GuardedWrite {
        GuardedWrite {
            key: rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), require: Vec::new(), window, guards: Vec::new(), then: Effects::default(),
            otherwise: Effects::default(), requires: Vec::new(), adapter: None, request_digest: None, request_memory: None, 
            anchor: rtdb_storage_encoding::id::Place::Home,
        }
    }

    #[test]
    fn the_default_window_admits_both_extremes_with_the_default_verdict() {
        let window = TimeWindow::default();
        assert_eq!(window, TimeWindow::OPEN);
        assert_eq!(WindowFit::default(), WindowFit::Inside);
        assert_eq!(window.fit(Timestamp::MIN), WindowFit::default());
        assert_eq!(window.fit(Timestamp::MAX), WindowFit::default());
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
    fn a_resolution_keeps_the_earliest_deadline_and_is_due_immediately_if_late() {
        assert_eq!(resolution_deadline(10, 30, None, None), 30);
        assert_eq!(resolution_deadline(10, 30, Some(40), Some(50)), 30);
        assert_eq!(resolution_deadline(10, 30, Some(15), Some(20)), 15);
        assert_eq!(resolution_deadline(10, 30, Some(25), Some(20)), 20);
        assert_eq!(resolution_deadline(10, 30, Some(i64::MIN), None), 10);
        assert_eq!(resolution_deadline(10, i64::MAX, None, Some(9)), 10);
    }

    #[test]
    fn an_erase_is_stamped_only_at_its_witness_ceiling() {
        let stamp = erase_stamp(Timestamp(500), Some(Timestamp(500))).unwrap();
        assert_eq!((stamp.time(), stamp.ceiling()), (500, 500));
        assert!(!opening::agrees(499, 500, 499, 500));
        assert!(!opening::agrees(500, 500, 499, 500));
        assert!(!opening::agrees(500, 500, 500, 501));
        let extreme = erase_stamp(Timestamp(i64::MAX), Some(Timestamp(i64::MIN))).unwrap_err();
        assert_eq!(extreme.retry_after(), Some(Duration::from_micros(u64::MAX)));
        let ahead = erase_stamp(Timestamp(10_500), Some(Timestamp(500))).unwrap_err();
        assert_eq!(ahead.code, crate::errors::ERASE_STAMP_PENDING, "a fast floor is refused, never stepped past");
        assert_eq!(ahead.retry_after(), Some(Duration::from_micros(10_000)));
        assert_eq!(erase_stamp(Timestamp(499), Some(Timestamp(500))).unwrap_err().code, crate::errors::ERASE_UNWITNESSED,
            "below the ceiling the cutoff could expire early");
        assert_eq!(erase_stamp(Timestamp(500), None).unwrap_err().code, crate::errors::ERASE_UNWITNESSED);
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
