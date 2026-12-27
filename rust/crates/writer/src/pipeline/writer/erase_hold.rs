//! The erase hold: while an erase waits for its keeper-witnessed stamp, no member is decided on the host wall clock.
//!
//! An erase is admitted only at its witness round's ceiling (`rtdb_tx::time_window::erase_stamp`).
//! The append-bound path assigns a member from the host wall clock (`propose_witness_ceiling(wall) + max_behind`), so a
//! clock that leads true time keeps the predecessor above every later ceiling while such traffic continues, and the erase
//! is refused `erase-stamp-pending` again and again (Phase 20 history 2).
//! A refusal arms the hold.
//! Until an erase is decided, or until a keeper-witnessed lower bound reaches the hold's lapse, every member takes a
//! witness round, so the predecessor grows only to keeper ceilings and the wall clock no longer enters the bound
//! (Lean `RTDB.Erase.Hold`).
//! The hold refuses nothing and closes only a fast path: it costs latency, never safety.

use {rtdb_domain::lapse::WitnessedLower, rtdb_value::timestamp::Timestamp};
use std::time::Duration;

/// How long past a refusal's excess the hold waits for the erase's retry, judged on keeper-witnessed lower bounds.
pub(super) const ERASE_HOLD_GRACE: Duration = Duration::from_secs(1);

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hold_step;
pub(super) use hold_step::EraseHold;
use hold_step::{Seen, next};

impl Default for EraseHold {
    fn default() -> Self { Self::Open }
}

impl EraseHold {
    /// Whether the append-bound path is closed at the keeper-witnessed lower bound `lower`. With no witnessed lower bound
    /// the hold stays closed: only a keeper judgement lapses it.
    pub(super) fn closes_append_bound(self, lower: Option<WitnessedLower>) -> bool {
        match self {
            Self::Open => false,
            Self::Held { lapses_at } => !rtdb_domain::lapse::lapsed(Timestamp(lapses_at), lower),
            Self::UntilDecided => true,
        }
    }

    /// Records one member's decision. A refusal `erase-stamp-pending` at keeper-witnessed lower bound `lower` arms the
    /// hold past its excess plus [`ERASE_HOLD_GRACE`], by the one arming rule; a later refusal only extends it. A decided
    /// erase releases it.
    pub(super) fn observe(&mut self, may_erase: bool, outcome: Result<bool, &rtdb_value::error::Anomaly>, lower: Option<WitnessedLower>) {
        let seen = match outcome {
            Err(error) if error.code == rtdb_tx::errors::ERASE_STAMP_PENDING => {
                let wait = error.retry_after().unwrap_or_default().saturating_add(ERASE_HOLD_GRACE);
                Seen::Pending { until: lower.and_then(|lower| rtdb_domain::lapse::arm(lower.as_timestamp(), wait)).map(|armed| armed.0) }
            }
            Ok(decided) => hold_step::decision(may_erase, decided),
            Err(_) => Seen::Other,
        };
        *self = next(*self, seen);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at_least(time: Timestamp) -> Option<WitnessedLower> { Some(WitnessedLower::from_persisted_widened(time)) }

    fn pending(excess: Duration) -> rtdb_value::error::Anomaly {
        rtdb_value::error::Anomaly::from_code(rtdb_tx::errors::ERASE_STAMP_PENDING, "pending").with_retry_after(excess)
    }

    #[test]
    fn a_pending_erase_closes_the_wall_clock_path_until_an_erase_is_decided() {
        let mut hold = EraseHold::default();
        assert!(!hold.closes_append_bound(at_least(Timestamp(0))));
        hold.observe(true, Err(&pending(Duration::from_micros(10))), at_least(Timestamp(100)));
        let lapses_at = Timestamp(100 + 10 + 1_000_000);
        assert_eq!(hold, EraseHold::Held { lapses_at: lapses_at.0 });
        assert!(hold.closes_append_bound(at_least(Timestamp(lapses_at.0 - 1))));
        assert!(hold.closes_append_bound(None), "only a keeper judgement lapses the hold");
        hold.observe(false, Ok(true), at_least(Timestamp(200)));
        assert!(hold.closes_append_bound(at_least(Timestamp(200))), "a decided member that cannot erase keeps the hold");
        hold.observe(true, Ok(true), at_least(Timestamp(200)));
        assert_eq!(hold, EraseHold::Open);
    }

    #[test]
    fn missed_reads_and_finite_retries_never_shorten_an_unbounded_hold() {
        let mut hold = EraseHold::default();
        hold.observe(true, Err(&pending(Duration::ZERO)), None);
        let latest = at_least(Timestamp(i64::MAX));
        hold.observe(true, Ok(false), latest);
        hold.observe(true, Err(&pending(Duration::ZERO)), at_least(Timestamp(0)));
        assert_eq!(hold, EraseHold::UntilDecided);
        assert!(hold.closes_append_bound(latest));
        hold.observe(true, Ok(true), None);
        assert!(!hold.closes_append_bound(None));
    }

    #[test]
    fn the_hold_lapses_only_on_a_keeper_witnessed_lower_bound_past_its_wait() {
        let mut hold = EraseHold::default();
        hold.observe(true, Err(&pending(Duration::from_micros(10))), at_least(Timestamp(100)));
        let lapses_at = Timestamp(100 + 10 + 1_000_000);
        assert!(!hold.closes_append_bound(at_least(lapses_at)));
        hold.observe(true, Err(&pending(Duration::from_micros(5))), at_least(Timestamp(110)));
        assert_eq!(hold, EraseHold::Held { lapses_at: 110 + 5 + 1_000_000 }, "a later refusal only extends it");
    }

    #[test]
    fn a_hold_that_cannot_be_armed_lasts_until_an_erase_is_decided() {
        let mut hold = EraseHold::default();
        hold.observe(true, Err(&pending(Duration::from_micros(10))), at_least(Timestamp(i64::MAX - 1)));
        assert_eq!(hold, EraseHold::UntilDecided);
        assert!(hold.closes_append_bound(at_least(Timestamp(i64::MAX))));
        hold.observe(true, Ok(true), at_least(Timestamp(i64::MAX)));
        assert_eq!(hold, EraseHold::Open);
    }
}
