//! How far this host's wall clock is from the keepers' time (premise X-19).

use std::sync::{Arc, atomic::{AtomicI64, Ordering}};

use logkeeper_contract::{OnlineBounds, effects::WallClock};

/// No round was measured yet.
const UNREAD: i64 = -1;

/// The certain part of the gap at the last verified keeper round of this process. The width of a round and the keepers'
/// own error bounds are not counted, so a small gap can stay unseen and a gap that is told exists, if X-7 holds.
pub struct WallGap {
    wall: Arc<dyn WallClock>,
    behind_us: AtomicI64,
    ahead_us: AtomicI64,
}

/// The least error of the wall clock that explains one round, in microseconds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WallError {
    pub behind_us: i64,
    pub ahead_us: i64,
}

impl WallGap {
    pub fn new(wall: Arc<dyn WallClock>) -> Self {
        Self { wall, behind_us: AtomicI64::new(UNREAD), ahead_us: AtomicI64::new(UNREAD) }
    }

    /// The wall reading to take before a round starts.
    pub(crate) fn begin(&self) -> i64 { self.wall.now().as_micros() }

    /// Compares the clock with a round that started after `begun` was read and has ended.
    pub(crate) fn end(&self, begun: i64, round: OnlineBounds) {
        let span = round.real_time();
        let error = wall_error(begun, self.wall.now().as_micros(), span.earliest_end_us, span.latest_begin_us);
        self.behind_us.store(error.behind_us, Ordering::Relaxed);
        self.ahead_us.store(error.ahead_us, Ordering::Relaxed);
    }

    /// The gap at the last round, or `None` before the first.
    pub fn reading(&self) -> Option<WallError> {
        let (behind_us, ahead_us) = (self.behind_us.load(Ordering::Relaxed), self.ahead_us.load(Ordering::Relaxed));
        (behind_us != UNREAD && ahead_us != UNREAD).then_some(WallError { behind_us, ahead_us })
    }
}

/// The round ended at `earliest_end` or later, so a clock that reads less after it is behind. It began at `latest_begin`
/// or earlier, so a clock that read more before it is ahead.
fn wall_error(before: i64, after: i64, earliest_end: i64, latest_begin: i64) -> WallError {
    WallError {
        behind_us: earliest_end.saturating_sub(after).max(0),
        ahead_us: before.saturating_sub(latest_begin).max(0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_gap_that_the_round_cannot_explain_is_told() {
        assert_eq!(wall_error(100, 120, 90, 130), WallError { behind_us: 0, ahead_us: 0 });
        assert_eq!(wall_error(100, 120, 700, 740), WallError { behind_us: 580, ahead_us: 0 });
        assert_eq!(wall_error(900, 920, 700, 740), WallError { behind_us: 0, ahead_us: 160 });
    }
}
