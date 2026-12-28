//! What the last round of trusted time told this process.
//!
//! A Monitor Object. Whoever asks the log for the time through it leaves behind the instant that has passed for certain and the
//! distance of the wall clock of this host. The gauges and the clock of the capabilities read both without asking the keepers.
use std::sync::Arc;

use bijection_effects::WallClock;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use rtdb_auth::policy_cache::WitnessedFloor;
use rtdb_domain::time::{TimeOracle, TimeWindow};
use rtdb_log::RtdbLog;
use rtdb_value::{error::Result, timestamp::Timestamp};

#[path = "keeper_time_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keeper_time_step;
use keeper_time_step as step;
pub(crate) use step::WallError;

#[derive(Clone, Copy)]
struct Round {
    passed_us: i64,
    error: WallError,
}

pub(crate) struct KeeperTime {
    log: Arc<dyn RtdbLog>,
    wall: Arc<dyn WallClock>,
    last: Mutex<Option<Round>>,
}

impl KeeperTime {
    pub(crate) fn new(log: Arc<dyn RtdbLog>, wall: Arc<dyn WallClock>) -> Self {
        Self { log, wall, last: Mutex::new(None) }
    }

    /// The distance of the wall clock at the last round, or `None` before the first one.
    pub(crate) fn wall_error(&self) -> Option<WallError> { self.last.lock().map(|round| round.error) }
}

impl TimeOracle for KeeperTime {
    fn time_window(&self) -> BoxFuture<'_, Result<TimeWindow>> {
        Box::pin(async move {
            let before = self.wall.now().as_micros();
            let window = self.log.time_window().await?;
            let after = self.wall.now().as_micros();
            let lower = window.lower().bound_us();
            let error = step::wall_error(before, after, lower, window.upper().0);
            let mut last = self.last.lock();
            *last = Some(Round { passed_us: step::raised(last.map(|round| round.passed_us), lower), error });
            Ok(window)
        })
    }
}

impl WitnessedFloor for KeeperTime {
    fn passed(&self) -> Option<Timestamp> { self.last.lock().map(|round| Timestamp(round.passed_us)) }
}

#[cfg(test)]
mod tests {
    use super::{WallError, step};

    #[test]
    fn only_a_reading_that_the_round_cannot_explain_counts_as_an_error() {
        let none = WallError { behind_us: 0, ahead_us: 0 };
        assert_eq!(step::wall_error(10, 20, 5, 30), none);
        assert_eq!(step::wall_error(10, 20, 25, 30), WallError { behind_us: 5, ..none });
        assert_eq!(step::wall_error(40, 50, 25, 30), WallError { ahead_us: 10, ..none });
        assert_eq!(step::wall_error(i64::MAX, i64::MAX, 0, i64::MIN).ahead_us, i64::MAX);
    }

    #[test]
    fn a_late_answer_does_not_take_back_a_proven_instant() {
        assert_eq!((step::raised(None, 3), step::raised(Some(7), 3), step::raised(Some(3), 7)), (3, 7, 7));
    }
}
