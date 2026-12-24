//! How far this host's wall clock is from the keepers' time (premise X-19), and how far past the last known instant a time
//! may lie that this process takes.

use std::{sync::{Arc, atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering}}, time::Duration};

use logkeeper_contract::{OnlineBounds, effects::WallClock};

use crate::signed_time::witness_step::{self, Taken, Waited};

/// The most that a time may lie past the last known instant: the step that a keeper's own clock may take between two
/// signatures, and that Logkeeper allows between the answers of one round.
pub(crate) const TIME_LIMIT_US: u64 = logkeeper_contract::MAX_WITNESS_STEP.as_micros() as u64;

/// A round that may be older than this vouches for no time that this host proposes. So a process that writes asks the keepers
/// at least once an hour, for all its databases together, and that one group of writes takes one more round trip.
const ROUND_AGE_US: u64 = 3_600_000_000;

/// No round was measured yet.
const UNREAD: i64 = -1;

/// The certain part of the gap at the last verified keeper round of this process. The width of a round and the keepers'
/// own error bounds are not counted, so a small gap can stay unseen and a gap that is told exists, if X-7 holds.
pub struct WallGap {
    wall: Arc<dyn WallClock>,
    behind_us: AtomicI64,
    ahead_us: AtomicI64,
    known: parking_lot::Mutex<Option<Known>>,
    refusing: AtomicBool,
    beyond_reach: AtomicU64,
    clock_behind: AtomicU64,
}

/// An instant that had passed by `since`, read on the clock that counts through a suspend: the lower end of the last
/// verified round, which at most one wrong keeper cannot raise. Two wrong keepers that agree and move less than the limit
/// from round to round are not noticed: each round that is taken becomes the next one's reference.
#[derive(Clone, Copy)]
struct Known {
    at_us: i64,
    since: Duration,
}

impl Known {
    /// The time that has passed by `now`, for every rate that this host's clock may run at.
    fn waited(self, now: Duration, rate_ppm: u32) -> Waited {
        let counted = u64::try_from(now.saturating_sub(self.since).as_micros()).unwrap_or(u64::MAX);
        Waited {
            least: logkeeper_contract::rate_min_elapsed_us(counted, rate_ppm).unwrap_or(0),
            most: logkeeper_contract::rate_max_elapsed_us(counted, rate_ppm).unwrap_or(u64::MAX),
        }
    }
}

/// A round told a time that lies past `reach`, so no time is taken from it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Beyond {
    pub(crate) reach: i64,
    /// No round of this process came before it, so it was held against this node's own clock alone.
    pub(crate) first: bool,
}

impl Beyond {
    pub(crate) const fn told(self) -> &'static str {
        if self.first {
            "The keepers tell a time more than ten minutes past this node's own clock. No earlier round of this process says \
             which is right, and one node with a slow clock is likelier than two such keepers. Check this node's clock first"
        } else {
            "The keepers agree on a time more than ten minutes past both the last round and this node's clock. \
             Compare the clocks of the keepers and of this node"
        }
    }
}

/// The least error of the wall clock that explains one round, in microseconds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WallError {
    pub behind_us: i64,
    pub ahead_us: i64,
}

impl WallGap {
    pub fn new(wall: Arc<dyn WallClock>) -> Self {
        Self {
            wall, behind_us: AtomicI64::new(UNREAD), ahead_us: AtomicI64::new(UNREAD),
            known: parking_lot::Mutex::new(None), refusing: AtomicBool::new(false), beyond_reach: AtomicU64::new(0), clock_behind: AtomicU64::new(0),
        }
    }

    /// Refuses a verified round whose upper end `told` may not become a commit time at `now`. The round is held against the
    /// round before it and the longest wait since then, or against this host's wall clock where that reads later. A round that
    /// told no time passes here, and the caller has its refusal.
    pub(crate) fn take(&self, told: Option<OnlineBounds>, now: Duration, rate_ppm: u32) -> Result<(), Beyond> {
        let mut known = self.known.lock();
        let (first, wall_us) = (known.is_none(), self.wall.now().as_micros());
        let reference = witness_step::reference(known.map(|known| (known.at_us, known.waited(now, rate_ppm))), wall_us);
        match (witness_step::taken(told.map(|round| round.latest_begin_us()), reference, TIME_LIMIT_US), told) {
            (Taken::Time, Some(round)) => {
                *known = Some(Known { at_us: round.earliest_end_us(), since: now });
                self.refusing.store(false, Ordering::Relaxed);
            }
            // The callers ask again, so only the first refusal of a run is logged.
            (Taken::Beyond { reach }, Some(round)) => {
                self.beyond_reach.fetch_add(1, Ordering::Relaxed);
                let beyond = Beyond { reach, first };
                if !self.refusing.swap(true, Ordering::Relaxed) {
                    tracing::error!(target: "rtdb::incident", code = crate::errors::BEYOND_REACH.name,
                        told_us = round.latest_begin_us(), reach_us = reach, node_us = wall_us, first,
                        "{}. No time is taken from them", beyond.told());
                }
                return Err(beyond);
            }
            _ => {}
        }
        Ok(())
    }

    /// Whether a time `at_us` that this host's own clock proposes at `now` may be stored. Before the first round of the
    /// process, and once the last one is an hour old, nothing vouches for that clock.
    pub(crate) fn reaches(&self, at_us: i64, now: Option<Duration>, rate_ppm: u32) -> bool {
        let (Some(known), Some(now)) = (*self.known.lock(), now) else { return false };
        witness_step::in_reach(at_us, known.at_us, known.waited(now, rate_ppm), TIME_LIMIT_US, ROUND_AGE_US)
    }

    /// The time that ends a turn, where this host's wall clock reads `wall_us` at `now`: the wall within reach of the last
    /// round, and else the instant that has passed for certain. Before the first round of the process no time has.
    pub(crate) fn vouched(&self, wall_us: i64, now: Option<Duration>, rate_ppm: u32) -> i64 {
        let (Some(known), Some(now)) = (*self.known.lock(), now) else { return i64::MIN };
        witness_step::vouched(wall_us, known.at_us, known.waited(now, rate_ppm), TIME_LIMIT_US)
    }

    /// How many rounds told a time beyond reach.
    pub fn beyond_reach(&self) -> u64 { self.beyond_reach.load(Ordering::Relaxed) }

    /// How many rounds found this host's wall clock so far behind that its writes no longer take their time from it.
    pub fn clock_behind(&self) -> u64 { self.clock_behind.load(Ordering::Relaxed) }

    /// The wall reading to take before a round starts.
    pub(crate) fn begin(&self) -> i64 { self.wall.now().as_micros() }

    /// Compares the clock with a round that started after `begun` was read and has ended.
    pub(crate) fn end(&self, begun: i64, round: OnlineBounds) {
        let span = round.real_time();
        let error = wall_error(begun, self.wall.now().as_micros(), span.earliest_end_us, span.latest_begin_us);
        let far = |behind_us: i64| behind_us > TIME_LIMIT_US as i64;
        let before = self.behind_us.swap(error.behind_us, Ordering::Relaxed);
        if far(error.behind_us) {
            self.clock_behind.fetch_add(1, Ordering::Relaxed);
            // Every write asks for a round then, so only the first round of a run is logged.
            if !far(before) {
                tracing::error!(target: "rtdb::incident", code = "rtdb.clock/node-behind", behind_us = error.behind_us,
                    "This node's clock is behind the keepers' time. Every write here asks the keepers for its time first, \
                     so writes are slower until the clock is repaired");
            }
        }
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

    fn round(at_us: i64) -> OnlineBounds {
        logkeeper_contract::quorum_online_bounds(&[at_us; 3], 1, 0, logkeeper_contract::ClockBounds::EXACT).unwrap()
    }

    #[test]
    fn a_time_past_the_limit_is_an_incident_and_moves_nothing() {
        const LIMIT: i64 = TIME_LIMIT_US as i64;
        const START: i64 = 1_800_000_000_000_000;
        const YEARS: i64 = 2 * 365 * 86_400 * 1_000_000;
        let gap = WallGap::new(rtdb_effects::manual::FixedWall::at_micros(START));
        let at = Duration::from_secs;
        assert!(!gap.reaches(START, Some(at(1)), 0), "no round vouches for this host's clock yet");
        assert_eq!(gap.vouched(START, Some(at(1)), 0), i64::MIN, "so it ends no turn");

        // Two keepers agree on a time years ahead, before any round of this process and after one.
        assert_eq!(gap.take(Some(round(START + YEARS)), at(1), 0), Err(Beyond { reach: START + LIMIT, first: true }));
        assert_eq!(gap.take(Some(round(START)), at(1), 0), Ok(()));
        assert_eq!(gap.take(Some(round(START + YEARS)), at(2), 0), Err(Beyond { reach: START + 1_000_000 + LIMIT, first: false }));
        assert_eq!(gap.beyond_reach(), 2);

        // This host's own clock is held to the same limit, and time that passed counts.
        assert!(gap.reaches(START + 1_000_000 + LIMIT, Some(at(2)), 0));
        assert!(!gap.reaches(START + 1_000_001 + LIMIT, Some(at(2)), 0));
        assert!(!gap.reaches(START, None, 0));

        // A host clock that may run fast moves the limit nowhere.
        assert!(!gap.reaches(START + 1_000_000 + LIMIT, Some(at(2)), 5_000));

        // A turn ends by the wall within the limit, and by the keepers' instant once the wall left it.
        assert_eq!(gap.vouched(START + 1_000_000 + LIMIT, Some(at(2)), 0), START + 1_000_000 + LIMIT);
        assert_eq!(gap.vouched(START + YEARS, Some(at(2)), 0), START + 1_000_000);
        assert_eq!(gap.vouched(START - YEARS, Some(at(2)), 0), START + 1_000_000);

        // After an hour the last round vouches for no time of this host, until the next one.
        assert!(gap.reaches(START, Some(at(3_601)), 0));
        assert!(!gap.reaches(START, Some(at(3_602)), 0));
        assert_eq!(gap.take(Some(round(START + 86_400_000_000)), at(86_401), 0), Ok(()));
        assert!(gap.reaches(START, Some(at(86_402)), 0));

        // A refused round tells nothing and is no incident.
        assert_eq!(gap.take(None, at(86_401), 0), Ok(()));
        assert_eq!(gap.beyond_reach(), 2);
    }

    /// A virtual machine that its host stopped counts none of the pause.
    #[test]
    fn a_pause_that_no_clock_counts_locks_no_time_out() {
        const DAY: i64 = 86_400_000_000;
        let wall = Arc::new(AtomicI64::new(DAY));
        let gap = WallGap::new(rtdb_effects::manual::SharedWall::over(Arc::clone(&wall)));
        let now = Duration::from_secs(1);
        assert_eq!(gap.take(Some(round(DAY)), now, 0), Ok(()));

        // The day after, before the time service set the wall again, and after it did.
        assert!(gap.take(Some(round(2 * DAY)), now, 0).is_err());
        wall.store(2 * DAY, Ordering::Relaxed);
        assert_eq!(gap.take(Some(round(2 * DAY)), now, 0), Ok(()));
        assert!(gap.reaches(2 * DAY, Some(now), 0));
    }

    #[test]
    fn a_clock_far_behind_is_told_by_name() {
        let gap = WallGap::new(rtdb_effects::manual::FixedWall::at_micros(0));
        gap.end(0, round(TIME_LIMIT_US as i64));
        assert_eq!(gap.clock_behind(), 0);
        gap.end(0, round(TIME_LIMIT_US as i64 + 1));
        assert_eq!(gap.clock_behind(), 1);
    }

    #[test]
    fn only_a_gap_that_the_round_cannot_explain_is_told() {
        assert_eq!(wall_error(100, 120, 90, 130), WallError { behind_us: 0, ahead_us: 0 });
        assert_eq!(wall_error(100, 120, 700, 740), WallError { behind_us: 580, ahead_us: 0 });
        assert_eq!(wall_error(900, 920, 700, 740), WallError { behind_us: 0, ahead_us: 160 });
    }
}
