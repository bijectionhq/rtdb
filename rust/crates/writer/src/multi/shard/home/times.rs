//! The system time home granted each version: the cut's one time (SHARD-v2 ix-interface 2, R36).
//!
//! Home's one sequencer gives the database one version line, and each grant on it a system time, never below the grant before
//! it. A pinned cut at `v` reads at the time of that line at `v`: the time of the last timed grant at or below `v`. It is home's
//! alone to answer, because it is the only place that saw every shard's grants: an owner records the time of its own batches,
//! so a read that touches one owner sees the last of *its* batches, and two reads at the same cut over different owners would
//! otherwise judge expiry and visibility at different instants.
//!
//! The ledger is in memory and bounded: it keeps the last [`KEPT`] timed grants. A cut below the oldest it holds, or a home that
//! resumed after the grants, is answered `None`, and the reader then takes the greatest batch time its own owners record
//! ([`PinnedCut::time`](super::super::PinnedCut::time)): the cut's time is exact wherever home holds it.

use std::collections::BTreeMap;

use rtdb_value::{coord::Version, timestamp::Timestamp};

/// How many timed grants the ledger keeps.
pub(super) const KEPT: usize = 1 << 16;

#[derive(Debug, Default)]
pub(super) struct VersionTimes {
    times: BTreeMap<Version, Timestamp>,
}

impl VersionTimes {
    /// Records that `version` was granted at `time`.
    pub(super) fn grant(&mut self, version: Version, time: Timestamp) {
        self.times.insert(version, time);
        while self.times.len() > KEPT {
            self.times.pop_first();
        }
    }

    /// The time of the line at `cut`: that of the last timed grant at or below it, `None` where the ledger holds none there.
    pub(super) fn at(&self, cut: Version) -> Option<Timestamp> { self.times.range(..=cut).next_back().map(|(_, time)| *time) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_time_at_a_cut_is_that_of_the_last_timed_grant_at_or_below_it() {
        let mut times = VersionTimes::default();
        assert_eq!(times.at(Version(5)), None);
        times.grant(Version(10), Timestamp(100));
        times.grant(Version(12), Timestamp(120));
        assert_eq!(times.at(Version(9)), None, "nothing is recorded at or below the cut");
        assert_eq!(times.at(Version(10)), Some(Timestamp(100)));
        assert_eq!(times.at(Version(11)), Some(Timestamp(100)), "a version nothing timed was granted at reads the line's last time");
        assert_eq!(times.at(Version(99)), Some(Timestamp(120)));
    }

    #[test]
    fn the_ledger_keeps_only_the_newest_grants() {
        let mut times = VersionTimes::default();
        for version in 0..(KEPT as u64 + 10) {
            times.grant(Version(version + 1), Timestamp(version as i64));
        }
        assert_eq!(times.times.len(), KEPT);
        assert_eq!(times.at(Version(5)), None, "a cut below the oldest grant kept is not answered");
        assert!(times.at(Version(KEPT as u64 + 10)).is_some());
    }
}
