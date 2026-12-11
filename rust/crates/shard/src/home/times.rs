//! The system time home granted each version: the cut's one time (SHARD-v2 ix-interface 2, R36).
//!
//! Home's one sequencer gives the database one version line, and each grant on it a system time, never below the grant before
//! it. A pinned cut at `v` reads at the time of that line at `v`: the time of the last timed grant at or below `v`. It is home's
//! alone to answer, because it is the only place that saw every shard's grants: an owner records the time of its own batches,
//! so a read that touches one owner sees the last of *its* batches, and two reads at the same cut over different owners would
//! otherwise judge expiry and visibility at different instants.
//!
//! The ledger is in memory and bounded: it keeps the last [`KEPT`] timed grants. It is only a cache of what the streams record
//! durably: a cut below the oldest it holds, or a home that resumed after the grants, is answered `None`, and the reader then takes
//! the time from durable state ([`PinnedCut::time`](super::super::PinnedCut::time)): home's one sequencer gave the line's grants
//! non-decreasing times and each timed grant is the one frame of one stream, which records its batch time, so the time of the line
//! at a cut is the greatest time any stream of the database records at it. The reader holds every stream for that, not only its
//! owners, so the answer is the same whichever owners it reads, before and after a resume.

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

    /// A version at or above `v⁺`, the first version of the line whose time exceeds the line's time at `v` (SHARD-v2 R60 P1 P2′),
    /// as far as the ledger shows one: the first timed grant above `v` whose time exceeds the line's at `v`. Where the ledger holds
    /// nothing at or below `v` (a home that resumed, or a `v` older than the grants it keeps), the line's time at `v` is at most
    /// its time at the oldest grant kept, which lies above `v`, so the first grant whose time exceeds that one's is still at or
    /// above `v⁺`: a bound that is never below it. `None` where no grant kept has a later time yet.
    pub(super) fn after(&self, v: Version) -> Option<Version> {
        let at = self.at(v).or_else(|| self.times.values().next().copied())?;
        self.times.range(Version(v.0.saturating_add(1))..).find(|(_, time)| **time > at).map(|(version, _)| *version)
    }

    /// `cut` snapped down below every timed grant that shares the time of the line at it with a grant above it (R60 RC6): the
    /// last version whose line time lies below that time. A cut whose time no grant above it shares is answered as it is, as is
    /// one the ledger holds no grant at or below.
    pub(super) fn snapped(&self, cut: Version) -> Version {
        let Some(at) = self.at(cut) else { return cut };
        let tied = self.times.range(Version(cut.0.saturating_add(1))..).next().is_some_and(|(_, time)| *time <= at);
        if !tied {
            return cut;
        }
        let first = self.times.range(..=cut).rev().take_while(|(_, time)| **time == at).last().map_or(cut, |(version, _)| *version);
        Version(first.0.saturating_sub(1))
    }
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
    fn a_cut_tied_by_the_time_of_a_grant_above_it_snaps_below_the_tie() {
        let mut times = VersionTimes::default();
        times.grant(Version(10), Timestamp(100));
        times.grant(Version(12), Timestamp(120));
        times.grant(Version(13), Timestamp(120));
        times.grant(Version(15), Timestamp(150));
        assert_eq!(times.snapped(Version(12)), Version(11), "RC6: 13 shares 12's time, so the cut keeps neither");
        assert_eq!(times.snapped(Version(13)), Version(13), "no grant above 13 shares its time");
        assert_eq!(times.snapped(Version(11)), Version(11), "11 reads at 10's time, which nothing above shares");
        assert_eq!(times.snapped(Version(5)), Version(5), "a cut the ledger holds nothing at is answered as it is");
    }

    #[test]
    fn the_first_version_after_a_time_is_the_first_grant_later_than_the_line_there() {
        let mut times = VersionTimes::default();
        assert_eq!(times.after(Version(5)), None, "an empty ledger shows no later version");
        times.grant(Version(10), Timestamp(100));
        times.grant(Version(12), Timestamp(100));
        times.grant(Version(13), Timestamp(130));
        assert_eq!(times.after(Version(10)), Some(Version(13)), "12 shares 10's time, so v⁺ is 13 (P2′)");
        assert_eq!(times.after(Version(11)), Some(Version(13)), "11 reads at 10's time");
        assert_eq!(times.after(Version(13)), None, "nothing later is granted yet");
        assert_eq!(times.after(Version(5)), Some(Version(13)),
            "a version below the ledger is bounded by the first grant later than the oldest one kept, never below v⁺");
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
