//! V5' (SHARD-v2 §3): how a reader that sees only logs proves a shard complete from home's Marks.
//!
//! Take the earliest durable Mark with `w ≥ v`, plus the latest full vector at or before it (or the vector home's root
//! checkpoint folded, where home's log is trimmed). A shard `s` is complete through `v` iff `s` has a frame at or above
//! `min(last_grant_s, v)`, or is fenced past it. A participant's `Xact`, `Refuse` or `Void` copy at `u` counts as its
//! frame at `u`, and every participant, or its successor under X6, writes one at every version it owes, so one clause is
//! enough: there is no "coordinator fenced, therefore complete" shortcut.
//!
//! Any durable Mark with `w ≥ v` is sound (R79 §3.4, lemma L-V5): a later Mark may list less than an earlier one (a
//! release, home's owed retraction, a `Void` copy, a succession that discharged grants above its cut), but every version
//! it no longer lists never lands; the earliest is the tightest. A reader that holds only the newest Mark (a follower's folded placement map)
//! is conservative, never wrong. With no Mark at or above `v` a reader asks home for one ([`ShardPort::mark`](crate::ShardPort::mark))
//! or answers `SHARD_INCOMPLETE`.

use std::collections::BTreeMap;

use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::{PlacedRecord as Record, LastGrant, ShardRecord};
use rtdb_value::{coord::Version, timestamp::Timestamp};

use crate::CommittedFrame;

/// One Mark as a reader folds it: its `w`, the last grant of each shard and the line time at that cut if known.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarkVector {
    pub w: Version,
    pub last_grant: BTreeMap<ShardId, Version>,
    pub time_floor: Option<Timestamp>,
}

impl MarkVector {
    /// The vector the placement map folded through the newest Mark it applied (home's root checkpoint carries it), `None`
    /// before the first Mark.
    pub fn of_placement(placement: &crate::shard_placement::ShardPlacement) -> Option<Self> {
        let w = Version(placement.mark_w()?);
        Some(Self {
            w,
            last_grant: placement.last_grants().map(|(shard, version)| (shard, Version(version))).collect(),
            time_floor: placement.mark_time_floor().map(Timestamp),
        })
    }
}

/// The Marks a reader holds, in ascending `w`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Marks {
    vectors: Vec<MarkVector>,
}

impl Marks {
    /// The Marks of home's stream, `home` its frames in version order, from the first full Mark on: a delta before one has
    /// no vector to apply to (its log was trimmed below it), and the vector home's root checkpoint folded is the newest
    /// Mark's, `newest`, which ends the list.
    pub fn read(home: &[CommittedFrame], newest: Option<MarkVector>) -> Self {
        let mut vectors: Vec<MarkVector> = Vec::new();
        let mut vector: Option<BTreeMap<ShardId, Version>> = None;
        for frame in home {
            let Record::Shard(ShardRecord::Mark { w, last_grant, time_floor, .. }) = &frame.record else { continue };
            if last_grant.is_full() {
                vector = Some(BTreeMap::new());
            }
            let Some(held) = vector.as_mut() else { continue };
            for grant in last_grant.grants().iter().filter(|grant| grant.owed.is_none()) {
                held.insert(grant.shard, Version(grant.version));
            }
            for grant in last_grant.grants().iter().filter(|grant| grant.owed.is_some()) {
                let entry = held.entry(grant.shard).or_insert(Version(0));
                *entry = (*entry).max(Version(grant.version));
            }
            vectors.push(MarkVector {
                w: Version(*w), last_grant: held.clone(), time_floor: time_floor.map(Timestamp),
            });
        }
        if let Some(newest) = newest
            && vectors.last().is_none_or(|last| last.w < newest.w)
        {
            vectors.push(newest);
        }
        Self { vectors }
    }

    /// Marks read from only the newest one a reader folded.
    pub fn newest(newest: Option<MarkVector>) -> Self { Self { vectors: newest.into_iter().collect() } }

    /// Marks from the same captured Home head that supplied the owner parts.
    pub fn of_head(head: &rtdb_fold_persisted::head::HeadState) -> Self {
        use crate::HeadPlacement as _;
        Self::newest(MarkVector::of_placement(head.meta.shard_placement()))
    }

    pub fn is_empty(&self) -> bool { self.vectors.is_empty() }

    /// The earliest Mark with `w ≥ v`, `None` where no durable Mark reaches `v`: the reader asks home for one.
    pub fn at(&self, v: Version) -> Option<&MarkVector> {
        self.vectors.iter().find(|mark| mark.w >= v)
    }

    /// V5': whether every shard of `reached` is complete through `v`: `reached` is, for each shard the read touches,
    /// the version through which it has a frame, or is fenced (`max(frame, fence)`). `None` where no Mark reaches `v`.
    pub fn complete_through(&self, v: Version, reached: &BTreeMap<ShardId, Version>) -> Option<bool> {
        let mark = self.at(v)?;
        Some(reached.iter().all(|(shard, reached)| *reached >= mark.last_grant.get(shard).map_or(Version(0), |last| (*last).min(v))))
    }

    /// The highest version through which every shard of `reached` is complete (V5'), at least `floor`: the frontier a
    /// follower merges up to. Over the Marks, the highest `min(w, B)`, with `B` the lowest `reached` of a shard whose last
    /// grant lies above it, since that shard's frame must reach `min(last_grant, v)`.
    pub fn frontier(&self, reached: &BTreeMap<ShardId, Version>, floor: Version) -> Version {
        self.vectors.iter().map(|mark| {
            let behind = reached.iter()
                .filter(|(shard, reached)| mark.last_grant.get(*shard).is_some_and(|last| **reached < *last))
                .map(|(_, reached)| *reached).min();
            behind.map_or(mark.w, |behind| behind.min(mark.w))
        }).max().unwrap_or(Version(0)).max(floor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::Lsn;
    use rtdb_shard_proof::record::MarkGrant;

    fn grant(shard: u32, version: u64) -> MarkGrant { MarkGrant { shard: ShardId(shard), version, owed: None } }

    fn owed(shard: u32, version: u64, coordinator: u32) -> MarkGrant { MarkGrant { shard: ShardId(shard), version, owed: Some(ShardId(coordinator)) } }

    fn mark(version: u64, w: u64, last_grant: LastGrant) -> CommittedFrame {
        CommittedFrame::record(Version(version), Lsn(version), Record::Shard(ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w, lease_v: 0, lease_t: 0, lease_r: 0, last_grant, home_epoch: 0, fold: [0; 32] }))
    }

    fn reached(shards: &[(u32, u64)]) -> BTreeMap<ShardId, Version> { shards.iter().map(|(shard, v)| (ShardId(*shard), Version(*v))).collect() }

    #[test]
    fn the_earliest_mark_at_or_above_v_decides_and_a_later_grant_does_not_hold_an_earlier_read_back() {
        let marks = Marks::read(&[
            mark(11, 11, LastGrant::Full(vec![grant(1, 8), grant(2, 5)])),
            mark(21, 21, LastGrant::Delta(vec![grant(1, 20)])),
        ], None);
        // Shard 1's frames reach 8 only: through 11 it is complete (its last grant at 11 was 8), through 21 it is not.
        let behind = reached(&[(1, 8), (2, 5)]);
        assert_eq!(marks.complete_through(Version(11), &behind), Some(true));
        assert_eq!(marks.complete_through(Version(15), &behind), Some(false), "the Mark at 21 lists shard 1 at 20: a frame at or above 15 is needed");
        assert_eq!(marks.complete_through(Version(22), &behind), None, "no Mark reaches 22: the reader asks home for one");
        assert_eq!(marks.frontier(&behind, Version(0)), Version(11));
        let caught_up = reached(&[(1, 20), (2, 5)]);
        assert_eq!(marks.complete_through(Version(21), &caught_up), Some(true));
        assert_eq!(marks.frontier(&caught_up, Version(0)), Version(21));
    }

    #[test]
    fn an_idle_participant_does_not_look_complete_before_its_copy() {
        // Shard 2 is idle at 5; the transaction at 12 coordinated by shard 1 lists it at 12.
        let marks = Marks::read(&[
            mark(11, 11, LastGrant::Full(vec![grant(1, 10), grant(2, 5)])),
            mark(15, 15, LastGrant::Delta(vec![owed(2, 12, 1), grant(1, 13)])),
        ], None);
        let before = reached(&[(1, 13), (2, 5)]);
        assert_eq!(marks.complete_through(Version(13), &before), Some(false), "shard 2 owes its copy at 12 and holds none");
        assert_eq!(marks.complete_through(Version(11), &before), Some(true), "through 11 the Mark at 11 stands: nothing is owed yet");
        let copied = reached(&[(1, 13), (2, 14)]);
        assert_eq!(marks.complete_through(Version(13), &copied), Some(true), "its copy lands above 12");
        assert_eq!(marks.frontier(&before, Version(0)), Version(11));
        assert_eq!(marks.frontier(&copied, Version(0)), Version(15));
    }

    #[test]
    fn a_fence_counts_as_reaching_the_last_grant() {
        let marks = Marks::read(&[mark(11, 11, LastGrant::Full(vec![grant(3, 9)]))], None);
        assert_eq!(marks.complete_through(Version(11), &reached(&[(3, 4)])), Some(false));
        assert_eq!(marks.complete_through(Version(11), &reached(&[(3, 10)])), Some(true), "fenced at 10, past its last grant 9");
    }

    #[test]
    fn a_log_trimmed_below_its_first_full_mark_starts_from_the_root_s_vector() {
        let newest = MarkVector { w: Version(40), time_floor: None, last_grant: reached(&[(1, 30), (2, 31)]) };
        let marks = Marks::read(&[mark(35, 35, LastGrant::Delta(vec![grant(1, 33)]))], Some(newest.clone()));
        assert_eq!(marks.at(Version(35)), Some(&newest), "a delta before any full Mark has no vector to apply to");
        assert_eq!(marks.at(Version(41)), None);
        let scan = Marks::read(&[
            mark(35, 35, LastGrant::Full(vec![grant(1, 33)])), mark(38, 38, LastGrant::Delta(vec![grant(2, 36)])),
        ], Some(newest));
        assert_eq!(scan.at(Version(37)).unwrap().last_grant, reached(&[(1, 33), (2, 36)]), "deltas apply on the full vector before them");
    }

    #[test]
    fn no_mark_means_no_frontier_above_the_floor() {
        let marks = Marks::default();
        assert!(marks.is_empty());
        assert_eq!(marks.complete_through(Version(1), &BTreeMap::new()), None);
        assert_eq!(marks.frontier(&reached(&[(1, 7)]), Version(3)), Version(3));
    }
}
