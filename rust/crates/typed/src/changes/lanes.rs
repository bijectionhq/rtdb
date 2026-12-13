//! A reaction place's lane partition and the exclusive receipt frontier of each hash range.

use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Unbounded};

use rtdb_history::row_deadline::{REACTION_PURPOSE, Slot, Slots};
use rtdb_value::{
    cell::KeyHashRange,
    coord::Version,
    error::{Anomaly, ConflictKind, IncorrectKind, Kind, Result},
};
use uuid::Uuid;

use super::{ChangeCursor, WriterChangeCursor};

/// The start of this database's receipt line and its last reaction reset.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct LaneOrigin {
    birth: Version,
    reopened_at: Version,
}

impl LaneOrigin {
    pub fn at_birth(birth: Version) -> Self {
        Self { birth, reopened_at: birth }
    }

    pub fn restored(self, marker: Version) -> Self {
        Self { reopened_at: marker, ..self }
    }

    pub fn initial_after(self, predecessor: Version) -> Version {
        self.birth.max(predecessor)
    }

    pub fn initial_revision(self, enrollment: Version) -> Version {
        self.reopened_at.max(enrollment)
    }
}

/// One version of a live lane. Replacing the lane invalidates this guard even if it keeps the same start.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub struct LaneGuard {
    pub start: u32,
    pub revised_at: Version,
}

/// A lane's cursor preserves per-range progress when two lanes have merged at different cursors.
#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct Lane<C> {
    range: KeyHashRange,
    revised_at: Version,
    frontiers: Vec<(KeyHashRange, C)>,
}

impl<C: Copy + Ord> Lane<C> {
    fn new(range: KeyHashRange, after: C, at: Version) -> Self {
        Self { range, revised_at: at, frontiers: vec![(range, after)] }
    }

    pub fn guard(&self) -> LaneGuard { LaneGuard { start: self.range.start(), revised_at: self.revised_at } }

    pub fn range(&self) -> KeyHashRange { self.range }

    /// The lower bound for the lane's history pin.
    pub fn retained_after(&self) -> C {
        self.frontiers.iter().map(|(_, after)| *after).min().expect("a lane covers a nonempty hash range")
    }

    pub fn windows(&self) -> impl Iterator<Item = (KeyHashRange, C)> + '_ { self.frontiers.iter().copied() }

    /// A receipt is owed only if it follows the frontier for its own hash.
    pub fn owes_receipt(&self, hash: u32, receipt: C) -> bool {
        self.windows().any(|(range, after)| range.contains(hash) && receipt > after)
    }

    fn clipped(&self, range: KeyHashRange, at: Version) -> Self {
        let frontiers = self.windows().filter_map(|(prior, after)| {
            KeyHashRange::new(prior.start().max(range.start()), prior.end().min(range.end()))
                .map(|inside| (inside, after))
        }).collect();
        Self { range, revised_at: at, frontiers }
    }

    fn with_frontiers(
        range: KeyHashRange, at: Version, frontiers: impl IntoIterator<Item = (KeyHashRange, C)>,
    ) -> Self {
        let mut joined: Vec<(KeyHashRange, C)> = Vec::new();
        for (next, after) in frontiers {
            if let Some((previous, cursor)) = joined.last_mut()
                && *cursor == after
            {
                *previous = KeyHashRange::new(previous.start(), next.end()).expect("frontiers are ordered and contiguous");
            } else {
                joined.push((next, after));
            }
        }
        Self { range, revised_at: at, frontiers: joined }
    }
}

/// The immutable predecessor value an owner uses to prepare one ordered lane edit.
#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct LanePartition<C>(BTreeMap<u32, Lane<C>>);

/// Each edit names every cursor it replaces at the version the caller observed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LaneEdit<C> {
    Advance { lane: LaneGuard, through: C },
    Split { lane: LaneGuard, at_hash: u32 },
    Merge { left: LaneGuard, right: LaneGuard },
}

/// A lane advance names the exact R73 firing under which its handler ran.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub enum LaneCommit<C> {
    Advance { lane: LaneGuard, firing: Uuid, through: C },
    Split { lane: LaneGuard, at_hash: u32 },
    Merge { left: LaneGuard, right: LaneGuard },
}

pub trait LaneCursor: Copy + Ord {
    fn version(self) -> Version;
}

impl LaneCursor for ChangeCursor {
    fn version(self) -> Version { ChangeCursor::version(self) }
}

impl LaneCursor for WriterChangeCursor {
    fn version(self) -> Version { WriterChangeCursor::version(self) }
}

/// The cursor and slot replacements for one ordered owner decision.
/// The append settles the entire value under the same reservation as the handler's effects.
pub struct LanePublication<C> {
    pub partition: LanePartition<C>,
    pub slots: BTreeMap<u32, LaneSlotReplacement>,
}

pub struct LaneSlotReplacement {
    pub ended: Option<Slot>,
    pub successor: Slots,
}

impl<C: LaneCursor> LanePublication<C> {
    pub fn stage(
        prior: &LanePartition<C>, commit: LaneCommit<C>, at: Version,
        slot_at: impl Fn(u32) -> Option<Slot>,
        mut newest_unconsumed: impl FnMut(&Lane<C>) -> Result<Option<(u32, C)>>,
    ) -> Result<Self> {
        let (edit, starts, guard) = match commit {
            LaneCommit::Advance { lane, firing, through } => {
                if through.version() >= at {
                    return Err(invalid("The lane cursor must precede its committing version"));
                }
                (LaneEdit::Advance { lane, through }, [Some(lane.start), None], Some(firing))
            }
            LaneCommit::Split { lane, at_hash } => (LaneEdit::Split { lane, at_hash }, [Some(lane.start), Some(at_hash)], None),
            LaneCommit::Merge { left, right } => (LaneEdit::Merge { left, right }, [Some(left.start), Some(right.start)], None),
        };
        let partition = prior.decide(edit, at)?;
        let mut slots = BTreeMap::new();
        for start in starts.into_iter().flatten() {
            let ended = slot_at(start);
            if let Some(firing) = guard
                && !ended.is_some_and(|slot| slot.is_pending_event(firing))
            {
                return Err(stale("The exact lane firing is no longer pending"));
            }
            let mut successor = Slots::default();
            if let Some(lane) = partition.lane(start)
                && let Some((hash, newest)) = newest_unconsumed(lane)?
            {
                if newest.version() > at || !lane.owes_receipt(hash, newest) {
                    return Err(invalid("The successor wake lies outside its unconsumed history"));
                }
                successor.observe_reaction(newest.version().0, Uuid::new_v4)
                    .map_err(|error| invalid(format!("The successor lane could not arm its reaction: {error:?}")))?;
            }
            slots.insert(start, LaneSlotReplacement { ended, successor });
        }
        Ok(Self { partition, slots })
    }
}

impl<C: LaneCursor> LanePartition<C> {
    /// Validate a stored partition against its enrollment range and the owner version that published it.
    pub fn validates(&self, range: KeyHashRange, at: Version) -> bool {
        let mut next = u64::from(range.start());
        for (&start, lane) in &self.0 {
            if u64::from(start) != next || start != lane.range.start() || lane.revised_at > at {
                return false;
            }
            for (window, after) in lane.windows() {
                if u64::from(window.start()) != next || after.version() > lane.revised_at {
                    return false;
                }
                next = window.end();
            }
            if next != lane.range.end() { return false; }
        }
        next == range.end()
    }
}

impl<C: Copy + Ord> LanePartition<C> {
    pub fn new(range: KeyHashRange, after: C, enrolled_at: Version) -> Self {
        Self(BTreeMap::from([(range.start(), Lane::new(range, after, enrolled_at))]))
    }

    pub fn lane(&self, start: u32) -> Option<&Lane<C>> { self.0.get(&start) }

    pub(crate) fn neighbors(&self, start: u32) -> [Option<&Lane<C>>; 2] {
        [
            self.0.range(..start).next_back().map(|(_, lane)| lane),
            self.0.range((Excluded(start), Unbounded)).next().map(|(_, lane)| lane),
        ]
    }

    pub fn covering(&self, hash: u32) -> Option<&Lane<C>> {
        self.0.range(..=hash).next_back().map(|(_, lane)| lane).filter(|lane| lane.range().contains(hash))
    }

    /// The least advanced constituent across every lane of this partition.
    pub fn retained_after(&self) -> C {
        self.0.values().map(Lane::retained_after).min().expect("a reaction partition has a lane")
    }

    /// Preserve the active hash ranges when a fork begins its own receipt line.
    pub fn at_birth(&self, cut: C, at: Version) -> Self {
        Self(self.0.iter().map(|(&start, lane)| (start, Lane::new(lane.range(), cut, at))).collect())
    }

    /// Reopen the exact checkpoint under the restore marker and invalidate its pre-restore guards.
    pub fn reopen(&mut self, marker: Version) {
        for lane in self.0.values_mut() {
            lane.revised_at = marker;
        }
    }

    /// Builds the whole successor. The owner installs it with the handler effects and the associated R73 slot changes.
    pub fn decide(&self, edit: LaneEdit<C>, at: Version) -> Result<Self> {
        let mut lanes = self.0.clone();
        match edit {
            LaneEdit::Advance { lane, through } => {
                let prior = self.guarded(lane, at)?;
                if through <= prior.retained_after() {
                    return Err(invalid("A lane advance must consume new history"));
                }
                let windows = prior.windows().map(|(range, after)| (range, after.max(through)));
                lanes.insert(lane.start, Lane::with_frontiers(prior.range, at, windows));
            }
            LaneEdit::Split { lane, at_hash } => {
                let parent = self.guarded(lane, at)?;
                let left = KeyHashRange::new(parent.range.start(), u64::from(at_hash));
                let right = KeyHashRange::new(at_hash, parent.range.end());
                let (Some(left), Some(right)) = (left, right) else {
                    return Err(invalid("A lane can split only at an interior hash boundary"));
                };
                lanes.insert(left.start(), parent.clipped(left, at));
                lanes.insert(right.start(), parent.clipped(right, at));
            }
            LaneEdit::Merge { left, right } => {
                let left = self.guarded(left, at)?;
                let right = self.guarded(right, at)?;
                if left.range.end() != u64::from(right.range.start()) {
                    return Err(invalid("Only adjacent lanes can merge"));
                }
                let range = KeyHashRange::new(left.range.start(), right.range.end()).expect("adjacent lanes form one range");
                let merged = Lane::with_frontiers(range, at, left.windows().chain(right.windows()));
                lanes.remove(&right.range.start());
                lanes.insert(range.start(), merged);
            }
        }
        Ok(Self(lanes))
    }

    fn guarded(&self, guard: LaneGuard, at: Version) -> Result<&Lane<C>> {
        self.lane(guard.start).filter(|lane| lane.guard() == guard && lane.revised_at < at)
            .ok_or_else(|| stale("The reaction lane cursor changed before the edit"))
    }
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message)
}

fn stale(message: &'static str) -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(), message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lane_owes_only_receipts_after_their_own_window_frontiers() {
        let version = Version(95);
        let first = WriterChangeCursor::event(version, [0; 32]);
        let second = WriterChangeCursor::event(version, [1; 32]);
        let next_commit = WriterChangeCursor::event(Version(96), [0; 32]);
        let left = KeyHashRange::new(0, 50).unwrap();
        let right = KeyHashRange::new(50, 100).unwrap();
        let lane = Lane::with_frontiers(KeyHashRange::new(0, 100).unwrap(), Version(96), [
            (left, first),
            (right, WriterChangeCursor::commit(version)),
        ]);

        assert!(!lane.owes_receipt(49, first));
        assert!(lane.owes_receipt(49, second));
        assert!(!lane.owes_receipt(50, second));
        assert!(lane.owes_receipt(50, next_commit));
        assert!(!lane.owes_receipt(100, next_commit));
    }

    #[test]
    fn split_and_merge_keep_each_hash_frontier_and_invalidate_old_guards() {
        let full = KeyHashRange::new(0, 100).unwrap();
        let initial = LanePartition::new(full, 2, Version(8));
        let parent = initial.lane(0).unwrap().guard();
        let split = initial.decide(LaneEdit::Split { lane: parent, at_hash: 50 }, Version(9)).unwrap();
        assert!(split.decide(LaneEdit::Advance { lane: parent, through: 3 }, Version(10)).is_err());
        let left = split.lane(0).unwrap().guard();
        let right = split.lane(50).unwrap().guard();
        let advanced = split.decide(LaneEdit::Advance { lane: left, through: 6 }, Version(10)).unwrap();
        assert!(advanced.decide(LaneEdit::Merge { left, right }, Version(11)).is_err());
        assert_eq!(advanced.lane(50).unwrap().guard(), right);
        let left = advanced.lane(0).unwrap().guard();
        let merged = advanced.decide(LaneEdit::Merge { left, right }, Version(11)).unwrap();
        let merged_lane = merged.lane(0).unwrap();
        assert_eq!(merged_lane.windows().map(|(range, at)| (range.start(), range.end(), at)).collect::<Vec<_>>(),
            [(0, 50, 6), (50, 100, 2)]);
        assert!(merged.lane(50).is_none());
        assert!(merged.decide(LaneEdit::Advance { lane: right, through: 3 }, Version(12)).is_err());
        let drained = merged.decide(LaneEdit::Advance { lane: merged_lane.guard(), through: 7 }, Version(12)).unwrap();
        assert_eq!(drained.lane(0).unwrap().windows().collect::<Vec<_>>(), [(full, 7)]);
    }

    #[test]
    fn lane_publication_retires_old_firings_and_seeds_only_successors_with_work() {
        let cursor = |at| ChangeCursor::Commit(Version(at));
        let partition = LanePartition::new(KeyHashRange::new(0, 100).unwrap(), cursor(2), Version(2));
        let parent = partition.lane(0).unwrap().guard();
        let firing = Uuid::from_u128(74);
        let mut due = Slots::default();
        due.observe_reaction(3, || firing).unwrap();
        let fired = Slot::FiredPending(due.fire(REACTION_PURPOSE, firing, 1).unwrap());
        let old_slot = |start| (start == 0).then_some(fired);

        let split = LanePublication::stage(&partition, LaneCommit::Split { lane: parent, at_hash: 50 }, Version(4),
            old_slot, |lane| Ok(lane.range().contains(25).then(|| (25, cursor(3))))).unwrap();
        assert_eq!(split.slots[&0].ended, Some(fired));
        assert!(split.slots[&0].successor.holds_reaction());
        assert!(!split.slots[&50].successor.holds_reaction());
        assert!(LanePublication::stage(&split.partition, LaneCommit::Advance { lane: parent, firing, through: cursor(3) },
            Version(5), old_slot, |_| panic!("a stale guard must precede the posting seek")).is_err());

        let child = split.partition.lane(0).unwrap().guard();
        let arm = split.slots[&0].successor.get(REACTION_PURPOSE).unwrap().schedule();
        assert_ne!(arm.event_id, firing);
        let mut child_due = split.slots[&0].successor.clone();
        assert!(LanePublication::stage(&split.partition, LaneCommit::Advance { lane: child, firing: arm.event_id, through: cursor(3) },
            Version(5), |_| child_due.get(REACTION_PURPOSE), |_| panic!("the posting seek requires a fired-pending event")).is_err());
        child_due.fire(REACTION_PURPOSE, arm.event_id, 2).unwrap();
        let child_slot = |start| (start == 0).then(|| child_due.get(REACTION_PURPOSE)).flatten();
        assert!(LanePublication::stage(&split.partition, LaneCommit::Advance { lane: child, firing, through: cursor(3) },
            Version(5), child_slot, |_| panic!("a stale firing must precede the posting seek")).is_err());
        let advanced = LanePublication::stage(&split.partition,
            LaneCommit::Advance { lane: child, firing: arm.event_id, through: cursor(3) }, Version(5), child_slot,
            |_| Ok(None)).unwrap();
        assert!(!advanced.slots[&0].successor.holds_reaction());
        let merged = LanePublication::stage(&advanced.partition, LaneCommit::Merge {
            left: advanced.partition.lane(0).unwrap().guard(), right: advanced.partition.lane(50).unwrap().guard(),
        }, Version(6), |_| None, |lane| {
            assert_eq!(lane.windows().map(|(_, after)| after).collect::<Vec<_>>(), [cursor(3), cursor(2)]);
            Ok(Some((75, cursor(4))))
        }).unwrap();
        assert!(merged.slots[&0].successor.holds_reaction());
        assert!(!merged.slots[&50].successor.holds_reaction());
        assert!(merged.partition.lane(50).is_none());
    }
}
