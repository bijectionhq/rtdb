//! Fixed reaction layouts and an exclusive receipt frontier over the whole hash domain.

use std::{collections::BTreeMap, num::NonZeroU16};

use rtdb_history::row_deadline::{Slot, Slots};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, ConflictKind, IncorrectKind, Kind, Result},
};
use rtdb_domain::{
    cell::KeyHashRange,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{ChangeCursor, WriterChangeCursor};

const DOMAIN_END: u64 = 1 << 32;
const GRID_WIDTH: u64 = DOMAIN_END / 256;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(try_from = "u32", into = "u32")]
pub struct LaneCount(NonZeroU16);

impl LaneCount {
    pub const ONE: Self = Self(NonZeroU16::MIN);

    pub fn get(self) -> u32 { u32::from(self.0.get()) }

    fn width(self) -> u64 { DOMAIN_END / u64::from(self.get()) }

    pub fn covering(self, hash: u32) -> KeyHashRange {
        let start = u64::from(hash) / self.width() * self.width();
        KeyHashRange::new(start as u32, start + self.width()).expect("a lane covers part of the domain")
    }

    pub fn range(self, start: u32) -> Option<KeyHashRange> {
        let range = self.covering(start);
        (range.start() == start).then_some(range)
    }

    pub fn ranges(self) -> impl Iterator<Item = KeyHashRange> {
        (0..self.get()).map(move |lane| self.covering((u64::from(lane) * self.width()) as u32))
    }
}

impl TryFrom<u32> for LaneCount {
    type Error = Anomaly;

    fn try_from(count: u32) -> Result<Self> {
        if count.is_power_of_two() && count <= 256 {
            Ok(Self(NonZeroU16::new(count as u16).expect("a power of two is nonzero")))
        } else {
            Err(invalid("A keyed reaction lane count must be a power of two from 1 through 256"))
        }
    }
}

impl From<LaneCount> for u32 {
    fn from(count: LaneCount) -> Self { count.get() }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct Layout {
    pub generation: Version,
    pub count: LaneCount,
}

/// The start of this database's own receipt line.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct LaneOrigin {
    birth: Version,
}

impl LaneOrigin {
    pub fn at_birth(birth: Version) -> Self { Self { birth } }

    pub fn initial_after(self, predecessor: Version) -> Version { self.birth.max(predecessor) }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub struct LaneGuard {
    pub start: u32,
    pub layout_generation: Version,
    pub revised_at: Version,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Lane<C> {
    range: KeyHashRange,
    guard: LaneGuard,
    frontiers: Vec<(KeyHashRange, C)>,
}

impl<C: Copy + Ord> Lane<C> {
    pub fn uniform(range: KeyHashRange, after: C, at: Version) -> Self {
        Self {
            range,
            guard: LaneGuard { start: range.start(), layout_generation: at, revised_at: at },
            frontiers: vec![(range, after)],
        }
    }

    pub fn guard(&self) -> LaneGuard { self.guard }

    pub fn range(&self) -> KeyHashRange { self.range }

    pub fn retained_after(&self) -> C {
        self.windows().map(|(_, after)| after).min().expect("a lane covers a nonempty hash range")
    }

    pub fn windows(&self) -> impl Iterator<Item = (KeyHashRange, C)> + '_ { self.frontiers.iter().copied() }

    pub fn owes_receipt(&self, hash: u32, receipt: C) -> bool {
        self.windows().any(|(range, after)| range.contains(hash) && receipt > after)
    }
}

/// Place progress has no layout boundaries. A layout change preserves this value verbatim.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct LaneProgress<C> {
    frontiers: Vec<(KeyHashRange, C)>,
    revisions: Option<LaneRevisions>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
struct LaneRevisions {
    layout: Layout,
    overrides: BTreeMap<u32, Version>,
}

impl<C: Copy + Ord> LaneProgress<C> {
    pub fn new(after: C) -> Self {
        Self { frontiers: vec![(LaneCount::ONE.covering(0), after)], revisions: None }
    }

    pub fn retained_after(&self) -> C {
        self.frontiers.iter().map(|(_, after)| *after).min().expect("progress covers the entire domain")
    }

    pub fn lane(&self, layout: Layout, start: u32) -> Option<Lane<C>> {
        let range = layout.count.range(start)?;
        let revised_at = self.revisions.as_ref()
            .filter(|revisions| revisions.layout == layout)
            .and_then(|revisions| revisions.overrides.get(&start).copied())
            .unwrap_or(layout.generation);
        let first = self.frontiers.partition_point(|(window, _)| window.end() <= u64::from(start));
        let frontiers = self.frontiers[first..].iter()
            .take_while(|(window, _)| u64::from(window.start()) < range.end())
            .map(|&(window, cursor)| (intersection(window, range).expect("the selected run intersects the lane"), cursor))
            .collect();
        Some(Lane {
            range,
            guard: LaneGuard { start, layout_generation: layout.generation, revised_at },
            frontiers,
        })
    }

    pub fn guarded(&self, layout: Layout, guard: LaneGuard) -> Result<Lane<C>> {
        if guard.layout_generation != layout.generation {
            return Err(stale_layout());
        }
        self.lane(layout, guard.start).filter(|lane| lane.guard() == guard)
            .ok_or_else(|| Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(),
                "The reaction lane cursor changed before the edit"))
    }
}

impl<C: LaneCursor> LaneProgress<C> {
    pub fn validates(&self, at: Version) -> bool {
        let mut next = 0;
        let mut previous = None;
        for &(range, cursor) in &self.frontiers {
            if u64::from(range.start()) != next || range.end() <= next || range.end() > DOMAIN_END
                || range.end() % GRID_WIDTH != 0 || cursor.version() > at || previous == Some(cursor)
            {
                return false;
            }
            next = range.end();
            previous = Some(cursor);
        }
        next == DOMAIN_END && self.revisions.as_ref().is_none_or(|revisions| {
            revisions.layout.generation != Version(0) && revisions.overrides.iter().all(|(&start, &at_revision)| {
                revisions.layout.count.range(start).is_some()
                    && at_revision > revisions.layout.generation && at_revision <= at
            })
        })
    }

    fn require_consumed_prefix(lane: &Lane<C>, through: C, at: Version) -> Result<()> {
        if through.version() >= at || lane.guard().revised_at >= at {
            return Err(invalid("A lane edit must consume history before its committing version"));
        }
        if through <= lane.retained_after() {
            return Err(invalid("A lane edit must consume new history"));
        }
        Ok(())
    }

    pub fn advance(&self, layout: Layout, lane: &Lane<C>, through: C, at: Version) -> Result<Self> {
        Self::require_consumed_prefix(lane, through, at)?;
        let mut frontiers = Vec::new();
        for &(window, after) in &self.frontiers {
            let Some(inside) = intersection(window, lane.range) else {
                push_run(&mut frontiers, window, after);
                continue;
            };
            if let Some(left) = KeyHashRange::new(window.start(), u64::from(inside.start())) {
                push_run(&mut frontiers, left, after);
            }
            push_run(&mut frontiers, inside, after.max(through));
            if inside.end() < window.end() {
                let right = KeyHashRange::new(inside.end() as u32, window.end()).expect("a suffix is nonempty");
                push_run(&mut frontiers, right, after);
            }
        }
        let mut revisions = self.revisions.clone()
            .filter(|revisions| revisions.layout == layout)
            .unwrap_or_else(|| LaneRevisions { layout, overrides: BTreeMap::new() });
        revisions.overrides.insert(lane.guard.start, at);
        Ok(Self { frontiers, revisions: Some(revisions) })
    }
}

fn intersection(a: KeyHashRange, b: KeyHashRange) -> Option<KeyHashRange> {
    KeyHashRange::new(a.start().max(b.start()), a.end().min(b.end()))
}

fn push_run<C: Copy + Ord>(frontiers: &mut Vec<(KeyHashRange, C)>, range: KeyHashRange, after: C) {
    if let Some((previous, cursor)) = frontiers.last_mut()
        && *cursor == after
    {
        *previous = KeyHashRange::new(previous.start(), range.end()).expect("frontiers are ordered and contiguous");
    } else {
        frontiers.push((range, after));
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum LaneCommit<C> {
    Advance { lane: LaneGuard, firing: Uuid, through: C },
    CheckFiring { lane: LaneGuard, firing: Uuid, through: C },
}

impl<C: Copy> LaneCommit<C> {
    pub fn firing(self) -> (LaneGuard, Uuid) {
        match self {
            Self::Advance { lane, firing, .. } | Self::CheckFiring { lane, firing, .. } => (lane, firing),
        }
    }

    pub fn through(self) -> C {
        match self {
            Self::Advance { through, .. } | Self::CheckFiring { through, .. } => through,
        }
    }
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

pub struct LanePublication<C> {
    pub progress: LaneProgress<C>,
    pub successor: Slots,
}

impl<C: LaneCursor> LanePublication<C> {
    pub fn pending_lane(
        layout: Layout, prior: &LaneProgress<C>, guard: LaneGuard, firing: Uuid, slot: Option<Slot>,
    ) -> Result<Lane<C>> {
        let lane = prior.guarded(layout, guard)?;
        if !slot.is_some_and(|slot| slot.is_pending_event(firing)) {
            return Err(Anomaly::from_code(Kind::Conflict(ConflictKind::ReactionFiringNotPending).code(),
                "The exact lane firing is no longer pending"));
        }
        Ok(lane)
    }

    pub fn stage(
        layout: Layout, prior: &LaneProgress<C>, commit: LaneCommit<C>, at: Version,
        slot: Option<Slot>,
        validate_cursor: impl FnOnce(&Lane<C>, C) -> Result<()>,
        newest_unconsumed: impl FnOnce(&Lane<C>) -> Result<Option<(u32, C)>>,
    ) -> Result<Option<Self>> {
        let (guard, firing) = commit.firing();
        let lane = Self::pending_lane(layout, prior, guard, firing, slot)?;
        let through = commit.through();
        if matches!(commit, LaneCommit::CheckFiring { .. }) {
            LaneProgress::require_consumed_prefix(&lane, through, at)?;
            validate_cursor(&lane, through)?;
            return Ok(None);
        }
        let progress = prior.advance(layout, &lane, through, at)?;
        validate_cursor(&lane, through)?;
        let lane = progress.lane(layout, guard.start).expect("an advance keeps the lane");
        let mut successor = Slots::default();
        if let Some((hash, newest)) = newest_unconsumed(&lane)? {
            if newest.version() > at || !lane.owes_receipt(hash, newest) {
                return Err(invalid("The successor wake lies outside its unconsumed history"));
            }
            successor.observe_reaction(newest.version().0, Uuid::new_v4)
                .map_err(|error| invalid(format!("The successor lane could not arm its reaction: {error:?}")))?;
        }
        Ok(Some(Self { progress, successor }))
    }
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message)
}

pub fn stale_layout() -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::LayoutGenerationStale).code(),
        "The keyed reaction layout generation is stale")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_history::row_deadline::REACTION_PURPOSE;

    #[test]
    fn each_supported_lane_count_partitions_the_entire_hash_domain() {
        for power in 0..=8 {
            let count = LaneCount::try_from(1 << power).unwrap();
            let mut end = 0;
            for range in count.ranges() {
                assert_eq!(u64::from(range.start()), end);
                assert_eq!(count.covering(range.start()), range);
                assert_eq!(count.covering((range.end() - 1) as u32), range);
                end = range.end();
            }
            assert_eq!(end, DOMAIN_END);
        }
        for invalid in [0, 3, 255, 257, 512, u32::MAX] {
            assert!(LaneCount::try_from(invalid).is_err());
        }
    }

    #[test]
    fn unequal_partial_commit_frontiers_survive_two_to_one_to_four() {
        let split = Layout { generation: Version(2), count: LaneCount::try_from(2).unwrap() };
        let joined = Layout { generation: Version(98), count: LaneCount::ONE };
        let divided = Layout { generation: Version(99), count: LaneCount::try_from(4).unwrap() };
        let first = WriterChangeCursor::event(Version(95), [0; 32]);
        let second = WriterChangeCursor::event(Version(95), [1; 32]);
        let seed = WriterChangeCursor::commit(Version(91));
        let progress = LaneProgress::new(seed);
        let left = progress.lane(split, 0).unwrap();
        let progress = progress.advance(split, &left, first, Version(96)).unwrap();

        let merged = progress.lane(joined, 0).unwrap();
        assert_eq!(merged.windows().map(|(_, after)| after).collect::<Vec<_>>(), [first, seed]);
        assert!(!merged.owes_receipt(0, first));
        assert!(merged.owes_receipt(0, second));
        assert!(merged.owes_receipt(u32::MAX, WriterChangeCursor::event(Version(92), [2; 32])));
        for range in divided.count.ranges() {
            let opened = progress.lane(divided, range.start()).unwrap();
            assert_eq!(opened.guard().revised_at, divided.generation);
            assert_eq!(opened.retained_after(), if range.start() < 1 << 31 { first } else { seed });
        }
        assert!(progress.guarded(joined, left.guard()).unwrap_err()
            .is(&Kind::Conflict(ConflictKind::LayoutGenerationStale)));
    }

    #[test]
    fn check_firing_authenticates_generation_and_exact_event_without_advancing() {
        let layout = Layout { generation: Version(3), count: LaneCount::ONE };
        let progress = LaneProgress::new(ChangeCursor::Commit(Version(1)));
        let lane = progress.lane(layout, 0).unwrap().guard();
        let event = Uuid::from_u128(74);
        let mut slots = Slots::default();
        slots.observe_reaction(3, || event).unwrap();
        let through = ChangeCursor::Commit(Version(3));
        let check = LaneCommit::CheckFiring { lane, firing: event, through };
        assert!(LanePublication::stage(layout, &progress, check, Version(4), slots.get(REACTION_PURPOSE),
            |_, _| panic!("a check never advances"), |_| panic!("a check never seeks receipts")).is_err());
        slots.fire(REACTION_PURPOSE, event, 100).unwrap();
        let result = LanePublication::stage(layout, &progress, check, Version(4), slots.get(REACTION_PURPOSE),
            |current, cursor| {
                assert_eq!(current.guard(), lane);
                assert_eq!(cursor, through);
                Ok(())
            }, |_| panic!("a check never seeks receipts for a successor")).unwrap();
        assert!(result.is_none());
        let rejected = LanePublication::stage(layout, &progress, check, Version(4), slots.get(REACTION_PURPOSE),
            |_, _| Err(invalid("unverified cursor")), |_| panic!("a check never seeks receipts for a successor"));
        assert_eq!(rejected.err().unwrap().message.as_deref(), Some("unverified cursor"));
        for through in [ChangeCursor::Commit(Version(1)), ChangeCursor::Commit(Version(4))] {
            let invalid_prefix = LaneCommit::CheckFiring { lane, firing: event, through };
            assert!(LanePublication::stage(layout, &progress, invalid_prefix, Version(4), slots.get(REACTION_PURPOSE),
                |_, _| panic!("prefix bounds are checked before opening a cursor"),
                |_| panic!("a check never seeks receipts for a successor")).is_err());
        }
        let restored = Layout { generation: Version(5), ..layout };
        assert!(LanePublication::stage(restored, &progress, check, Version(6), slots.get(REACTION_PURPOSE),
            |_, _| panic!("a check never advances"), |_| panic!("a stale check never seeks receipts")).err().unwrap().is(&Kind::Conflict(ConflictKind::LayoutGenerationStale)));
    }
}
