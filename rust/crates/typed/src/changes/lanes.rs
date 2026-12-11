//! A reaction place's lane partition and the exclusive receipt frontier of each hash range.

use std::collections::BTreeMap;

use rtdb_value::{
    cell::KeyHashRange,
    coord::Version,
    error::{Anomaly, ConflictKind, IncorrectKind, Kind, Result},
};

/// One version of a live lane. Replacing the lane invalidates this guard even if it keeps the same start.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LaneGuard {
    pub start: u32,
    pub revised_at: Version,
}

/// A lane's cursor preserves per-range progress when two lanes have merged at different cursors.
#[derive(Clone, Debug, Eq, PartialEq)]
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
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LanePartition<C>(BTreeMap<u32, Lane<C>>);

/// Each edit names every cursor it replaces at the version the caller observed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LaneEdit<C> {
    Advance { lane: LaneGuard, through: C },
    Split { lane: LaneGuard, at_hash: u32 },
    Merge { left: LaneGuard, right: LaneGuard },
}

impl<C: Copy + Ord> LanePartition<C> {
    pub fn new(range: KeyHashRange, after: C, enrolled_at: Version) -> Self {
        Self(BTreeMap::from([(range.start(), Lane::new(range, after, enrolled_at))]))
    }

    pub fn lane(&self, start: u32) -> Option<&Lane<C>> { self.0.get(&start) }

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
            .ok_or_else(|| Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(),
                "The reaction lane cursor changed before the edit"))
    }
}

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message)
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
