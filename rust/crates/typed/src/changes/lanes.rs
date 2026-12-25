//! Fixed reaction layouts and an exclusive receipt frontier over the whole hash domain.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU16};

use rtdb_history::row_deadline::{REACTION_PURPOSE, Slot, Slots};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, ConflictKind, IncorrectKind, Kind, Result},
};
use rtdb_domain::{
    cell::KeyHashRange,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{ChangeCursor, LostHistory, WriterChangeCursor, lane_birth::passed_at_birth, lane_split::{self, Split}, lanes_step};

const DOMAIN_END: u64 = 1 << 32;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(try_from = "u32", into = "u32")]
pub struct LaneCount(NonZeroU16);

impl LaneCount {
    pub const ONE: Self = Self(NonZeroU16::MIN);

    pub fn get(self) -> u32 { u32::from(self.0.get()) }

    fn width(self) -> u64 { DOMAIN_END / u64::from(self.get()) }

    #[allow(clippy::expect_used, reason = "A count is a power of two through 256, so a lane is a nonempty part of the domain.")]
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
        u16::try_from(count).ok().and_then(NonZeroU16::new)
            .filter(|count| count.is_power_of_two() && count.get() <= 256).map(Self)
            .ok_or_else(|| invalid("A keyed reaction lane count must be a power of two from 1 through 256"))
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

    /// From where a lane that stands at `after` holds history. Nothing below the birth can be read here, so none is held.
    pub fn holds_after<C: LaneCursor>(self, after: C) -> C { after.max(C::whole(self.birth)) }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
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
    /// Retired event cursors inside this lane, each with its key hash. No walker over the lane yields one.
    retired: Vec<(C, u32)>,
}

impl<C: Copy + Ord> Lane<C> {
    pub fn uniform(range: KeyHashRange, after: C, at: Version) -> Self {
        Self {
            range,
            guard: LaneGuard { start: range.start(), layout_generation: at, revised_at: at },
            frontiers: vec![(range, after)],
            retired: Vec::new(),
        }
    }

    pub fn guard(&self) -> LaneGuard { self.guard }

    pub fn range(&self) -> KeyHashRange { self.range }

    #[allow(clippy::expect_used, reason = "A lane covers a nonempty range, so it has a window.")]
    pub fn retained_after(&self) -> C {
        self.windows().map(|(_, after)| after).min().expect("a lane covers a nonempty hash range")
    }

    pub fn windows(&self) -> impl Iterator<Item = (KeyHashRange, C)> + '_ { self.frontiers.iter().copied() }

    pub fn owes_receipt(&self, hash: u32, receipt: C) -> bool {
        self.windows().any(|(range, after)| range.contains(hash) && receipt > after) && !self.is_retired(receipt)
    }

    /// Whether `cursor` names a source that a definite refusal retired from this lane.
    pub fn is_retired(&self, cursor: C) -> bool {
        self.retired.binary_search_by(|(retired, _)| retired.cmp(&cursor)).is_ok()
    }

    /// The retired event cursors inside this lane, in cursor order, with their key hashes.
    pub fn retired(&self) -> impl Iterator<Item = (C, u32)> + '_ { self.retired.iter().copied() }
}

/// Place progress has no layout boundaries. A layout change preserves this value verbatim.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct LaneProgress<C> {
    frontiers: Vec<(KeyHashRange, C)>,
    revisions: Option<LaneRevisions>,
    /// Each retired event cursor with its key hash under the enrollment's selector, ascending by cursor. A retired
    /// cursor lies strictly above the frontier of the window containing its hash until an advance consumes it.
    /// Absent when empty, so progress without retirements keeps its bytes.
    #[serde(default = "Vec::new", skip_serializing_if = "Vec::is_empty")]
    retired: Vec<(C, u32)>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
struct LaneRevisions {
    layout: Layout,
    overrides: BTreeMap<u32, Version>,
}

impl<C: Copy + Ord> LaneProgress<C> {
    pub fn new(after: C) -> Self {
        Self { frontiers: vec![(LaneCount::ONE.covering(0), after)], revisions: None, retired: Vec::new() }
    }

    #[allow(clippy::expect_used, reason = "The frontiers cover the whole domain in order: `new` and `advance` make them so, and `validates` admits stored ones.")]
    pub fn retained_after(&self) -> C {
        self.frontiers.iter().map(|(_, after)| *after).min().expect("progress covers the entire domain")
    }

    pub fn lane(&self, layout: Layout, start: u32) -> Option<Lane<C>> {
        let range = layout.count.range(start)?;
        let revised_at = self.revisions.as_ref()
            .filter(|revisions| revisions.layout == layout)
            .and_then(|revisions| revisions.overrides.get(&start).copied())
            .unwrap_or(layout.generation);
        let frontiers = self.frontiers.iter()
            .filter_map(|&(window, cursor)| { let [_, inside, _] = split(window, range); inside.map(|inside| (inside, cursor)) })
            .collect();
        let retired = self.retired.iter().copied().filter(|&(_, hash)| range.contains(hash)).collect();
        Some(Lane {
            range,
            guard: LaneGuard { start, layout_generation: layout.generation, revised_at },
            frontiers,
            retired,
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
    fn validates_frontiers(&self, at: Version) -> bool {
        let mut next = 0;
        let mut previous = None;
        for &(range, cursor) in &self.frontiers {
            if !lanes_step::frontier_segment_valid(
                u64::from(range.start()), range.end(), next, cursor.version().0, at.0, previous == Some(cursor),
            ) {
                return false;
            }
            next = range.end();
            previous = Some(cursor);
        }
        next == DOMAIN_END
    }

    fn validates_revisions(&self, at: Version) -> bool {
        self.revisions.as_ref().is_none_or(|revisions| {
            revisions.layout.generation != Version(0) && revisions.overrides.iter().all(|(&start, &at_revision)| {
                lanes_step::revision_override_valid(
                    revisions.layout.count.range(start).is_some(), at_revision.0, revisions.layout.generation.0, at.0,
                )
            })
        })
    }

    fn validates_retired(&self, at: Version) -> bool {
        self.retired.is_sorted_by(|earlier, later| earlier.0 < later.0)
            && self.retired.iter().all(|&(cursor, hash)| {
                cursor.is_event() && cursor.version() <= at && cursor > self.frontier_at(hash)
            })
    }

    pub fn validates(&self, at: Version) -> bool {
        self.validates_frontiers(at) && self.validates_revisions(at) && self.validates_retired(at)
    }

    /// The frontier of the window that contains `hash`.
    #[allow(clippy::expect_used, reason = "The frontiers cover the whole domain in order: `new` and `advance` make them so, and `validates` admits stored ones.")]
    fn frontier_at(&self, hash: u32) -> C {
        self.frontiers.iter().find(|(window, _)| window.contains(hash)).map(|&(_, after)| after)
            .expect("progress covers the entire domain")
    }

    fn require_consumed_prefix(lane: &Lane<C>, through: C, at: Version) -> Result<()> {
        if through.version() >= at {
            return Err(invalid("A lane edit must consume history before its committing version")
                .with_remedy(rtdb_value::error::Remedy::CutPastHead { greatest: None }));
        }
        if lane.guard().revised_at >= at {
            return Err(invalid("A lane edit must follow the last revision of its lane"));
        }
        if through <= lane.retained_after() {
            return Err(invalid("A lane edit must consume new history"));
        }
        Ok(())
    }

    /// The read-only consume check of a gated edit against its ordered predecessor `predecessor`, before its commit
    /// version is known: the edit commits after `predecessor`, so its cursor and the lane's last revision lie at or before
    /// it, and the cursor consumes new history.
    pub fn require_unconsumed(lane: &Lane<C>, through: C, predecessor: Version) -> Result<()> {
        Self::require_consumed_prefix(lane, through, predecessor.next_or_last())
    }

    pub fn advance(&self, layout: Layout, lane: &Lane<C>, through: C, at: Version) -> Result<Self> {
        Self::require_consumed_prefix(lane, through, at)?;
        Ok(Self { revisions: Some(self.revision(layout, lane.guard.start, at)), ..self.passed(lane, through) })
    }

    /// Moves the frontiers of `lane` up to `through`, where the lane is owed nothing up to there. Its guard stays, since no edit
    /// of a host moved it and no firing is pending that could name an older frontier.
    pub fn passed(&self, lane: &Lane<C>, through: C) -> Self {
        let mut frontiers = Vec::new();
        for &(window, after) in &self.frontiers {
            let [below, inside, above] = split(window, lane.range);
            for (part, after) in [(below, after), (inside, after.max(through)), (above, after)] {
                if let Some(part) = part { push_run(&mut frontiers, part, after); }
            }
        }
        let mut passed = Self { frontiers, revisions: self.revisions.clone(), retired: Vec::new() };
        passed.retired = self.retired.iter().copied().filter(|&(cursor, hash)| cursor > passed.frontier_at(hash)).collect();
        passed
    }

    /// The progress of one place in a database that is born at `birth` on this history. `waiting` holds the start of each lane of
    /// `layout` with a pending wake, and `None` for a wake of an older layout, which stands for every lane of the place.
    ///
    /// The child holds no receipt of its parent, so a cursor inside a commit goes back to before that commit.
    pub fn taken_over(&self, layout: Layout, waiting: &BTreeSet<Option<u32>>, birth: Version) -> Self {
        let mut frontiers = Vec::new();
        for &(window, after) in &self.frontiers {
            let after = if after.is_event() { C::whole(after.version().previous_or_first()) } else { after };
            push_run(&mut frontiers, window, after);
        }
        let mut taken = Self { frontiers, revisions: None, retired: Vec::new() };
        for range in layout.count.ranges() {
            let waits = waiting.contains(&None) || waiting.contains(&Some(range.start()));
            let (Some(through), Some(lane)) = (passed_at_birth(waits, birth.0), taken.lane(layout, range.start())) else { continue; };
            taken = taken.passed(&lane, C::whole(Version(through)));
        }
        taken
    }

    /// Retires the exact refused sources of one pending firing without consuming any frontier. The lane's guard moves
    /// to `at`, so every arm computed before the retirement fails the guard check.
    pub fn retire(&self, layout: Layout, lane: &Lane<C>, sources: &BTreeMap<C, u32>, at: Version) -> Result<Self> {
        if !lanes_step::retire_header_valid(sources.is_empty(), lane.guard().revised_at.0, at.0) {
            return Err(invalid("A retirement names at least one source before its committing version"));
        }
        for (&cursor, &hash) in sources {
            if !lanes_step::retire_source_valid(
                cursor.is_event(), cursor.version().0, at.0, lane.range().contains(hash), lane.owes_receipt(hash, cursor),
            ) {
                return Err(invalid("A retired source must be an owed event of its lane"));
            }
        }
        let mut retired = self.retired.clone();
        retired.extend(sources.iter().map(|(&cursor, &hash)| (cursor, hash)));
        retired.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        let revisions = Some(self.revision(layout, lane.guard.start, at));
        Ok(Self { frontiers: self.frontiers.clone(), revisions, retired })
    }

    fn revision(&self, layout: Layout, start: u32, at: Version) -> LaneRevisions {
        let mut revisions = self.revisions.clone()
            .filter(|revisions| revisions.layout == layout)
            .unwrap_or_else(|| LaneRevisions { layout, overrides: BTreeMap::new() });
        revisions.overrides.insert(start, at);
        revisions
    }
}

/// The parts of `window` below, inside and above `lane` ([`lane_split::split`]).
#[allow(clippy::expect_used, reason = "A part that is there is nonempty and lies in the window, and a lost one would leave a gap in the progress.")]
fn split(window: KeyHashRange, lane: KeyHashRange) -> [Option<KeyHashRange>; 3] {
    let Split { below, inside, above } = lane_split::split((window.start(), window.end()), (lane.start(), lane.end()));
    [below, inside, above].map(|part| part.map(|(start, end)| KeyHashRange::new(start, end).expect("a part of a window is nonempty")))
}

#[allow(clippy::expect_used, reason = "`advance` pushes the runs in domain order, so the joined run is nonempty.")]
fn push_run<C: Copy + Ord>(frontiers: &mut Vec<(KeyHashRange, C)>, range: KeyHashRange, after: C) {
    if let Some((previous, cursor)) = frontiers.last_mut()
        && *cursor == after
    {
        *previous = KeyHashRange::new(previous.start(), range.end()).expect("frontiers are ordered and contiguous");
    } else {
        frontiers.push((range, after));
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub enum LaneCommit<C> {
    Advance {
        lane: LaneGuard,
        firing: Uuid,
        through: C,
        /// What the caller gives up at the start of the range. The rest is consumed and judged. `None` claims the whole
        /// range as consumed.
        lost: Option<LostHistory>,
    },
    CheckFiring { lane: LaneGuard, firing: Uuid, through: C },
}

impl<C: Copy> LaneCommit<C> {
    pub fn lost(self) -> Option<LostHistory> {
        match self {
            Self::Advance { lost, .. } => lost,
            Self::CheckFiring { .. } => None,
        }
    }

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
    /// After the whole commit at `version`.
    fn whole(version: Version) -> Self;

    fn version(self) -> Version;

    /// Whether the cursor names one event rather than a whole commit.
    fn is_event(self) -> bool;
}

impl LaneCursor for ChangeCursor {
    fn whole(version: Version) -> Self { Self::Commit(version) }

    fn version(self) -> Version { ChangeCursor::version(self) }

    fn is_event(self) -> bool { self.ordinal().is_some() }
}

impl LaneCursor for WriterChangeCursor {
    fn whole(version: Version) -> Self { Self::commit(version) }

    fn version(self) -> Version { WriterChangeCursor::version(self) }

    fn is_event(self) -> bool { self.receipt().is_some() }
}

/// The newest work that a lane still has after its frontier.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LaneWork<C> {
    /// A change of the lane, with its key hash.
    Change(u32, C),
    /// A commit with an erase that names no lane. Every lane of the place has to hear of it, and no change of the lane says so.
    Erase(Version),
    /// Commits through this one that nobody can name any more. The next page of the lane says that they are lost.
    Lost(Version),
}

impl<C: LaneCursor> LaneWork<C> {
    pub fn version(self) -> Version {
        match self {
            Self::Change(_, cursor) => cursor.version(),
            Self::Erase(version) | Self::Lost(version) => version,
        }
    }

    /// Whether `lane` still owes the work at the cut `at`. A lane that consumed the erasing commit, or gave it up, owes it no more.
    pub fn is_owed(self, lane: &Lane<C>, at: Version) -> bool {
        self.version() <= at && match self {
            Self::Change(hash, cursor) => lane.owes_receipt(hash, cursor),
            Self::Erase(version) => version > lane.retained_after().version(),
            Self::Lost(version) => C::whole(version) > lane.retained_after(),
        }
    }
}

/// The newest commit that a lane's pending wake has observed. Past it no erase without a lane is owed.
pub fn observed_through(pending: &Slots) -> Version { Version(pending.wake_observed_through().unwrap_or(0)) }

/// The owner's retirement of the refused sources of one pending firing of a keyed lane. Only the firing gate builds
/// one: no request decodes it, and the submitted lane edit stays the two-arm [`LaneCommit`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LaneRetirement<C> {
    pub lane: LaneGuard,
    pub firing: Uuid,
    /// Each retired event cursor with its key hash under the enrollment's selector.
    pub sources: BTreeMap<C, u32>,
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

    /// Applies a retirement to the pending firing it names. The slot stays pending and no frontier moves.
    pub fn retire(
        layout: Layout, prior: &LaneProgress<C>, retirement: &LaneRetirement<C>, at: Version, slot: Option<Slot>,
    ) -> Result<LaneProgress<C>> {
        let lane = Self::pending_lane(layout, prior, retirement.lane, retirement.firing, slot)?;
        prior.retire(layout, &lane, &retirement.sources, at)
    }

    /// The lane that `commit` consumes from, whose cursor the caller checks, and for an advance the lane that it leaves.
    pub fn judge(
        layout: Layout, prior: &LaneProgress<C>, commit: LaneCommit<C>, at: Version, pending: &Slots,
    ) -> Result<(Lane<C>, Option<MovedLane<C>>)> {
        let (guard, firing) = commit.firing();
        let lane = Self::pending_lane(layout, prior, guard, firing, pending.get(REACTION_PURPOSE))?;
        let through = commit.through();
        if matches!(commit, LaneCommit::CheckFiring { .. }) {
            LaneProgress::require_consumed_prefix(&lane, through, at)?;
            return Ok((lane, None));
        }
        let progress = prior.advance(layout, &lane, through, at)?;
        #[allow(clippy::expect_used, reason = "The guard was checked against a lane of the same layout above.")]
        let moved = progress.lane(layout, guard.start).expect("an advance keeps the lane");
        Ok((lane, Some(MovedLane { layout, firing, at, observed: observed_through(pending), progress, lane: moved })))
    }

    pub fn stage(
        layout: Layout, prior: &LaneProgress<C>, commit: LaneCommit<C>, at: Version,
        pending: &Slots,
        validate_cursor: impl FnOnce(&Lane<C>, C) -> Result<()>,
        newest_unconsumed: impl FnOnce(&Lane<C>, Version) -> Result<Option<LaneWork<C>>>,
    ) -> Result<Option<Self>> {
        let (lane, moved) = Self::judge(layout, prior, commit, at, pending)?;
        validate_cursor(&lane, commit.through())?;
        let Some(moved) = moved else { return Ok(None); };
        let newest = newest_unconsumed(moved.lane(), moved.observed())?;
        moved.publish(newest).map(Some)
    }
}

/// A lane after an advance, before the work that it still has is known.
pub struct MovedLane<C> {
    layout: Layout,
    firing: Uuid,
    at: Version,
    observed: Version,
    progress: LaneProgress<C>,
    lane: Lane<C>,
}

impl<C: LaneCursor> MovedLane<C> {
    pub fn lane(&self) -> &Lane<C> { &self.lane }

    /// The newest commit that the consumed wake had observed.
    pub fn observed(&self) -> Version { self.observed }

    /// Arms the lane again if it still owes `newest`, its newest work.
    pub fn publish(self, newest: Option<LaneWork<C>>) -> Result<LanePublication<C>> {
        let Self { layout, firing, at, progress, lane, .. } = self;
        let start = lane.guard().start;
        let mut successor = Slots::default();
        if let Some(newest) = newest {
            if !newest.is_owed(&lane, at) {
                return Err(invalid("The successor wake lies outside its unconsumed history"));
            }
            let hash = match newest {
                LaneWork::Change(hash, _) => hash,
                LaneWork::Erase(_) | LaneWork::Lost(_) => start,
            };
            let mut hasher = sha2::Sha256::new_with_prefix(b"rtdb/reaction-lane-successor/v1\0");
            use sha2::Digest as _;
            hasher.update(at.0.to_be_bytes());
            hasher.update(layout.generation.0.to_be_bytes());
            hasher.update(layout.count.get().to_be_bytes());
            hasher.update(start.to_be_bytes());
            hasher.update(newest.version().0.to_be_bytes());
            hasher.update(hash.to_be_bytes());
            hasher.update(firing.as_bytes());
            let digest: [u8; 32] = hasher.finalize().into();
            let mut bytes = [0u8; 16];
            bytes.copy_from_slice(&digest[..16]);
            if lanes_step::successor_event_needs_tweak(bytes == [0u8; 16], bytes == *firing.as_bytes()) {
                bytes[0] ^= 1;
            }
            let event = uuid::Builder::from_custom_bytes(bytes).into_uuid();
            successor.observe_reaction(newest.version().0, || event)
                .map_err(|error| invalid(format!("The successor lane could not arm its reaction: {error:?}")))?;
        }
        Ok(LanePublication { progress, successor })
    }
}

/// A non-keyed reaction's owner-held consumed position at one member place. It holds no retired set: a refused commit
/// stays in every later sealed prefix until a consume passes it, and it survives the removal of the reaction's slot.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct MemberProgress {
    after: Version,
}

impl MemberProgress {
    /// A slot created by its first matching commit at `changed_at`: every earlier matching commit was consumed.
    pub fn fresh(changed_at: Version) -> Self { Self { after: changed_at.previous_or_first() } }

    /// The conservative start of a slot that existed before member progress: a superset of the owed prefix.
    pub fn existing(enrolled_at: Version, retained_floor: Version) -> Self {
        Self { after: enrolled_at.max(retained_floor).previous_or_first() }
    }

    pub fn after(self) -> Version { self.after }

    /// The progress of a place whose first recorded consume passes `through`.
    pub fn through(through: Version) -> Self { Self { after: through } }

    /// Every consume, bare or gated, moves the position to at least its cursor in the consuming commit.
    pub fn consume(self, through: Version) -> Self {
        Self { after: Version(lanes_step::member_consume_after(self.after.0, through.0)) }
    }

    /// The sealed prefix `(after, through]` of a gated firing, refused when it spans no version. Whether it holds a change is
    /// for the signed row addresses to say.
    pub fn sealed(self, through: Version) -> Result<(Version, Version)> {
        if !lanes_step::member_sealed_valid(self.after.0, through.0) {
            return Err(invalid("The firing cursor does not bind an unconsumed reaction prefix"));
        }
        Ok((self.after, through))
    }
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message)
}

pub fn stale_layout() -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::LayoutGenerationStale).code(),
        "The keyed reaction layout generation is stale")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_birth_leaves_a_waiting_lane_where_it_stood_and_starts_the_others_at_the_cut() {
        const HALF: u32 = 1 << 31;
        let after = |version| WriterChangeCursor::commit(Version(version));
        let layout = Layout { generation: Version(2), count: LaneCount::try_from(2).unwrap() };
        let first = LaneProgress::new(after(1));
        let right = first.lane(layout, HALF).unwrap();
        let progress = first.advance(layout, &right, WriterChangeCursor::event(Version(4), [7; 32]), Version(6)).unwrap();
        let starts = |waiting: &[Option<u32>]| {
            let taken = progress.taken_over(layout, &waiting.iter().copied().collect(), Version(9));
            assert!(taken.validates(Version(9)));
            let reopened = Layout { generation: Version(9), ..layout };
            [0, HALF].map(|start| {
                let lane = taken.lane(reopened, start).unwrap();
                assert_eq!(lane.guard().revised_at, Version(9));
                lane.retained_after()
            })
        };
        assert_eq!(starts(&[Some(0)]), [after(1), after(9)]);
        // The commit that the lane had consumed in part is lost as a whole.
        assert_eq!(starts(&[Some(HALF)]), [after(9), after(3)]);
        assert_eq!(starts(&[None]), [after(1), after(3)]);
        assert_eq!(starts(&[]), [after(9), after(9)]);
        assert_eq!(LaneOrigin::at_birth(Version(9)).holds_after(after(1)), after(9));
    }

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
        assert!(LanePublication::stage(layout, &progress, check, Version(4), &slots,
            |_, _| panic!("a check never advances"), |_, _| panic!("a check never seeks receipts")).is_err());
        slots.fire(REACTION_PURPOSE, event, 100).unwrap();
        let result = LanePublication::stage(layout, &progress, check, Version(4), &slots,
            |current, cursor| {
                assert_eq!(current.guard(), lane);
                assert_eq!(cursor, through);
                Ok(())
            }, |_, _| panic!("a check never seeks receipts for a successor")).unwrap();
        assert!(result.is_none());
        let rejected = LanePublication::stage(layout, &progress, check, Version(4), &slots,
            |_, _| Err(invalid("unverified cursor")), |_, _| panic!("a check never seeks receipts for a successor"));
        assert_eq!(rejected.err().unwrap().message.as_deref(), Some("unverified cursor"));
        for through in [ChangeCursor::Commit(Version(1)), ChangeCursor::Commit(Version(4))] {
            let invalid_prefix = LaneCommit::CheckFiring { lane, firing: event, through };
            assert!(LanePublication::stage(layout, &progress, invalid_prefix, Version(4), &slots,
                |_, _| panic!("prefix bounds are checked before opening a cursor"),
                |_, _| panic!("a check never seeks receipts for a successor")).is_err());
        }
        let restored = Layout { generation: Version(5), ..layout };
        assert!(LanePublication::stage(restored, &progress, check, Version(6), &slots,
            |_, _| panic!("a check never advances"), |_, _| panic!("a stale check never seeks receipts")).err().unwrap().is(&Kind::Conflict(ConflictKind::LayoutGenerationStale)));
    }

    fn retiring_lane() -> (Layout, LaneProgress<WriterChangeCursor>, LaneGuard, Uuid, Slots) {
        let layout = Layout { generation: Version(3), count: LaneCount::ONE };
        let progress = LaneProgress::new(WriterChangeCursor::commit(Version(4)));
        let guard = progress.lane(layout, 0).unwrap().guard();
        let firing = Uuid::from_u128(5);
        let mut slots = Slots::default();
        slots.observe_reaction(9, || firing).unwrap();
        slots.fire(REACTION_PURPOSE, firing, 100).unwrap();
        (layout, progress, guard, firing, slots)
    }

    #[test]
    fn a_retirement_bumps_the_guard_and_hides_only_its_sources_while_the_slot_stays_pending() {
        let (layout, progress, lane, firing, slots) = retiring_lane();
        let refused = WriterChangeCursor::event(Version(6), [1; 32]);
        let live = WriterChangeCursor::event(Version(7), [2; 32]);
        let retirement = LaneRetirement { lane, firing, sources: BTreeMap::from([(refused, 7)]) };
        let retired = LanePublication::retire(layout, &progress, &retirement, Version(10), slots.get(REACTION_PURPOSE)).unwrap();
        assert!(retired.validates(Version(10)));
        assert_eq!(retired.retained_after(), progress.retained_after(), "no frontier moves");
        let current = retired.lane(layout, 0).unwrap();
        assert_eq!(current.guard().revised_at, Version(10));
        assert!(current.is_retired(refused) && !current.owes_receipt(7, refused));
        assert!(current.owes_receipt(7, live));
        assert_eq!(current.retired().collect::<Vec<_>>(), [(refused, 7)]);
        assert!(slots.get(REACTION_PURPOSE).is_some_and(|slot| slot.is_pending_event(firing)), "the wake stays pending");
        let stale = retired.guarded(layout, lane).unwrap_err();
        assert!(stale.is(&Kind::Conflict(ConflictKind::Conflict)), "an arm computed before the retirement is stale");
        assert!(LanePublication::retire(layout, &retired, &retirement, Version(11), slots.get(REACTION_PURPOSE)).is_err(),
            "a retirement under the old guard is refused");
        let again = LaneRetirement { lane: current.guard(), firing, sources: BTreeMap::from([(refused, 7)]) };
        assert!(LanePublication::retire(layout, &retired, &again, Version(11), slots.get(REACTION_PURPOSE)).is_err(),
            "a retired cursor is no longer owed");
    }

    #[test]
    fn a_retirement_names_only_owed_events_of_a_pending_firing() {
        let (layout, progress, lane, firing, slots) = retiring_lane();
        let retire = |sources: BTreeMap<WriterChangeCursor, u32>, at: Version, slot: Option<Slot>| {
            LanePublication::retire(layout, &progress, &LaneRetirement { lane, firing, sources }, at, slot)
        };
        let owed = WriterChangeCursor::event(Version(6), [1; 32]);
        assert!(retire(BTreeMap::new(), Version(10), slots.get(REACTION_PURPOSE)).is_err());
        assert!(retire(BTreeMap::from([(WriterChangeCursor::commit(Version(6)), 7)]), Version(10), slots.get(REACTION_PURPOSE)).is_err());
        assert!(retire(BTreeMap::from([(WriterChangeCursor::event(Version(4), [1; 32]), 7)]), Version(10), slots.get(REACTION_PURPOSE)).is_err());
        assert!(retire(BTreeMap::from([(owed, 7)]), Version(6), slots.get(REACTION_PURPOSE)).is_err());
        assert!(retire(BTreeMap::from([(owed, 7)]), Version(10), None).unwrap_err().is(&Kind::Conflict(ConflictKind::ReactionFiringNotPending)));
        assert!(retire(BTreeMap::from([(owed, 7)]), Version(10), slots.get(REACTION_PURPOSE)).is_ok());
    }

    #[test]
    fn an_advance_prunes_a_retired_cursor_at_or_below_its_windows_new_frontier() {
        let (layout, progress, lane, firing, slots) = retiring_lane();
        let first = WriterChangeCursor::event(Version(6), [1; 32]);
        let second = WriterChangeCursor::event(Version(7), [2; 32]);
        let sources = BTreeMap::from([(first, 7), (second, 9)]);
        let retired = LanePublication::retire(layout, &progress, &LaneRetirement { lane, firing, sources }, Version(10), slots.get(REACTION_PURPOSE)).unwrap();
        let current = retired.lane(layout, 0).unwrap();
        let advanced = retired.advance(layout, &current, first, Version(11)).unwrap();
        assert!(advanced.validates(Version(11)), "a cursor equal to the new frontier is pruned");
        assert_eq!(advanced.lane(layout, 0).unwrap().retired().collect::<Vec<_>>(), [(second, 9)]);
        let through = advanced.lane(layout, 0).unwrap();
        let consumed = advanced.advance(layout, &through, WriterChangeCursor::commit(Version(8)), Version(12)).unwrap();
        assert_eq!(consumed.lane(layout, 0).unwrap().retired().count(), 0);
        let mut unpruned = consumed.clone();
        unpruned.retired = vec![(second, 9)];
        assert!(!unpruned.validates(Version(12)), "a retired cursor at or below its frontier is invalid");
    }

    #[test]
    fn a_split_lane_prunes_each_retired_cursor_against_its_own_window() {
        let layout = Layout { generation: Version(3), count: LaneCount::try_from(2).unwrap() };
        let progress = LaneProgress::new(WriterChangeCursor::commit(Version(4)));
        let left = progress.lane(layout, 0).unwrap();
        let right_start = 1 << 31;
        let right = progress.lane(layout, right_start).unwrap();
        let firing = Uuid::from_u128(5);
        let mut slots = Slots::default();
        slots.observe_reaction(9, || firing).unwrap();
        slots.fire(REACTION_PURPOSE, firing, 100).unwrap();
        let low = WriterChangeCursor::event(Version(6), [1; 32]);
        let high = WriterChangeCursor::event(Version(6), [2; 32]);
        let retired = LanePublication::retire(layout, &progress,
            &LaneRetirement { lane: right.guard(), firing, sources: BTreeMap::from([(high, right_start + 1)]) }, Version(10),
            slots.get(REACTION_PURPOSE)).unwrap();
        assert!(!retired.lane(layout, 0).unwrap().is_retired(high), "another lane does not see the retirement");
        let retired = retired.retire(layout, &left, &BTreeMap::from([(low, 1)]), Version(10)).unwrap();
        let left = retired.lane(layout, 0).unwrap();
        let advanced = retired.advance(layout, &left, WriterChangeCursor::commit(Version(7)), Version(11)).unwrap();
        assert!(advanced.validates(Version(11)));
        assert_eq!(advanced.retired, vec![(high, right_start + 1)], "only the left window's frontier passed its cursor");
    }

    #[test]
    fn progress_without_retirements_keeps_its_encoding() {
        let progress = LaneProgress::new(WriterChangeCursor::commit(Version(4)));
        let encoded = serde_json::to_value(&progress).unwrap();
        assert!(encoded.get("retired").is_none());
        let decoded: LaneProgress<WriterChangeCursor> = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, progress);
        let (layout, progress, lane, firing, slots) = retiring_lane();
        let sources = BTreeMap::from([(WriterChangeCursor::event(Version(6), [1; 32]), 7)]);
        let retired = LanePublication::retire(layout, &progress, &LaneRetirement { lane, firing, sources }, Version(10), slots.get(REACTION_PURPOSE)).unwrap();
        let round: LaneProgress<WriterChangeCursor> = serde_json::from_slice(&serde_json::to_vec(&retired).unwrap()).unwrap();
        assert_eq!(round, retired);
    }

    #[test]
    fn member_progress_starts_safely_and_refuses_an_empty_gated_prefix() {
        let fresh = MemberProgress::fresh(Version(9));
        assert_eq!(fresh.after(), Version(8));
        assert_eq!(fresh.sealed(Version(9)).unwrap(), (Version(8), Version(9)));
        assert_eq!(MemberProgress::existing(Version(5), Version(2)).after(), Version(4));
        assert_eq!(MemberProgress::existing(Version(5), Version(12)).after(), Version(11));
        let consumed = fresh.consume(Version(12));
        assert_eq!(consumed.consume(Version(10)), consumed, "a consume never moves the position back");
        for empty in [Version(12), Version(3)] {
            assert!(consumed.sealed(empty).is_err());
        }
        assert_eq!(consumed.sealed(Version(13)).unwrap(), (Version(12), Version(13)));
    }
}
