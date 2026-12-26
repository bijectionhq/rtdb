#[path = "timeline_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod timeline_step;

use std::collections::BTreeMap;

use rtdb_value::{error::{Anomaly, Result}, time::Interval, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

use super::{RowSize, overwrite, restated};

fn index_at(segments: &[(Interval, u64)], time: i64) -> u64 {
    let segment = segments.iter()
        .find(|(interval, _)| timeline_step::in_segment(interval.lower().0, interval.upper().0, time))
        .map(|(_, bytes)| *bytes);
    timeline_step::index_bytes(segment)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Contribution {
    pub(super) size: RowSize,
    pub(super) counter: i64,
    pub(super) system_from: Timestamp,
    pub(super) version: u64,
    pub(super) ordinal: u64,
}

// Also behind `Aggregate::replace`, which test recounts outside this crate call.
impl Contribution {
    pub(super) fn measured(size: RowSize) -> Self {
        Self::measured_at(size, Timestamp(0))
    }

    fn measured_at(size: RowSize, time: Timestamp) -> Self {
        let (counter, system_from, version, ordinal) = timeline_step::unversioned(time.0);
        Self { size, counter, system_from: Timestamp(system_from), version, ordinal }
    }
}

/// One key's contribution as valid time advances with the database's system time.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowTimeline {
    at: Timestamp,
    current: Option<Contribution>,
    changes: BTreeMap<Timestamp, Option<Contribution>>,
}

impl RowTimeline {
    pub fn empty(at: Timestamp) -> Self {
        Self { at, current: None, changes: BTreeMap::new() }
    }

    pub fn current(&self) -> Option<RowSize> { self.current.map(|contribution| contribution.size) }

    pub(super) fn contribution(&self) -> Option<Contribution> { self.current }

    pub fn next_change(&self) -> Option<Timestamp> { self.changes.first_key_value().map(|(time, _)| *time) }

    fn value_at(&self, time: Timestamp) -> Option<Contribution> {
        timeline_step::contribution_at(self.current, self.changes.range(..=time).next_back().map(|(_, size)| *size))
    }

    pub fn advance(&mut self, time: Timestamp) -> Result<()> {
        if !timeline_step::can_advance(self.at.0, time.0) {
            return Err(Anomaly::from_code(crate::errors::TIMELINE_ORDER, "A census timeline must advance in committed time order"));
        }
        if self.next_change().is_some_and(|change| timeline_step::change_due(change.0, time.0)) {
            self.current = self.value_at(time);
            self.changes = self.changes.split_off(&time);
            self.changes.remove(&time);
        }
        self.at = time;
        Ok(())
    }

    /// Applies a put or delete in event order at the transaction's system time.
    pub fn write(&mut self, time: Timestamp, valid: Interval, size: Option<RowSize>) -> Result<()> {
        self.write_version(time, valid, size.map(|size| Contribution::measured_at(size, time)))
    }

    pub(super) fn write_version(
        &mut self, time: Timestamp, valid: Interval, size: Option<Contribution>,
    ) -> Result<()> {
        self.advance(time)?;
        let Some((lower, upper)) = overwrite::window(time.0, valid.lower().0, valid.upper().0) else { return Ok(()); };
        let (lower, upper) = (Timestamp(lower), Timestamp(upper));

        let after = self.value_at(upper);
        let before = timeline_step::contribution_at(self.current, self.changes.range(..lower).next_back().map(|(_, size)| *size));
        let edges = overwrite::edges(time.0, lower.0, upper.0, before != size, after != size);
        while let Some((&at, _)) = self.changes.range(lower..=upper).next() {
            self.changes.remove(&at);
        }
        if edges.now { self.current = size; }
        if edges.starts { self.changes.insert(lower, size); }
        if edges.resumes { self.changes.insert(upper, after); }
        Ok(())
    }

    pub fn erase(&mut self, time: Timestamp) -> Result<()> {
        self.advance(time)?;
        self.current = None;
        self.changes.clear();
        Ok(())
    }

    pub(super) fn reindex(&mut self, at: Timestamp, segments: &[(Interval, u64)]) -> Result<()> {
        self.advance(at)?;
        self.add_boundaries(at, segments);
        let measured = |time: i64, version: Option<Contribution>| version.map(|version| Contribution {
            size: RowSize { index_bytes: index_at(segments, time), ..version.size }, ..version
        });
        self.current = measured(at.0, self.current);
        self.set_changes(restated::restated(self.current, &self.listed_changes(), measured, |a, b| a == b));
        Ok(())
    }

    fn add_boundaries(&mut self, at: Timestamp, segments: &[(Interval, u64)]) {
        for &(interval, _) in segments {
            let start = interval.lower();
            if timeline_step::future_boundary(start.0, at.0) && !self.changes.contains_key(&start) {
                let existing = self.value_at(start);
                self.changes.insert(start, existing);
            }
        }
    }

    /// Every version that contributes now or at a later valid time. One can come more than once.
    pub(super) fn versions(&self) -> impl Iterator<Item = Contribution> + '_ {
        self.current.iter().chain(self.changes.values().flatten()).copied()
    }

    /// Whether a version that `covered` names contributes now or at a later valid time.
    pub(super) fn holds(&self, covered: impl Fn(Contribution) -> bool) -> bool { self.versions().any(covered) }

    /// Whether both contribute the same versions from now on, whenever each was last advanced.
    pub(super) fn same_versions(&self, other: &Self) -> bool {
        self.current == other.current && self.changes == other.changes
    }

    /// Takes the versions that `covered` names out of every valid time, and says whether there was one.
    pub(super) fn mask(&mut self, covered: impl Fn(Contribution) -> bool) -> bool {
        let changed = self.holds(&covered);
        let (current, changes) = restated::masked(self.current, &self.listed_changes(), covered, |a, b| a == b);
        self.current = current;
        self.set_changes(changes);
        changed
    }

    fn listed_changes(&self) -> Vec<(i64, Option<Contribution>)> {
        self.changes.iter().map(|(time, version)| (time.0, *version)).collect()
    }

    fn set_changes(&mut self, changes: Vec<(i64, Option<Contribution>)>) {
        self.changes = changes.into_iter().map(|(time, version)| (Timestamp(time), version)).collect();
    }
}
