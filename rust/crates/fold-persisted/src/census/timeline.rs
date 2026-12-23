use std::collections::BTreeMap;

use rtdb_value::{error::{Anomaly, Result}, time::Interval, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

use super::{RowSize, overwrite};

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
        Self { size, counter: 0, system_from: Timestamp(0), version: 0, ordinal: 0 }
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
        self.changes.range(..=time).next_back().map_or(self.current, |(_, size)| *size)
    }

    pub fn advance(&mut self, time: Timestamp) -> Result<()> {
        if time < self.at || time == Timestamp::MAX {
            return Err(Anomaly::from_code(crate::errors::TIMELINE_ORDER, "A census timeline must advance in committed time order"));
        }
        if self.next_change().is_some_and(|change| change <= time) {
            self.current = self.value_at(time);
            self.changes = self.changes.split_off(&time);
            self.changes.remove(&time);
        }
        self.at = time;
        Ok(())
    }

    /// Applies a put or delete in event order at the transaction's system time.
    pub fn write(&mut self, time: Timestamp, valid: Interval, size: Option<RowSize>) -> Result<()> {
        self.write_version(time, valid, size.map(|size| Contribution { size, counter: 0, system_from: time, version: 0, ordinal: 0 }))
    }

    pub(super) fn write_version(
        &mut self, time: Timestamp, valid: Interval, size: Option<Contribution>,
    ) -> Result<()> {
        self.advance(time)?;
        let Some((lower, upper)) = overwrite::window(time.0, valid.lower().0, valid.upper().0) else { return Ok(()); };
        let (lower, upper) = (Timestamp(lower), Timestamp(upper));

        let after = self.value_at(upper);
        let before = self.changes.range(..lower).next_back().map_or(self.current, |(_, size)| *size);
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
        for &(interval, _) in segments {
            let start = interval.lower();
            if start > at && !self.changes.contains_key(&start) {
                let existing = self.value_at(start);
                self.changes.insert(start, existing);
            }
        }
        let lookup = |time: Timestamp| -> u64 {
            segments.iter()
                .find(|(interval, _)| interval.contains(time))
                .map_or(0, |(_, bytes)| *bytes)
        };
        if let Some(contribution) = &mut self.current {
            contribution.size.index_bytes = lookup(at);
        }
        let mut previous = self.current;
        let mut compacted = BTreeMap::new();
        for (time, mut entry) in std::mem::take(&mut self.changes) {
            if let Some(contribution) = &mut entry {
                contribution.size.index_bytes = lookup(time);
            }
            if entry != previous {
                compacted.insert(time, entry);
                previous = entry;
            }
        }
        self.changes = compacted;
        Ok(())
    }

    /// Whether a version that `covered` names contributes now or at a later valid time.
    pub(super) fn holds(&self, covered: impl Fn(Contribution) -> bool) -> bool {
        self.current.iter().chain(self.changes.values().flatten()).any(|&version| covered(version))
    }

    /// Whether both contribute the same versions from now on, whenever each was last advanced.
    pub(super) fn same_versions(&self, other: &Self) -> bool {
        self.current == other.current && self.changes == other.changes
    }

    pub(super) fn mask(&mut self, covered: impl Fn(Contribution) -> bool) -> bool {
        let mut changed = false;
        if self.current.is_some_and(&covered) {
            self.current = None;
            changed = true;
        }
        let mut previous = self.current;
        let mut next = BTreeMap::new();
        for (at, value) in std::mem::take(&mut self.changes) {
            let value = match value {
                Some(contribution) if covered(contribution) => {
                    changed = true;
                    None
                }
                other => other,
            };
            if value != previous {
                next.insert(at, value);
                previous = value;
            }
        }
        self.changes = next;
        changed
    }
}
