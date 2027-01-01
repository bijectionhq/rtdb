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
    pub(super) system_from: Timestamp,
    pub(super) version: u64,
    pub(super) ordinal: u64,
}

impl Contribution {
    fn measured_at(size: RowSize, time: Timestamp) -> Self {
        let (system_from, version, ordinal) = timeline_step::unversioned(time.0);
        Self { size, system_from: Timestamp(system_from), version, ordinal }
    }
}

/// XOR records only the bits that differ from a nearby timestamp. This
/// round-trips the whole signed range, even across the two time sentinels.
#[derive(Serialize, Deserialize)]
pub(crate) struct PackedContribution {
    size: RowSize,
    system_from: i64,
    version: u64,
    ordinal: u64,
}

impl PackedContribution {
    fn pack(value: Contribution, at: Timestamp) -> Self {
        let Contribution { size, system_from, version, ordinal } = value;
        Self { size, system_from: system_from.0 ^ at.0, version, ordinal }
    }

    fn unpack(self, at: Timestamp) -> Contribution {
        let Self { size, system_from, version, ordinal } = self;
        Contribution { size, system_from: Timestamp(system_from ^ at.0), version, ordinal }
    }
}

/// A census leaf starts at zero. Each following row uses the preceding
/// row's time, and every timestamp inside the row uses that row's time.
#[derive(Serialize, Deserialize)]
pub(crate) struct PackedTimeline<C = Vec<(i64, Option<PackedContribution>)>> {
    at: i64,
    current: Option<PackedContribution>,
    changes: C,
}

/// Stream scheduled changes straight from the tree. A page is encoded both
/// when written and when checking a decoded page for canonical form.
struct PackedChanges<'a>(&'a RowTimeline);

impl Serialize for PackedChanges<'_> {
    fn serialize<S: serde::Serializer>(&self, output: S) -> std::result::Result<S::Ok, S::Error> {
        let at = self.0.at;
        output.collect_seq(self.0.changes.iter().map(|(time, entry)| {
            (time.0 ^ at.0, entry.map(|value| PackedContribution::pack(value, at)))
        }))
    }
}

impl PackedTimeline {
    pub(crate) fn pack<'a>(row: &'a RowTimeline, previous: Option<&RowTimeline>) -> impl Serialize + 'a {
        let value = |entry| PackedContribution::pack(entry, row.at);
        PackedTimeline {
            at: row.at.0 ^ previous.map_or(0, |prev| prev.at.0),
            current: row.current.map(value),
            changes: PackedChanges(row),
        }
    }

    pub(crate) fn unpack(self, previous: Option<&RowTimeline>) -> RowTimeline {
        let at = Timestamp(self.at ^ previous.map_or(0, |prev| prev.at.0));
        let value = |entry: PackedContribution| entry.unpack(at);
        RowTimeline {
            at,
            current: self.current.map(value),
            changes: self.changes.into_iter()
                .map(|(time, entry)| (Timestamp(time ^ at.0), entry.map(value)))
                .collect(),
        }
    }
}

#[test]
fn census_times_and_scheduled_versions_survive_both_time_sentinels() {
    use bincode::Options;

    let value = Contribution {
        size: RowSize { key_bytes: 1, value_bytes: u64::MAX, index_bytes: 20 },
        system_from: Timestamp::MIN, version: u64::MAX, ordinal: u64::MAX - 1,
    };
    let first = RowTimeline {
        at: Timestamp::MIN,
        current: None,
        changes: BTreeMap::from([(Timestamp(-1), Some(value)), (Timestamp(0), None), (Timestamp(i64::MAX - 1), Some(value))]),
    };
    let last = RowTimeline { at: Timestamp::MAX, current: Some(value), changes: BTreeMap::new() };
    let codec = bincode::DefaultOptions::new().with_varint_encoding();
    for (row, previous) in [(&first, None), (&last, Some(&first)), (&first, Some(&last))] {
        let bytes = codec.serialize(&PackedTimeline::pack(row, previous)).unwrap();
        let decoded: PackedTimeline = codec.deserialize(&bytes).unwrap();
        assert_eq!(&decoded.unpack(previous), row);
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

    /// The number of future changes stored with this row on a census page.
    pub(crate) fn scheduled_changes(&self) -> usize { self.changes.len() }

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
