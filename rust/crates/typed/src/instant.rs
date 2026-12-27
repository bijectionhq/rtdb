//! Ordered valid-instant edits. A reduction is local to one table, place and series.
use std::{collections::{BTreeMap, BTreeSet}, ops::Bound};

use serde::{Deserialize, Serialize};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod displaced;
pub(crate) use displaced::extent;
#[cfg(verus_keep_ghost)]
pub(crate) use displaced::within;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod masks;
use masks::Start;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod instant_step;
use instant_step::Kept;

/// The final representable instant has no finite exclusive upper endpoint.
pub(crate) fn sample_end(at: i64) -> Option<i64> { instant_step::next_instant(at) }

use crate::changes::{EditKeeps, EditSeen, edit_keeps};
use crate::model::{MAX_KEY_BYTES, TableName, admitted_row_units};

/// Default admission budget for a database's series index, retained feed and value directory.
pub const MAX_INSTANT_SERIES_BYTES: usize = 256 << 20;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Sample {
    pub at_micros: i64,
    pub accepted_micros: Option<i64>,
    pub expires_after_micros: Option<i64>,
    pub expires_micros: Option<i64>,
    pub value: Vec<u8>,
    pub label: Vec<u8>,
    pub units: BTreeSet<Vec<u8>>,
}

impl Sample {
    pub(crate) fn into_row(self, place: Vec<u8>, id: Vec<u8>) -> crate::model::Row {
        use crate::model::{Row, ValidTime, Value};
        Row {
            id, place, units: self.units,
            valid: ValidTime { from: self.at_micros, to: sample_end(self.at_micros) }, expires: self.expires_micros,
            columns: BTreeMap::from([
                ("accepted_micros".into(), self.accepted_micros.map_or(Value::Null, Value::Int64)),
                ("value".into(), Value::Binary(self.value)),
                ("label".into(), Value::Binary(self.label)),
            ]),
        }
    }

    /// The family fence captures native images, including the issuer's.
    /// Never manufacture a primary-row erase for a series address.
    pub fn hold_version(
        &self, table: &TableName, place: &[u8], id: &[u8], version: u64, ordinal: u64,
        database: rtdb_value::coord::DatabaseId, label_column: Option<String>,
    ) -> Option<crate::submit::FamilyHoldVersion> {
        use crate::submit::{FamilyHoldVersion, UnitVersion, VersionAt};
        let system_from = rtdb_value::timestamp::Timestamp(self.accepted_micros?);
        let row = self.clone().into_row(place.to_vec(), id.to_vec());
        let mut key = row.key();
        key.extend_from_slice(&self.at_micros.to_be_bytes());
        Some(FamilyHoldVersion {
            source: UnitVersion {
                table: table.clone(), key, version: VersionAt { system_from, version, ordinal },
                units: row.units.clone(), row: Some(row), origin: version,
            },
            database, label_column, presence: Default::default(),
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Op {
    Put(Sample),
    Point(i64),
    Span { from: i64, to: Option<i64> },
}

impl Op {
    /// Inclusive signed bounds for seeking the starts displaced by this edit.
    pub fn extent(&self) -> Option<(i64, i64)> {
        match self {
            Self::Put(sample) => Some((sample.at_micros, sample.at_micros)),
            Self::Point(t) => Some((*t, *t)),
            Self::Span { from, to } => extent(*from, *to),
        }
    }

    pub fn covers(&self, at: i64) -> bool {
        instant_step::reaches(self.extent(), at)
    }
}

/// The series of an edit that an erase left without one, in the empty place. No submission names it.
const ERASED_SERIES: &[u8] = b"\0rtdb/erased-series";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Edit {
    pub table: TableName,
    pub place: Vec<u8>,
    pub series_id: Vec<u8>,
    pub op: Op,
    pub key_payload: Vec<u8>,
    pub label: Vec<u8>,
}

impl Edit {
    /// Resolve the address before applying any label, expiry or erasure policy.
    /// Even a withheld winner displaces every earlier image at this instant.
    pub fn deciding<'a>(
        edits: &'a [Self], table: &TableName, place: &[u8], id: &[u8], at: i64,
    ) -> Option<&'a Op> {
        edits.iter().rev().find(|edit| {
            &edit.table == table && edit.place == place && edit.series_id == id && edit.op.covers(at)
        }).map(|edit| &edit.op)
    }

    /// The address that the change feed names the edited series by, in the form of a row key.
    pub fn row_key(&self) -> Vec<u8> { rtdb_value::place::row_key(&self.place, &self.series_id) }

    /// What an erase leaves of an edit of `table` that no sample needs: it says that its commit edited a series of the table.
    pub fn erased(table: TableName) -> Self {
        Self {
            table, place: Vec::new(), series_id: ERASED_SERIES.to_vec(), op: Op::Point(0), key_payload: Vec::new(), label: Vec::new(),
        }
    }

    /// Whether an erase took the place and the series of this edit ([`Self::erased`]).
    pub fn names_no_series(&self) -> bool { self.series_id == ERASED_SERIES }

    /// Whether an erase took the key of this edit. A client may give an empty key, so one alone says it only where an erase
    /// `reached` the table at or after the commit of the edit.
    pub fn lost_key(&self, reached: bool) -> bool {
        instant_step::key_is_lost(self.names_no_series(), reached, self.key_payload.is_empty())
    }

    /// Takes the key from an edit whose sample an erase removed. A put becomes the removal that it began with. The series and
    /// the instant stay, because a sample that stands needs them.
    pub fn forget_key(&mut self) {
        if let Op::Put(sample) = &self.op { self.op = Op::Point(sample.at_micros); }
        self.key_payload.clear();
    }

    /// Takes an erased sample from an edit that still ends samples of its series, which stand from `first` to `last`. The edit
    /// keeps the extent and the `label` of those, because its own can be those of the erased one.
    pub fn forget_sample(&mut self, (first, last): (i64, i64), label: Vec<u8>) {
        self.op = match instant_step::kept_extent(first, last) {
            Kept::Instant(only) => Op::Point(only),
            Kept::Span(from, to) => Op::Span { from, to },
        };
        self.label = label;
        self.key_payload.clear();
    }

    /// Takes everything that says which sample the edit was about. The place, the id and the label can each name a person.
    pub fn forget_series(&mut self) { *self = Self::erased(self.table.clone()); }

    /// Takes from the edit what an erase leaves it no reason to keep. `ended` holds the label of each sample that stands and that
    /// the edit ended, by instant.
    pub fn forget(&mut self, seen: EditSeen, ended: &BTreeMap<i64, &[u8]>) {
        let samples = match edit_keeps(seen) {
            EditKeeps::All => return,
            EditKeeps::Series => ended.first_key_value().zip(ended.last_key_value()),
            EditKeeps::Commit => None,
        };
        match samples {
            Some(((&first, &label), (&last, _))) => self.forget_sample((first, last), label.to_vec()),
            None => self.forget_series(),
        }
    }

    pub fn valid(&self) -> bool {
        has_key(&self.place) && has_key(&self.series_id) && has_key(&self.label) && match &self.op {
            Op::Put(row) => self.admits_put(row),
            Op::Point(_) => true,
            Op::Span { from, to } => instant_step::span_stands(*from, *to),
        }
    }

    fn admits_put(&self, row: &Sample) -> bool {
        instant_step::put_stands(row.label == self.label, row.expires_after_micros, row.expires_micros)
            && admitted_row_units(&row.units)
            && row.units.iter().all(|unit| is_client_unit(unit))
    }

    pub fn at_commit(&self, time: i64) -> Option<Self> {
        if !self.valid() { return None; }
        let mut edit = self.clone();
        if let Op::Put(row) = &mut edit.op {
            if row.accepted_micros.replace(time).is_some() { return None; }
            row.expires_micros = instant_step::committed_expiry(row.expires_micros, row.expires_after_micros.take(), time)?;
        }
        Some(edit)
    }

    pub fn units(&self) -> Option<&BTreeSet<Vec<u8>>> {
        match &self.op {
            Op::Put(row) => Some(&row.units),
            Op::Point(_) | Op::Span { .. } => None,
        }
    }
}

fn has_key(bytes: &[u8]) -> bool { instant_step::key_fits(bytes.len(), MAX_KEY_BYTES) }

fn is_client_unit(unit: &[u8]) -> bool {
    use rtdb_value::key_id::{is_held_preparation, is_held_source, is_held_unit};
    instant_step::unit_stands(has_key(unit), is_held_unit(unit), is_held_preparation(unit), is_held_source(unit))
}

/// Disjoint inclusive ranges avoid needing a successor for i64::MAX.
#[derive(Debug)]
pub struct Reduction<R = Sample> {
    removed: BTreeMap<i64, i64>,
    pub append: BTreeMap<i64, R>,
}

impl<R> Default for Reduction<R> {
    fn default() -> Self { Self { removed: BTreeMap::new(), append: BTreeMap::new() } }
}

impl Reduction {
    pub(crate) fn displaces_other_label(&self, edit: &Edit) -> bool {
        edit.op.extent().is_some_and(|(first, last)| {
            self.append.range(first..=last).any(|(_, row)| row.label != edit.label)
        })
    }

    pub fn push(&mut self, op: &Op) { self.push_with(op, Sample::clone); }

    pub fn overlay<T>(&self, live: &mut BTreeMap<i64, T>, mut staged: impl FnMut(&Sample) -> T) {
        live.retain(|at, _| !self.masks(*at));
        live.extend(self.append.iter().map(|(at, row)| (*at, staged(row))));
    }
}

impl<'a> Reduction<&'a Sample> {
    pub(crate) fn push_borrowed(&mut self, op: &'a Op) { self.push_with(op, |row| row); }
}

impl<R> Reduction<R> {
    /// The last displaced interval that begins at `at` or before it.
    fn begun_by(&self, at: i64) -> Option<masks::Range> { self.removed.range(..=at).next_back().map(|(&first, &last)| (first, last)) }

    fn push_with<'a>(&mut self, op: &'a Op, keep: impl FnOnce(&'a Sample) -> R) {
        let Some(edit) = op.extent() else { return; };
        // Remove staged rows only in this operation's extent, before coalescing old masks.
        while let Some((&at, _)) = self.append.range(edit.0..=edit.1).next() {
            self.append.remove(&at);
        }
        if let Op::Put(row) = op { self.append.insert(edit.0, keep(row)); }
        let mut whole = edit;
        loop {
            let nearest = self.begun_by(whole.1);
            let (Some(greater), Some((first, _))) = (masks::taken_in(whole, nearest), nearest) else { break };
            self.removed.remove(&first);
            whole = greater;
        }
        self.removed.insert(whole.0, whole.1);
    }

    /// Inclusive committed intervals displaced before staged survivors are installed.
    pub fn displaced(&self) -> impl Iterator<Item = (i64, i64)> + '_ {
        self.removed.iter().map(|(&lo, &hi)| (lo, hi))
    }

    pub fn masks(&self, at: i64) -> bool { masks::masked(self.begun_by(at), at) }

    /// The first run of instants in `lo..=hi` whose committed samples stand.
    pub(crate) fn next_gap(&self, lo: i64, hi: i64) -> Option<(i64, i64)> {
        let mut from = lo;
        while let Start::Displaced(rest) = masks::judge(self.begun_by(from), from, from, hi, false) { from = rest?.0; }
        let next = self.removed.range((Bound::Excluded(from), Bound::Unbounded)).next().map(|(&first, &last)| (first, last));
        Some((from, masks::gap_end(next, from, hi)))
    }

    /// Skip a whole covered interval before touching committed payloads.
    /// Staged survivors are merged separately, including puts inside a coalesced interval.
    pub fn unmasked<'a, T>(&'a self, starts: &'a BTreeMap<i64, T>, mut lo: i64, mut hi: i64, reverse: bool)
        -> impl Iterator<Item = (i64, &'a T)> + 'a
    {
        let mut range = starts.range(lo..=hi);
        std::iter::from_fn(move || loop {
            let (&at, value) = if reverse { range.next_back() } else { range.next() }?;
            match masks::judge(self.begun_by(at), at, lo, hi, reverse) {
                Start::Shown => return Some((at, value)),
                Start::Displaced(rest) => (lo, hi) = rest?,
            }
            range = starts.range(lo..=hi);
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staged_order_masks_old_rows_but_not_later_puts() {
        let put = |at_micros, byte| Op::Put(Sample {
            at_micros, accepted_micros: None, expires_after_micros: None, expires_micros: None, value: vec![byte], label: vec![byte], units: [vec![byte]].into(),
        });
        let mut reduction = Reduction::default();
        for op in [put(1, 1), Op::Span { from: 1, to: Some(3) }, put(2, 2), put(2, 3),
            Op::Point(1), Op::Span { from: i64::MAX, to: None }, put(i64::MAX, 4)]
        {
            reduction.push(&op);
        }
        assert_eq!(reduction.displaced().collect::<Vec<_>>(), [(1, 2), (i64::MAX, i64::MAX)]);
        let mut live = BTreeMap::from([(1, 0), (2, 0), (3, 0), (i64::MAX, 0)]);
        reduction.overlay(&mut live, |row| row.value[0]);
        assert_eq!(live, [(2, 3), (3, 0), (i64::MAX, 4)].into());
        assert_eq!(reduction.append[&2].units, [vec![3]].into());
        assert_eq!(reduction.append[&2].label, vec![3]);
    }
}
