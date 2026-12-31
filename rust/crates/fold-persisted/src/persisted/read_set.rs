use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_catalog::CatalogTrie;
use crate::live::LiveTable;
use crate::snapshot::Snapshot;
use super::{StoredEvent, StoredOperation};
use crate::erasure::{hides_stored_event, masked_feed_event, masked_stored_event, unit_mask_columns};
use crate::snapshot::ReadBasis;
use super::visible::{self, HistoryEvent, VisibleHistory};
pub use super::visible::ReceiptVersion;
use rtdb_format::{batch::EventBatch, event::EventRef};
use rtdb_storage_encoding::time::{EventHeader, EventOp};
use rtdb_catalog::Admission;
use rtdb_storage_encoding::coord::TimedCut as Cut;
use rtdb_unit_store::cache::BufferPool;
use rtdb_fold_core::temporal::time_map::{self, TimeLookup, anchored_receipt_id, batch_iid, batch_pos, batches_table, receipts_table};
use {
    rtdb_storage_encoding::id::Iid,
    rtdb_value::{error::{Anomaly, BusyKind, Kind, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::{id::{EntityId, TableRef, TypedRange}, ordered::StructFields, value::Value},
    rtdb_budget::memory::{MemoryBudget, MemoryReservation},
};
use rtdb_fold_core::erasure::dependency::Dependencies;
use rtdb_keys::lineage::LineageKeys;
use rtdb_index::section::SectionKey;
use tokio_util::sync::CancellationToken;

mod aside;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod account;
mod believed;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod carried_step;
mod carriers;
mod cells;
mod charge;
mod feed;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) mod file_choice;
mod footprint;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod given_up;
mod histories;
mod keys;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod later;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod live_runs;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod nomination;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod numbered;
mod prefetch;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod prefetch_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_set_step;
mod reader;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reader_step;
mod scan;
mod seek;
mod shown;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod slot;
mod sources;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod waiting;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod walk;
#[cfg(test)]
mod tests;

pub use self::{carriers::{CarrierRead, Carriers, Told}, shown::{Shown, ShownRead}, sources::AccountedRows};
pub use self::feed::{FeedRanges, FeedReader, FeedWindow, PageRows, ReadsPut, feed_iid_bounds, feed_put_key};
pub use self::footprint::{FootprintIndex, ReadFootprint};
pub use self::histories::{
    entities_ever, label_index_versions, located_entities_ever, retained_table_history, stored_expiry,
};
pub use self::keys::{CountRange, ReadKey};
pub use self::prefetch::{prefetch, prefetch_from};
pub use self::scan::{
    EventSelection, SectionRows, count_rows_erased_after, file_row_groups, output_section_rows, rebuild_census,
    retained_histories, unmasked_row_keys, whole_rows_at_cut,
};
pub use self::seek::{
    IidWindow, KeySeek, OrderedWork, ProjectedEvent, RangeSeek, RowWindowAllowance, batch_label,
    seek_iid_window, seek_iids_projected_with_zone_map, seek_iids_projected_with_zone_map_prefetch,
    seek_projected_with_zone_map, seek_projected_with_zone_map_prefetch, seek_ranges, seek_row_window,
};
pub(crate) use self::scan::live_section_rows;
pub(super) use self::prefetch::batch_coordinate;
use self::{keys::ReceiptRead, seek::{SEEK_HISTORY_BATCH, SPENT_WINDOW_KEYS, files_at, row_window_exhausted, view_at}};
#[cfg(test)]
use self::footprint::{RowKey, TableTouch, bring_forward_range};
use self::{account::Account, aside::AsideCells, cells::*, charge::*, live_runs::Charged, nomination::NominationPage, numbered::numbered, read_set_step::Role, reader::*, sources::Sources, waiting::Named, walk::{RangeWalk, Shed, Turn}};

pub(super) trait TableIidLike {
    fn as_parts(&self) -> (&TableRef, Iid);
}
impl PartialEq for dyn TableIidLike + '_ {
    fn eq(&self, other: &Self) -> bool { self.as_parts() == other.as_parts() }
}
impl Eq for dyn TableIidLike + '_ {}
impl PartialOrd for dyn TableIidLike + '_ {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
}
impl Ord for dyn TableIidLike + '_ {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering { self.as_parts().cmp(&other.as_parts()) }
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct TableIidKey(pub(super) TableRef, pub(super) Iid);
impl TableIidLike for TableIidKey {
    fn as_parts(&self) -> (&TableRef, Iid) { (&self.0, self.1) }
}
impl<'a> std::borrow::Borrow<dyn TableIidLike + 'a> for TableIidKey {
    fn borrow(&self) -> &(dyn TableIidLike + 'a) { self }
}
pub(super) struct TableIidRef<'a>(pub(super) &'a TableRef, pub(super) Iid);
impl TableIidLike for TableIidRef<'_> {
    fn as_parts(&self) -> (&TableRef, Iid) { (self.0, self.1) }
}

pub(super) trait TableSinceLike {
    fn as_parts(&self) -> (&TableRef, Iid, u64);
}
impl PartialEq for dyn TableSinceLike + '_ {
    fn eq(&self, other: &Self) -> bool { self.as_parts() == other.as_parts() }
}
impl Eq for dyn TableSinceLike + '_ {}
impl PartialOrd for dyn TableSinceLike + '_ {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
}
impl Ord for dyn TableSinceLike + '_ {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering { self.as_parts().cmp(&other.as_parts()) }
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct TableSinceKey(pub(super) TableRef, pub(super) Iid, pub(super) u64);
impl TableSinceLike for TableSinceKey {
    fn as_parts(&self) -> (&TableRef, Iid, u64) { (&self.0, self.1, self.2) }
}
impl<'a> std::borrow::Borrow<dyn TableSinceLike + 'a> for TableSinceKey {
    fn borrow(&self) -> &(dyn TableSinceLike + 'a) { self }
}
pub(super) struct TableSinceRef<'a>(pub(super) &'a TableRef, pub(super) Iid, pub(super) u64);
impl TableSinceLike for TableSinceRef<'_> {
    fn as_parts(&self) -> (&TableRef, Iid, u64) { (self.0, self.1, self.2) }
}

pub(super) trait TableSpanLike {
    fn as_parts(&self) -> (&TableRef, &[u8], &[u8]);
}
impl PartialEq for dyn TableSpanLike + '_ {
    fn eq(&self, other: &Self) -> bool { self.as_parts() == other.as_parts() }
}
impl Eq for dyn TableSpanLike + '_ {}
impl PartialOrd for dyn TableSpanLike + '_ {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
}
impl Ord for dyn TableSpanLike + '_ {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering { self.as_parts().cmp(&other.as_parts()) }
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct TableSpanKey(pub(super) TableRef, pub(super) Vec<u8>, pub(super) Vec<u8>);
impl TableSpanLike for TableSpanKey {
    fn as_parts(&self) -> (&TableRef, &[u8], &[u8]) { (&self.0, self.1.as_slice(), self.2.as_slice()) }
}
impl<'a> std::borrow::Borrow<dyn TableSpanLike + 'a> for TableSpanKey {
    fn borrow(&self) -> &(dyn TableSpanLike + 'a) { self }
}
pub(super) struct TableSpanRef<'a>(pub(super) &'a TableRef, pub(super) &'a [u8], pub(super) &'a [u8]);
impl TableSpanLike for TableSpanRef<'_> {
    fn as_parts(&self) -> (&TableRef, &[u8], &[u8]) { (self.0, self.1, self.2) }
}

pub(super) trait TableCovLike {
    fn as_parts(&self) -> (&TableRef, &[u8; 32], u64);
}
impl PartialEq for dyn TableCovLike + '_ {
    fn eq(&self, other: &Self) -> bool { self.as_parts() == other.as_parts() }
}
impl Eq for dyn TableCovLike + '_ {}
impl PartialOrd for dyn TableCovLike + '_ {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
}
impl Ord for dyn TableCovLike + '_ {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering { self.as_parts().cmp(&other.as_parts()) }
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct TableCovKey(pub(super) TableRef, pub(super) [u8; 32], pub(super) u64);
impl TableCovLike for TableCovKey {
    fn as_parts(&self) -> (&TableRef, &[u8; 32], u64) { (&self.0, &self.1, self.2) }
}
impl<'a> std::borrow::Borrow<dyn TableCovLike + 'a> for TableCovKey {
    fn borrow(&self) -> &(dyn TableCovLike + 'a) { self }
}
pub(super) struct TableCovRef<'a>(pub(super) &'a TableRef, pub(super) &'a [u8; 32], pub(super) u64);
impl TableCovLike for TableCovRef<'_> {
    fn as_parts(&self) -> (&TableRef, &[u8; 32], u64) { (self.0, self.1, self.2) }
}

/// What a resolve reads, fetched at one cut and charged to the batch's admission until it is applied.
#[derive(Clone, Debug)]
pub struct ReadSet {
    cut: Cut,
    points: BTreeMap<TableIidKey, Vec<StoredEvent>>,
    believed: BTreeMap<TableIidKey, Standing>,
    /// The cells that the points and the believed versions lack.
    aside: AsideCells,
    since: BTreeMap<TableSinceKey, Vec<StoredEvent>>,
    carriers: BTreeMap<CarrierRead, Carriers>,
    shown: BTreeMap<ShownRead, Shown>,
    ranges: BTreeMap<TableSpanKey, Arc<RangeEntries>>,
    keys: BTreeMap<TableSpanKey, Vec<Vec<u8>>>,
    seeks: BTreeMap<TableSpanKey, Arc<RangeEntries>>,
    counts: BTreeMap<(TableRef, CountRange), u64>,
    /// The rows each count counted ([`Self::dependencies`]).
    counted: BTreeMap<(TableRef, CountRange), Counted>,
    receipts: BTreeMap<slot::Slot<rtdb_storage_encoding::id::Place>, ReceiptRead>,
    batch_times: BTreeMap<u64, Option<Timestamp>>,
    coverages: BTreeMap<TableCovKey, crate::persisted::section_read::SectionCoverage>,
    account: Account,
}

/// The versions of a row that stand over the valid time from `from` on, newest first.
#[derive(Clone, Debug)]
struct Standing {
    from: Timestamp,
    events: Vec<StoredEvent>,
}

/// The tables whose rows no erase names, by which [`ReadSet::dependencies`] tells the role of each table.
struct KnownTables {
    receipts: TableRef,
    definitions: TableRef,
    batches: TableRef,
    groups: TableRef,
    folds: BTreeSet<TableRef>,
}

impl KnownTables {
    fn new() -> Self {
        let groups = crate::history::group_counts_table();
        let folds = rtdb_bounds::bound::ledger_tables().iter().map(|def| def.table.table_ref()).chain([groups.clone()]).collect();
        Self { receipts: receipts_table(), definitions: crate::typed_definition::definitions(), batches: batches_table(), groups, folds }
    }

    fn role(&self, table: &TableRef) -> Role {
        read_set_step::role_of(*table == self.receipts, self.folds.contains(table), *table == self.definitions, *table == self.batches)
    }

    fn names(&self, table: &TableRef) -> bool { read_set_step::names_rows(self.role(table)) }

    /// Adds what `events`, versions of one row of `table`, make a decision depend on.
    fn depend_on_history(&self, read: &mut Dependencies, table: &TableRef, events: &[StoredEvent]) {
        let role = self.role(table);
        if let Some(event) = events.first().filter(|_| read_set_step::names_a_row(role, events.len())) { read.row(table, event.iid); }
        for event in events {
            let cells = if let StoredOperation::Put(cells) = &event.operation { Some(cells) } else { None };
            if let Some(cells) = cells {
                depend_on_units(read, table, cells);
            }
            if read_set_step::counts_rows(role) { self.depend_on_counted(read, table, cells); }
        }
    }

    /// Adds the table whose rows a fold row of `table` counts, or every table where the row does not name one.
    fn depend_on_counted(&self, read: &mut Dependencies, table: &TableRef, cells: Option<&StructFields<Value>>) {
        match cells.and_then(|cells| folded_table(&self.groups, table, cells)) {
            Some(source) => read.aggregate(&source),
            None => read.any(),
        }
    }
}

impl From<Cut> for ReadSet {
    fn from(cut: Cut) -> Self { Self::new(cut) }
}

impl ReadSet {
    fn new(cut: Cut) -> Self {
        Self { cut, points: BTreeMap::new(), believed: BTreeMap::new(), aside: AsideCells::default(), since: BTreeMap::new(), carriers: BTreeMap::new(), shown: BTreeMap::new(), ranges: BTreeMap::new(), keys: BTreeMap::new(), seeks: BTreeMap::new(), counts: BTreeMap::new(), counted: BTreeMap::new(), receipts: BTreeMap::new(),
            batch_times: BTreeMap::new(), coverages: BTreeMap::new(), account: Account::EMPTY }
    }

    pub fn empty(cut: Cut) -> Self { Self::new(cut) }

    pub fn cut(&self) -> Cut { self.cut }

    /// Whether every round read far enough back for this request.
    pub fn covers_valid_from(&self, requested: Timestamp) -> bool { self.account.covers(requested) }

    /// The bytes this read set charged to its admission.
    pub fn bytes(&self) -> usize { self.account.bytes }

    /// What a decision over this set depends on, its guards, bounds, branch and refusal causes included, as the entries of
    /// its receipt's attachment (`spec/erasure.allium` ReceiptsRedactWhatErasureCovers, [`rtdb_fold_core::erasure::dependency`]):
    ///
    /// - every unit attached to a row version it read or counted, and the row itself, so that an erase naming the row
    ///   without a unit is covered too. A row it looked for and did not find counts: the decision may write it;
    /// - the aggregate of a table, where it read a fold whose contributing rows it cannot list: a bound's ledger rows, a
    ///   constraint group's shared count or a count of occupied places.
    ///
    /// It over-approximates: every read version counts, not only the one a predicate selected. Receipts are not rows of the
    /// read, and no erase names a table definition. A [`ReadKey::Carriers`] tells its units and no others, so the decision does
    /// not depend on the rest, and the rows that a [`ReadKey::Keys`] leads to are reads of their own.
    pub fn dependencies(&self) -> BTreeSet<Vec<u8>> {
        let mut read = Dependencies::default();
        let known = KnownTables::new();
        self.depend_on_asked(&mut read, &known);
        self.depend_on_histories(&mut read, &known);
        self.depend_on_counts(&mut read);
        read.entries()
    }

    /// Adds the rows that were asked for by name, found or not, and the units of those whose answer holds no version.
    fn depend_on_asked(&self, read: &mut Dependencies, known: &KnownTables) {
        for TableIidKey(table, iid) in self.points.keys().chain(self.believed.keys()).filter(|TableIidKey(table, _)| known.names(table)) { read.row(table, *iid); }
        for TableSinceKey(table, iid, _) in self.since.keys().filter(|TableSinceKey(table, ..)| known.names(table)) { read.row(table, *iid); }
        for (carried, found) in &self.carriers {
            read.row(&carried.table, carried.iid);
            read.units(found.versions.values().flatten().chain(&found.later).cloned());
        }
        for (asked, found) in self.shown.iter().filter(|(asked, _)| known.names(&asked.table)) {
            read.row(&asked.table, asked.iid);
            read.units(found.units.iter().cloned());
        }
    }

    fn depend_on_histories(&self, read: &mut Dependencies, known: &KnownTables) {
        let receipts = receipts_table();
        let believed = self.believed.iter().map(|(row, held)| (row, &held.events));
        let histories = self.points.iter().chain(believed).map(|(TableIidKey(table, _), events)| (table, events.as_slice()))
            .chain(self.since.iter().map(|(TableSinceKey(table, ..), events)| (table, events.as_slice())))
            .chain(self.ranges.iter().chain(&self.seeks)
                .flat_map(|(TableSpanKey(table, _, _), rows)| rows.iter().map(move |(_, events)| (table, events.as_slice()))));
        for (table, events) in histories.filter(|(table, _)| **table != receipts) { known.depend_on_history(read, table, events); }
    }

    fn depend_on_counts(&self, read: &mut Dependencies) {
        for counted in self.counted.values() { read.extend(counted.dependencies().clone()); }
    }

    pub fn contains(&self, key: &ReadKey) -> bool {
        match key {
            ReadKey::Point { .. } | ReadKey::Believed { .. } | ReadKey::Since { .. } | ReadKey::Carriers(_) | ReadKey::Shown(_) => self.contains_row(key),
            ReadKey::Range { .. } | ReadKey::Keys { .. } | ReadKey::Seek { .. } => self.contains_span(key),
            ReadKey::Count { .. } | ReadKey::Receipt { .. } | ReadKey::BatchTime { .. } | ReadKey::Coverage { .. } => self.contains_fact(key),
        }
    }

    /// Whether this set answers `key`, a read of one row.
    fn contains_row(&self, key: &ReadKey) -> bool {
        match key {
            ReadKey::Point { table, iid } => self.points.contains_key(&TableIidRef(table, *iid) as &dyn TableIidLike),
            ReadKey::Believed { table, iid, from } => {
                self.held_from(table, *iid, *from).is_some()
                    || self.points.contains_key(&TableIidRef(table, *iid) as &dyn TableIidLike)
            }
            ReadKey::Since { table, iid, since } =>
                self.since.contains_key(&TableSinceRef(table, *iid, *since) as &dyn TableSinceLike)
                    || self.points.contains_key(&TableIidRef(table, *iid) as &dyn TableIidLike),
            ReadKey::Carriers(read) => self.carriers.contains_key(read),
            ReadKey::Shown(read) => self.shown.contains_key(read),
            ReadKey::Range { .. } | ReadKey::Keys { .. } | ReadKey::Seek { .. }
            | ReadKey::Count { .. } | ReadKey::Receipt { .. } | ReadKey::BatchTime { .. } | ReadKey::Coverage { .. } => false,
        }
    }

    /// Whether this set answers `key`, a read of a range of keys.
    fn contains_span(&self, key: &ReadKey) -> bool {
        match key {
            ReadKey::Range { table, lo, hi } => self.ranges.contains_key(&TableSpanRef(table, lo, hi) as &dyn TableSpanLike),
            ReadKey::Keys { table, lo, hi } => self.keys.contains_key(&TableSpanRef(table, lo, hi) as &dyn TableSpanLike),
            ReadKey::Seek { table, lo, hi } => self.seeks.contains_key(&TableSpanRef(table, lo, hi) as &dyn TableSpanLike),
            ReadKey::Point { .. } | ReadKey::Believed { .. } | ReadKey::Since { .. } | ReadKey::Carriers(_) | ReadKey::Shown(_)
            | ReadKey::Count { .. } | ReadKey::Receipt { .. } | ReadKey::BatchTime { .. } | ReadKey::Coverage { .. } => false,
        }
    }

    /// Whether this set answers `key`, which reads no row and no range.
    fn contains_fact(&self, key: &ReadKey) -> bool {
        match key {
            ReadKey::Count { table, range } => self.counts.contains_key(&(table.clone(), range.clone())),
            ReadKey::Receipt { anchor, namespace, key } => slot::probe(&self.receipts, *anchor, *namespace, key).is_ok(),
            ReadKey::BatchTime { pos } => self.batch_times.contains_key(pos),
            ReadKey::Coverage { table, identity, generation } => self.coverages.contains_key(&TableCovRef(table, identity, *generation) as &dyn TableCovLike),
            ReadKey::Point { .. } | ReadKey::Believed { .. } | ReadKey::Since { .. } | ReadKey::Carriers(_) | ReadKey::Shown(_)
            | ReadKey::Range { .. } | ReadKey::Keys { .. } | ReadKey::Seek { .. } => false,
        }
    }

    /// The believed versions held of `row`, if they reach back to `from`.
    fn held_from(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Option<&Standing> {
        self.believed.get(&TableIidRef(table, iid) as &dyn TableIidLike)
            .filter(|held| read_set_step::reaches_back(Some(held.from.0), from.0))
    }

    /// Adds a later round's reads, fetched at the same cut.
    pub fn merge(&mut self, other: ReadSet) -> Result<()> {
        if other.cut != self.cut {
            return Err(Anomaly::from_code(crate::errors::READ_SET_CUT, "A read round was fetched at a different cut"));
        }
        self.points.extend(other.points);
        self.aside.extend(other.aside);
        for (row, read) in other.believed { self.hold_standing(row, read); }
        self.since.extend(other.since);
        self.carriers.extend(other.carriers);
        self.shown.extend(other.shown);
        self.ranges.extend(other.ranges);
        self.keys.extend(other.keys);
        self.seeks.extend(other.seeks);
        self.counts.extend(other.counts);
        self.counted.extend(other.counted);
        self.receipts.extend(other.receipts);
        self.batch_times.extend(other.batch_times);
        self.coverages.extend(other.coverages);
        self.account.absorb(other.account);
        Ok(())
    }

    /// Keeps `read` unless what is held of the row reaches further back.
    fn hold_standing(&mut self, row: TableIidKey, read: Standing) {
        if read_set_step::replaces(self.believed.get(&row).map(|held| held.from.0), read.from.0) { self.believed.insert(row, read); }
    }

    /// What the signed sections say of the index of projection `identity` of `table` under `generation`.
    pub fn coverage(&self, table: &TableRef, identity: &[u8; 32], generation: u64) -> Result<crate::persisted::section_read::SectionCoverage> {
        self.coverages.get(&TableCovRef(table, identity, generation) as &dyn TableCovLike).cloned().ok_or_else(miss)
    }

    /// `None` when `key` is not a prefetched `Count`.
    pub fn count(&self, key: &ReadKey) -> Option<u64> {
        let ReadKey::Count { table, range } = key else { return None; };
        self.counts.get(&(table.clone(), range.clone())).copied()
    }

    /// Only a fetched slot can report absence. An unfetched slot
    /// returns its exact prefetch key, reusing the lookup allocation.
    pub fn receipt(
        &self, anchor: rtdb_storage_encoding::id::Place, namespace: Option<&[u8; 32]>, key: &[u8],
    ) -> std::result::Result<Option<ReceiptVersion<&StructFields<Value>>>, ReadKey> {
        let row = slot::probe(&self.receipts, anchor, namespace.copied(), key)
            .map_err(|(anchor, namespace, key)| ReadKey::Receipt { anchor, namespace, key })?;
        Ok(row.visible())
    }

    pub fn batch_time(&self, pos: u64) -> Result<Option<Timestamp>> {
        self.batch_times.get(&pos).copied().ok_or_else(miss)
    }

    /// Zero-allocation lookup for [`Self::point`]: `None` when the row is not in this read set.
    pub fn try_point(&self, table: &TableRef, iid: Iid) -> Option<Result<&[StoredEvent]>> {
        self.points.get(&TableIidRef(table, iid) as &dyn TableIidLike)
            .map(|events| self.aside.whole(table, events.as_slice()))
    }

    /// Every event of the entity `iid` in `table`, newest first. A row with a cell that no reader decodes is refused, as
    /// [`Self::believed`] refuses it.
    pub fn point(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> { self.aside.whole(table, self.retained(table, iid)?) }

    /// As [`Self::point`], for an erase, with a cell that no reader decodes left out of its put ([`Self::aside_of`]).
    pub fn retained(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> {
        self.points.get(&TableIidRef(table, iid) as &dyn TableIidLike).map(Vec::as_slice).ok_or_else(miss)
    }

    /// The columns that one of `events`, versions of rows of `table` that this set gave, lacks because no reader decodes them.
    pub fn aside_of(&self, table: &TableRef, events: &[StoredEvent]) -> BTreeSet<String> { self.aside.of_all(table, events) }

    /// Zero-allocation lookup for [`Self::believed`]: `None` when the row is not held back to `from`.
    pub fn try_believed(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Option<Result<&[StoredEvent]>> {
        let events = if let Some(held) = self.held_from(table, iid, from) {
            held.events.as_slice()
        } else {
            visible::believed(self.points.get(&TableIidRef(table, iid) as &dyn TableIidLike)?, from)
        };
        Some(self.aside.whole(table, events))
    }

    /// The versions of the entity `iid` in `table` that stand at the cut from `from` on, newest first ([`ReadKey::Believed`]).
    /// A set that holds more of the row answers from it. Then older versions may follow, which show nothing from `from` on.
    /// A row with a cell that no reader decodes is refused here and stops no other row. Only an erase may go on without it
    /// ([`Self::standing`]).
    pub fn believed(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Result<&[StoredEvent]> {
        self.aside.whole(table, self.standing(table, iid, from)?)
    }

    /// Zero-allocation lookup for [`Self::standing`]: `None` when the row is not held back to `from`.
    pub fn try_standing(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Option<&[StoredEvent]> {
        if let Some(held) = self.held_from(table, iid, from) { return Some(&held.events); }
        self.points.get(&TableIidRef(table, iid) as &dyn TableIidLike).map(|history| visible::believed(history, from))
    }

    /// As [`Self::believed`], with a cell that no reader decodes left out of its put. An erase takes the row whatever it
    /// holds, so it reads the row this way.
    pub fn standing(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Result<&[StoredEvent]> {
        self.try_standing(table, iid, from).ok_or_else(miss)
    }

    /// Zero-allocation lookup for [`Self::since`]: `None` when neither the `Since` slice nor the full history is prefetched.
    pub fn try_since(&self, table: &TableRef, iid: Iid, since: u64) -> Option<Result<&[StoredEvent]>> {
        if let Some(held) = self.since.get(&TableSinceRef(table, iid, since) as &dyn TableSinceLike) {
            return Some(Ok(held.as_slice()));
        }
        self.points.get(&TableIidRef(table, iid) as &dyn TableIidLike)
            .map(|history| self.aside.whole(table, visible::changed_since(history, since)))
    }

    /// The versions of the entity `iid` in `table` written after the position `since`, and those that stood there, newest first
    /// and as they are stored ([`ReadKey::Since`]). A set that holds the whole history answers from it.
    pub fn since(&self, table: &TableRef, iid: Iid, since: u64) -> Result<&[StoredEvent]> {
        self.try_since(table, iid, since).unwrap_or_else(|| Err(miss()))
    }

    /// The answer to `read`.
    pub fn carriers(&self, read: &CarrierRead) -> Result<&Carriers> { self.carriers.get(read).ok_or_else(miss) }

    /// The answer to `read`.
    pub fn shown(&self, read: &ShownRead) -> Result<&Shown> { self.shown.get(read).ok_or_else(miss) }

    /// Zero-allocation lookup for [`Self::keys`].
    pub fn try_keys(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Option<&[Vec<u8>]> {
        self.keys.get(&TableSpanRef(table, lo, hi) as &dyn TableSpanLike).map(Vec::as_slice)
    }

    /// The keys of [`ReadKey::Keys`] of `[lo, hi)` of `table`, ascending.
    pub fn keys(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[Vec<u8>]> {
        self.try_keys(table, lo, hi).ok_or_else(miss)
    }

    /// Leaves out the puts below the first version that each table shows, for a serving read. A resolve and an erasure judge them themselves.
    pub fn leave_dropped(&mut self, shown_from: impl Fn(&TableRef) -> u64) {
        let believed = self.believed.iter_mut().map(|(row, held)| (row, &mut held.events));
        let points = self.points.iter_mut().chain(believed).map(|(TableIidKey(table, _), events)| (table, events));
        let ranges = self.ranges.iter_mut()
            .flat_map(|(TableSpanKey(table, ..), keys)| Arc::make_mut(keys).iter_mut().map(move |(_, events)| (table, events)));
        for (table, events) in points.chain(ranges) {
            let shown_from = shown_from(table);
            events.retain(|event| !crate::census::hidden_by_drop(event.header(), shown_from));
        }
    }

    /// Projects the point histories of a serving read using its authority at the admitted cut.
    pub fn project_point_redactions<'scope>(&mut self, access: impl Fn(&TableRef) -> rtdb_domain::scope::RowAccess) {
        let believed = self.believed.iter_mut().map(|(row, held)| (row, &mut held.events));
        for (TableIidKey(table, _), events) in self.points.iter_mut().chain(believed) {
            let access = access(table);
            for event in events {
                crate::erasure::project_read_event(event, access);
            }
        }
    }

    /// Zero-allocation lookup for [`Self::range`].
    pub fn try_range(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Option<&[(Vec<u8>, Vec<StoredEvent>)]> {
        self.ranges.get(&TableSpanRef(table, lo, hi) as &dyn TableSpanLike).map(|entries| entries.as_slice())
    }

    /// Every key in `[lo, hi)` of `table` with its events newest first, ascending by key; an empty `hi` is unbounded.
    pub fn range(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[(Vec<u8>, Vec<StoredEvent>)]> {
        self.try_range(table, lo, hi).ok_or_else(miss)
    }

    /// Zero-allocation lookup for [`Self::seek`].
    pub fn try_seek(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Option<&[(Vec<u8>, Vec<StoredEvent>)]> {
        self.seeks.get(&TableSpanRef(table, lo, hi) as &dyn TableSpanLike).map(|entries| entries.as_slice())
    }

    /// The [`ReadKey::Seek`] of `[lo, hi)` of `table`: every key with a put there that no erase hides, with the events that a
    /// read at the cut sees newest first, ascending by key.
    pub fn seek(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[(Vec<u8>, Vec<StoredEvent>)]> {
        self.try_seek(table, lo, hi).ok_or_else(miss)
    }
}

/// [`numbered()`] for an entry that the read changes.
fn numbered_mut<T>(entries: &mut [T], at: usize) -> Result<&mut T> { entries.get_mut(at).ok_or_else(miss) }

/// The history held for `iid`, one of the sorted `iids`.
fn history_of<'h, T>(iids: &[Iid], histories: &'h mut [T], iid: &Iid) -> Result<&'h mut T> {
    let at = read_set_step::history_at(iids.binary_search(iid).ok(), histories.len()).ok_or_else(miss)?;
    histories.get_mut(at).ok_or_else(miss)
}

fn miss() -> Anomaly { Anomaly::from_code(crate::errors::READ_SET_MISS, "The resolve read a key its read set does not hold") }

