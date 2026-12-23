use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_catalog::CatalogTrie;
use crate::live::LiveTable;
use crate::snapshot::Snapshot;
use super::{StoredEvent, StoredOperation};
use crate::erasure::{hides_stored_event, masked_stored_event, unit_mask_columns};
use crate::snapshot::ReadBasis;
use super::visible::{self, HistoryEvent};
pub use super::visible::ReceiptVersion;
use rtdb_format::{batch::EventBatch, event::EventRef};
use rtdb_value::time::{EventHeader, EventOp};
use rtdb_catalog::Admission;
use rtdb_row_deadlines::{RowDeadlineIndex, decode_folded_row_deadline, row_deadlines_table, ROW_DEADLINE_VALUE_COLUMN};
use rtdb_history::row_deadline::{RowAddress, armings::{Armings, FoldedRowDeadline, SlotWrite, WrittenArmings, live_folded_slots}};
use {rtdb_log::deadline::RowDeadlineRoots, rtdb_history::row_deadline::Armed};
use rtdb_value::coord::TimedCut as Cut;
use rtdb_unit_store::cache::BufferPool;
use rtdb_fold_core::temporal::time_map::{self, TimeLookup, anchored_receipt_id, batch_iid, batch_pos, batches_table, receipts_table};
use {
    rtdb_value::{labels::LabelScope, error::{Anomaly, BusyKind, Kind, Result}, id::{EntityId, Iid, TableRef, TypedRange}, ordered::StructFields, timestamp::Timestamp, value::Value},
    rtdb_budget::memory::{MemoryBudget, MemoryReservation},
};
use rtdb_fold_core::erasure::dependency::Dependencies;
use rtdb_history::fork_filter::ForkFilter;
use rtdb_index::section::SectionKey;
use rtdb_index::total::clearance::{ClearanceSection, GroupSupport};
use rtdb_typed::{erase::binding::{BindingPoint, BoundUnit}, submit::reaction::DeclaredReactionKeys};
use rtdb_value::cell::Cell;
use tokio_util::sync::CancellationToken;

mod account;
mod cells;
mod charge;
mod deadlines;
mod feed;
mod footprint;
mod histories;
mod keys;
mod prefetch;
mod reader;
mod scan;
mod selection;
mod seek;
mod slot;
mod sources;
mod walk;
#[cfg(test)]
mod tests;

pub use self::{deadlines::*, feed::*, footprint::*, histories::*, keys::*, prefetch::*, scan::*, seek::*, selection::SelectedPlaces, sources::AccountedRows};
use self::{account::Account, cells::*, charge::*, reader::*, selection::{Filtered, Selector}, sources::Sources, walk::*};

/// What a resolve reads, fetched at one cut and charged to the batch's admission until it is applied.
#[derive(Clone, Debug)]
pub struct ReadSet {
    cut: Cut,
    points: BTreeMap<(TableRef, Iid), Vec<StoredEvent>>,
    ranges: BTreeMap<(TableRef, Vec<u8>, Vec<u8>), Vec<(Vec<u8>, Vec<StoredEvent>)>>,
    seeks: BTreeMap<(TableRef, Vec<u8>, Vec<u8>), Vec<(Vec<u8>, Vec<StoredEvent>)>>,
    counts: BTreeMap<(TableRef, CountRange), u64>,
    /// The rows each count counted ([`Self::dependencies`]).
    counted: BTreeMap<(TableRef, CountRange), Counted>,
    clearance: BTreeMap<(TableRef, CountRange), GroupSupport>,
    clearance_seeds: BTreeMap<(TableRef, CountRange), ClearanceSection>,
    receipts: BTreeMap<slot::Slot<rtdb_value::id::Place>, ReceiptRead>,
    batch_times: BTreeMap<u64, Option<Timestamp>>,
    coverages: BTreeMap<(TableRef, [u8; 32], u64), crate::index::SectionCoverage>,
    /// The anchor table rows read (SHARD-v2 §5.1 K2), each as the owner of its cell held it; `None` where it holds none.
    anchors: BTreeMap<rtdb_value::unit_digest::UnitAnchorKey, Option<crate::history::UnitAnchor>>,
    /// Whether each owner read holds the marker of a unit at a cell's place (SHARD-v2 §5.1 K3).
    markers: BTreeMap<([u8; 32], rtdb_value::cell::Cell), bool>,
    binding_premises: BTreeMap<(BindingPoint, Cell), Option<BoundUnit>>,
    settled_deadlines: BTreeMap<uuid::Uuid, Option<Armed>>,
    reaction_layouts: BTreeMap<uuid::Uuid, (rtdb_value::hash::Digest, rtdb_typed::changes::lanes::Layout)>,
    reaction_keys: Option<DeclaredReactionKeys>,
    account: Account,
}

impl From<Cut> for ReadSet {
    fn from(cut: Cut) -> Self { Self::new(cut) }
}

impl ReadSet {
    fn new(cut: Cut) -> Self {
        Self { cut, points: BTreeMap::new(), ranges: BTreeMap::new(), seeks: BTreeMap::new(), counts: BTreeMap::new(), counted: BTreeMap::new(), receipts: BTreeMap::new(),
            batch_times: BTreeMap::new(), coverages: BTreeMap::new(), anchors: BTreeMap::new(),
            markers: BTreeMap::new(), binding_premises: BTreeMap::new(), settled_deadlines: BTreeMap::new(), reaction_keys: None, reaction_layouts: BTreeMap::new(), account: Account::EMPTY,
            clearance: BTreeMap::new(), clearance_seeds: BTreeMap::new() }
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
    ///   constraint group's shared count, a total clearance or a count of occupied places.
    ///
    /// It over-approximates: every read version counts, not only the one a predicate selected. Receipts are not rows of the
    /// read, and no erase names a table definition.
    pub fn dependencies(&self) -> BTreeSet<Vec<u8>> {
        let mut read = Dependencies::default();
        let (receipts, definitions) = (receipts_table(), crate::typed_definition::definitions());
        let groups = crate::history::group_counts_table();
        let folds: BTreeSet<TableRef> = rtdb_typed::bound::ledger_tables().iter().map(|def| def.table.table_ref())
            .chain([groups.clone()]).collect();
        let batches = batches_table();
        let named = |table: &TableRef| *table != receipts && *table != definitions && *table != batches && !folds.contains(table);
        for (table, iid) in self.points.keys().filter(|(table, _)| named(table)) { read.row(table, *iid); }
        let histories = self.points.iter().map(|((table, _), events)| (table, events.as_slice()))
            .chain(self.ranges.iter().chain(&self.seeks)
                .flat_map(|((table, _, _), rows)| rows.iter().map(move |(_, events)| (table, events.as_slice()))));
        for (table, events) in histories.filter(|(table, _)| **table != receipts) {
            if let Some(event) = events.first().filter(|_| named(table)) { read.row(table, event.iid); }
            for event in events {
                let cells = if let StoredOperation::Put(cells) = &event.operation { Some(cells) } else { None };
                if let Some(cells) = cells {
                    read.units(rtdb_typed::erase::unit_columns(table).iter().filter_map(|column| cells.get(*column)).flat_map(attached_units));
                }
                if folds.contains(table) {
                    match cells.and_then(|cells| folded_table(&groups, table, cells)) {
                        Some(source) => read.aggregate(&source),
                        None => read.any(),
                    }
                }
            }
        }
        for counted in self.counted.values() { read.extend(counted.dependencies().clone()); }
        for (table, range) in self.counts.keys() {
            if matches!(range, CountRange::CensusPage { .. } | CountRange::NewlyOccupiedPlaces { .. }) { read.aggregate(table); }
        }
        for (table, _) in self.clearance.keys().chain(self.clearance_seeds.keys()) { read.aggregate(table); }
        read.entries()
    }

    pub fn contains(&self, key: &ReadKey) -> bool {
        match key {
            ReadKey::Point { table, iid } => self.points.contains_key(&(table.clone(), *iid)),
            ReadKey::Range { table, lo, hi } => self.ranges.contains_key(&(table.clone(), lo.clone(), hi.clone())),
            ReadKey::Seek { table, lo, hi } => self.seeks.contains_key(&(table.clone(), lo.clone(), hi.clone())),
            ReadKey::Count { table, range } => {
                let key = (table.clone(), range.clone());
                match range {
                    CountRange::TotalClearance { .. } => self.clearance.contains_key(&key),
                    CountRange::TotalClearanceSeed { .. } => self.clearance_seeds.contains_key(&key),
                    _ => self.counts.contains_key(&key),
                }
            }
            ReadKey::Receipt { anchor, namespace, key } => slot::probe(&self.receipts, *anchor, *namespace, key).is_ok(),
            ReadKey::BatchTime { pos } => self.batch_times.contains_key(pos),
            ReadKey::Coverage { table, identity, generation } => self.coverages.contains_key(&(table.clone(), *identity, *generation)),
            ReadKey::Anchor { unit } => self.anchors.contains_key(unit),
            ReadKey::Marker { unit, cell } => self.markers.contains_key(&(*unit, *cell)),
            ReadKey::BindingPremise { point, carrier } => self.binding_premises.contains_key(&(*point, *carrier)),
        }
    }

    /// The anchor table row of `unit` as its owner held it at this set's cut (SHARD-v2 §5.1 K2): `None` where it holds none.
    pub fn anchor(&self, unit: &rtdb_value::unit_digest::UnitAnchorKey) -> Result<Option<&crate::history::UnitAnchor>> {
        self.anchors.get(unit).map(Option::as_ref).ok_or_else(miss)
    }

    /// Whether the owner of `cell` holds the marker of `unit` at `cell`'s place (SHARD-v2 §5.1 K3).
    pub fn marked(&self, unit: &[u8; 32], cell: rtdb_value::cell::Cell) -> Result<bool> {
        self.markers.get(&(*unit, cell)).copied().ok_or_else(miss)
    }

    pub fn binding_premise(&self, point: BindingPoint, carrier: Cell) -> Result<Option<BoundUnit>> {
        self.binding_premises.get(&(point, carrier)).copied().ok_or_else(miss)
    }

    /// Adds a later round's reads, fetched at the same cut.
    pub fn merge(&mut self, other: ReadSet) -> Result<()> {
        if other.cut != self.cut {
            return Err(Anomaly::from_code(crate::errors::READ_SET_CUT, "A read round was fetched at a different cut"));
        }
        self.points.extend(other.points);
        self.ranges.extend(other.ranges);
        self.seeks.extend(other.seeks);
        self.counts.extend(other.counts);
        self.counted.extend(other.counted);
        self.clearance.extend(other.clearance);
        self.clearance_seeds.extend(other.clearance_seeds);
        self.receipts.extend(other.receipts);
        self.batch_times.extend(other.batch_times);
        self.coverages.extend(other.coverages);
        self.anchors.extend(other.anchors);
        self.markers.extend(other.markers);
        self.binding_premises.extend(other.binding_premises);
        self.account.absorb(other.account);
        Ok(())
    }

    /// What the signed sections say of the index of projection `identity` of `table` under `generation`.
    pub fn coverage(&self, table: &TableRef, identity: &[u8; 32], generation: u64) -> Result<crate::index::SectionCoverage> {
        self.coverages.get(&(table.clone(), *identity, generation)).cloned().ok_or_else(miss)
    }

    /// `None` when `key` is not a prefetched `Count`.
    pub fn count(&self, key: &ReadKey) -> Option<u64> {
        let ReadKey::Count { table, range } = key else { return None; };
        self.counts.get(&(table.clone(), range.clone())).copied()
    }

    pub fn clearance(&self, table: &TableRef, range: &CountRange) -> Result<GroupSupport> {
        self.clearance.get(&(table.clone(), range.clone())).copied().ok_or_else(miss)
    }

    pub fn clearance_seed(&self, key: &SectionKey) -> Result<ClearanceSection> {
        let range = CountRange::TotalClearanceSeed { identity: key.identity, generation: key.generation };
        self.clearance_seeds.get(&(key.table.clone(), range)).cloned().ok_or_else(miss)
    }

    /// Only a fetched slot can report absence. An unfetched slot
    /// returns its exact prefetch key, reusing the lookup allocation.
    pub fn receipt(
        &self, anchor: rtdb_value::id::Place, namespace: Option<&[u8; 32]>, key: &[u8],
    ) -> std::result::Result<Option<ReceiptVersion<&StructFields<Value>>>, ReadKey> {
        let row = slot::probe(&self.receipts, anchor, namespace.copied(), key)
            .map_err(|(anchor, namespace, key)| ReadKey::Receipt { anchor, namespace, key })?;
        Ok(row.visible())
    }

    pub fn batch_time(&self, pos: u64) -> Result<Option<Timestamp>> {
        self.batch_times.get(&pos).copied().ok_or_else(miss)
    }

    /// Every event of the entity `iid` in `table`, newest first.

    pub fn point(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> {
        self.points.get(&(table.clone(), iid)).map(Vec::as_slice).ok_or_else(miss)
    }

    /// Leaves out the puts below the first version that each table shows, for a serving read. A resolve and an erasure judge them themselves.
    pub fn leave_dropped(&mut self, shown_from: impl Fn(&TableRef) -> u64) {
        let points = self.points.iter_mut().map(|((table, _), events)| (table, events));
        let ranges = self.ranges.iter_mut()
            .flat_map(|((table, ..), keys)| keys.iter_mut().map(move |(_, events)| (table, events)));
        for (table, events) in points.chain(ranges) {
            let shown_from = shown_from(table);
            events.retain(|event| !crate::census::hidden_by_drop(event.header(), shown_from));
        }
    }

    /// Projects the point histories of a serving read using its authority at the admitted cut.
    pub fn project_point_redactions<'scope>(&mut self, access: impl Fn(&TableRef) -> rtdb_value::labels::RowAccess<'scope>) {
        for ((table, _), events) in &mut self.points {
            let access = access(table);
            for event in events {
                crate::erasure::project_read_event(event, access);
            }
        }
    }

    /// Every key in `[lo, hi)` of `table` with its events newest first, ascending by key; an empty `hi` is unbounded.
    pub fn range(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[(Vec<u8>, Vec<StoredEvent>)]> {
        self.ranges.get(&(table.clone(), lo.to_vec(), hi.to_vec())).map(Vec::as_slice).ok_or_else(miss)
    }

    /// The [`ReadKey::Seek`] of `[lo, hi)` of `table`: every key with a visible put there, with its visible events newest
    /// first, ascending by key.
    pub fn seek(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[(Vec<u8>, Vec<StoredEvent>)]> {
        self.seeks.get(&(table.clone(), lo.to_vec(), hi.to_vec())).map(Vec::as_slice).ok_or_else(miss)
    }
}

/// The entry a read gave the number `at`. Without it the read could lack a row, so the read stops.
fn numbered<T>(entries: &[T], at: usize) -> Result<&T> { entries.get(at).ok_or_else(miss) }

fn numbered_mut<T>(entries: &mut [T], at: usize) -> Result<&mut T> { entries.get_mut(at).ok_or_else(miss) }

/// The history held for `iid`, one of the sorted `iids`.
fn history_of<'h, T>(iids: &[Iid], histories: &'h mut [T], iid: &Iid) -> Result<&'h mut T> {
    iids.binary_search(iid).ok().and_then(|at| histories.get_mut(at)).ok_or_else(miss)
}

fn miss() -> Anomaly { Anomaly::from_code(crate::errors::READ_SET_MISS, "The resolve read a key its read set does not hold") }

