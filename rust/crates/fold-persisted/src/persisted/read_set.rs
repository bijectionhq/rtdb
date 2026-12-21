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
use rtdb_history::row_deadline::{RowAddress, armings::{Armings, FoldedRowDeadline, SlotWrite, live_folded_slots}};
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
mod seek;
mod slot;
#[cfg(test)]
mod tests;

pub use self::{deadlines::*, feed::*, footprint::*, histories::*, keys::*, prefetch::*, scan::*, seek::*};
use self::{cells::*, charge::*, reader::*};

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
    cut_times: BTreeMap<u64, Option<Timestamp>>,
    coverages: BTreeMap<(TableRef, [u8; 32], u64), crate::index::SectionCoverage>,
    /// The anchor table rows read (SHARD-v2 §5.1 K2), each as the owner of its cell held it; `None` where it holds none.
    anchors: BTreeMap<rtdb_value::unit_digest::UnitAnchorKey, Option<crate::history::UnitAnchor>>,
    /// Whether each owner read holds the marker of a unit at a cell's place (SHARD-v2 §5.1 K3).
    markers: BTreeMap<([u8; 32], rtdb_value::cell::Cell), bool>,
    binding_premises: BTreeMap<(BindingPoint, Cell), Option<BoundUnit>>,
    settled_deadlines: BTreeMap<uuid::Uuid, Option<Armed>>,
    reaction_layouts: BTreeMap<uuid::Uuid, (rtdb_value::hash::Digest, rtdb_typed::changes::lanes::Layout)>,
    reaction_keys: Option<DeclaredReactionKeys>,
    /// Set when the set reads across shards for a decision at `below + 1` (SHARD-v1 §6.3 step 3): every other shard it
    /// adopted was read complete through `below`, and every cut time on every shard.
    across: Option<u64>,
    /// The tightest valid-time lower bound across every key prefetched into this set (`None` while empty): every
    /// `Point`, `Range` and `Seek` entry read all runs whose recency passes `min(valid_from, cut.system_time)`.
    valid_from: Option<Timestamp>,
    bytes: usize,
}

impl ReadSet {
    fn new(cut: Cut) -> Self {
        Self { cut, points: BTreeMap::new(), ranges: BTreeMap::new(), seeks: BTreeMap::new(), counts: BTreeMap::new(), counted: BTreeMap::new(), receipts: BTreeMap::new(),
            batch_times: BTreeMap::new(), cut_times: BTreeMap::new(), coverages: BTreeMap::new(), anchors: BTreeMap::new(),
            markers: BTreeMap::new(), binding_premises: BTreeMap::new(), settled_deadlines: BTreeMap::new(), reaction_keys: None, reaction_layouts: BTreeMap::new(), across: None, valid_from: None, bytes: 0,
            clearance: BTreeMap::new(), clearance_seeds: BTreeMap::new() }
    }

    pub fn empty(cut: Cut) -> Self { Self::new(cut) }

    pub fn cut(&self) -> Cut { self.cut }

    /// The valid-time lower bound the entries of this set were prefetched with, or `None` when empty.
    pub fn valid_from(&self) -> Option<Timestamp> { self.valid_from }

    /// Marks the set as read across shards for a decision at `below + 1` (SHARD-v1 §6.3 step 3): the reader read every
    /// other shard complete through `below`, and every [`ReadKey::CutTime`] on every shard, whose times
    /// [`ReadSet::adopt`] keeps the newest of.
    pub fn read_across(&mut self, below: u64) { self.across = Some(below); }

    /// The version below the decision's every other shard was read complete through, `None` for a set of one shard's
    /// reads: at N = 1, and on a shard writer without peers.
    pub fn across(&self) -> Option<u64> { self.across }

    /// The bytes this read set charged to its admission.
    pub fn bytes(&self) -> usize { self.bytes }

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
        let folds = [
            rtdb_typed::bound::bounds_table().table.table_ref(), rtdb_typed::bound::bound_blocks_table().table.table_ref(),
            crate::history::group_counts_table(),
        ];
        let named = |table: &TableRef| *table != receipts && *table != definitions && !folds.contains(table);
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
                    match cells.and_then(|cells| folded_table(&folds, table, cells)) {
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
            ReadKey::CutTime { pos } => self.cut_times.contains_key(pos),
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
        self.cut_times.extend(other.cut_times);
        self.coverages.extend(other.coverages);
        self.anchors.extend(other.anchors);
        self.markers.extend(other.markers);
        self.binding_premises.extend(other.binding_premises);
        self.across = self.across.or(other.across);
        self.valid_from = match (self.valid_from, other.valid_from) {
            (Some(left), Some(right)) => Some(left.max(right)),
            (left, right) => left.or(right),
        };
        self.bytes = self.bytes.saturating_add(other.bytes);
        Ok(())
    }

    /// Adds the reads another shard served for a decision of this one (SHARD-v1 §6.3 step 3): each was fetched on that
    /// shard at its own cut, exactly at the version below the decision's, so its cut is not this set's. A row lies on
    /// one shard, so a point, a receipt and a batch time one shard served is that shard's alone and a found one is kept
    /// over a missing one; a range that spans shards merges by key, and a count sums each shard's rows. The size of the
    /// largest group cannot be summed shard by shard, so a second shard's is refused. A cut time is each shard's newest
    /// batch at or below the position, and the database's is the newest of them (V1: a later version took a later time).
    pub fn adopt(&mut self, other: ReadSet) -> Result<()> {
        for (key, events) in other.points {
            let kept = self.points.entry(key).or_default();
            if kept.is_empty() { *kept = events; }
        }
        for (key, entries) in other.ranges {
            let merged = self.ranges.entry(key).or_default();
            merged.extend(entries);
            merged.sort_by(|left, right| left.0.cmp(&right.0));
            merged.dedup_by(|later, earlier| later.0 == earlier.0);
        }
        for (key, entries) in other.seeks {
            let merged = self.seeks.entry(key).or_default();
            merged.extend(entries);
            merged.sort_by(|left, right| left.0.cmp(&right.0));
            merged.dedup_by(|later, earlier| later.0 == earlier.0);
        }
        for ((table, range), count) in other.counts {
            if matches!(range, CountRange::LargestGroup { .. }) && self.counts.contains_key(&(table.clone(), range.clone())) {
                return Err(Anomaly::from_code(crate::errors::CROSS_SHARD,
                    "The size of the largest group of a count constraint spanning shards cannot be summed shard by shard"));
            }
            let summed = self.counts.entry((table, range)).or_default();
            *summed = summed.saturating_add(count);
        }
        for (key, counted) in other.counted {
            self.counted.entry(key).or_default().union(counted);
        }
        for (key, support) in other.clearance {
            let held = self.clearance.entry(key).or_default();
            let overflow = || Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Total clearance exceeds the count domain");
            held.presence = held.presence.checked_add(support.presence).ok_or_else(overflow)?;
            held.support = held.support.checked_add(support.support).ok_or_else(overflow)?;
        }
        for (key, mut receipt) in other.receipts {
            self.receipts.entry(key).and_modify(|kept| {
                if kept.visible().is_none() {
                    std::mem::swap(kept, &mut receipt);
                }
            }).or_insert(receipt);
        }
        for (pos, time) in other.batch_times {
            self.batch_times.entry(pos).or_insert(time);
        }
        for (pos, time) in other.cut_times {
            let kept = self.cut_times.entry(pos).or_insert(time);
            *kept = (*kept).max(time);
        }
        // Coverage is a conjunction over every owner read at the basis: an owner's missing section makes the whole
        // missing, and the owners answered are summed so that an omitted owner is seen as one ([`SectionCoverage::and`]).
        for (key, coverage) in other.coverages {
            let joined = match self.coverages.get(&key) {
                Some(kept) => kept.and(coverage),
                None => coverage,
            };
            self.coverages.insert(key, joined);
        }
        // An anchor row lies at the one owner of its cell, so a row one shard served is kept over another's absence; a marker
        // is the answer of the one owner of its cell, so either answer that holds it holds it.
        for (unit, anchor) in other.anchors {
            let kept = self.anchors.entry(unit).or_insert(None);
            if kept.is_none() {
                *kept = anchor;
            }
        }
        for (key, marked) in other.markers {
            *self.markers.entry(key).or_insert(false) |= marked;
        }
        self.binding_premises.extend(other.binding_premises);
        self.valid_from = match (self.valid_from, other.valid_from) {
            (Some(left), Some(right)) => Some(left.max(right)),
            (left, right) => left.or(right),
        };
        self.bytes = self.bytes.saturating_add(other.bytes);
        Ok(())
    }

    /// What the owners read for `key` say of the sections of the index of projection `identity` of `table` under
    /// `generation`: one owner's answer, or the conjunction of every owner's once the set adopted the others.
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

    /// The newest batch time at or below `pos` on every shard the set read it on ([`ReadKey::CutTime`]).
    pub fn cut_time(&self, pos: u64) -> Result<Option<Timestamp>> {
        self.cut_times.get(&pos).copied().ok_or_else(miss)
    }

    /// Every event of the entity `iid` in `table`, newest first.

    pub fn point(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> {
        self.points.get(&(table.clone(), iid)).map(Vec::as_slice).ok_or_else(miss)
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

fn miss() -> Anomaly { Anomaly::from_code(crate::errors::READ_SET_MISS, "The resolve read a key its read set does not hold") }

