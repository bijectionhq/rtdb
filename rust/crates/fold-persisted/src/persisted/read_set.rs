use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use crate::catalog::CatalogTrie;
use crate::live::LiveTable;
use crate::snapshot::Snapshot;
use super::{StoredEvent, StoredOperation};
use crate::snapshot::{ReadBasis, hides_stored_event, masked_stored_event, unit_mask_columns};
use super::visible;
use crate::catalog::Admission;
use crate::row_deadlines::{RowDeadlineIndex, FoldedRowDeadline, decode_folded_row_deadline, row_deadlines_table, ROW_DEADLINE_VALUE_COLUMN};
use rtdb_history::row_deadline::RowAddress;
use {rtdb_log::{DatabaseLog, deadline::RowDeadlineHead}, rtdb_history::row_deadline::Armed};
use rtdb_store::register::{Db, Pool, RegisterStore};
use rtdb_value::coord::TimedCut as Cut;
use rtdb_unit_store::cache::BufferPool;
use rtdb_fold_core::temporal::time_map::{self, TimeLookup, anchored_receipt_id, batch_iid, batch_pos, batches_table, receipts_table};
use {
    rtdb_value::{labels::LabelScope, error::{Anomaly, BusyKind, Kind, Result}, id::{EntityId, Iid, TableRef, TypedRange}, ordered::StructFields, timestamp::Timestamp, value::Value},
    rtdb_budget::memory::{MemoryBudget, MemoryReservation},
};
use rtdb_history::fork_filter::ForkFilter;
use rtdb_index::section::SectionKey;
use rtdb_index::total::clearance::{ClearanceSection, GroupSupport};
use rtdb_typed::{erase::binding::{BindingPoint, BoundUnit}, submit::reaction::DeclaredReactionKeys};
use rtdb_value::cell::Cell;
use tokio_util::sync::CancellationToken;

/// One read a resolve may make, fetched before it runs.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ReadKey {
    /// Every version of one entity.
    Point { table: TableRef, iid: Iid },
    /// The newest retained event's sliced row check, independent of visibility or event operation.
    PointKeyCheck { table: TableRef, iid: Iid },
    /// Every version of the entities whose `_id` key lies in `lo..hi`; an empty `hi` leaves the range unbounded above.
    Range { table: TableRef, lo: Vec<u8>, hi: Vec<u8> },
    /// The visible versions of the entities whose binary `_id` key lies in `lo..hi`, walked through the ordered key
    /// index, so that only the pages the bounds meet are read; an empty `hi` leaves the seek unbounded above.
    /// Erased versions are not read, and an entity with no visible put is not found.
    Seek { table: TableRef, lo: Vec<u8>, hi: Vec<u8> },
    /// How many visible rows a count constraint sees: an aggregate, not rows.
    Count { table: TableRef, range: CountRange },
    /// The receipt row of `(namespace, key)` at `anchor`, `Home` unless its request named an anchor place.
    Receipt { anchor: rtdb_value::id::Place, namespace: Option<[u8; 32]>, key: Vec<u8> },
    /// The system time of the last batch at or below `pos`.
    BatchTime { pos: u64 },
    /// The system time of the database's cut at `pos`, which a claim's basis names (SHARD-v1 §13 A4): the last batch at
    /// or below `pos` on each shard the read reaches. One shard's is its [`ReadKey::BatchTime`]; reads across shards
    /// read it on every shard and keep the newest ([`ReadSet::adopt`]).
    CutTime { pos: u64 },
    /// Whether the owner's signed sections cover the index of projection `identity` of `table` under `generation` at the
    /// cut (SHARD-v2 ix-guard, round-27 E4): every live file and every live segment, unflushed ones included, that holds
    /// rows of that generation carries the index's section. The answer is the sections' own
    /// ([`crate::index::SectionCoverage`]); a row count, or an empty row result, is never evidence of coverage.
    Coverage { table: TableRef, identity: [u8; 32], generation: u64 },
    /// The anchor table row of the unit whose digest is `unit` (SHARD-v2 §5.1 K2), as the owner of its anchor cell holds it.
    /// It reads no file: the anchor table is the owner's fold state.
    Anchor { unit: rtdb_value::unit_digest::UnitAnchorKey },
    /// Whether the owner of `cell` holds the marker of `unit` at `cell`'s place (SHARD-v2 §5.1 K3): `unit` is registered
    /// there by a write of that owner. It reads no file.
    Marker { unit: [u8; 32], cell: rtdb_value::cell::Cell },
    /// A positive ordered binding premise authenticated by the carrier's own marker.
    BindingPremise { point: BindingPoint, carrier: Cell },
}

impl ReadKey {
    /// The table whose files the key reads; `None` for an anchor or a marker, which read the owner's fold state alone.
    pub fn table(&self) -> Option<TableRef> {
        match self {
            Self::Point { table, .. } | Self::PointKeyCheck { table, .. } | Self::Range { table, .. } | Self::Seek { table, .. } | Self::Count { table, .. } | Self::Coverage { table, .. } => Some(table.clone()),
            Self::Receipt { .. } => Some(receipts_table()),
            Self::BatchTime { .. } | Self::CutTime { .. } => Some(batches_table()),
            Self::Anchor { .. } | Self::Marker { .. } | Self::BindingPremise { .. } => None,
        }
    }
}

/// The rows a count constraint counts, each evaluated on the row version visible at `valid_at`, or at the cut's system time.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CountRange {
    /// Rows whose `column` holds an index key in `lower..upper`.
    Keys { column: String, lower: Option<Vec<u8>>, upper: Option<Vec<u8>>, valid_at: Option<Timestamp> },
    /// Rows where every column holds a value: an unbounded compound index.
    Present { columns: Vec<String>, valid_at: Option<Timestamp> },
    /// The size of the largest group of rows matching `equals`, grouped by a prefix of the binary `column`.
    LargestGroup { column: String, prefix_bytes: Option<u32>, equals: BTreeMap<String, Vec<u8>>, valid_at: Option<Timestamp> },
    /// Live holders of one complete logical key prefix in a signed ordered section.
    OrderedPrefix { identity: [u8; 32], generation: u64, prefix: Vec<u8>, at: Timestamp, sliced: bool },
    /// Presence and the admitted token's support in one exact Total group.
    TotalClearance { identity: [u8; 32], generation: u64, scope: Vec<u8>, token: [u8; 32], at: Timestamp },
    /// Local materialization of a covered, newly activated Total projection.
    TotalClearanceSeed { identity: [u8; 32], generation: u64 },
    /// Places whose first retained put in this table generation follows the census cut.
    NewlyOccupiedPlaces { generation: u64, since: u64 },
    /// A bounded existence check over the range passed by one held census page.
    CensusPage { generation: u64, since: u64, range: rtdb_value::index_key::KeyRange },
}

impl CountRange {
    fn valid_at(&self) -> Option<Timestamp> {
        match self {
            Self::Keys { valid_at, .. } | Self::Present { valid_at, .. } | Self::LargestGroup { valid_at, .. } => *valid_at,
            Self::OrderedPrefix { at, .. } | Self::TotalClearance { at, .. } => Some(*at),
            Self::NewlyOccupiedPlaces { .. } | Self::CensusPage { .. } | Self::TotalClearanceSeed { .. } => None,
        }
    }

    fn matches(&self, cells: &StructFields<Value>) -> bool {
        match self {
            Self::Keys { column, lower, upper, .. } => cells.get(column).and_then(key_bytes).is_some_and(|key| {
                lower.as_deref().is_none_or(|lower| key >= lower) && upper.as_deref().is_none_or(|upper| key < upper)
            }),
            Self::Present { columns, .. } => columns.iter().all(|column| {
                cells.get(column).is_some_and(|value| !matches!(value, Value::Null | Value::Undefined))
            }),
            Self::LargestGroup { equals, .. } => equals.iter().all(|(column, expected)| {
                binary_cell(cells.get(column)) == Some(expected.as_slice())
            }),
            Self::OrderedPrefix { .. } | Self::TotalClearance { .. } | Self::TotalClearanceSeed { .. }
            | Self::NewlyOccupiedPlaces { .. } | Self::CensusPage { .. } => {
                unreachable!("this count uses signed sections")
            }
        }
    }

    fn group<'c>(&self, cells: &'c StructFields<Value>) -> Result<Option<&'c [u8]>> {
        let Self::LargestGroup { column, prefix_bytes, .. } = self else { return Ok(None); };
        let invalid = || Anomaly::from_code(crate::errors::CONSTRAINT_KEY, "A qualifying row needs a binary group key of the declared width");
        let key = binary_cell(cells.get(column)).ok_or_else(invalid)?;
        let width = prefix_bytes.map_or(key.len(), |width| width as usize);
        key.get(..width).map(Some).ok_or_else(invalid)
    }
}

#[derive(Clone, Debug)]
struct ReceiptRead {
    iid: Iid,
    events: Vec<StoredEvent>,
    at: Timestamp,
}

impl ReceiptRead {
    fn visible(&self) -> Option<&StructFields<Value>> { visible_at(&self.events, self.at) }
}

/// The physical identity at a sliced IID. A missing check on a retained event is distinct from vacancy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetainedKeyCheck {
    Vacant,
    Checked([u8; rtdb_format::event::KEY_CHECK_WIDTH]),
    Unchecked,
}

impl RetainedKeyCheck {
    pub fn require(self, proposed: [u8; rtdb_format::event::KEY_CHECK_WIDTH]) -> Result<()> {
        match self {
            Self::Vacant => Ok(()),
            Self::Checked(held) if held == proposed => Ok(()),
            Self::Checked(_) => Err(Anomaly::from_code(crate::errors::IID_COLLISION,
                "A retained version at the sliced IID has a different keyed digest")),
            Self::Unchecked => Err(Anomaly::from_code(crate::errors::INVALID_SLICED_KEY_CHECK,
                "A retained sliced row has no keyed digest remainder")),
        }
    }
}

/// What a resolve reads, fetched at one cut and charged to the batch's admission until it is applied.
#[derive(Clone, Debug)]
pub struct ReadSet {
    cut: Cut,
    points: BTreeMap<(TableRef, Iid), Vec<StoredEvent>>,
    key_checks: BTreeMap<(TableRef, Iid), RetainedKeyCheck>,
    ranges: BTreeMap<(TableRef, Vec<u8>, Vec<u8>), Vec<(Vec<u8>, Vec<StoredEvent>)>>,
    seeks: BTreeMap<(TableRef, Vec<u8>, Vec<u8>), Vec<(Vec<u8>, Vec<StoredEvent>)>>,
    counts: BTreeMap<(TableRef, CountRange), u64>,
    clearance: BTreeMap<(TableRef, CountRange), GroupSupport>,
    clearance_seeds: BTreeMap<(TableRef, CountRange), ClearanceSection>,
    receipts: BTreeMap<(rtdb_value::id::Place, Option<[u8; 32]>, Vec<u8>), ReceiptRead>,
    batch_times: BTreeMap<u64, Option<Timestamp>>,
    cut_times: BTreeMap<u64, Option<Timestamp>>,
    coverages: BTreeMap<(TableRef, [u8; 32], u64), crate::index::SectionCoverage>,
    /// The anchor table rows read (SHARD-v2 §5.1 K2), each as the owner of its cell held it; `None` where it holds none.
    anchors: BTreeMap<rtdb_value::unit_digest::UnitAnchorKey, Option<crate::history::UnitAnchor>>,
    /// Whether each owner read holds the marker of a unit at a cell's place (SHARD-v2 §5.1 K3).
    markers: BTreeMap<([u8; 32], rtdb_value::cell::Cell), bool>,
    binding_premises: BTreeMap<(BindingPoint, Cell), Option<BoundUnit>>,
    settled_deadlines: BTreeMap<uuid::Uuid, Option<Armed>>,
    reaction_keys: Option<DeclaredReactionKeys>,
    /// Set when the set reads across shards for a decision at `below + 1` (SHARD-v1 §6.3 step 3): every other shard it
    /// adopted was read complete through `below`, and every cut time on every shard.
    across: Option<u64>,
    bytes: usize,
}

impl ReadSet {
    fn new(cut: Cut) -> Self {
        Self { cut, points: BTreeMap::new(), key_checks: BTreeMap::new(), ranges: BTreeMap::new(), seeks: BTreeMap::new(), counts: BTreeMap::new(), receipts: BTreeMap::new(),
            batch_times: BTreeMap::new(), cut_times: BTreeMap::new(), coverages: BTreeMap::new(), anchors: BTreeMap::new(),
            markers: BTreeMap::new(), binding_premises: BTreeMap::new(), settled_deadlines: BTreeMap::new(), reaction_keys: None, across: None, bytes: 0,
            clearance: BTreeMap::new(), clearance_seeds: BTreeMap::new() }
    }

    pub fn empty(cut: Cut) -> Self { Self::new(cut) }

    pub fn cut(&self) -> Cut { self.cut }

    /// Reads the single owner's protected columns from its committed deadline root.
    /// An enrollment edit is a writer barrier, so ordinary speculative writes share that committed registry.
    pub async fn settle_reaction_keys(&mut self, log: &DatabaseLog, objects: &RegisterStore, admission: &mut Admission) -> Result<()> {
        if self.reaction_keys.is_some() { return Ok(()); }
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)?
            else { return Err(rtdb_log::no_writer()); };
        let memory = Arc::clone(admission.reservation_mut().budget());
        let pool = Pool::new(log.db.pool.name.as_str());
        let index = RowDeadlineIndex::new(objects, &memory, &pool, Db(log.database()));
        let enrollments = index.reaction_enrollments(roots).await?;
        let keys = DeclaredReactionKeys::from_interests(enrollments.iter().map(|entry| &entry.interest));
        admission.charge(keys.retained_bytes())?;
        self.reaction_keys = Some(keys);
        Ok(())
    }

    pub fn reaction_keys(&self) -> Option<&DeclaredReactionKeys> { self.reaction_keys.as_ref() }

    /// Gets the head's settlement of each durable arming named by the decision's deadline seeks.
    /// A restore may rekey it, and an inherited mask may already have ended it.
    /// Speculative armings still take their identity from the write that staged them.
    pub async fn settle_deadline_reads(
        &mut self, log: &DatabaseLog, objects: &RegisterStore, durable: Cut, admission: &mut Admission,
    ) -> Result<()> {
        let folded = row_deadlines_table();
        let mut armings = BTreeMap::new();
        for ((table, ..), entries) in &self.seeks {
            if table != &folded { continue; }
            for (_, events) in entries {
                let Some(event) = events.first() else { continue; };
                let settled = event.position.and_then(|position| u64::try_from(position.transaction.0).ok())
                    .map_or(event.system_from <= durable.system_time, |position| position <= durable.basis.position());
                if !settled { continue; }
                let StoredOperation::Put(cells) = &event.operation else { continue; };
                let Some(Value::Binary(bytes)) = cells.get(ROW_DEADLINE_VALUE_COLUMN) else { continue; };
                if let FoldedRowDeadline::Armed { row, role, armed } = decode_folded_row_deadline(bytes)?
                    && !self.settled_deadlines.contains_key(&armed.event_id)
                {
                    armings.entry(row).or_insert_with(BTreeMap::new).insert((role, armed.event_id), armed);
                }
            }
        }
        if armings.is_empty() { return Ok(()); }
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)?
            else { return Err(rtdb_log::no_writer()); };
        let memory = Arc::clone(admission.reservation_mut().budget());
        let pool = Pool::new(log.db.pool.name.as_str());
        let index = RowDeadlineIndex::new(objects, &memory, &pool, Db(log.database()));
        for (row, roles) in armings {
            let slots = index.slots(roots, &row).await?;
            for ((role, id), armed) in roles {
                let effective = slots.rekeyed_event(&role, armed).or_else(|| {
                    slots.get(&role).map(|slot| slot.schedule()).filter(|effective| *effective == armed)
                });
                admission.charge((std::mem::size_of::<(uuid::Uuid, Option<Armed>)>() * 2) as u64)?;
                self.settled_deadlines.insert(id, effective);
            }
        }
        Ok(())
    }

    pub fn deadline_identity(&self, armed: Armed) -> Option<Armed> {
        self.settled_deadlines.get(&armed.event_id).copied().unwrap_or(Some(armed))
    }

    /// Marks the set as read across shards for a decision at `below + 1` (SHARD-v1 §6.3 step 3): the reader read every
    /// other shard complete through `below`, and every [`ReadKey::CutTime`] on every shard, whose times
    /// [`ReadSet::adopt`] keeps the newest of.
    pub fn read_across(&mut self, below: u64) { self.across = Some(below); }

    /// The version below the decision's every other shard was read complete through, `None` for a set of one shard's
    /// reads: at N = 1, and on a shard writer without peers.
    pub fn across(&self) -> Option<u64> { self.across }

    /// The bytes this read set charged to its admission.
    pub fn bytes(&self) -> usize { self.bytes }

    pub fn contains(&self, key: &ReadKey) -> bool {
        match key {
            ReadKey::Point { table, iid } => self.points.contains_key(&(table.clone(), *iid)),
            ReadKey::PointKeyCheck { table, iid } => self.key_checks.contains_key(&(table.clone(), *iid)),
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
            ReadKey::Receipt { anchor, namespace, key } => self.receipts.contains_key(&(*anchor, *namespace, key.clone())),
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
        self.key_checks.extend(other.key_checks);
        self.ranges.extend(other.ranges);
        self.seeks.extend(other.seeks);
        self.counts.extend(other.counts);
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
        for (key, check) in other.key_checks {
            if self.key_checks.get(&key).is_some_and(|held| *held != check) {
                return Err(Anomaly::from_code(crate::errors::INVALID_SLICED_KEY_CHECK, "Owners disagreed on a retained row check at the ordered cut"));
            }
            self.key_checks.insert(key, check);
        }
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

    /// The receipt row at `anchor` visible at the cut, or `None` where there is none.
    pub fn receipt(&self, anchor: rtdb_value::id::Place, namespace: Option<&[u8; 32]>, key: &[u8]) -> Result<Option<&StructFields<Value>>> {
        self.receipts.get(&(anchor, namespace.copied(), key.to_vec())).map(ReceiptRead::visible).ok_or_else(miss)
    }

    pub fn batch_time(&self, pos: u64) -> Result<Option<Timestamp>> {
        self.batch_times.get(&pos).copied().ok_or_else(miss)
    }

    /// The newest batch time at or below `pos` on every shard the set read it on ([`ReadKey::CutTime`]).
    pub fn cut_time(&self, pos: u64) -> Result<Option<Timestamp>> {
        self.cut_times.get(&pos).copied().ok_or_else(miss)
    }

    /// Every event of the entity `iid` in `table`, newest first.
    pub fn retained_key_check(&self, table: &TableRef, iid: Iid) -> Result<RetainedKeyCheck> {
        self.key_checks.get(&(table.clone(), iid)).copied().ok_or_else(miss)
    }

    pub fn point(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> {
        self.points.get(&(table.clone(), iid)).map(Vec::as_slice).ok_or_else(miss)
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

/// What one staged write at `position` changed, as a read set fetched below it sees: per table, the entities it wrote,
/// each with the `_id` key bytes of its put. A table the write names without rows, or whose ids have no byte order, it
/// may have changed anywhere; a write that changes a table's schema (renews it or changes a side index) may have
/// changed every read ([`ReadFootprint::everything`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadFootprint {
    position: u64,
    tables: Option<BTreeMap<TableRef, TableTouch>>,
}

/// One table's part of a [`ReadFootprint`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct TableTouch {
    /// The write may have changed any row of the table.
    whole: bool,
    /// Each entity written, with the `_id` key bytes its put carried.
    rows: BTreeMap<Iid, Option<Vec<u8>>>,
}

impl ReadFootprint {
    /// The footprint of `write`, staged at `position`.
    pub fn of(position: u64, write: &crate::live::StagedWrite) -> Result<Self> {
        if !write.index_changes().is_empty() || write.renews_tables() {
            return Ok(Self::everything(position));
        }
        let identity = ["_id".to_owned()];
        let mut tables = BTreeMap::new();
        for (table, staged) in write.tables() {
            let touch: &mut TableTouch = tables.entry(table.clone()).or_default();
            let Some(batch) = staged.batch() else {
                touch.whole = true;
                continue;
            };
            for row in 0..batch.len() {
                let event = batch.view().read_event_with_put_columns(row, Some(&identity))?;
                let key = match &event.operation {
                    StoredOperation::Put(cells) => match cells.get("_id") {
                        Some(id) => match key_bytes(id) {
                            Some(key) => Some(key.to_vec()),
                            None => {
                                touch.whole = true;
                                None
                            }
                        },
                        None => None,
                    },
                    StoredOperation::Delete | StoredOperation::Erase | StoredOperation::Redacted => None,
                };
                let kept = touch.rows.entry(event.iid).or_default();
                if kept.is_none() { *kept = key; }
            }
        }
        Ok(Self { position, tables: Some(tables) })
    }

    /// A write at `position` that may have changed every read.
    pub fn everything(position: u64) -> Self { Self { position, tables: None } }

    /// The position the write was staged at.
    pub fn position(&self) -> u64 { self.position }

    fn table(&self, table: &TableRef) -> Option<Option<&TableTouch>> {
        self.tables.as_ref().map(|tables| tables.get(table))
    }

    /// Whether the write may have changed the entity `iid` of `table`.
    fn meets_row(&self, table: &TableRef, iid: Iid) -> bool {
        match self.table(table) {
            None => true,
            Some(None) => false,
            Some(Some(touch)) => touch.whole || touch.rows.contains_key(&iid),
        }
    }

    /// Whether the write may have changed which rows of `table` a key range `[lo, hi)` holds, or any of `held`.
    fn meets_range(&self, table: &TableRef, lo: &[u8], hi: &[u8], held: &[(Vec<u8>, Vec<StoredEvent>)]) -> bool {
        let touch = match self.table(table) {
            None => return true,
            Some(None) => return false,
            Some(Some(touch)) => touch,
        };
        let within = |key: &[u8]| key >= lo && (hi.is_empty() || key < hi);
        touch.whole
            || touch.rows.values().any(|key| key.as_deref().is_some_and(within))
            || held.iter().any(|(_, events)| events.iter().any(|event| touch.rows.contains_key(&event.iid)))
    }

    /// Whether the write wrote any row of `table`.
    fn meets_table(&self, table: &TableRef) -> bool {
        match self.table(table) {
            None => true,
            Some(None) => false,
            Some(Some(touch)) => touch.whole || !touch.rows.is_empty(),
        }
    }
}

impl ReadSet {
    /// The keys of this set, fetched at the speculative head of `snapshot` (the position its cut ends at), that a write
    /// staged above it may have changed: `written` is the footprint of every write staged in `(snapshot, head]`, in
    /// position order. A point is changed by a write of its entity, a range or seek (every retained version of the
    /// entities in its bounds) by a put whose `_id` key lies in its bounds or a write of an entity it holds, a count by
    /// any row of its table, and a batch or cut time above `snapshot` by any write at all. A receipt, and a count taken
    /// at the cut's own time, are read at that time, which every later write advances, so any write changes them.
    pub fn touched(&self, snapshot: u64, written: &[&ReadFootprint]) -> BTreeSet<ReadKey> {
        let mut touched = BTreeSet::new();
        if written.is_empty() {
            return touched;
        }
        for ((table, iid), _) in &self.points {
            if written.iter().any(|write| write.meets_row(table, *iid)) {
                touched.insert(ReadKey::Point { table: table.clone(), iid: *iid });
            }
        }
        for (table, iid) in self.key_checks.keys() {
            if written.iter().any(|write| write.meets_row(table, *iid)) {
                touched.insert(ReadKey::PointKeyCheck { table: table.clone(), iid: *iid });
            }
        }
        for ((table, lo, hi), held) in &self.ranges {
            if written.iter().any(|write| write.meets_range(table, lo, hi, held)) {
                touched.insert(ReadKey::Range { table: table.clone(), lo: lo.clone(), hi: hi.clone() });
            }
        }
        for ((table, lo, hi), held) in &self.seeks {
            if written.iter().any(|write| write.meets_range(table, lo, hi, held)) {
                touched.insert(ReadKey::Seek { table: table.clone(), lo: lo.clone(), hi: hi.clone() });
            }
        }
        for (table, range) in self.counts.keys().chain(self.clearance.keys()).chain(self.clearance_seeds.keys()) {
            if range.valid_at().is_none() || written.iter().any(|write| write.meets_table(table)) {
                touched.insert(ReadKey::Count { table: table.clone(), range: range.clone() });
            }
        }
        for (table, identity, generation) in self.coverages.keys() {
            if written.iter().any(|write| write.meets_table(table)) {
                touched.insert(ReadKey::Coverage { table: table.clone(), identity: *identity, generation: *generation });
            }
        }
        for (anchor, namespace, key) in self.receipts.keys() {
            touched.insert(ReadKey::Receipt { anchor: *anchor, namespace: *namespace, key: key.clone() });
        }
        // An attach a staged write folded changes an anchor or a marker its footprint does not name: any write changes them.
        for unit in self.anchors.keys() {
            touched.insert(ReadKey::Anchor { unit: *unit });
        }
        for (unit, cell) in self.markers.keys() {
            touched.insert(ReadKey::Marker { unit: *unit, cell: *cell });
        }
        for (point, carrier) in self.binding_premises.keys() {
            touched.insert(ReadKey::BindingPremise { point: *point, carrier: *carrier });
        }
        for pos in self.batch_times.keys().filter(|pos| **pos > snapshot) {
            touched.insert(ReadKey::BatchTime { pos: *pos });
        }
        for pos in self.cut_times.keys().filter(|pos| **pos > snapshot) {
            touched.insert(ReadKey::CutTime { pos: *pos });
        }
        touched
    }

    /// Brings a prefetched set forward over the ordered decisions above it, including decisions already acknowledged.
    /// The caller reads residuals at the new head: counts retain no per-row evidence, a newly nominated identity
    /// can have older tombstones without a put in the range, and catalog changes can replace the selected history.
    pub fn bring_forward(
        &mut self, touched: BTreeSet<ReadKey>, staged: &[&crate::live::StagedWrite], at: Cut,
        erasures: &rtdb_fold_core::erasure::LineageErasures, admission: &mut Admission,
    ) -> Result<BTreeSet<ReadKey>> {
        if staged.iter().any(|write| !write.index_changes().is_empty() || write.renews_tables()) {
            return Ok(touched);
        }
        let named: BTreeSet<TableRef> = touched.iter().filter_map(|key| match key {
            ReadKey::Point { table, .. } | ReadKey::Range { table, .. } | ReadKey::Seek { table, .. } => Some(table.clone()),
            ReadKey::Receipt { .. } => Some(receipts_table()),
            ReadKey::Count { .. } | ReadKey::Coverage { .. } | ReadKey::BatchTime { .. } | ReadKey::CutTime { .. }
            | ReadKey::PointKeyCheck { .. } | ReadKey::Anchor { .. } | ReadKey::Marker { .. } | ReadKey::BindingPremise { .. } => None,
        }).collect();
        let mut events = BTreeMap::<TableRef, Option<Vec<StoredEvent>>>::new();
        for table in named {
            let mut held = Some(Vec::new());
            for write in staged {
                let Some(written) = write.tables().get(&table) else { continue };
                let (Some(batch), Some(kept)) = (written.batch(), held.as_mut()) else {
                    held = None;
                    break;
                };
                for row in 0..batch.len() {
                    if let Some(event) = masked_stored_event(erasures, &table, batch.view().read_event_with_put_columns(row, None)?) {
                        kept.push(event);
                    }
                }
            }
            events.insert(table, held);
        }
        let mut charge = Charge { admission, bytes: 0 };
        let mut residual = BTreeSet::new();
        for key in touched {
            match &key {
                ReadKey::Point { table, iid } => {
                    let (Some(Some(written)), Some(history)) = (events.get(table), self.points.get_mut(&(table.clone(), *iid))) else {
                        residual.insert(key);
                        continue;
                    };
                    for event in written.iter().filter(|event| event.iid == *iid) {
                        charge.event(event)?;
                        history.push(event.clone());
                    }
                    newest_first(history);
                }
                ReadKey::Range { table, lo, hi } | ReadKey::Seek { table, lo, hi } => {
                    let is_seek = matches!(&key, ReadKey::Seek { .. });
                    let entries = if is_seek { &mut self.seeks } else { &mut self.ranges };
                    let (Some(Some(written)), Some(entries)) = (events.get(table), entries.get_mut(&(table.clone(), lo.clone(), hi.clone()))) else {
                        residual.insert(key);
                        continue;
                    };
                    if !bring_forward_range(entries, written, &self.points, table, lo, hi, is_seek, &mut charge)? {
                        residual.insert(key);
                    }
                }
                ReadKey::Receipt { anchor, namespace, key: receipt_key } => {
                    let (Some(Some(written)), Some(receipt)) =
                        (events.get(&receipts_table()), self.receipts.get_mut(&(*anchor, *namespace, receipt_key.clone())))
                    else {
                        residual.insert(key);
                        continue;
                    };
                    for event in written.iter().filter(|event| event.iid == receipt.iid) {
                        charge.event(event)?;
                        receipt.events.push(event.clone());
                    }
                    newest_first(&mut receipt.events);
                    receipt.at = at.system_time;
                }
                ReadKey::BatchTime { pos } | ReadKey::CutTime { pos } => {
                    let times = if matches!(&key, ReadKey::BatchTime { .. }) { &mut self.batch_times } else { &mut self.cut_times };
                    if let Some(time) = times.get_mut(pos) {
                        *time = staged.iter().rev().map(|write| write.tx_key())
                            .find(|batch| u64::try_from(batch.tx_id.0).is_ok_and(|position| position <= *pos))
                            .map(|batch| batch.system_time).or(*time);
                    } else {
                        residual.insert(key);
                    }
                }
                // A write may add a segment or a file: the section is read again at the new head.
                ReadKey::Count { .. } => {
                    residual.insert(key);
                }
                ReadKey::Coverage { .. } => {
                    residual.insert(key);
                }
                // The owner's fold state at the new head: read again (SHARD-v2 §5.1).
                ReadKey::PointKeyCheck { .. } | ReadKey::Anchor { .. } | ReadKey::Marker { .. } | ReadKey::BindingPremise { .. } => {
                    residual.insert(key);
                }
            }
        }
        self.bytes = self.bytes.saturating_add(charge.bytes);
        Ok(residual)
    }

    /// This set brought forward to `at`, the cut of a later speculative head: `fresh` holds every key of
    /// [`Self::touched`] read again at `at`. Coverage must be read again at the new cut even if no staged row
    /// touched the table, since its owners and section catalog are evidence of that decision basis.
    pub fn rebase(mut self, at: Cut, fresh: ReadSet) -> Result<Self> {
        if fresh.cut != at {
            return Err(Anomaly::from_code(crate::errors::READ_SET_CUT, "A rebased read set's touched keys were read at another cut"));
        }
        if self.cut != at {
            self.coverages.clear();
            self.reaction_keys = None;
        }
        self.cut = at;
        self.points.extend(fresh.points);
        self.key_checks.extend(fresh.key_checks);
        self.ranges.extend(fresh.ranges);
        self.seeks.extend(fresh.seeks);
        self.counts.extend(fresh.counts);
        self.receipts.extend(fresh.receipts);
        self.batch_times.extend(fresh.batch_times);
        self.cut_times.extend(fresh.cut_times);
        self.coverages.extend(fresh.coverages);
        self.anchors.extend(fresh.anchors);
        self.markers.extend(fresh.markers);
        self.binding_premises.extend(fresh.binding_premises);
        self.across = self.across.or(fresh.across);
        self.bytes = self.bytes.saturating_add(fresh.bytes);
        Ok(self)
    }
}

/// Adds retained events to existing nominations, plus newly nominated entities whose base point history was prefetched.
fn bring_forward_range(
    entries: &mut RangeEntries, written: &[StoredEvent], points: &BTreeMap<(TableRef, Iid), Vec<StoredEvent>>,
    table: &TableRef, lo: &[u8], hi: &[u8], is_seek: bool, charge: &mut Charge<'_>,
) -> Result<bool> {
    let held: BTreeSet<_> = entries.iter().filter_map(|(_, history)| history.first().map(|event| event.iid)).collect();
    let mut enters = BTreeMap::new();
    let range = is_seek.then(|| byte_range(lo, hi)).transpose()?;
    for event in written {
        if held.contains(&event.iid) || enters.contains_key(&event.iid) { continue; }
        let StoredOperation::Put(cells) = &event.operation else { continue; };
        let Some(id) = cells.get("_id") else { continue; };
        let nomination = if let Some(range) = &range {
            let seek = KeySeek { range, reverse: false, wanted: None };
            seek.nominee(table, id, event.iid)?.map(|(key, _)| EntityId::from_handle_bytes(&key).map(id_bytes)).transpose()?
        } else {
            match key_bytes(id) {
                Some(key) if key >= lo && (hi.is_empty() || key < hi) => Some(key.to_vec()),
                Some(_) => None,
                None if lo.is_empty() && hi.is_empty() => Some(event.iid.0.to_vec()),
                None => return Err(unordered_id(table)),
            }
        };
        let Some(key) = nomination else { continue; };
        // Points precede ranges and seeks in ReadKey order. A held point already includes this suffix.
        let Some(history) = points.get(&(table.clone(), event.iid)) else { return Ok(false); };
        enters.insert(event.iid, (key, history));
    }
    for (_, history) in entries.iter_mut() {
        let Some(iid) = history.first().map(|event| event.iid) else { continue; };
        for event in written.iter().filter(|event| event.iid == iid) {
            charge.event(event)?;
            history.push(event.clone());
        }
        newest_first(history);
    }
    for (_, (key, history)) in enters {
        for event in history {
            charge.event(event)?;
        }
        entries.push((key, history.clone()));
    }
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(true)
}

fn miss() -> Anomaly { Anomaly::from_code(crate::errors::READ_SET_MISS, "The resolve read a key its read set does not hold") }

/// Fetches `keys` at `at`, charging every retained event to `admission`.
/// A read set the admission cannot grow to hold refuses `Overloaded{UnpublishedBytes}` before any effect.
/// Head reads use class Live ∪ L0 ∪ Current; an older exact cut reads every live file under the system-time cap.
/// A table the keys name whose files `head`'s view does not read yet is made resident for this read alone, so a head
/// installed from a root reads only the tables its reads name.
pub async fn prefetch(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, keys: &BTreeSet<ReadKey>, at: Cut, admission: &mut Admission,
) -> Result<ReadSet> {
    if at != head.cut() {
        head.check_not_undone(at.basis.position())?;
    }
    let owner_cut = head.cut();
    let summary_at_cut = at.basis.position() >= owner_cut.basis.position() && at.system_time >= owner_cut.system_time;
    let materialized = |table: &TableRef, identity, generation| {
        summary_at_cut
            && head.snapshot().holds_total_clearance(&SectionKey { table: table.clone(), identity, generation })
    };
    let named: BTreeSet<TableRef> = keys.iter().filter_map(|key| match key {
        ReadKey::Count { range: CountRange::TotalClearance { .. }, .. } => None,
        ReadKey::Coverage { table, identity, generation } if materialized(table, *identity, *generation) => None,
        _ => key.table(),
    }).collect();
    let missing = head.unresident(&named);
    let resident;
    let head = if missing.is_empty() { head } else {
        resident = head.make_resident(&missing).await?;
        &resident
    };
    let memory = Arc::clone(admission.reservation_mut().budget());
    let reader = Reader::new(head, storage, at, memory)?;
    let mut set = ReadSet::new(at);
    let mut charge = Charge { admission, bytes: 0 };
    let mut keys = keys.iter().peekable();
    while let Some(key) = keys.next() {
        match key {
            ReadKey::Point { table, iid } => {
                let mut iids = vec![*iid];
                while let Some(ReadKey::Point { table: next, iid }) = keys.peek().copied() {
                    if next != table { break; }
                    iids.push(*iid);
                    keys.next();
                }
                let histories = reader.point_histories(table, &iids, &mut |event| charge.event(event)).await?;
                for (iid, events) in iids.into_iter().zip(histories) {
                    set.points.insert((table.clone(), iid), events);
                }
            }
            ReadKey::PointKeyCheck { table, iid } => {
                let check = reader.point_key_check(table, *iid).await?;
                charge.hold(std::mem::size_of::<(TableRef, Iid, RetainedKeyCheck)>() + table.schema.len() + table.table.len())?;
                set.key_checks.insert((table.clone(), *iid), check);
            }
            ReadKey::Range { table, lo, hi } => {
                // Range keys are ordered by table, so one identity scan can
                // nominate each range at this cut.
                let mut bounds = vec![(lo.as_slice(), hi.as_slice())];
                while let Some(ReadKey::Range { table: next, lo, hi }) = keys.peek().copied() {
                    if next != table { break; }
                    bounds.push((lo.as_slice(), hi.as_slice()));
                    keys.next();
                }
                let results = reader.ranges(table, &bounds, &mut |event| charge.event(event)).await?;
                for ((lo, hi), entries) in bounds.into_iter().zip(results) {
                    set.ranges.insert((table.clone(), lo.to_vec(), hi.to_vec()), entries);
                }
            }
            ReadKey::Seek { table, lo, hi } => {
                let mut bounds = vec![(lo.as_slice(), hi.as_slice())];
                while let Some(ReadKey::Seek { table: next, lo, hi }) = keys.peek().copied() {
                    if next != table { break; }
                    bounds.push((lo.as_slice(), hi.as_slice()));
                    keys.next();
                }
                let ranges = bounds.iter().map(|(lo, hi)| byte_range(lo, hi)).collect::<Result<Vec<_>>>()?;
                let seeks: Vec<_> = ranges.iter().map(|range| KeySeek { range, reverse: false, wanted: None }).collect();
                let sought = reader.seek(table, &seeks, &|_: &[StoredEvent]| true, SeekVersions::Retained, None, &mut |event| charge.event(event)).await?;
                for ((lo, hi), entries) in bounds.into_iter().zip(sought.entries) {
                    let entries = entries.into_iter().map(|(id, events)| (id_bytes(id), events)).collect();
                    set.seeks.insert((table.clone(), lo.to_vec(), hi.to_vec()), entries);
                }
            }
            ReadKey::Count { table, range: range @ CountRange::TotalClearance { identity, generation, scope, token, at } } => {
                let index = reader.snapshot.total_clearance()?;
                let section = SectionKey { table: table.clone(), identity: *identity, generation: *generation };
                let entry = if summary_at_cut && reader.at_head { index.section(&section) } else { None }
                    .ok_or_else(|| crate::index::section_missing(table))?;
                let support = entry.support(scope, rtdb_value::labels::ReaderScopeToken(*token), *at);
                charge.hold(std::mem::size_of::<GroupSupport>().saturating_add(scope.len()))?;
                set.clearance.insert((table.clone(), range.clone()), support);
            }
            ReadKey::Count { table, range: range @ CountRange::TotalClearanceSeed { identity, generation } } => {
                let key = SectionKey { table: table.clone(), identity: *identity, generation: *generation };
                let section = crate::index::materialize_total_clearance(&reader.snapshot, storage, &key, at.basis.position(), &reader.memory).await?;
                set.clearance_seeds.insert((table.clone(), range.clone()), section);
            }
            ReadKey::Count { table, range } => {
                set.counts.insert((table.clone(), range.clone()), reader.count(table, range).await?);
            }
            ReadKey::Receipt { anchor, namespace, key } => {
                let table = receipts_table();
                let iid = reader.snapshot.iids(&table).at(*anchor, &anchored_receipt_id(*anchor, *namespace, key));
                let events = reader.events(&table, (iid, iid), &mut |event| charge.event(event)).await?;
                set.receipts.insert((*anchor, *namespace, key.clone()), ReceiptRead { iid, events, at: at.system_time });
            }
            ReadKey::BatchTime { pos } => {
                let time = reader.batch_time(head, *pos, &mut |event| charge.event(event)).await?;
                set.batch_times.insert(*pos, time);
            }
            ReadKey::CutTime { pos } => {
                let time = reader.batch_time(head, *pos, &mut |event| charge.event(event)).await?;
                set.cut_times.insert(*pos, time);
            }
            ReadKey::Coverage { table, identity, generation } => {
                // Read from the signed sections alone, files and live segments, at the cut: no row is read.
                let section = SectionKey { table: table.clone(), identity: *identity, generation: *generation };
                let bytes = (std::mem::size_of::<((TableRef, [u8; 32], u64), crate::index::SectionCoverage)>() * 2)
                    .saturating_add(table.schema.len()).saturating_add(table.table.len());
                charge.hold(bytes)?;
                let coverage = if summary_at_cut && reader.at_head && reader.snapshot.holds_total_clearance(&section) {
                    crate::index::SectionCoverage { held: 1, missing: 0, owners: 1, stalled: None }
                } else {
                    if !head.unresident([table]).is_empty() {
                        return Err(Anomaly::from_code(crate::errors::READ_SET_CUT, "Coverage requires the resident table catalog at the decision basis"));
                    }
                    crate::index::section_coverage(&reader.snapshot, &section, at.basis.position())
                };
                set.coverages.insert((table.clone(), *identity, *generation), coverage);
            }
            // The unit scopes are the owner's fold state (SHARD-v2 §5.1): read from the head's placement map. A decision reads
            // them at the head it decides over; a participant held at `v` folds nothing above `v − 1` before it answers.
            ReadKey::Anchor { unit } => {
                charge.hold(std::mem::size_of::<(rtdb_value::unit_digest::UnitAnchorKey, Option<crate::history::UnitAnchor>)>() * 2)?;
                set.anchors.insert(*unit, head.shard_placement().unit_scopes().anchor(unit).cloned());
            }
            ReadKey::Marker { unit, cell } => {
                charge.hold(std::mem::size_of::<(([u8; 32], rtdb_value::cell::Cell), bool)>() * 2)?;
                let marked = head.shard_placement().unit_scopes().is_marked(unit, crate::history::registered_place(*cell));
                set.markers.insert((*unit, *cell), marked);
            }
            ReadKey::BindingPremise { point, carrier } => {
                charge.hold(std::mem::size_of::<((BindingPoint, Cell), Option<BoundUnit>)>() * 2)?;
                let premise = head.shard_placement().unit_scopes().binding_at(point, carrier.place());
                set.binding_premises.insert((*point, *carrier), premise);
            }
        }
    }
    set.bytes = charge.bytes;
    Ok(set)
}

/// Read the batch's own position together with its time without changing the existing time-only read sets.
pub(super) async fn batch_coordinate(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, pos: u64, admission: &mut Admission,
) -> Result<Option<(u64, Timestamp)>> {
    let memory = Arc::clone(admission.reservation_mut().budget());
    let reader = Reader::new(head, storage, head.cut(), memory)?;
    let mut charge = Charge { admission, bytes: 0 };
    reader.batch(head, pos.min(head.cut().basis.position()), &mut |event| charge.event(event)).await?
        .map(|(iid, time)| {
            let position = batch_pos(iid).ok_or_else(|| Anomaly::from_code(
                crate::errors::QUERY_BASIS, "The retained batch row lacks a version coordinate",
            ))?;
            Ok((position, time))
        }).transpose()
}

/// Resolves the labels of the exact signed document versions selected by a bitemporal read.
/// The held snapshot supplies fork caps, erasures and private writes.
pub async fn label_index_versions(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    table: &TableRef, label_column: &str,
    mut versions: BTreeSet<rtdb_index::projection::VersionId>,
    visibility: &rtdb_value::labels::ReadVisibility, cancellation: &CancellationToken,
) -> Result<BTreeMap<rtdb_index::projection::VersionId, rtdb_index::text::epochs::TextLabel>> {
    if versions.is_empty() { return Ok(BTreeMap::new()); }
    let _reservation = memory.reserve(versions.len().saturating_mul(96))?;
    let iids: Vec<_> = versions.iter().map(|version| Iid(version.iid)).collect::<BTreeSet<_>>().into_iter().collect();
    let reader = Reader::whole(snapshot.clone(), storage, Arc::clone(memory));
    let visibility_column = rtdb_value::labels::Visibility { column: label_column.to_owned() };
    let mut admitted = BTreeMap::new();
    reader.visit_selected(table, EventSelection::Selected(&iids), Some(&[label_column.to_owned()]), &mut |event| {
        if cancellation.is_cancelled() {
            return Err(Anomaly::from_code(crate::errors::CANCELLED, "Text statistics read cancelled"));
        }
        let version = crate::index::derive::version_of(&event);
        if let StoredOperation::Put(cells) = &event.operation
            && versions.remove(&version)
        {
            let label = visibility_column.label(cells);
            if visibility.admits_winner(true, label).map_err(Anomaly::from)? {
                admitted.insert(version, label.map(|label| snapshot.lineage_keys().text_statistics_label(label)));
            }
        }
        Ok(())
    }).await?;
    if !versions.is_empty() { return Err(crate::index::section_missing(table)); }
    Ok(admitted)
}

/// Selected retained versions of a binary-keyed table, including versions in historical files.
/// Whole-entity erases accompany selected puts so a caller cannot recover a put the erase covered.
pub async fn retained_table_history(
    head: &crate::HeadState, storage: &Arc<BufferPool>, table: &TableRef, admission: &mut Admission,
    select: impl Fn(&StructFields<Value>) -> Result<bool> + Send + Sync,
) -> Result<Vec<(Vec<u8>, Vec<StoredEvent>)>> {
    let resident = head.make_resident(std::slice::from_ref(table)).await?;
    let reader = Reader::history(&resident, storage, Arc::clone(admission.reservation_mut().budget()))?;
    let mut charge = Charge { admission, bytes: 0 };
    let mut rows = BTreeMap::<Iid, (Option<Vec<u8>>, Vec<StoredEvent>)>::new();
    reader.visit(table, (Iid::MIN, Iid::MAX), &mut |event| {
        let key = match &event.operation {
            StoredOperation::Put(cells) if select(cells)? => {
                Some(cells.get("_id").and_then(key_bytes).ok_or_else(|| unordered_id(table))?)
            }
            StoredOperation::Erase => None,
            _ => return Ok(()),
        };
        charge.event(&event)?;
        let row = rows.entry(event.iid).or_default();
        if row.0.is_none() {
            row.0 = key.map(<[u8]>::to_vec);
        }
        row.1.push(event);
        Ok(())
    }).await?;
    Ok(rows.into_values().filter_map(|(key, mut events)| {
        newest_first(&mut events);
        Some((key?, events))
    }).collect())
}

/// Every entity of `table` that some version at or below `head`'s cut put under one of `iids`, at any system or valid
/// time: deleted entities and those only a historical file holds included, those the lineage's erasures already hide
/// excepted. Every event matched is charged to `admission`.
pub async fn entities_ever(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, iids: &BTreeSet<Iid>, admission: &mut Admission,
) -> Result<BTreeMap<Iid, EntityId>> {
    let named = BTreeSet::from([table.clone()]);
    let missing = head.unresident(&named);
    let resident;
    let head = if missing.is_empty() { head } else {
        resident = head.make_resident(&missing).await?;
        &resident
    };
    let reader = Reader::history(head, storage, Arc::clone(admission.reservation_mut().budget()))?;
    let mut charge = Charge { admission, bytes: 0 };
    let mut found = BTreeMap::<Iid, EntityId>::new();
    let identity_column = ["_id".to_owned()];
    for iid in iids {
        reader.visit_selected(table, EventSelection::Span(*iid, *iid), Some(&identity_column), &mut |event| {
            let StoredOperation::Put(cells) = &event.operation else { return Ok(()) };
            let Some(id) = cells.get("_id") else { return Ok(()) };
            if !found.contains_key(&event.iid) {
                charge.event(&event)?;
                found.insert(event.iid, id.owned_entity_id()?);
            }
            Ok(())
        }).await?;
    }
    Ok(found)
}

/// The entities of `table` that one of `iids` names, as [`entities_ever`] finds them, each with its value of the
/// `locality` column as the put that named it holds it: the locality value of a row of a table placed by that column
/// (SHARD-v1 §7). `None` where no `locality` is asked for, or where that put holds it null, absent or of a type no id
/// takes.
pub async fn located_entities_ever(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, locality: Option<&str>, iids: &BTreeSet<Iid>,
    admission: &mut Admission,
) -> Result<BTreeMap<Iid, (EntityId, Option<EntityId>)>> {
    let named = BTreeSet::from([table.clone()]);
    let missing = head.unresident(&named);
    let resident;
    let head = if missing.is_empty() { head } else {
        resident = head.make_resident(&missing).await?;
        &resident
    };
    let reader = Reader::history(head, storage, Arc::clone(admission.reservation_mut().budget()))?;
    let mut charge = Charge { admission, bytes: 0 };
    let mut found = BTreeMap::<Iid, (EntityId, Option<EntityId>)>::new();
    let columns: Vec<String> = std::iter::once("_id".to_owned()).chain(locality.map(str::to_owned)).collect();
    let located = |cells: &StructFields<Value>| locality.and_then(|column| cells.get(column)?.owned_entity_id().ok());
    for iid in iids {
        reader.visit_selected(table, EventSelection::Span(*iid, *iid), Some(columns.as_slice()), &mut |event| {
            let StoredOperation::Put(cells) = &event.operation else { return Ok(()) };
            let Some(id) = cells.get("_id") else { return Ok(()) };
            if !found.contains_key(&event.iid) {
                charge.event(&event)?;
                found.insert(event.iid, (id.owned_entity_id()?, located(cells)));
            }
            Ok(())
        }).await?;
    }
    Ok(found)
}

/// The physical population a complete scan of `table` at `at` reads, from the catalog alone: every version of every
/// file and live segment the read sees, whatever its bounds, page limit or continuation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableWork {
    pub files: u64,
    /// The versions those files and segments hold, obsolete ones included. `None` when a file's catalog entry records
    /// no row count, or when a file is read masked (SHARD-v2 R60 P1 §5): its recorded count holds rows of cells it is not
    /// read at, so it answers nothing.
    pub versions: Option<u64>,
}

/// The [`TableWork`] of a [`ReadKey::Range`] over `table` at `at`, read off `head`, which has to hold `table` resident.
pub fn range_work(head: &impl ReadBasis, table: &TableRef, at: Cut) -> Result<Option<TableWork>> {
    if !head.unresident([table]).is_empty() {
        return Err(Anomaly::from_code(crate::errors::RANGE_WORK_UNRESIDENT, "A range's work is read off a head that holds its table"));
    }
    let (snapshot, _, at_head) = view_at(head, at)?;
    let files = files_at(&snapshot, at_head, table, None);
    let segments = snapshot.iter_segments(table).map(|segment| u64::from(segment.row_count())).sum::<u64>();
    let versions = files.iter().try_fold(segments, |total, trie| {
        if !trie.answers_from_metadata() { return None; }
        let rows = u64::try_from(trie.metadata.as_ref()?.row_count?).ok()?;
        total.checked_add(rows)
    });
    Ok(Some(TableWork { files: files.len() as u64, versions }))
}

/// One range of entity ids a seek walks in their order, ascending, or descending with `reverse`, until `wanted` of its
/// entries count, or to its end without.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeySeek<'a> {
    pub range: &'a TypedRange,
    pub reverse: bool,
    pub wanted: Option<usize>,
}

impl KeySeek<'_> {
    /// The range as payload bounds `[lo, hi)` within one type whose ids are bytes, string or binary, an empty `hi`
    /// unbounded within it: the bounds the pages' raw `_id` byte bounds are compared with. `None` for a range across
    /// types, which those bounds cannot order.
    fn payload(&self) -> Option<(&[u8], &[u8])> {
        let (&tag, lo) = self.range.start().split_first()?;
        let tag_of = |id: EntityId| id.handle_parts(&mut [0; 8]).0;
        let (string, binary) = (tag_of(EntityId::String(String::new())), tag_of(EntityId::Binary(Vec::new())));
        if tag != string && tag != binary { return None; }
        let hi: &[u8] = match self.range.end().map(<[u8]>::split_first) {
            None if tag == binary => &[],
            Some(Some((&end, hi))) if end == tag && !hi.is_empty() => hi,
            Some(Some((&end, []))) if end == tag + 1 => &[],
            _ => return None,
        };
        Some((lo, hi))
    }

    /// The typed key and entity a put with `id` nominates in this range, if any. An id outside it that is not bytes
    /// refuses [`crate::errors::UNORDERED_ID`]: a byte range does not order it.
    fn nominee(&self, table: &TableRef, id: &Value, iid: Iid) -> Result<Option<(Vec<u8>, Iid)>> {
        let id = id.owned_entity_id()?;
        if self.range.contains(&id) { return Ok(Some((id.handle_bytes(), iid))); }
        match id {
            EntityId::String(_) | EntityId::Binary(_) => Ok(None),
            _ => Err(unordered_id(table)),
        }
    }

    fn meets(&self, keys: Option<&(Vec<u8>, Vec<u8>)>) -> bool {
        let Some((lo, hi)) = self.payload() else { return true };
        keys.is_none_or(|(min, max)| rtdb_format::metadata::byte_bounds_meet((min.as_slice(), max.as_slice()), lo, hi))
    }

    /// Pages in the order the walk reads them: those without bounds first, then by the bound the walk approaches from.
    fn page_order(&self, left: Option<&(Vec<u8>, Vec<u8>)>, right: Option<&(Vec<u8>, Vec<u8>)>) -> std::cmp::Ordering {
        match (left, right) {
            (None, None) => std::cmp::Ordering::Equal,
            (None, Some(_)) => std::cmp::Ordering::Less,
            (Some(_), None) => std::cmp::Ordering::Greater,
            (Some((left_min, left_max)), Some((right_min, right_max))) =>
                if self.reverse { right_max.cmp(left_max) } else { left_min.cmp(right_min) },
        }
    }

    /// Whether no page from `following` on can hold a key at or before the typed `key` in the walk's direction.
    /// Page bounds are prefixes of payloads, so they are compared against the key payload's own prefix; a range across
    /// types settles nothing before its last page.
    fn settled(&self, key: &[u8], following: Option<Option<&(Vec<u8>, Vec<u8>)>>) -> bool {
        if self.payload().is_none() { return following.is_none(); }
        let payload = key.get(1..).unwrap_or_default();
        let key = &payload[..payload.len().min(rtdb_format::metadata::BYTE_BOUND_PREFIX)];
        match following {
            None => true,
            Some(None) => false,
            Some(Some((min, max))) => if self.reverse { max.as_slice() < key } else { min.as_slice() > key },
        }
    }
}

fn next_live_key<'a>(
    runs: &mut [std::iter::Peekable<impl Iterator<Item = (&'a [u8], Iid)>>], reverse: bool,
) -> Option<(usize, &'a [u8], Iid)> {
    runs.iter_mut().enumerate().filter_map(|(run, keys)| {
        keys.peek().map(|&(key, iid)| (run, key, iid))
    }).min_by(|(_, left, _), (_, right, _)| {
        if reverse { right.cmp(left) } else { left.cmp(right) }
    })
}

const SEEK_HISTORY_BATCH: usize = 256;

/// What a seek decoded of one table: the distinct data pages it read, and the versions those pages and the table's live
/// segments hold.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OrderedWork {
    pub pages: u64,
    pub versions: u64,
}

/// Each seek's entries in its direction, the uncounted ones included, and what reading them decoded.
#[derive(Debug)]
pub struct RangeSeek {
    pub entries: Vec<Vec<(EntityId, Vec<StoredEvent>)>>,
    pub work: OrderedWork,
}

/// Walks each of `seeks` over `table` at `at` in id order, reading off `head`, which has to hold `table` resident.
/// Typed binary seeks nominate live identities from the snapshot's ordered key ranges. Other live seeks read the
/// segments whole. Of each file only the pages whose `_id` byte bounds meet a range nominate keys, in the order of those
/// bounds, where the range lies within one type of byte ids, and every page otherwise. A nominated key resolves, its history read from the pages whose IID bounds may hold it,
/// once no page left unread can hold a key before it; a seek stops once `wanted` of its resolved histories `count`.
/// A resolved history holds the versions a read at `at` sees (`visible::VisibleHistory`): a version a newer one
/// already read supersedes in every valid instant, or a newer erase ends, is neither held nor charged, so a key's cost
/// follows its visible timeline, not how often it was written. Every version held is charged to `admission`.
pub async fn seek_ranges(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, at: Cut, seeks: &[KeySeek<'_>],
    counts: &(dyn Fn(&[StoredEvent]) -> bool + Send + Sync), admission: &mut Admission,
) -> Result<RangeSeek> {
    seek_at(head, storage, table, at, seeks, counts, None, admission).await
}

/// One ordered window of storage keys. Every nominated identity counts against
/// the window, including those with no surviving version at the cut.
pub async fn seek_row_window(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, at: Cut,
    range: &TypedRange, reverse: bool, wanted: std::num::NonZeroUsize, allowance: &mut RowWindowAllowance,
    admission: &mut Admission,
) -> Result<RangeSeek> {
    let seeks = [KeySeek { range, reverse, wanted: Some(wanted.get()) }];
    seek_at(head, storage, table, at, &seeks, &|_| true, Some(allowance), admission).await
}

/// A prefix of one ownership run with complete histories for the examined IIDs.
pub struct IidWindow {
    pub histories: Vec<(Iid, Vec<StoredEvent>)>,
    /// First cell left for the next page, absent when this run was exhausted.
    pub next: Option<u64>,
}

/// Resolves a physical-IID prefix at one retained cut, without splitting any cell.
pub async fn seek_iid_window(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, at: Cut,
    cells: rtdb_value::cell::CellRange, target: std::num::NonZeroUsize, admission: &mut Admission,
) -> Result<IidWindow> {
    const MAX_CELL_ROWS: usize = 4096;
    if target.get() > MAX_CELL_ROWS { return Err(row_window_exhausted()); }
    if at != head.cut() {
        head.check_not_undone(at.basis.position())?;
    }
    if !head.unresident([table]).is_empty() {
        return Err(Anomaly::from_code(crate::errors::RANGE_SEEK_UNRESIDENT, "An IID window needs a resident table"));
    }
    let reader = Reader::new(head, storage, at, Arc::clone(admission.reservation_mut().budget()))?;
    let Some(entry) = reader.snapshot.table_entry(table) else { return Ok(IidWindow { histories: Vec::new(), next: None }); };
    let lo = Iid((u128::from(cells.start) << 64).to_be_bytes());
    let hi = Iid(((cells.end_wide() - 1) << 64 | u128::from(u64::MAX)).to_be_bytes());
    let selection = EventSelection::Span(lo, hi);
    let tries: Vec<_> = reader.files(table, None).into_iter().filter(|trie| {
        trie.iids.is_none_or(|iids| {
            let (lo, hi) = iids.bounds();
            selection.meets(lo, hi)
        })
    }).collect();
    let mut keyed = Vec::with_capacity(tries.len());
    for trie in &tries {
        keyed.push(super::page_reader::KeyedTrie::open(storage, &reader.memory, &entry.slug, trie).await?);
    }

    let wanted = target.get() + 1;
    let mut iids = reader.iid_prefix(table, (lo, hi), &tries, &mut keyed, wanted).await?;
    let next = if iids.len() < wanted {
        None
    } else {
        let first = iids[0].cell();
        let boundary = iids[target.get()].cell();
        if first == boundary {
            // A dense first cell is indivisible, even when the caller's target is one.
            let (cell_lo, cell_hi) = (Iid((u128::from(first) << 64).to_be_bytes()),
                Iid(((u128::from(first) << 64) | u128::from(u64::MAX)).to_be_bytes()));
            iids = reader.iid_prefix(table, (cell_lo, cell_hi), &tries, &mut keyed, MAX_CELL_ROWS + 1).await?;
            if iids.len() > MAX_CELL_ROWS {
                return Err(row_window_exhausted());
            }
            first.checked_add(1).filter(|next| u128::from(*next) < cells.end_wide())
        } else {
            iids.truncate(iids.partition_point(|iid| iid.cell() < boundary));
            Some(boundary)
        }
    };
    if iids.is_empty() { return Ok(IidWindow { histories: Vec::new(), next }); }
    let mut decoded = BTreeMap::new();
    let mut charge = Charge { admission, bytes: 0 };
    let histories = reader.seek_histories(table, &tries, &mut keyed, &iids, &mut decoded, SeekVersions::Visible,
        None, &mut |event| charge.event(event)).await?;
    Ok(IidWindow { histories: iids.into_iter().zip(histories).collect(), next })
}

/// One page's work across its storage ranges. The default trie block is the
/// allowance for overfetch; layouts requiring more work refuse before decoding.
pub struct RowWindowAllowance {
    unread: usize,
    unretained: usize,
    unexamined_history: usize,
}

impl RowWindowAllowance {
    pub fn new(limit: std::num::NonZeroUsize) -> Self {
        let rows = limit.get().saturating_add(rtdb_format::trie::TrieConfig::default().page_limit());
        Self { unread: rows, unretained: rows, unexamined_history: rows }
    }

    fn read(&mut self, rows: usize) -> Result<()> {
        self.unread = self.unread.checked_sub(rows).ok_or_else(row_window_exhausted)?;
        Ok(())
    }

    fn retain(&mut self) -> Result<()> {
        self.unretained = self.unretained.checked_sub(1).ok_or_else(row_window_exhausted)?;
        Ok(())
    }

    fn examine_history_header(&mut self) -> Result<()> {
        self.unexamined_history = self.unexamined_history.checked_sub(1).ok_or_else(row_window_exhausted)?;
        Ok(())
    }
}

fn row_window_exhausted() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::ROW_PAGE_UNBOUNDED, "The row window cannot be resolved within one page's storage allowance")
}

async fn seek_at(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, at: Cut, seeks: &[KeySeek<'_>],
    counts: &(dyn Fn(&[StoredEvent]) -> bool + Send + Sync), allowance: Option<&mut RowWindowAllowance>,
    admission: &mut Admission,
) -> Result<RangeSeek> {
    if at != head.cut() {
        head.check_not_undone(at.basis.position())?;
    }
    if !head.unresident([table]).is_empty() {
        return Err(Anomaly::from_code(crate::errors::RANGE_SEEK_UNRESIDENT, "A range is sought on a head that holds its table"));
    }
    let reader = Reader::new(head, storage, at, Arc::clone(admission.reservation_mut().budget()))?;
    let mut charge = Charge { admission, bytes: 0 };
    reader.seek(table, seeks, counts, SeekVersions::Visible, allowance, &mut |event| charge.event(event)).await
}

/// The snapshot a read at `cut` sees, the cut's position, and whether the cut is the head's.
fn view_at(head: &impl ReadBasis, cut: Cut) -> Result<(Snapshot, i64, bool)> {
    let position = i64::try_from(cut.basis.position())
        .map_err(|_| Anomaly::from_code(crate::errors::QUERY_BASIS, "SQL does not support this log position"))?;
    let at_head = head.snapshot().tx_basis().is_none_or(|basis| position >= basis.tx_id.0);
    let snapshot = if at_head { head.snapshot().clone() } else { head.snapshot().clone().with_system_time_cap(Some(cut.system_time))? };
    Ok((snapshot, position, at_head))
}

/// The live files holding `iid`, or all of them: at the head a historical file holds no version with an open system time,
/// unless a fork's cap hides the version that closed it.
fn files_at<'s>(snapshot: &'s Snapshot, at_head: bool, table: &TableRef, iid: Option<Iid>) -> Vec<&'s CatalogTrie> {
    snapshot.trie_entries(table).into_iter().filter(|trie| {
        (!at_head || trie.key.level() == 0 || trie.key.recency().is_none() || trie.fork_cap.is_some())
            && iid.is_none_or(|iid| rtdb_format::metadata::iid_path::path_contains(trie.key.part(), iid))
    }).collect()
}

/// The projected basis of `cut` under `scope`: how many batches at or below it wrote a label the scope reads.
pub async fn projected_basis(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cut: Cut, scope: &LabelScope,
) -> Result<u64> {
    let reader = Reader::new(head, storage, cut, Arc::clone(memory))?;
    let mut visible = 0u64;
    reader.visit(&batches_table(), (Iid::MIN, batch_iid(cut.basis.position())), &mut |event| {
        if let StoredOperation::Put(cells) = &event.operation
            && labels_meet(cells.get("labels"), &scope.read)
        {
            visible = visible.saturating_add(1);
        }
        Ok(())
    }).await?;
    Ok(visible)
}

struct Charge<'a> {
    admission: &'a mut Admission,
    bytes: usize,
}

impl Charge<'_> {
    fn event(&mut self, event: &StoredEvent) -> Result<()> {
        self.hold(event_bytes(event)?)
    }

    fn hold(&mut self, more: usize) -> Result<()> {
        let reservation = self.admission.reservation_mut();
        let target = reservation.bytes().checked_add(more).ok_or_else(|| crate::catalog::WritePressure::UnpublishedBytes.into_anomaly())?;
        reservation.grow_to(target).map_err(|error| {
            if error.is(&Kind::Busy(BusyKind::ResourceExhausted)) { crate::catalog::WritePressure::UnpublishedBytes.into_anomaly() } else { error }
        })?;
        self.bytes = self.bytes.saturating_add(more);
        Ok(())
    }
}

const EVENT_OVERHEAD: usize = 128;

fn event_bytes(event: &StoredEvent) -> Result<usize> {
    let document = match &event.operation {
        StoredOperation::Put(cells) => Value::document_retained_bytes(cells)?,
        StoredOperation::Delete | StoredOperation::Erase | StoredOperation::Redacted => 0,
    };
    Ok(document.saturating_add(event.entity_key.as_ref().map_or(0, |key| key.len())).saturating_add(EVENT_OVERHEAD))
}

type Visit<'v> = dyn FnMut(StoredEvent) -> Result<()> + Send + 'v;
type ChargeEvent<'v> = dyn FnMut(&StoredEvent) -> Result<()> + Send + 'v;
type RangeEntries = Vec<(Vec<u8>, Vec<StoredEvent>)>;

pub async fn rebuild_census(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    cut: Cut, register: rtdb_format::census::CensusRegister,
) -> Result<crate::census::CensusFold> {
    use crate::{census};

    let masks = crate::read::masks(head);
    let head = head.with_lineage_erasures(masks);
    let mut census = census::CensusFold::empty(register);
    census.advance(cut.system_time)?;
    let tables = head.catalog().tables().chain(head.snapshot().table_names()).collect::<BTreeSet<_>>();
    for table in tables {
        if !census::includes(table) || head.catalog().retirement(table).is_some() { continue; }
        let definition = head.meta.definition_at_version(table, cut.basis.version());
        if definition.is_some_and(|definition| definition.dropped) { continue; }
        let generation = definition.map_or(0, |definition| definition.generation);
        let resident = head.make_resident(std::slice::from_ref(table)).await?;
        let reader = Reader::history(&resident, storage, Arc::clone(memory))?;
        let table_id = census::table_id(head.snapshot().lineage_keys(), table);
        let mut spans = vec![(0u128, u128::MAX)];
        while let Some((lower, upper)) = spans.pop() {
            let mut events = Vec::new();
            let mut held = 4096_usize;
            let mut scratch = memory.reserve(held)?;
            let range = (Iid(lower.to_be_bytes()), Iid(upper.to_be_bytes()));
            let visited = reader.visit(table, range, &mut |event| {
                if !matches!(event.operation, StoredOperation::Erase) && (event.system_from > cut.system_time
                    || event.position.is_some_and(|position| u64::try_from(position.transaction.0).is_ok_and(|at| at > cut.basis.position())))
                {
                    return Ok(());
                }
                if matches!(event.operation, StoredOperation::Put(_)) && generation > 0
                    && rtdb_format::event::written_basis(&event).is_none_or(|basis| basis.position() < generation)
                {
                    return Ok(());
                }
                held = held.saturating_add(event_bytes(&event)?);
                grow(&mut scratch, held)?;
                events.push(event);
                Ok(())
            }).await;
            if visited.as_ref().is_err_and(|error| error.is(&Kind::Busy(BusyKind::ResourceExhausted))) && lower < upper {
                let middle = lower + (upper - lower) / 2;
                spans.extend([(middle + 1, upper), (lower, middle)]);
                continue;
            }
            visited?;
            events.sort_unstable_by_key(|event| (event.iid, event.header().precedence()));
            for event in events {
                census.apply_event(table, definition, table_id, cut.system_time, event)?;
            }
        }
    }
    Ok(census)
}

/// Reads the folded row-deadline slots live at `cut`, applying every restore cap and lineage erasure.
pub async fn folded_row_deadlines(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cut: Cut,
) -> Result<BTreeMap<rtdb_history::row_deadline::RowAddress, BTreeMap<String, rtdb_history::row_deadline::Armed>>> {
    use crate::row_deadlines::{ROW_DEADLINE_VALUE_COLUMN, SlotWrite, decode_folded_row_deadline, live_folded_slots, row_deadlines_table};

    let table = row_deadlines_table();
    if !head.catalog().tables().any(|existing| *existing == table) && !head.snapshot().contains_table(&table) {
        return Ok(BTreeMap::new());
    }
    let masks = crate::read::masks(head);
    let head = head.with_lineage_erasures(Arc::clone(&masks));
    let resident = head.make_resident(std::slice::from_ref(&table)).await?;
    let reader = Reader::history(&resident, storage, Arc::clone(memory))?;
    let mut entries = Vec::new();
    let mut spans = vec![(0u128, u128::MAX)];
    while let Some((lower, upper)) = spans.pop() {
        let mut events = Vec::new();
        let mut held = 4096_usize;
        let mut scratch = memory.reserve(held)?;
        let range = (Iid(lower.to_be_bytes()), Iid(upper.to_be_bytes()));
        let visited = reader.visit(&table, range, &mut |event| {
            if !matches!(event.operation, StoredOperation::Erase) && (event.system_from > cut.system_time
                || event.position.is_some_and(|position| u64::try_from(position.transaction.0).is_ok_and(|at| at > cut.basis.position())))
            {
                return Ok(());
            }
            held = held.saturating_add(event_bytes(&event)?);
            grow(&mut scratch, held)?;
            events.push(event);
            Ok(())
        }).await;
        if visited.as_ref().is_err_and(|error| error.is(&Kind::Busy(BusyKind::ResourceExhausted))) && lower < upper {
            let middle = lower + (upper - lower) / 2;
            spans.extend([(middle + 1, upper), (lower, middle)]);
            continue;
        }
        visited?;
        events.sort_unstable_by_key(|event| (event.iid, event.header().precedence()));
        let mut latest_by_iid: BTreeMap<Iid, StoredEvent> = BTreeMap::new();
        for event in events {
            latest_by_iid.insert(event.iid, event);
        }
        for event in latest_by_iid.into_values() {
            if !event.valid_time.contains(cut.system_time) { continue; }
            let StoredOperation::Put(cells) = &event.operation else { continue; };
            let Some(Value::Binary(bytes)) = cells.get(ROW_DEADLINE_VALUE_COLUMN) else { continue; };
            entries.push((SlotWrite::from(event.header()), decode_folded_row_deadline(bytes)?));
        }
    }
    let armed_at: BTreeMap<_, _> = entries.iter().filter_map(|(at, entry)| match entry {
        crate::row_deadlines::FoldedRowDeadline::Armed { row, role, .. } => Some(((row.clone(), role.clone()), *at)),
        _ => None,
    }).collect();
    let mut rows = BTreeMap::new();
    let census = head.meta.census_fold();
    for (row, mut slots) in live_folded_slots(entries) {
        if head.catalog().retirement(&row.table).is_some()
            || head.meta.definition_at_version(&row.table, cut.basis.version()).is_some_and(|def| def.dropped)
        {
            continue;
        }
        let id = head.deadline_row_ids(&row)?;
        if cut.basis == head.cut().basis && census.time() == cut.system_time && !census.visible_row(id) { continue; }
        let ledger = masks.boundaries(&row.table).and_then(|rows| rows.get(&id.1));
        slots.retain(|role, _| {
            let Some(at) = armed_at.get(&(row.clone(), role.clone())) else { return true; };
            let (time, version) = at.coordinate();
            let source = rtdb_fold_core::erasure::EraseMark { time, version, ordinal: 0 };
            let erased = match ledger {
                Some(boundaries) => boundaries.iter().any(|boundary| {
                    head.meta.ledger_erase_slot(boundary, source) == Some(rtdb_fold_core::erasure::Slot::Erased)
                }),
                None => masks.table(&row.table).and_then(|erased| erased.mark(id.1))
                    .is_some_and(|erase| erase.covers(time, version, 0)),
            };
            !erased
        });
        if !slots.is_empty() { rows.insert(row, slots); }
    }
    Ok(rows)
}

/// Rebuilds one table's inherited events at the exact cut.
pub async fn filtered_fork_rows(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    table: &TableRef, filter: &ForkFilter, position: u64, time: Timestamp,
) -> Result<crate::live::LiveTable> {
    use crate::live::{IndexBatch, LiveTable, TableWrite};
    use rtdb_format::trie::TrieConfig;

    filter.check()?;
    let resident = head.make_resident(std::slice::from_ref(table)).await?;
    let reader = Reader::history(&resident, storage, Arc::clone(memory))?;
    let span = EventSelection::Span(Iid::MIN, Iid::MAX);
    let at_cut = |event: &StoredEvent| {
        event.system_from <= time && event.position.is_none_or(|event| u64::try_from(event.transaction.0).is_ok_and(|at| at <= position))
    };
    let mut scratch = memory.reserve(4096)?;
    let mut held = 4096_usize;
    let mut iids = BTreeSet::new();
    let batch_times = *table == batches_table();
    if !batch_times {
        reader.visit_selected(table, span, Some(&["_id".to_owned()]), &mut |event| {
            if at_cut(&event)
                && let StoredOperation::Put(cells) = &event.operation
                && binary_cell(cells.get("_id")).is_some_and(|key| filter.contains(table, key))
                && !iids.contains(&event.iid)
            {
                held = held.saturating_add(64);
                grow(&mut scratch, held)?;
                iids.insert(event.iid);
            }
            Ok(())
        }).await?;
        if iids.is_empty() {
            return Ok(LiveTable::new(table.clone(), TrieConfig::default()));
        }
    }

    grow(&mut scratch, held.saturating_add(iids.len().saturating_mul(size_of::<Iid>())))?;
    let iids = iids.into_iter().collect::<Vec<_>>();
    let selected = if batch_times { span } else { EventSelection::Selected(&iids) };
    let mut events = Vec::new();
    reader.visit_selected(table, selected, None, &mut |mut event| {
        if at_cut(&event) {
            held = held.saturating_add(event_bytes(&event)?);
            grow(&mut scratch, held)?;
            event.recency = None;
            events.push(event);
        }
        Ok(())
    }).await?;
    newest_first(&mut events);
    events.reverse();
    let mut rows = LiveTable::new(table.clone(), TrieConfig::default());
    for batch in events.chunk_by(|left, right| left.system_from == right.system_from) {
        let columns = IndexBatch::inferred_event_put_types(batch).unwrap_or_default();
        let copied = IndexBatch::copy_events(batch, &columns, memory)?;
        rows = rows.append(&TableWrite::new(columns, Some(copied)), batch[0].system_from)?;
    }
    Ok(rows)
}

/// What one segment's index sections are derived again from (round-27 E1 repair, `dev/architecture/index.md`): every event
/// the file or live segment holds, as every read takes it (under its fork cap and the lineage's erase masks), and each of their rows'
/// whole retained history in the snapshot, newest first, which holds the versions the file's events retract.
pub struct SectionRows {
    pub events: Vec<StoredEvent>,
    pub histories: BTreeMap<Iid, Vec<StoredEvent>>,
    _charge: Arc<MemoryReservation>,
}

/// Streams disjoint IID groups of a file and their complete retained histories.
/// A group that cannot be admitted is split without carrying its allocations into the next attempt.
pub fn file_row_groups<'a>(
    snapshot: &'a Snapshot, storage: &'a Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    table: &'a TableRef, trie: &'a CatalogTrie, cancellation: &CancellationToken,
) -> impl futures::Stream<Item = Result<SectionRows>> + use<'a> {
    let mut reader = Reader::whole(snapshot.clone(), storage, Arc::clone(memory));
    reader.cancellation = cancellation.clone();
    let (lo, hi) = trie.iids.map_or((Iid::MIN, Iid::MAX), rtdb_format::IidPrefixRange::bounds);
    let bounds = (u128::from_be_bytes(lo.0), u128::from_be_bytes(hi.0));
    futures::stream::try_unfold((reader, vec![bounds]), move |(reader, mut pending)| async move {
        while let Some((lo, hi)) = pending.pop() {
            if reader.cancellation.is_cancelled() {
                return Err(Anomaly::from_code(crate::errors::QUERY_CANCELLED, "Index section derivation was cancelled"));
            }
            let span = EventSelection::Span(Iid(lo.to_be_bytes()), Iid(hi.to_be_bytes()));
            let rows_budget = if lo == hi {
                Arc::clone(&reader.memory)
            } else {
                reader.memory.scope_with_limit(8 << 20)
            };
            match file_rows(&reader, table, trie, span, &rows_budget).await {
                Ok(rows) if rows.events.is_empty() => {}
                Ok(rows) => return Ok(Some((rows, (reader, pending)))),
                Err(error) if error.is(&Kind::Busy(BusyKind::ResourceExhausted)) && lo < hi => {
                    let mid = lo + (hi - lo) / 2;
                    pending.push((mid + 1, hi));
                    pending.push((lo, mid));
                }
                Err(error) if error.is(&Kind::Busy(BusyKind::ResourceExhausted)) => {
                    return Err(Anomaly::from_code(crate::errors::SECTION_ROW_BUDGET,
                        format!("Index section cannot admit retained history for row {:?} of {table}", Iid(lo.to_be_bytes()))));
                }
                Err(error) => return Err(error),
            }
        }
        Ok(None)
    })
}

async fn file_rows(
    reader: &Reader<'_>, table: &TableRef, trie: &CatalogTrie, selection: EventSelection<'_>,
    rows_budget: &Arc<MemoryBudget>,
) -> Result<SectionRows> {
    let mut charge = rows_budget.reserve(4096)?;
    let mut held = 4096_usize;
    let Some(entry) = reader.snapshot.table_entry(table) else {
        return Ok(SectionRows { events: Vec::new(), histories: BTreeMap::new(), _charge: charge });
    };
    let erased = reader.snapshot.lineage_erasures();
    let mut events = Vec::new();
    let mut visible = |event: StoredEvent| {
        if trie.hides(&event.header()) { return Ok(()); }
        let Some(event) = masked_stored_event(erased, table, event) else { return Ok(()) };
        held = held.saturating_add(event_bytes(&event)?);
        grow(&mut charge, held)?;
        events.push(event);
        Ok(())
    };
    super::page_reader::trie_events_in(
        reader.storage, &reader.memory, &reader.cancellation, &entry.slug, trie, selection, None, &mut visible,
    ).await?;
    section_histories(reader, table, events, charge, held).await
}

/// Reads the events that still reside in memory with the same retained history as a file repair.
pub(crate) async fn live_section_rows(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, table: &LiveTable,
) -> Result<SectionRows> {
    let reader = Reader::whole(snapshot.clone(), storage, Arc::clone(memory));
    let mut charge = memory.reserve(4096)?;
    let mut held = 4096_usize;
    let erased = reader.snapshot.lineage_erasures();
    let mut events = Vec::new();
    for row in table.ordered_events()? {
        let Some(event) = masked_stored_event(erased, table.table(), row.source.event()?) else { continue; };
        held = held.saturating_add(event_bytes(&event)?);
        grow(&mut charge, held)?;
        events.push(event);
    }
    section_histories(&reader, table.table(), events, charge, held).await
}

async fn section_histories(
    reader: &Reader<'_>, table: &TableRef, events: Vec<StoredEvent>, mut charge: Arc<MemoryReservation>, mut held: usize,
) -> Result<SectionRows> {
    let iids: Vec<Iid> = events.iter().map(|event| event.iid).collect::<BTreeSet<_>>().into_iter().collect();
    let mut histories: BTreeMap<Iid, Vec<StoredEvent>> = BTreeMap::new();
    if !iids.is_empty() {
        let selection = match iids.as_slice() {
            [iid] => EventSelection::Span(*iid, *iid),
            _ => EventSelection::Selected(&iids),
        };
        reader.visit_selected(table, selection, None, &mut |event| {
            held = held.saturating_add(event_bytes(&event)?);
            grow(&mut charge, held)?;
            histories.entry(event.iid).or_default().push(event);
            Ok(())
        }).await?;
    }
    for history in histories.values_mut() { newest_first(history); }
    Ok(SectionRows { events, histories, _charge: charge })
}

/// An inclusive IID span or a sorted list of the identities nominated for a key range.
#[derive(Clone, Copy)]
#[doc(hidden)]
pub enum EventSelection<'a> {
    Span(Iid, Iid),
    Selected(&'a [Iid]),
}

impl EventSelection<'_> {
    pub(crate) fn meets(self, first: Iid, last: Iid) -> bool {
        match self {
            Self::Span(lower, upper) => first <= upper && lower <= last,
            Self::Selected(iids) => iids.get(iids.partition_point(|iid| *iid < first))
                .is_some_and(|iid| *iid <= last),
        }
    }

    fn point(self) -> Option<Iid> {
        match self {
            Self::Span(lower, upper) if lower == upper => Some(lower),
            _ => None,
        }
    }
}

/// Reads raw events of the snapshot's live index and current files at one cut.
struct Reader<'a> {
    snapshot: Snapshot,
    storage: &'a Arc<BufferPool>,
    memory: Arc<MemoryBudget>,
    cancellation: CancellationToken,
    cut: Cut,
    position: i64,
    at_head: bool,
}

impl<'a> Reader<'a> {
    fn new(head: &impl ReadBasis, storage: &'a Arc<BufferPool>, cut: Cut, memory: Arc<MemoryBudget>) -> Result<Self> {
        let (snapshot, position, at_head) = view_at(head, cut)?;
        Ok(Self { snapshot, storage, memory, cancellation: CancellationToken::new(), cut, position, at_head })
    }

    /// A reader of every version at or below `head`'s cut, historical files included.
    fn history(head: &impl ReadBasis, storage: &'a Arc<BufferPool>, memory: Arc<MemoryBudget>) -> Result<Self> {
        let mut reader = Self::new(head, storage, head.cut(), memory)?;
        reader.at_head = false;
        Ok(reader)
    }

    /// A reader of every version `snapshot` holds, historical files included.
    fn whole(snapshot: Snapshot, storage: &'a Arc<BufferPool>, memory: Arc<MemoryBudget>) -> Self {
        let cut = Cut { basis: rtdb_value::coord::Cut::new([0; 16], u64::MAX), system_time: Timestamp::MAX };
        Self { snapshot, storage, memory, cancellation: CancellationToken::new(), cut, position: i64::MAX, at_head: false }
    }

    fn admits(&self, event: &StoredEvent) -> bool {
        event.system_from <= self.cut.system_time
            && event.position.is_none_or(|position| position.transaction.0 <= self.position)
    }

    fn files(&self, table: &TableRef, iid: Option<Iid>) -> Vec<&CatalogTrie> {
        files_at(&self.snapshot, self.at_head, table, iid)
    }

    /// Visits every event at or below the cut whose IID lies in `lower..=upper`, from the live index and then the files.
    async fn visit(&self, table: &TableRef, span: (Iid, Iid), visit: &mut Visit<'_>) -> Result<()> {
        self.visit_selected(table, EventSelection::Span(span.0, span.1), None, visit).await
    }

    async fn visit_selected(
        &self, table: &TableRef, selected: EventSelection<'_>, put_columns: Option<&[String]>, visit: &mut Visit<'_>,
    ) -> Result<()> {
        let erased = self.snapshot.lineage_erasures();
        let extra: Vec<_> = unit_mask_columns(erased, table).iter().copied()
            .filter(|column| put_columns.is_some_and(|columns| !columns.iter().any(|name| name.as_str() == *column)))
            .collect();
        let with_units = put_columns.filter(|_| !extra.is_empty()).map(|columns| {
            let mut columns = columns.to_vec();
            columns.extend(extra.iter().map(|column| (*column).to_owned()));
            columns
        });
        let source_columns = with_units.as_deref().or(put_columns);
        let mut admitted = |event: StoredEvent| {
            match masked_stored_event(erased, table, event) {
                Some(mut event) if self.admits(&event) => {
                    if let StoredOperation::Put(cells) = &mut event.operation {
                        for column in &extra { let _ = cells.remove(*column); }
                    }
                    visit(event)
                }
                _ => Ok(()),
            }
        };
        for segment in self.snapshot.iter_segments(table) {
            if let Some(iid) = selected.point() {
                for located in segment.iid_sources(iid, &self.memory)? {
                    let (_, row) = located?;
                    admitted(row.batch.view().read_event_with_put_columns(row.row, source_columns)?)?;
                }
            } else {
                for row in segment.ordered_events()? {
                    if selected.meets(row.header.iid, row.header.iid) {
                        let source = row.source;
                        admitted(source.batch.view().read_event_with_put_columns(source.row, source_columns)?)?;
                    }
                }
            }
        }
        let Some(entry) = self.snapshot.table_entry(table) else { return Ok(()); };
        for trie in self.files(table, selected.point()) {
            let mut uncapped = |event: StoredEvent| if trie.hides(&event.header()) { Ok(()) } else { admitted(event) };
            super::page_reader::trie_events_in(self.storage, &self.memory, &self.cancellation, &entry.slug, trie, selected, source_columns, &mut uncapped).await?;
        }
        Ok(())
    }

    /// Every event of `table` whose `_id` may lie in `[lo, hi)`: each live segment whole, and of each file only the pages
    /// whose `_id` byte bounds meet the range.
    async fn visit_keys(&self, table: &TableRef, lo: &[u8], hi: &[u8], visit: &mut Visit<'_>) -> Result<()> {
        let erased = self.snapshot.lineage_erasures();
        let mut admitted = |event: StoredEvent| {
            match masked_stored_event(erased, table, event) {
                Some(event) if self.admits(&event) => visit(event),
                _ => Ok(()),
            }
        };
        for segment in self.snapshot.iter_segments(table) {
            for row in segment.ordered_events()? { admitted(row.source.event()?)?; }
        }
        let Some(entry) = self.snapshot.table_entry(table) else { return Ok(()); };
        let page_meets = |columns: &rtdb_format::metadata::LeafStatistics<'_>| columns.root_column("_id")
            .and_then(|column| column.byte_bounds())
            .is_some_and(|bounds| rtdb_format::metadata::byte_bounds_meet(bounds, lo, hi));
        for trie in self.files(table, None) {
            let mut uncapped = |event: StoredEvent| if trie.hides(&event.header()) { Ok(()) } else { admitted(event) };
            super::page_reader::trie_events_admitted(self.storage, &self.memory, &self.cancellation, &entry.slug, trie, page_meets, &mut uncapped).await?;
        }
        Ok(())
    }

    /// Every version of the entities in `span` at or below the cut, newest first.
    async fn events(&self, table: &TableRef, span: (Iid, Iid), charge: &mut ChargeEvent<'_>) -> Result<Vec<StoredEvent>> {
        let mut events = Vec::new();
        self.visit(table, span, &mut |event| {
            charge(&event)?;
            events.push(event);
            Ok(())
        }).await?;
        newest_first(&mut events);
        Ok(events)
    }

    /// Reads the newest exposed physical event at the IID. Visibility masking must never turn it into a vacant IID.
    async fn point_key_check(&self, table: &TableRef, iid: Iid) -> Result<RetainedKeyCheck> {
        let mut latest = None;
        let mut consider = |event: StoredEvent| {
            if self.admits(&event) {
                note_key_check(&mut latest, event.header(), event.key_check)?;
            }
            Ok(())
        };
        for segment in self.snapshot.iter_segments(table) {
            for source in segment.iid_sources(iid, &self.memory)? {
                let (_, row) = source?;
                consider(row.batch.view().read_event_with_put_columns(row.row, Some(&[]))?)?;
            }
        }
        if let Some(entry) = self.snapshot.table_entry(table) {
            for trie in self.files(table, Some(iid)) {
                let mut uncapped = |event: StoredEvent| if trie.hides(&event.header()) { Ok(()) } else { consider(event) };
                super::page_reader::trie_events_in(
                    self.storage, &self.memory, &self.cancellation, &entry.slug, trie, EventSelection::Span(iid, iid),
                    Some(&[]), &mut uncapped,
                ).await?;
            }
        }
        Ok(latest.map_or(RetainedKeyCheck::Vacant, |(_, check)| check))
    }

    /// Multiple point reads of one table share a trie walk and page decoding.
    async fn point_histories(
        &self, table: &TableRef, iids: &[Iid], charge: &mut ChargeEvent<'_>,
    ) -> Result<Vec<Vec<StoredEvent>>> {
        if iids.len() <= 8 {
            let mut histories = Vec::with_capacity(iids.len());
            for &iid in iids {
                histories.push(self.events(table, (iid, iid), charge).await?);
            }
            return Ok(histories);
        }
        let _scratch = self.memory.reserve(iids.len().saturating_mul(size_of::<Iid>() + size_of::<Vec<StoredEvent>>()))?;
        let mut histories = vec![Vec::new(); iids.len()];
        self.visit_selected(table, EventSelection::Selected(iids), None, &mut |event| {
            charge(&event)?;
            let index = iids.binary_search(&event.iid).expect("only requested identities are visited");
            histories[index].push(event);
            Ok(())
        }).await?;
        for events in &mut histories {
            newest_first(events);
        }
        Ok(histories)
    }

    async fn ranges(
        &self, table: &TableRef, bounds: &[(&[u8], &[u8])], charge: &mut ChargeEvent<'_>,
    ) -> Result<Vec<RangeEntries>> {
        let mut held = 4096usize.saturating_add(bounds.len().saturating_mul(96));
        let mut scratch = self.memory.reserve(held)?;
        let mut nominations = vec![BTreeMap::<Iid, (Vec<u8>, Vec<StoredEvent>)>::new(); bounds.len()];
        let identity_column = ["_id".to_owned()];
        self.visit_selected(table, EventSelection::Span(Iid::MIN, Iid::MAX), Some(&identity_column), &mut |event| {
            let StoredOperation::Put(cells) = &event.operation else { return Ok(()) };
            let Some(id) = cells.get("_id") else { return Ok(()) };
            let bytes = key_bytes(id);
            for (&(lo, hi), entries) in bounds.iter().zip(&mut nominations) {
                if entries.contains_key(&event.iid) { continue; }
                let key = match bytes {
                    Some(key) if key >= lo && (hi.is_empty() || key < hi) => key,
                    Some(_) => continue,
                    None if lo.is_empty() && hi.is_empty() => &event.iid.0,
                    None => return Err(unordered_id(table)),
                };
                held = held.saturating_add(key.len()).saturating_add(96);
                grow(&mut scratch, held)?;
                entries.insert(event.iid, (key.to_vec(), Vec::new()));
            }
            Ok(())
        }).await?;

        let mut results = Vec::with_capacity(bounds.len());
        for entries in nominations {
            results.push(self.range_history(table, entries, &mut scratch, held, charge).await?);
        }
        Ok(results)
    }

    async fn range_history(
        &self, table: &TableRef, mut entries: BTreeMap<Iid, (Vec<u8>, Vec<StoredEvent>)>, scratch: &mut Arc<MemoryReservation>,
        held: usize, charge: &mut ChargeEvent<'_>,
    ) -> Result<RangeEntries> {
        // A wide range shares a second table pass rather than decoding the same
        // live segments and Arrow file pages once per matching entity.
        if entries.len() > 8 {
            grow(scratch, held.saturating_add(entries.len().saturating_mul(size_of::<Iid>())))?;
            let iids = entries.keys().copied().collect::<Vec<_>>();
            self.visit_selected(table, EventSelection::Selected(&iids), None, &mut |event| {
                charge(&event)?;
                entries.get_mut(&event.iid).expect("only nominated identities are visited").1.push(event);
                Ok(())
            }).await?;
            for (_, events) in entries.values_mut() {
                newest_first(events);
            }
        } else {
            for (&iid, (_, events)) in &mut entries {
                *events = self.events(table, (iid, iid), charge).await?;
            }
        }
        let mut entries = entries.into_values().collect::<Vec<_>>();
        entries.sort_by(|left, right| left.0.cmp(&right.0));
        Ok(entries)
    }

    async fn seek(
        &self, table: &TableRef, seeks: &[KeySeek<'_>], counts: &(dyn Fn(&[StoredEvent]) -> bool + Send + Sync),
        versions: SeekVersions, mut allowance: Option<&mut RowWindowAllowance>, charge: &mut ChargeEvent<'_>,
    ) -> Result<RangeSeek> {
        let mut work = OrderedWork::default();
        if seeks.is_empty() { return Ok(RangeSeek { entries: Vec::new(), work }); }
        let erased = self.snapshot.lineage_erasures();
        let admitted = |event: &StoredEvent| !hides_stored_event(erased, table, event) && self.admits(event);
        let mut identity = vec!["_id".to_owned()];
        identity.extend(unit_mask_columns(erased, table).iter().map(|column| (*column).to_owned()));
        let mut held = 4096usize;
        let mut scratch = self.memory.reserve(held)?;

        let binary_tag = EntityId::Binary(Vec::new()).handle_parts(&mut [0; 8]).0;
        let ordered_live = seeks.iter().all(|seek| seek.range.start().first() == Some(&binary_tag) && seek.payload().is_some())
            && self.snapshot.iter_segments(table).all(|segment| segment.has_binary_keys());
        if allowance.is_some() && !ordered_live { return Err(row_window_exhausted()); }
        let mut live = Vec::<(Value, Iid)>::new();
        if !ordered_live {
            for segment in self.snapshot.iter_segments(table) {
                work.versions = work.versions.saturating_add(u64::from(segment.row_count()));
                for row in segment.ordered_events()? {
                    let event = row.source.batch.view().read_event_with_put_columns(row.source.row, Some(&identity))?;
                    if !admitted(&event) { continue; }
                    let StoredOperation::Put(cells) = &event.operation else { continue };
                    let Some(id) = cells.get("_id") else { continue };
                    held = held.saturating_add(96);
                    grow(&mut scratch, held)?;
                    live.push((id.clone(), event.iid));
                }
            }
        }
        let tries = self.files(table, None);
        let mut keyed = Vec::with_capacity(tries.len());
        if let Some(entry) = self.snapshot.table_entry(table) {
            for trie in &tries { keyed.push(super::page_reader::KeyedTrie::open(self.storage, &self.memory, &entry.slug, trie).await?); }
        }
        let mut decoded = BTreeMap::<(usize, usize), u64>::new();

        let mut entries = Vec::with_capacity(seeks.len());
        for seek in seeks {
            let mut candidates = BTreeSet::<(Vec<u8>, Iid)>::new();
            let mut resolved = BTreeSet::<Iid>::new();
            let mut live_runs = Vec::new();
            if ordered_live {
                let (lo, hi) = seek.payload().expect("checked binary bounds");
                for segment in self.snapshot.iter_segments(table) {
                    let mut keys = segment.binary_ids(lo, hi);
                    let reverse = seek.reverse;
                    live_runs.push(std::iter::from_fn(move || {
                        if reverse { keys.next_back() } else { keys.next() }
                    }).peekable());
                }
            }
            for (id, iid) in &live {
                if let Some(nominee) = seek.nominee(table, id, *iid)? {
                    held = held.saturating_add(nominee.0.len()).saturating_add(96);
                    grow(&mut scratch, held)?;
                    candidates.insert(nominee);
                }
            }
            let mut pages = Vec::new();
            for (trie, opened) in keyed.iter().enumerate() {
                for page in &opened.pages {
                    if seek.meets(page.keys.as_ref()) { pages.push((trie, page.page, page.keys.clone())); }
                }
            }
            pages.sort_by(|left, right| seek.page_order(left.2.as_ref(), right.2.as_ref()));
            let mut next = 0;
            let mut counted = 0usize;
            let mut found = Vec::new();
            while seek.wanted.is_none_or(|wanted| counted < wanted) {
                let room = seek.wanted.map_or(SEEK_HISTORY_BATCH, |wanted| (wanted - counted).min(SEEK_HISTORY_BATCH));
                let following = pages.get(next).map(|(_, _, keys)| keys.as_ref());
                let next_live = next_live_key(&mut live_runs, seek.reverse);
                let is_settled = |(key, _): &&(Vec<u8>, Iid)| {
                    seek.settled(key, following) && next_live.is_none_or(|(_, live, _)| {
                        if seek.reverse { &key[1..] > live } else { &key[1..] < live }
                    })
                };
                let settled = if seek.reverse {
                    candidates.iter().rev().take(room).take_while(is_settled).count()
                } else {
                    candidates.iter().take(room).take_while(is_settled).count()
                };
                // Fill a prefix from whichever source may nominate the next unsettled key.
                let mut live_advanced = false;
                let mut added = 0;
                while settled + added < room {
                    let Some((run, key, iid)) = next_live_key(&mut live_runs, seek.reverse) else { break; };
                    let mut handle = Vec::with_capacity(key.len() + 1);
                    handle.push(binary_tag);
                    handle.extend_from_slice(key);
                    if !seek.settled(&handle, following) { break; }
                    if let Some(allowance) = allowance.as_deref_mut() { allowance.read(1)?; }
                    live_runs[run].next();
                    live_advanced = true;
                    work.versions = work.versions.saturating_add(1);
                    if !resolved.contains(&iid) {
                        held = held.saturating_add(handle.len()).saturating_add(96);
                        grow(&mut scratch, held)?;
                        added += usize::from(candidates.insert((handle, iid)));
                    }
                }
                if live_advanced { continue; }
                if settled < room && let Some((trie, page, _)) = pages.get(next) {
                    next += 1;
                    if let Some(allowance) = allowance.as_deref_mut() && !decoded.contains_key(&(*trie, *page)) {
                        allowance.read(keyed[*trie].page_rows(*page, &self.memory).await?)?;
                    }
                    let events = keyed[*trie].events(*page, &self.memory, Some(&identity)).await?;
                    decoded.insert((*trie, *page), events.len() as u64);
                    for event in events {
                        if tries[*trie].hides(&event.header()) || !admitted(&event) { continue; }
                        let StoredOperation::Put(cells) = &event.operation else { continue };
                        let Some(id) = cells.get("_id") else { continue };
                        if resolved.contains(&event.iid) { continue; }
                        if let Some(nominee) = seek.nominee(table, id, event.iid)? {
                            held = held.saturating_add(nominee.0.len()).saturating_add(96);
                            grow(&mut scratch, held)?;
                            candidates.insert(nominee);
                        }
                    }
                    continue;
                }
                if settled == 0 { break; }
                let batch = (0..settled)
                    .filter_map(|_| if seek.reverse { candidates.pop_last() } else { candidates.pop_first() })
                    .collect::<Vec<_>>();
                let mut iids = batch.iter().map(|(_, iid)| *iid).collect::<Vec<_>>();
                iids.sort();
                iids.dedup();
                let mut histories = self.seek_histories(
                    table, &tries, &mut keyed, &iids, &mut decoded, versions, allowance.as_deref_mut(), charge,
                ).await?;
                for (key, iid) in batch {
                    if !resolved.insert(iid) { continue; }
                    let events = std::mem::take(&mut histories[iids.binary_search(&iid).expect("each nominee's history was read")]);
                    if counts(events.as_slice()) { counted += 1; }
                    found.push((EntityId::from_handle_bytes(&key)?, events));
                }
            }
            entries.push(found);
        }
        work.pages = decoded.len() as u64;
        work.versions = decoded.values().fold(work.versions, |total, rows| total.saturating_add(*rows));
        Ok(RangeSeek { entries, work })
    }

    /// Finds the first distinct admitted puts, skipping file pages past the settled IID frontier.
    async fn iid_prefix(
        &self, table: &TableRef, (lo, hi): (Iid, Iid), tries: &[&CatalogTrie],
        keyed: &mut [super::page_reader::KeyedTrie], wanted: usize,
    ) -> Result<Vec<Iid>> {
        let erased = self.snapshot.lineage_erasures();
        let columns: Vec<_> = unit_mask_columns(erased, table).iter().map(|column| (*column).to_owned()).collect();
        let _scratch = self.memory.reserve(wanted.saturating_mul(64))?;
        let mut iids = BTreeSet::new();
        let past = |iids: &BTreeSet<Iid>, iid| iids.len() == wanted && iids.last().is_some_and(|last| *last < iid);
        let consider = |iids: &mut BTreeSet<Iid>, event: StoredEvent| {
            if self.admits(&event) && matches!(&event.operation, StoredOperation::Put(_))
                && !hides_stored_event(erased, table, &event)
                && iids.insert(event.iid) && iids.len() > wanted
            {
                iids.pop_last();
            }
        };
        for segment in self.snapshot.iter_segments(table) {
            let walked = segment.trie().try_visit_leaves(|leaf| {
                let (first, last) = rtdb_format::metadata::iid_path::path_range(leaf.path().as_slice()).map_err(Some)?;
                if first > hi || past(&iids, first) { return Err(None); }
                if last < lo { return Ok(()); }
                let (rows, _charge) = leaf.sorted_rows_in(segment.as_ref(), &self.memory).map_err(Some)?;
                for row in rows {
                    let source = segment.row(row).map_err(Some)?;
                    let header = source.header().map_err(Some)?;
                    if header.iid < lo { continue; }
                    if header.iid > hi || past(&iids, header.iid) { return Err(None); }
                    let event = source.batch.view().read_event_with_put_columns(source.row, Some(&columns)).map_err(Some)?;
                    consider(&mut iids, event);
                }
                Ok(())
            });
            if let Err(Some(error)) = walked { return Err(error); }
        }
        let mut pages = Vec::new();
        for (index, trie) in keyed.iter().enumerate() {
            for page in &trie.pages {
                let (first, last) = page.iids.unwrap_or((Iid::MIN, Iid::MAX));
                if first <= hi && lo <= last {
                    pages.push((first, index, page.page));
                }
            }
        }
        pages.sort_unstable();
        for (first, trie, page) in pages {
            if past(&iids, first) { break; }
            for event in keyed[trie].events(page, &self.memory, Some(&columns)).await? {
                if lo <= event.iid && event.iid <= hi && !tries[trie].hides(&event.header()) {
                    consider(&mut iids, event);
                }
            }
        }
        Ok(iids.into_iter().collect())
    }

    /// The history of each of the sorted `iids`, newest first: from the live segments, and of each file from the pages
    /// whose IID bounds may hold one of them, each version `versions` keeps charged to `charge`. Every page decoded is
    /// recorded in `decoded` with its row count.
    /// A visible history can omit a data page once every selected key it could hold settles above the page's upper
    /// system-time bound. Retained histories keep their full page footprint.
    async fn seek_histories(
        &self, table: &TableRef, tries: &[&CatalogTrie], keyed: &mut [super::page_reader::KeyedTrie], iids: &[Iid],
        decoded: &mut BTreeMap<(usize, usize), u64>, versions: SeekVersions,
        mut allowance: Option<&mut RowWindowAllowance>, charge: &mut ChargeEvent<'_>,
    ) -> Result<Vec<Vec<StoredEvent>>> {
        let erased = self.snapshot.lineage_erasures();
        let selected = EventSelection::Selected(iids);
        let mut histories = iids.iter().map(|_| SoughtHistory::of(versions)).collect::<Vec<_>>();
        let mut retain = |event: &StoredEvent, allowance: &mut Option<&mut RowWindowAllowance>| {
            if let Some(allowance) = allowance.as_deref_mut() { allowance.retain()?; }
            charge(event)
        };
        // A version an erase by unit named exactly is kept as its tombstone, so that what it overlaid stays overlaid.
        let admitted = |event: StoredEvent| masked_stored_event(erased, table, event).filter(|event| self.admits(event));
        for segment in self.snapshot.iter_segments(table) {
            for (index, &iid) in iids.iter().enumerate() {
                let mut located = Vec::new();
                for source in segment.iid_sources(iid, &self.memory)? {
                    if let Some(allowance) = allowance.as_deref_mut() { allowance.examine_history_header()?; }
                    located.push(source?);
                }
                located.sort_by(|(left, _), (right, _)| {
                    visible::recency(right.system_from, right.position).cmp(&visible::recency(left.system_from, left.position))
                });
                for (header, row) in located {
                    if !histories[index].wants(&header) { continue; }
                    let Some(event) = admitted(row.batch.view().read_event_with_put_columns(row.row, None)?) else { continue };
                    histories[index].offer(event, &mut |event| retain(event, &mut allowance))?;
                }
            }
        }
        for (trie, keyed) in keyed.iter_mut().enumerate() {
            let mut pages = keyed.pages.iter()
                .filter(|page| page.iids.is_none_or(|(first, last)| selected.meets(first, last)))
                .map(|page| (page.page, page.iids, page.max_system_from))
                .collect::<Vec<_>>();
            if versions == SeekVersions::Visible {
                pages.sort_by_key(|(_, _, newest)| std::cmp::Reverse(*newest));
            }
            for (page, bounds, newest) in pages {
                if !needs_history_page(iids, &histories, bounds, newest) { continue; }
                if let Some(allowance) = allowance.as_deref_mut() && !decoded.contains_key(&(trie, page)) {
                    allowance.read(keyed.page_rows(page, &self.memory).await?)?;
                }
                let events = keyed.events(page, &self.memory, None).await?;
                decoded.insert((trie, page), events.len() as u64);
                let mut held = Vec::new();
                for event in events {
                    if tries[trie].hides(&event.header()) { continue; }
                    let Ok(index) = iids.binary_search(&event.iid) else { continue };
                    if let Some(event) = admitted(event) { held.push((index, event)); }
                }
                held.sort_by(|(_, left), (_, right)| {
                    visible::recency(right.system_from, right.position).cmp(&visible::recency(left.system_from, left.position))
                });
                for (index, event) in held {
                    histories[index].offer(event, &mut |event| retain(event, &mut allowance))?;
                }
            }
        }
        Ok(histories.into_iter().map(SoughtHistory::into_events).collect())
    }

    /// Counts without retaining rows: one pass nominates the entities with a matching version, a point read per entity decides it.
    async fn count(&self, table: &TableRef, range: &CountRange) -> Result<u64> {
        if let CountRange::CensusPage { generation, since, range } = range {
            let mut frontier = rtdb_index::occupancy::Frontier::for_guard();
            crate::index::visit_occupancy_runs(
                &self.snapshot, self.storage, table, range, self.cut.basis.position(), &self.memory,
                |entries| frontier.offer_run(entries, *generation),
            ).await?;
            return frontier.has_new(*since).map(u64::from);
        }
        if let CountRange::NewlyOccupiedPlaces { generation, since } = range {
            let range = rtdb_index::occupancy::after(None);
            let sections = crate::index::occupancy_sections_at(
                &self.snapshot, self.storage, table, &range, self.cut.basis.position(), &self.memory,
            ).await?;
            return rtdb_index::occupancy::count_new(&sections.read(), &range, *generation, *since);
        }
        if let CountRange::OrderedPrefix { identity, generation, prefix, at, sliced } = range {
            use crate::index::{NoIndexes, Repair, repaired_sections_at};
            use rtdb_index::section::{ScanDirection, ValidSlice};

            let key = SectionKey { table: table.clone(), identity: *identity, generation: *generation };
            let range = rtdb_value::index_key::prefix_range(prefix.clone());
            let sections = repaired_sections_at(&self.snapshot, self.storage, &key, &range, self.cut.basis.position(),
                Repair { memory: &self.memory, derivation: &NoIndexes }).await?;
            let temporal = sliced.then(|| (ValidSlice { from: at.0, to: at.0.saturating_add(1) }, at.0));
            return Ok(rtdb_index::derive::ordered_keys(&sections.read(), &range, ScanDirection::Forward, temporal).count() as u64);
        }
        let mut scratch = self.memory.reserve(4096)?;
        let mut candidates = BTreeSet::<Iid>::new();
        self.visit(table, (Iid::MIN, Iid::MAX), &mut |event| {
            if let StoredOperation::Put(cells) = &event.operation
                && range.matches(cells)
                && candidates.insert(event.iid)
            {
                grow(&mut scratch, 4096usize.saturating_add(candidates.len().saturating_mul(64)))?;
            }
            Ok(())
        }).await?;
        let valid_at = range.valid_at().unwrap_or(self.cut.system_time);
        let mut total = 0u64;
        let mut groups = BTreeMap::<Vec<u8>, u64>::new();
        for iid in candidates {
            let mut held = Vec::new();
            let memory = &self.memory;
            let events = self.events(table, (iid, iid), &mut |event| {
                held.push(memory.reserve(event_bytes(event)?)?);
                Ok(())
            }).await?;
            let Some(cells) = visible_at(&events, valid_at).filter(|cells| range.matches(cells)) else { continue; };
            match range.group(cells)? {
                Some(key) => {
                    let group = groups.entry(key.to_vec()).or_default();
                    *group = group.saturating_add(1);
                }
                None => total = total.saturating_add(1),
            }
        }
        Ok(groups.into_values().max().unwrap_or(0).max(total))
    }

    async fn batch_time(&self, head: &impl ReadBasis, pos: u64, charge: &mut ChargeEvent<'_>) -> Result<Option<Timestamp>> {
        self.batch(head, pos, charge).await.map(|row| row.map(|(_, time)| time))
    }

    async fn batch(&self, head: &impl ReadBasis, pos: u64, charge: &mut ChargeEvent<'_>) -> Result<Option<(Iid, Timestamp)>> {
        if let Some((position, time)) = self.snapshot.staged_batch(pos.min(self.cut.basis.position())) {
            return Ok(Some((batch_iid(position), time)));
        }
        let live = head.snapshot().live();
        let flushed = match live.flushed() {
            Some(key) => u64::try_from(key.tx_id.0).map_err(|error| {
                Anomaly::from_code(crate::errors::QUERY_FLUSHED_POSITION, error.to_string())
            })?,
            None => 0,
        };
        let target = match time_map::lookup(live.batch_times(), flushed, pos) {
            TimeLookup::Live { position, time } => return Ok(Some((batch_iid(position), time))),
            TimeLookup::Predecessor { iid_hi } => iid_hi,
        };
        let table = batches_table();
        let mut found: Option<StoredEvent> = None;
        let mut offer = |event: StoredEvent| {
            if event.iid <= target && found.as_ref().is_none_or(|found| event.iid > found.iid) { found = Some(event); }
        };
        for segment in self.snapshot.iter_segments(&table) {
            for row in segment.ordered_events()? {
                if row.header.iid <= target { offer(row.source.event()?); }
            }
        }
        if let Some(entry) = self.snapshot.table_entry(&table) {
            for trie in self.files(&table, None) {
                if let Some(event) = super::page_reader::trie_predecessor(self.storage, &self.memory, &self.cancellation, &entry.slug, trie, target).await? {
                    offer(event);
                }
            }
        }
        let Some(event) = found else { return Ok(None); };
        charge(&event)?;
        let StoredOperation::Put(cells) = &event.operation else { return Ok(None); };
        Ok(time_cell(cells.get("t")).map(|time| (event.iid, time)))
    }
}

fn grow(reservation: &mut Arc<MemoryReservation>, bytes: usize) -> Result<()> {
    let lease = Arc::get_mut(reservation).expect("an unpublished read owns its scratch reservation");
    if bytes > lease.bytes() { lease.grow_to(bytes.max(lease.bytes().saturating_mul(2)))?; }
    Ok(())
}

fn note_key_check(
    latest: &mut Option<((Timestamp, i128), RetainedKeyCheck)>, header: rtdb_value::time::EventHeader,
    key_check: Option<[u8; rtdb_format::event::KEY_CHECK_WIDTH]>,
) -> Result<()> {
    let order = header.precedence();
    let check = key_check.map_or(RetainedKeyCheck::Unchecked, RetainedKeyCheck::Checked);
    if latest.is_some_and(|(previous, held)| order == previous && check != held) {
        return Err(Anomaly::from_code(crate::errors::INVALID_SLICED_KEY_CHECK,
            "Copies of one sliced row version carry different keyed digest remainders"));
    }
    if latest.is_none_or(|(previous, _)| order > previous) {
        *latest = Some((order, check));
    }
    Ok(())
}

fn newest_first(events: &mut [StoredEvent]) {
    let order = |event: &StoredEvent| visible::recency(event.system_from, event.position);
    events.sort_by(|left, right| order(right).cmp(&order(left)));
}

/// Which versions of each key a seek resolves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SeekVersions {
    /// Every version retained at the cut: a resolve's read set, which judges its claims, changes and erasures over
    /// superseded versions too.
    Retained,
    /// The versions a read at the cut sees ([`visible::VisibleHistory`]).
    Visible,
}

/// One key's history as a seek gathers it.
enum SoughtHistory {
    Retained(Vec<StoredEvent>),
    Visible(visible::VisibleHistory),
}

fn needs_history_page(
    iids: &[Iid], histories: &[SoughtHistory], bounds: Option<(Iid, Iid)>, newest: Option<Timestamp>,
) -> bool {
    let (first, last) = bounds.unwrap_or((Iid::MIN, Iid::MAX));
    let start = iids.partition_point(|iid| *iid < first);
    let end = iids.partition_point(|iid| *iid <= last);
    histories[start..end].iter().any(|history| match (history, newest) {
        (SoughtHistory::Visible(history), Some(newest)) => {
            history.settled_system_from().is_none_or(|settled| newest >= settled)
        }
        _ => true,
    })
}

impl SoughtHistory {
    fn of(versions: SeekVersions) -> Self {
        match versions {
            SeekVersions::Retained => Self::Retained(Vec::new()),
            SeekVersions::Visible => Self::Visible(visible::VisibleHistory::default()),
        }
    }

    fn wants(&self, header: &rtdb_value::time::EventHeader) -> bool {
        match self {
            Self::Retained(_) => true,
            Self::Visible(history) => history.wants(header),
        }
    }

    /// Keeps `event`, charged to `charge`, where this history wants it.
    fn offer(&mut self, event: StoredEvent, charge: &mut ChargeEvent<'_>) -> Result<()> {
        if !self.wants(&event.header()) { return Ok(()); }
        charge(&event)?;
        match self {
            Self::Retained(events) => events.push(event),
            Self::Visible(history) => history.insert(event),
        }
        Ok(())
    }

    /// The history newest first.
    fn into_events(self) -> Vec<StoredEvent> {
        match self {
            Self::Retained(mut events) => {
                newest_first(&mut events);
                events
            }
            Self::Visible(history) => history.into_events(),
        }
    }
}

/// The document an entity's newest-first `events` show at `valid_at`; an erasure ends the history below it, while a
/// newer version written after the erase is visible.
fn visible_at(events: &[StoredEvent], valid_at: Timestamp) -> Option<&StructFields<Value>> {
    match &events.iter()
        .take_while(|event| !matches!(event.operation, StoredOperation::Erase))
        .find(|event| event.valid_time.contains(valid_at))?.operation
    {
        StoredOperation::Put(cells) => Some(cells),
        StoredOperation::Delete | StoredOperation::Erase | StoredOperation::Redacted => None,
    }
}


fn unordered_id(table: &TableRef) -> Anomaly {
    Anomaly::from_code(crate::errors::UNORDERED_ID,
        format!("The table {table} holds an entity whose id is not bytes or a string, so a key range over it has no order"))
}

/// The binary ids in `[lo, hi)`, an empty `hi` unbounded above.
fn byte_range(lo: &[u8], hi: &[u8]) -> Result<TypedRange> {
    let end = (!hi.is_empty()).then(|| EntityId::Binary(hi.to_vec()));
    TypedRange::between(&EntityId::Binary(lo.to_vec()), end.as_ref())
}

/// The key bytes a seek's entry names its entity by, as [`key_bytes`] reads them off `_id`.
fn id_bytes(id: EntityId) -> Vec<u8> {
    match id {
        EntityId::Binary(bytes) => bytes,
        EntityId::String(text) => text.into_bytes(),
        other => other.handle_bytes(),
    }
}

fn key_bytes(value: &Value) -> Option<&[u8]> {
    match value {
        Value::Binary(key) | Value::FixedSizeBinary(key) => Some(key),
        Value::Utf8(key) => Some(key.as_bytes()),
        _ => None,
    }
}

fn binary_cell(value: Option<&Value>) -> Option<&[u8]> {
    match value {
        Some(Value::Binary(bytes) | Value::FixedSizeBinary(bytes)) => Some(bytes),
        _ => None,
    }
}

fn time_cell(value: Option<&Value>) -> Option<Timestamp> {
    match value? {
        Value::I64(micros) | Value::Timestamp { value: micros, .. } => Some(Timestamp(*micros)),
        _ => None,
    }
}

fn labels_meet(labels: Option<&Value>, read: &BTreeSet<Vec<u8>>) -> bool {
    let meets = |label: &Value| binary_cell(Some(label)).is_some_and(|label| read.contains(label));
    match labels {
        Some(Value::List(labels)) => labels.iter().any(|label| meets(&label)),
        Some(Value::Set(labels)) => labels.iter().any(meets),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn changing_the_read_cut_discards_predecessor_reaction_keys() {
        use rtdb_typed::{changes::KeySelector, model::TableName, submit::reaction::ReactionInterest};
        use rtdb_value::{cell::KeyHashRange, coord::Cut as Basis};

        let cut = |version| Cut { basis: Basis::new([1; 16], version), system_time: Timestamp(version as i64) };
        let enrollment = ReactionInterest::new_keyed(uuid::Uuid::from_u128(74), TableName::new("app", "jobs").unwrap(),
            None, KeySelector::DeclaredColumn("tenant".into()), KeyHashRange::new(0, 100).unwrap()).unwrap();
        let mut reads = ReadSet::new(cut(1));
        reads.reaction_keys = Some(DeclaredReactionKeys::from_interests([&enrollment]));
        let same = reads.rebase(cut(1), ReadSet::new(cut(1))).unwrap();
        assert!(same.reaction_keys().is_some());
        let newer = same.rebase(cut(2), ReadSet::new(cut(2))).unwrap();
        assert!(newer.reaction_keys().is_none());
    }

    fn put(iid: u8, system_from: i64, valid: (i64, i64), cells: StructFields<Value>) -> StoredEvent {
        StoredEvent {
            position: None, origin: None, commit_position: 0, key_check: None, entity_key: None, iid: Iid([iid; 16]),
            system_from: Timestamp(system_from), valid_time: rtdb_value::time::Interval::new(Timestamp(valid.0), Timestamp(valid.1)).unwrap(),
            operation: StoredOperation::Put(cells), recency: None,
        }
    }

    #[test]
    fn sliced_key_check_compares_the_newest_tombstone_and_erase() -> Result<()> {
        use rtdb_value::time::EventOp;

        let old = put(1, 10, (0, i64::MAX), StructFields::new()).header();
        let delete = rtdb_value::time::EventHeader { op: EventOp::Delete, system_from: Timestamp(11), ..old };
        let erase = rtdb_value::time::EventHeader { op: EventOp::Erase, system_from: Timestamp(12), ..old };

        let mut latest = None;
        for (header, check) in [(delete, Some([2; 24])), (old, Some([1; 24]))] {
            note_key_check(&mut latest, header, check)?;
        }
        let (_, deletion) = latest.unwrap();
        assert_eq!(deletion.require([1; 24]).unwrap_err().code, crate::errors::IID_COLLISION);
        deletion.require([2; 24])?;

        note_key_check(&mut latest, erase, None)?;
        assert_eq!(latest.unwrap().1.require([2; 24]).unwrap_err().code, crate::errors::INVALID_SLICED_KEY_CHECK);
        assert!(note_key_check(&mut latest, erase, Some([3; 24])).is_err());
        Ok(())
    }

    #[test]
    fn a_history_page_is_omitted_only_below_every_selected_iids_settling_version() {
        let iids = [Iid([1; 16]), Iid([2; 16])];
        let mut covered = visible::VisibleHistory::default();
        covered.insert(put(1, 100, (i64::MIN, i64::MAX), StructFields::new()));
        let mut partial = visible::VisibleHistory::default();
        partial.insert(put(2, 101, (0, i64::MAX), StructFields::new()));
        let histories = [SoughtHistory::Visible(covered), SoughtHistory::Visible(partial)];
        let first_only = Some((iids[0], iids[0]));

        assert!(!needs_history_page(&iids, &histories, first_only, Some(Timestamp(99))));
        assert!(needs_history_page(&iids, &histories, first_only, Some(Timestamp(100))));
        assert!(needs_history_page(&iids, &histories, first_only, None));
        assert!(needs_history_page(&iids, &histories, None, Some(Timestamp(99))));
        assert!(needs_history_page(&iids[..1], &[SoughtHistory::Retained(Vec::new())], first_only, Some(Timestamp(99))));
    }

    #[test]
    fn a_seek_prunes_by_payload_bounds_only_within_one_byte_type_and_refuses_an_id_outside_it_with_no_byte_order() {
        fn binary(key: &[u8]) -> EntityId { EntityId::Binary(key.to_vec()) }
        let table = TableRef::new("public", "bytes");
        let within = TypedRange::between(&binary(b"b"), Some(&binary(b"d"))).unwrap();
        let seek = KeySeek { range: &within, reverse: false, wanted: None };
        assert_eq!(seek.payload(), Some((&b"b"[..], &b"d"[..])));
        assert!(!seek.meets(Some(&(b"d".to_vec(), b"e".to_vec()))), "a page above the range");
        assert!(seek.meets(Some(&(b"a".to_vec(), b"c".to_vec()))));
        let open = TypedRange::between(&binary(b"b"), None).unwrap();
        assert_eq!(KeySeek { range: &open, ..seek }.payload(), Some((&b"b"[..], &b""[..])), "unbounded above within binary");

        assert_eq!(seek.nominee(&table, &Value::Binary(b"c".to_vec()), Iid::MIN).unwrap(), Some((binary(b"c").handle_bytes(), Iid::MIN)));
        assert_eq!(seek.nominee(&table, &Value::Binary(b"d".to_vec()), Iid::MIN).unwrap(), None);
        assert_eq!(seek.nominee(&table, &Value::Utf8("c".into()), Iid::MIN).unwrap(), None, "a string is not a binary id");
        assert_eq!(seek.nominee(&table, &Value::I64(3), Iid::MIN).unwrap_err().code, crate::errors::UNORDERED_ID);

        let everything = TypedRange::new(Vec::new(), None).unwrap();
        let whole = KeySeek { range: &everything, ..seek };
        assert_eq!(whole.payload(), None, "a range across types");
        assert!(whole.meets(Some(&(b"x".to_vec(), b"y".to_vec()))));
        assert!(whole.nominee(&table, &Value::I64(3), Iid::MIN).unwrap().is_some(), "an id the range holds, whatever its type");
        assert!(!whole.settled(&binary(b"a").handle_bytes(), Some(Some(&(b"b".to_vec(), b"c".to_vec())))), "settles only past the last page");
    }

    #[tokio::test]
    async fn a_bounded_live_unit_seek_nominates_only_the_requested_prefix_in_each_direction() {
        use crate::live::{IndexBatch, LiveIndex, StagedWrite, TableWrite};
        use rtdb_format::trie::TrieConfig;
        use rtdb_value::position::{TransactionKey, TxId};

        let memory = MemoryBudget::new(1 << 24);
        let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let table = TableRef::new("app", "rows$units");
        let event = |id, key| put(id, 1, (i64::MIN, i64::MAX), StructFields::from([("_id".into(), Value::Binary(key))]));
        let mut events = (1..=64).map(|id| event(id, vec![b'a', id])).collect::<Vec<_>>();
        events.extend([event(70, b"target:first".to_vec()), event(71, b"target:last".to_vec())]);
        events.extend((0..=SEEK_HISTORY_BATCH as u16).map(|ordinal| {
            let suffix = ordinal.to_be_bytes();
            let mut row = event(0, [b"wide:".as_slice(), &suffix].concat());
            row.iid.0[14..].copy_from_slice(&suffix);
            row
        }));
        let batch = IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap();
        let write = TableWrite::new(StructFields::new(), Some(batch));
        let tx = TransactionKey { tx_id: TxId(1), system_time: Timestamp(1) };
        let staged = StagedWrite::new(tx, None, BTreeMap::from([(table.clone(), write)])).unwrap();
        let live = LiveIndex::new(None, TrieConfig::default()).apply(&staged).unwrap();
        let snapshot = Snapshot::new(Arc::default(), Arc::default(), Arc::new(live), rtdb_keys::memory::lineage_keys());
        let reader = Reader::whole(snapshot, &storage, memory);
        let range = TypedRange::between(&EntityId::Binary(b"target:".to_vec()), Some(&EntityId::Binary(b"target;".to_vec()))).unwrap();
        let seeks = [false, true].map(|reverse| KeySeek { range: &range, reverse, wanted: Some(1) });
        let seen = reader.seek(&table, &seeks, &|events| !events.is_empty(), SeekVersions::Visible, None, &mut |_| Ok(())).await.unwrap();
        assert_eq!(seen.entries[0][0].0, EntityId::Binary(b"target:first".to_vec()));
        assert_eq!(seen.entries[1][0].0, EntityId::Binary(b"target:last".to_vec()));
        assert_eq!(seen.work.versions, 2);

        let wide = TypedRange::between(&EntityId::Binary(b"wide:".to_vec()), Some(&EntityId::Binary(b"wide;".to_vec()))).unwrap();
        let seek = KeySeek { range: &wide, reverse: false, wanted: None };
        let seen = reader.seek(&table, &[seek], &|events| !events.is_empty(), SeekVersions::Visible, None, &mut |_| Ok(())).await.unwrap();
        assert_eq!(seen.entries[0].len(), SEEK_HISTORY_BATCH + 1);
        assert_eq!(seen.work.versions, (SEEK_HISTORY_BATCH + 1) as u64);

        let wanted = std::num::NonZeroUsize::new(4).unwrap();
        let mut allowance = RowWindowAllowance::new(wanted);
        let bounded = KeySeek { wanted: Some(wanted.get()), ..seek };
        let seen = reader.seek(&table, &[bounded], &|_| true, SeekVersions::Visible, Some(&mut allowance), &mut |_| Ok(())).await.unwrap();
        assert_eq!(seen.entries[0].len(), wanted.get());
        assert_eq!(seen.work.versions, wanted.get() as u64);
        assert_eq!(seen.work.pages, 0);
        allowance.unread = 0;
        let refused = reader.seek(&table, &[bounded], &|_| true, SeekVersions::Visible, Some(&mut allowance), &mut |_| Ok(())).await.unwrap_err();
        assert_eq!(refused.code, rtdb_value::errors::ROW_PAGE_UNBOUNDED);
    }

    #[test]
    fn a_row_window_refuses_work_above_the_limit_plus_one_block() {
        let wanted = std::num::NonZeroUsize::new(4).unwrap();
        let mut allowance = RowWindowAllowance::new(wanted);
        let maximum = wanted.get() + rtdb_format::trie::TrieConfig::default().page_limit();
        allowance.read(maximum).unwrap();
        assert_eq!(allowance.read(1).unwrap_err().code, rtdb_value::errors::ROW_PAGE_UNBOUNDED);
        for _ in 0..maximum {
            allowance.retain().unwrap();
            allowance.examine_history_header().unwrap();
        }
        assert_eq!(allowance.retain().unwrap_err().code, rtdb_value::errors::ROW_PAGE_UNBOUNDED);
        assert_eq!(allowance.examine_history_header().unwrap_err().code, rtdb_value::errors::ROW_PAGE_UNBOUNDED);
    }

    #[test]
    fn the_newest_version_covering_the_valid_time_is_visible() {
        let old = StructFields::from([("v".into(), Value::I64(1))]);
        let new = StructFields::from([("v".into(), Value::I64(2))]);
        let mut events = vec![put(1, 10, (0, i64::MAX), old.clone()), put(1, 20, (15, i64::MAX), new.clone())];
        newest_first(&mut events);
        assert_eq!(visible_at(&events, Timestamp(5)), Some(&old));
        assert_eq!(visible_at(&events, Timestamp(30)), Some(&new));
        events.push(StoredEvent { operation: StoredOperation::Erase, ..put(1, 30, (0, i64::MAX), StructFields::new()) });
        newest_first(&mut events);
        assert_eq!(visible_at(&events, Timestamp(30)), None);
        assert_eq!(visible_at(&events, Timestamp(5)), None);
        let reinserted = StructFields::from([("v".into(), Value::I64(3))]);
        events.push(put(1, 40, (15, i64::MAX), reinserted.clone()));
        newest_first(&mut events);
        assert_eq!(visible_at(&events, Timestamp(30)), Some(&reinserted), "a version written after an erase is visible");
        assert_eq!(visible_at(&events, Timestamp(5)), None, "versions before the erase stay erased");
    }

    fn footprint(position: u64, table: &TableRef, rows: &[(u8, Option<&[u8]>)]) -> ReadFootprint {
        let touch = TableTouch { whole: false, rows: rows.iter().map(|(iid, key)| (Iid([*iid; 16]), key.map(<[u8]>::to_vec))).collect() };
        ReadFootprint { position, tables: Some(BTreeMap::from([(table.clone(), touch)])) }
    }

    fn coverage_read(position: u64, coverage: crate::index::SectionCoverage) -> ReadSet {
        let mut set = read_at(position);
        set.coverages.insert((TableRef::new("app", "parts"), [7; 32], 3), coverage);
        set
    }

    #[test]
    fn clearance_adopts_presence_and_support_at_the_same_cut() -> Result<()> {
        let table = TableRef::new("app", "parts");
        let range = CountRange::TotalClearance {
            identity: [7; 32], generation: 3, scope: b"one".to_vec(), token: [8; 32], at: Timestamp(10),
        };
        let read = |presence, support| {
            let mut set = read_at(5);
            set.clearance.insert((table.clone(), range.clone()), GroupSupport { presence, support });
            set
        };
        let mut covered = read(2, 2);
        covered.adopt(read(0, 0))?;
        assert!(covered.clearance(&table, &range)?.clears());
        covered.adopt(read(3, 2))?;
        assert_eq!(covered.clearance(&table, &range)?, GroupSupport { presence: 5, support: 4 });
        assert!(!covered.clearance(&table, &range)?.clears());
        Ok(())
    }

    /// SHARD-v2 ix-guard: the coverage of a placed table's index is the conjunction of every owner's answer at the
    /// basis. One owner lacking a section makes the whole lack it, and the owners adopted are counted, so a caller
    /// holding the number it asked sees an omitted owner.
    #[test]
    fn adopted_coverage_is_the_conjunction_of_every_owner_and_counts_the_owners_that_answered() {
        use crate::index::SectionCoverage;
        let table = TableRef::new("app", "parts");
        let covered = SectionCoverage { held: 2, missing: 0, owners: 1, stalled: None };
        let lacking = SectionCoverage { held: 1, missing: 1, owners: 1, stalled: None };

        let mut both = coverage_read(5, covered.clone());
        both.adopt(coverage_read(5, covered.clone())).unwrap();
        let joined = both.coverage(&table, &[7; 32], 3).unwrap();
        assert!(joined.complete() && joined.owners == 2, "two covered owners cover");

        let mut one_lacks = coverage_read(5, covered.clone());
        one_lacks.adopt(coverage_read(5, lacking)).unwrap();
        let joined = one_lacks.coverage(&table, &[7; 32], 3).unwrap();
        assert!(!joined.complete() && joined.owners == 2, "an owner without its section uncovers the table");

        let alone = coverage_read(5, covered.clone());
        assert_eq!(alone.coverage(&table, &[7; 32], 3).unwrap().owners, 1, "an owner left out shows as one answer fewer");
        assert!(alone.coverage(&table, &[7; 32], 4).is_err(), "a generation not read is a miss, not an answer");
        assert!(alone.contains(&ReadKey::Coverage { table: table.clone(), identity: [7; 32], generation: 3 }));
    }

    #[test]
    fn section_coverage_is_recomputed_at_the_decision_basis() {
        use crate::index::SectionCoverage;

        let table = TableRef::new("app", "parts");
        let covered = SectionCoverage { held: 1, missing: 0, owners: 1, stalled: None };
        let missing = SectionCoverage { held: 1, missing: 1, owners: 1, stalled: None };
        let earlier = coverage_read(4, covered.clone());
        let same = earlier.clone().rebase(read_at(4).cut(), read_at(4)).unwrap();
        assert_eq!(same.coverage(&table, &[7; 32], 3).unwrap(), covered);

        let later = read_at(5);
        let stale = earlier.clone().rebase(later.cut(), later).unwrap();
        assert!(stale.coverage(&table, &[7; 32], 3).is_err());

        let later = coverage_read(5, missing.clone());
        let fresh = earlier.rebase(later.cut(), later).unwrap();
        assert_eq!(fresh.coverage(&table, &[7; 32], 3).unwrap(), missing);
    }

    /// A write to the table may add a file or a segment: its coverage is read again, and a write elsewhere leaves it.
    #[test]
    fn a_write_to_the_table_touches_its_coverage_read() {
        let table = TableRef::new("app", "parts");
        let set = coverage_read(4, crate::index::SectionCoverage { held: 1, missing: 0, owners: 1, stalled: None });
        let there = footprint(5, &table, &[(1, None)]);
        let elsewhere = footprint(5, &TableRef::new("app", "other"), &[(1, None)]);
        assert!(set.touched(4, &[&there]).contains(&ReadKey::Coverage { table: table.clone(), identity: [7; 32], generation: 3 }));
        assert!(!set.touched(4, &[&elsewhere]).iter().any(|key| matches!(key, ReadKey::Coverage { .. })));
    }

    fn read_at(position: u64) -> ReadSet {
        ReadSet::new(Cut { basis: rtdb_value::coord::Cut::new([1; 16], position), system_time: Timestamp(position as i64) })
    }

    #[test]
    fn a_read_set_is_touched_only_where_a_later_write_meets_its_keys() {
        let table = TableRef::new("public", "notes");
        let other = TableRef::new("public", "other");
        let row = |iid: u8, key: &[u8]| (key.to_vec(), vec![put(iid, 1, (0, i64::MAX), StructFields::from([("_id".into(), Value::Binary(key.to_vec()))]))]);
        let mut set = read_at(4);
        set.points.insert((table.clone(), Iid([1; 16])), Vec::new());
        set.points.insert((table.clone(), Iid([2; 16])), Vec::new());
        set.seeks.insert((table.clone(), b"p1/".to_vec(), b"p10".to_vec()), vec![row(7, b"p1/a")]);
        set.ranges.insert((table.clone(), b"q".to_vec(), Vec::new()), Vec::new());
        set.counts.insert((other.clone(), CountRange::Present { columns: vec!["v".into()], valid_at: Some(Timestamp(3)) }), 3);
        set.batch_times.insert(4, None);
        set.batch_times.insert(5, None);

        assert!(set.touched(4, &[]).is_empty(), "nothing staged above the snapshot");
        let elsewhere = footprint(5, &table, &[(3, Some(b"p2/a"))]);
        assert_eq!(set.touched(4, &[&elsewhere]), BTreeSet::from([ReadKey::BatchTime { pos: 5 }]),
            "a put in another place touches neither the point, the seek, nor the range below it");

        let in_place = footprint(5, &table, &[(3, Some(b"p1/b"))]);
        assert!(set.touched(4, &[&in_place]).contains(&ReadKey::Seek { table: table.clone(), lo: b"p1/".to_vec(), hi: b"p10".to_vec() }),
            "a put inside the seek's bounds");
        let deleted = footprint(5, &table, &[(7, None)]);
        assert!(set.touched(4, &[&deleted]).contains(&ReadKey::Seek { table: table.clone(), lo: b"p1/".to_vec(), hi: b"p10".to_vec() }),
            "a write of an entity the seek holds");
        let point = footprint(5, &table, &[(2, None)]);
        let touched = set.touched(4, &[&point]);
        assert!(touched.contains(&ReadKey::Point { table: table.clone(), iid: Iid([2; 16]) }));
        assert!(!touched.contains(&ReadKey::Point { table: table.clone(), iid: Iid([1; 16]) }));
        let open = footprint(5, &table, &[(9, Some(b"zz"))]);
        assert!(set.touched(4, &[&open]).contains(&ReadKey::Range { table: table.clone(), lo: b"q".to_vec(), hi: Vec::new() }),
            "an empty upper bound is unbounded");

        let counted = footprint(5, &other, &[(1, None)]);
        assert!(set.touched(4, &[&counted]).iter().any(|key| matches!(key, ReadKey::Count { .. })), "any row of a counted table");
        assert_eq!(set.touched(4, &[&ReadFootprint::everything(5)]).len(), 6, "a schema change touches every key but a batch time at or below the snapshot");

        let mut timed = read_at(4);
        timed.counts.insert((other.clone(), CountRange::Present { columns: vec!["v".into()], valid_at: None }), 3);
        timed.receipts.insert((rtdb_value::id::Place::Home, None, b"retry".to_vec()),
            ReceiptRead { iid: Iid::MIN, events: Vec::new(), at: Timestamp(4) });
        assert_eq!(timed.touched(4, &[&elsewhere]).len(), 2, "a count and a receipt read at the cut's time move with any write");
        assert!(timed.touched(4, &[]).is_empty());
    }

    #[test]
    fn retained_range_and_seek_histories_accept_new_keys_only_with_their_base_point() {
        let table = TableRef::new("public", "notes");
        let budget = MemoryBudget::new(1 << 20);
        let mut admission = Admission::read(&budget).unwrap();
        let mut charge = Charge { admission: &mut admission, bytes: 0 };
        let row = put(1, 5, (0, i64::MAX), StructFields::from([("_id".into(), Value::Binary(b"b".to_vec()))]));
        let tombstone = StoredEvent { operation: StoredOperation::Delete, ..put(1, 4, (0, i64::MAX), StructFields::new()) };
        let points = BTreeMap::from([((table.clone(), row.iid), vec![row.clone(), tombstone])]);
        let mut range = Vec::new();
        assert!(!bring_forward_range(&mut range, std::slice::from_ref(&row), &BTreeMap::new(), &table, b"a", b"c", false, &mut charge).unwrap());
        assert!(range.is_empty());
        for is_seek in [false, true] {
            let mut range = Vec::new();
            assert!(bring_forward_range(&mut range, std::slice::from_ref(&row), &points, &table, b"a", b"c", is_seek, &mut charge).unwrap());
            assert_eq!(range, [(b"b".to_vec(), points[&(table.clone(), row.iid)].clone())]);
        }
    }

    #[test]
    fn a_receipt_is_resolved_at_the_new_cut_even_without_another_write_of_its_key() {
        let budget = MemoryBudget::new(1 << 20);
        let mut admission = Admission::read(&budget).unwrap();
        let mut reads = read_at(4);
        let row = put(1, 1, (0, 5), StructFields::from([("receipt".into(), Value::I64(1))]));
        let anchor = rtdb_value::id::Place::Home;
        let key = b"retry";
        reads.receipts.insert((anchor, None, key.to_vec()), ReceiptRead { iid: row.iid, events: vec![row], at: Timestamp(4) });
        let at = read_at(5).cut();
        assert!(reads.receipt(anchor, None, key).unwrap().is_some());
        let keys = BTreeSet::from([ReadKey::Receipt { anchor, namespace: None, key: key.to_vec() }]);
        let erasures = rtdb_fold_core::erasure::LineageErasures::none();
        assert!(reads.bring_forward(keys, &[], at, &erasures, &mut admission).unwrap().is_empty());
        assert_eq!(reads.receipt(anchor, None, key).unwrap(), None);
    }

    #[test]
    fn a_rebased_read_set_takes_its_touched_keys_from_the_later_cut() {
        let table = TableRef::new("public", "notes");
        let mut set = read_at(4);
        set.points.insert((table.clone(), Iid([1; 16])), Vec::new());
        set.points.insert((table.clone(), Iid([2; 16])), Vec::new());
        let mut fresh = read_at(6);
        fresh.points.insert((table.clone(), Iid([2; 16])), vec![put(2, 6, (0, i64::MAX), StructFields::new())]);
        assert_eq!(read_at(4).rebase(read_at(6).cut(), read_at(5)).unwrap_err().code, crate::errors::READ_SET_CUT);

        let rebased = set.rebase(fresh.cut(), fresh).unwrap();
        assert_eq!(rebased.cut(), read_at(6).cut());
        assert!(rebased.point(&table, Iid([1; 16])).unwrap().is_empty(), "an untouched key keeps its read");
        assert_eq!(rebased.point(&table, Iid([2; 16])).unwrap().len(), 1, "a touched key is the later cut's");
        let mut later = read_at(6);
        later.batch_times.insert(6, None);
        let mut rebased = rebased;
        rebased.merge(later).unwrap();
    }

    #[test]
    fn count_ranges_match_index_keys_half_open() {
        let range = CountRange::Keys { column: "k".into(), lower: Some(b"b".to_vec()), upper: Some(b"d".to_vec()), valid_at: None };
        let row = |key: &str| StructFields::from([("k".into(), Value::Utf8(key.into()))]);
        assert!(!range.matches(&row("a")));
        assert!(range.matches(&row("b")));
        assert!(range.matches(&row("c")));
        assert!(!range.matches(&row("d")));
    }

    #[test]
    fn largest_group_needs_a_binary_key_of_the_declared_width() {
        let range = CountRange::LargestGroup { column: "g".into(), prefix_bytes: Some(2), equals: BTreeMap::new(), valid_at: None };
        let row = |key: Value| StructFields::from([("g".into(), key)]);
        assert_eq!(range.group(&row(Value::Binary(vec![1, 2, 3]))).unwrap(), Some(&[1u8, 2][..]));
        assert!(range.group(&row(Value::Binary(vec![1]))).is_err());
        assert!(range.group(&row(Value::Utf8("x".into()))).is_err());
    }

    #[test]
    fn a_batch_is_visible_when_one_of_its_labels_is_in_scope() {
        let read = BTreeSet::from([b"a".to_vec()]);
        let labels = |labels: &[&[u8]]| Value::list(labels.iter().map(|label| Value::Binary(label.to_vec())).collect());
        assert!(labels_meet(Some(&labels(&[b"z", b"a"])), &read));
        assert!(!labels_meet(Some(&labels(&[b"z"])), &read));
        assert!(!labels_meet(Some(&labels(&[])), &read));
        assert!(!labels_meet(None, &read));
    }
}
