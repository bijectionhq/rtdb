
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod footprint_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reach;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod touch;

use super::*;
use crate::live::{IndexBatch, StagedWrite};
use footprint_step::{self as step, Entering, KeySource};
use reach::{Marks, Newest, OfRow};
pub(super) use touch::{RowKey, TableTouch};

/// What one staged write at `position` changed, as a read set fetched below it sees: per table, the entities it wrote,
/// each with the `_id` key bytes of its put. A table the write names without rows, or whose ids have no byte order, it
/// may have changed anywhere; a write that changes a table's schema (renews it or changes a side index) may have
/// changed every read ([`ReadFootprint::everything`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadFootprint {
    pub(super) position: u64,
    pub(super) tables: Option<BTreeMap<TableRef, TableTouch>>,
}

/// The `_id` column of a batch whose puts all have binary or compact ids, read without a cell map for each row.
enum BinaryIds<'a> {
    Compact(&'a IndexBatch),
    Arrow {
        operations: &'a arrow_array::UnionArray,
        put: i8,
        ids: &'a arrow_array::BinaryArray,
    },
}

impl<'a> BinaryIds<'a> {
    fn of(batch: &'a IndexBatch) -> Option<Self> {
        if batch.is_compact() {
            return Some(Self::Compact(batch));
        }
        use arrow_array::Array as _;
        let operations = batch.arrow().column_by_name("op")?.as_any().downcast_ref::<arrow_array::UnionArray>()?;
        let arrow_schema::DataType::Union(fields, arrow_schema::UnionMode::Dense) = operations.data_type() else { return None };
        let (put, _) = fields.iter().find(|(_, field)| field.name() == "put")?;
        let puts = operations.child(put).as_any().downcast_ref::<arrow_array::StructArray>()?;
        let slot = puts.fields().iter().position(|field| field.name() == "_id")?;
        let ids = puts.column(slot).as_any().downcast_ref::<arrow_array::BinaryArray>()?;
        Some(Self::Arrow { operations, put, ids })
    }

    /// The key of the put at `row`.
    fn key(&self, row: usize) -> RowKey {
        match self {
            Self::Compact(batch) => {
                if let Some(bytes) = batch.compact_binary_id(row) {
                    return RowKey::Ordered(bytes.to_vec());
                }
                match batch.compact_cell(row, "_id") {
                    None => RowKey::Keyless,
                    Some(crate::live::CompactCellRef::Binary(b) | crate::live::CompactCellRef::FixedSizeBinary(b)) => {
                        RowKey::Ordered(b.to_vec())
                    }
                    Some(crate::live::CompactCellRef::Utf8(s)) => RowKey::Ordered(s.as_bytes().to_vec()),
                    Some(_) => RowKey::Unordered,
                }
            }
            Self::Arrow { operations, put, ids } => {
                use arrow_array::Array as _;
                if operations.type_id(row) != *put { return RowKey::Keyless; }
                let offset = operations.value_offset(row);
                if ids.is_null(offset) { RowKey::Unordered } else { RowKey::Ordered(ids.value(offset).to_vec()) }
            }
        }
    }
}

/// The key of the put at `row`, whatever the type of its `_id`.
fn stored_key(batch: &IndexBatch, row: usize, identity: &[String]) -> Result<RowKey> {
    let event = batch.view().read_event_with_put_columns(row, Some(identity))?;
    let StoredOperation::Put(cells) = &event.operation else { return Ok(RowKey::Keyless) };
    Ok(match cells.get("_id") {
        Some(id) => index_key(id).map_or(RowKey::Unordered, |key| RowKey::Ordered(key.to_vec())),
        None => RowKey::Keyless,
    })
}

/// Whether `write` may have changed every read.
fn changes_everything(write: &StagedWrite) -> bool {
    step::changes_everything(write.index_changes().len(), write.renews_tables())
}

/// Each row of `batch`, with the key it was put under.
fn touched_rows(batch: &IndexBatch, touch: &mut TableTouch) -> Result<()> {
    let binary = BinaryIds::of(batch);
    let mut identity: Option<[String; 1]> = None;
    for (row, header) in batch.headers().iter().enumerate() {
        let key = match (step::key_source(header.op == EventOp::Put, binary.is_some()), &binary) {
            (KeySource::Binary, Some(ids)) => ids.key(row),
            (KeySource::Binary, None) | (KeySource::Stored, _) => {
                let id_col = identity.get_or_insert_with(|| ["_id".to_owned()]);
                stored_key(batch, row, id_col)?
            }
            (KeySource::Nowhere, _) => RowKey::Keyless,
        };
        touch.row(header.iid, key);
    }
    Ok(())
}

impl ReadFootprint {
    /// The footprint of `write`, staged at `position`.
    pub fn of(position: u64, write: &StagedWrite) -> Result<Self> {
        if changes_everything(write) { return Ok(Self::everything(position)); }
        let mut tables = BTreeMap::new();
        for (table, staged) in write.tables() {
            let mut touch = TableTouch::none();
            match staged.batch() {
                Some(batch) => touched_rows(batch, &mut touch)?,
                None => touch.everywhere(),
            }
            tables.insert(table.clone(), touch);
        }
        Ok(Self { position, tables: Some(tables) })
    }

    /// A write at `position` that may have changed every read.
    pub fn everything(position: u64) -> Self { Self { position, tables: None } }

    /// The position the write was staged at.
    pub fn position(&self) -> u64 { self.position }

    /// Rebinds this footprint to `position` when order-rebinding a write whose row identities did not change.
    pub fn rebind_position(&mut self, position: u64) { self.position = position; }

    /// Names the rows of `table` again after an order rebind gave each of them a new `_id` and iid.
    pub fn rebind_table_rows(&mut self, table: &TableRef, rows: impl IntoIterator<Item = (Iid, Vec<u8>)>) {
        if let Some(tables) = &mut self.tables
            && let Some(touch) = tables.get_mut(table)
        {
            touch.forget_rows();
            rtdb_storage_encoding::walks::visit(touch, rows.into_iter(), |touch: &mut TableTouch, (iid, key)| touch.row(iid, RowKey::Ordered(key)));
        }
    }

    /// Whether the write may have changed what `reached` looks for in `table`.
    fn meets(&self, table: &TableRef, reached: impl FnOnce(&TableTouch) -> bool) -> bool {
        self.tables.as_ref().is_none_or(|tables| tables.get(table).is_some_and(reached))
    }

    /// Whether the write may have changed the entity `iid` of `table`.
    pub(super) fn meets_row(&self, table: &TableRef, iid: Iid) -> bool {
        self.meets(table, |touch| touch.reaches_row(&iid))
    }

    /// Whether the write may have changed which rows of `table` a key range `[lo, hi)` holds, or any of `held`.
    pub(super) fn meets_range(&self, table: &TableRef, lo: &[u8], hi: &[u8], held: &[(Vec<u8>, Vec<StoredEvent>)]) -> bool {
        self.meets(table, |touch| {
            let named = touch.names_key_in(rtdb_storage_encoding::index_key::KeySpan::new(lo, hi))
                || held.iter().any(|(_, events)| events.iter().any(|event| touch.names(&event.iid)));
            touch.reach(named).keys()
        })
    }

    /// A keys-only seek keeps no iids. An empty seek has no former member,
    /// so the same key test as an empty range suffices. For a populated
    /// seek even a keyless delete might name one of its rows.
    fn meets_keys(&self, table: &TableRef, lo: &[u8], hi: &[u8], held: &[Vec<u8>]) -> bool {
        if held.is_empty() { self.meets_range(table, lo, hi, &[]) } else { self.meets_table(table) }
    }

    /// Whether the write wrote any row of `table`.
    pub(super) fn meets_table(&self, table: &TableRef) -> bool {
        self.meets(table, TableTouch::reaches_table)
    }
}

/// Monotonic O(1) conflict index over retained speculative decisions in a single generation.
/// Records the newest position that touched each table, whole-table write, row `(table, iid)`,
/// non-home placement, or receipt `iid`, turning `judge_preresolved` from O(N²) to O(N).
#[derive(Default)]
pub struct FootprintIndex {
    everything: Newest,
    non_home: Newest,
    tables: BTreeMap<TableRef, TableMarks>,
    row_entries: usize,
    receipts: BTreeMap<Iid, Newest>,
}

/// The newest writes of one table and of each of its rows.
#[derive(Default)]
struct TableMarks {
    marks: Marks,
    rows: BTreeMap<Iid, Newest>,
}

impl FootprintIndex {
    pub fn clear(&mut self) { *self = Self::default(); }

    /// Reclaims row and receipt entries strictly older than `min_retained_pos` once the
    /// maps grow beyond a small slack bound, keeping memory strictly bounded across long generations.
    pub fn prune_before(&mut self, min_retained_pos: u64) {
        const PRUNE_THRESHOLD: usize = 16_384;
        if step::prunes(self.row_entries, PRUNE_THRESHOLD) {
            let mut kept = 0usize;
            for table in self.tables.values_mut() {
                table.rows.retain(|_, newest| newest.kept_from(min_retained_pos));
                kept += table.rows.len();
            }
            self.row_entries = kept;
        }
        if step::prunes(self.receipts.len(), PRUNE_THRESHOLD) {
            self.receipts.retain(|_, newest| newest.kept_from(min_retained_pos));
        }
    }

    pub fn record(&mut self, footprint: &ReadFootprint, write: &StagedWrite) {
        self.record_at_position(footprint.position, footprint, write);
    }

    pub fn has_non_home_after(&self, snapshot: u64) -> bool { self.non_home.after(snapshot) }

    pub fn has_everything_after(&self, snapshot: u64) -> bool { self.everything.after(snapshot) }

    pub fn receipt_iid_touched_after(&self, iid: Iid, snapshot: u64) -> bool {
        reach::touched_after(self.everything, self.receipts.get(&iid).copied(), snapshot)
    }

    /// Records a write at the position `pos` it will take, before its footprint names one.
    /// Receipt rows are kept in `receipts` alone.
    pub fn record_at_position(&mut self, pos: u64, footprint: &ReadFootprint, write: &StagedWrite) {
        if write.tables().values().any(|tw| !tw.placement().is_home()) { self.non_home.record(pos); }
        self.record_receipts(pos, write);
        self.record_tables(pos, footprint);
    }

    fn record_receipts(&mut self, pos: u64, write: &StagedWrite) {
        let receipts = receipts_table();
        if let Some(ledger) = write.tables().get(&receipts) {
            match ledger.batch() {
                Some(batch) => {
                    for header in batch.headers() { self.receipts.entry(header.iid).or_default().record(pos); }
                }
                None => self.everything.record(pos),
            }
        }
    }

    fn record_tables(&mut self, pos: u64, footprint: &ReadFootprint) {
        let receipts = receipts_table();
        let Some(tables) = &footprint.tables else {
            self.everything.record(pos);
            return;
        };
        for (table, touch) in tables {
            let reach = touch.of_the_table();
            if !reach.keys() { continue; }
            let held = if let Some(held) = self.tables.get_mut(table) {
                held
            } else {
                self.tables.entry(table.clone()).or_default()
            };
            held.marks.record(reach, pos);
            if *table == receipts { continue; }
            for &iid in touch.iids() {
                held.rows.entry(iid).or_insert_with(|| {
                    self.row_entries += 1;
                    Newest::default()
                }).record(pos);
            }
        }
    }

    /// Checks whether every read in `reads` (except its own receipt) is untouched by any decision
    /// recorded in `self` after `snapshot`. Returns `false` if any read overlaps (or if any range/seek
    /// table was touched after `snapshot`), so the caller falls back to full per-decision verification.
    pub fn reads_disjoint_after(&self, reads: &ReadSet, snapshot: u64, receipt_iid: Option<Iid>) -> bool {
        if self.touches_beside_ranges(reads, snapshot) {
            return false;
        }
        if let Some(iid) = receipt_iid && self.receipt_iid_touched_after(iid, snapshot) {
            return false;
        }
        !reads.ranges.keys().chain(reads.seeks.keys()).chain(reads.keys.keys())
            .any(|table| self.table_touched_after(table, snapshot))
    }

    /// Whether a write above `snapshot` may have changed a read other than a range, seek, keys-only seek or receipt.
    fn touches_beside_ranges(&self, reads: &ReadSet, snapshot: u64) -> bool {
        self.everything.after(snapshot)
            || reads.batch_times.keys().any(|pos| step::is_above(*pos, snapshot))
            || self.touches_tables(reads, snapshot)
            || self.touches_rows(reads, snapshot)
    }

    /// Whether a write above `snapshot` may have changed a count or coverage.
    fn touches_tables(&self, reads: &ReadSet, snapshot: u64) -> bool {
        reads.counts.keys().any(|(table, range)| step::count_moves(range.valid_at().is_some(), self.table_touched_after(table, snapshot)))
            || reads.coverages.keys().any(|TableCovKey(table, _, _)| self.table_touched_after(table, snapshot))
    }

    /// Whether a write above `snapshot` may have changed a row that a read of one entity asks for.
    fn touches_rows(&self, reads: &ReadSet, snapshot: u64) -> bool {
        reads.points.iter().any(|(table, rows)| rows.keys().any(|iid| self.row_touched_after(table, *iid, snapshot)))
            || reads.believed.iter().any(|(table, rows)| rows.keys().any(|iid| self.row_touched_after(table, *iid, snapshot)))
            || reads.since.iter().any(|(table, rows)| rows.keys().any(|(iid, _)| self.row_touched_after(table, *iid, snapshot)))
            || reads.carriers.keys().any(|read| self.row_touched_after(&read.table, read.iid, snapshot))
            || reads.shown.keys().any(|read| self.row_touched_after(&read.table, read.iid, snapshot))
    }

    fn table_touched_after(&self, table: &TableRef, snapshot: u64) -> bool {
        reach::touched_after(self.everything, self.tables.get(table).map(|held| held.marks.any), snapshot)
    }

    fn row_touched_after(&self, table: &TableRef, iid: Iid, snapshot: u64) -> bool {
        // An iid is keyed by its table, so only a read of the receipts table itself finds one among the receipts.
        let held = self.tables.get(table).map(|held| OfRow { table: held.marks, row: held.rows.get(&iid).copied() });
        reach::row_touched_after(self.everything, self.receipts.get(&iid).copied(), held, snapshot)
    }
}

/// Point and receipt histories only consume matching event headers. A range or
/// seek can discover a new key and must inspect the entire staged table.
enum EventSelection {
    Entities(BTreeSet<Iid>),
    Table,
}

/// A point has a single owner per (table, iid). Ranges, seeks and receipt
/// identities can share events and must retain the original traversal order.
enum ForwardEvents {
    Points(BTreeMap<Iid, Vec<StoredEvent>>),
    Shared(Vec<StoredEvent>),
}

/// The events of the staged writes by table. `None` where one of them does not name its rows.
type WrittenEvents = BTreeMap<TableRef, Option<ForwardEvents>>;

fn charge_all(events: &[StoredEvent], charge: &mut Charge<'_>) -> Result<()> {
    for event in events { charge.event(event)?; }
    Ok(())
}

impl ForwardEvents {
    fn none_of(table: &TableRef, selection: &EventSelection) -> Self {
        if step::has_single_owners(matches!(selection, EventSelection::Entities(_)), *table == receipts_table()) {
            Self::Points(BTreeMap::new())
        } else {
            Self::Shared(Vec::new())
        }
    }

    fn from_staged(
        table: &TableRef, selection: &EventSelection, staged: &[&StagedWrite], erasures: &rtdb_fold_core::erasure::LineageErasures,
    ) -> Result<Option<Self>> {
        let mut held = Self::none_of(table, selection);
        for write in staged {
            let Some(written) = write.tables().get(table) else { continue };
            let Some(batch) = written.batch() else { return Ok(None) };
            for (row, header) in batch.headers().iter().enumerate() {
                if !selection.contains(header.iid) { continue; }
                let event = batch.view().read_event_with_put_columns(row, None)?;
                if let Some(event) = masked_stored_event(erasures, table, event) {
                    match &mut held {
                        Self::Points(points) => rtdb_storage_encoding::rows::push_under(points, event.iid, event),
                        Self::Shared(all) => all.push(event),
                    }
                }
            }
        }
        Ok(Some(held))
    }

    /// The versions of one entity. They stay, since the set may hold several reads of the entity.
    fn of(&self, iid: Iid) -> Vec<StoredEvent> {
        match self {
            Self::Points(points) => points.get(&iid).cloned().unwrap_or_default(),
            Self::Shared(all) => rtdb_storage_encoding::rows::gather(all.len(), |at| all.get(at).filter(|event| event.iid == iid).cloned()),
        }
    }
}

impl EventSelection {
    fn contains(&self, iid: Iid) -> bool {
        match self {
            Self::Entities(entities) => entities.contains(&iid),
            Self::Table => true,
        }
    }
}

impl ReadSet {
    fn event_selection(&self, touched: &BTreeSet<ReadKey>) -> BTreeMap<TableRef, EventSelection> {
        let mut selected = BTreeMap::new();
        for key in touched {
            let (table, iid) = match key {
                ReadKey::Point { table, iid } | ReadKey::Believed { table, iid, .. } | ReadKey::Since { table, iid, .. } => (table.clone(), *iid),
                ReadKey::Range { table, .. } | ReadKey::Seek { table, .. } => {
                    selected.insert(table.clone(), EventSelection::Table);
                    continue;
                }
                ReadKey::Receipt { anchor, namespace, key } => {
                    let Some(receipt) = self.receipts.get(&(*anchor, *namespace, key.clone())) else { continue };
                    (receipts_table(), receipt.iid)
                }
                // These are read again at the new head.
                ReadKey::Carriers(_) | ReadKey::Shown(_) | ReadKey::Keys { .. } | ReadKey::Count { .. } | ReadKey::Coverage { .. } | ReadKey::BatchTime { .. } => continue,
            };
            if let EventSelection::Entities(ids) = selected.entry(table).or_insert_with(|| EventSelection::Entities(BTreeSet::new())) {
                ids.insert(iid);
            }
        }
        selected
    }
}

impl ReadSet {
    /// Returns true iff this read set carries at most the single receipt `(anchor, namespace, key)`.
    pub fn receipts_match_only(
        &self,
        anchor: rtdb_storage_encoding::id::Place,
        namespace: Option<[u8; 32]>,
        key: &[u8],
    ) -> bool {
        self.receipts.keys().all(|(a, ns, k)| step::is_receipt(*a == anchor, *ns == namespace, k.as_slice() == key))
    }

    /// Judges the keys that [`Self::touched`] names from a single generation's monotonically recorded
    /// [`FootprintIndex`], and reads `written` only for ranges and seeks whose table was written after `snapshot`.
    /// Returns `None` if any non-receipt read (or any other receipt) may have changed, and else whether the set holds
    /// the single receipt `(anchor, namespace, key)`, which every write moves.
    pub fn only_receipt_touched_indexed<'a, I>(
        &self,
        snapshot: u64,
        index: &FootprintIndex,
        written: I,
        anchor: rtdb_storage_encoding::id::Place,
        namespace: Option<[u8; 32]>,
        key: &[u8],
    ) -> Option<bool>
    where
        I: IntoIterator<Item = &'a ReadFootprint> + Clone,
    {
        if written.clone().into_iter().next().is_none() {
            return Some(false);
        }
        if index.touches_beside_ranges(self, snapshot) || !self.receipts_match_only(anchor, namespace, key) {
            return None;
        }
        if self.keys.iter().any(|(table, spans)| {
            index.table_touched_after(table, snapshot)
                && spans.iter().any(|(SpanKey(lo, hi), held)| {
                    written.clone().into_iter().any(|write| write.meets_keys(table, lo, hi, held))
                })
        }) {
            return None;
        }
        if self.ranges.iter().chain(&self.seeks).any(|(table, spans)| {
            index.table_touched_after(table, snapshot)
                && spans.iter().any(|(SpanKey(lo, hi), held)| {
                    written.clone().into_iter().any(|write| write.meets_range(table, lo, hi, held))
                })
        }) {
            return None;
        }
        Some(!self.receipts.is_empty())
    }
}

impl ReadSet {
    /// The keys of this set, fetched at the speculative head of `snapshot` (the position its cut ends at), that a write
    /// staged above it may have changed: `written` is the footprint of every write staged in `(snapshot, head]`, in
    /// position order. A point, whole, believed or since a basis, and the carriers of an entity are changed by a write of it, a range or seek (every retained version of the
    /// entities in its bounds) by a put whose `_id` key lies in its bounds or a write of an entity it holds, a count by
    /// any row of its table, and a batch or cut time above `snapshot` by any write at all. A receipt, and a count taken
    /// at the cut's own time, are read at that time, which every later write advances, so any write changes them.
    pub fn touched(&self, snapshot: u64, written: &[&ReadFootprint]) -> BTreeSet<ReadKey> {
        let mut touched = BTreeSet::new();
        if written.is_empty() {
            return touched;
        }
        self.touched_entities(written, &mut touched);
        self.touched_since(written, &mut touched);
        self.touched_views(written, &mut touched);
        self.touched_keys(written, &mut touched);
        self.touched_runs(written, &mut touched);
        self.touched_tables(written, &mut touched);
        self.touched_times(snapshot, &mut touched);
        touched
    }

    fn touched_entities(&self, written: &[&ReadFootprint], touched: &mut BTreeSet<ReadKey>) {
        for (table, rows) in &self.points {
            for iid in rows.keys() {
                if written.iter().any(|write| write.meets_row(table, *iid)) {
                    touched.insert(ReadKey::Point { table: table.clone(), iid: *iid });
                }
            }
        }
        for (table, rows) in &self.believed {
            for (iid, held) in rows {
                if written.iter().any(|write| write.meets_row(table, *iid)) {
                    touched.insert(ReadKey::Believed { table: table.clone(), iid: *iid, from: held.from });
                }
            }
        }
    }

    fn touched_since(&self, written: &[&ReadFootprint], touched: &mut BTreeSet<ReadKey>) {
        for (table, rows) in &self.since {
            for (iid, since) in rows.keys() {
                if written.iter().any(|write| write.meets_row(table, *iid)) {
                    touched.insert(ReadKey::Since { table: table.clone(), iid: *iid, since: *since });
                }
            }
        }
    }

    fn touched_views(&self, written: &[&ReadFootprint], touched: &mut BTreeSet<ReadKey>) {
        for read in self.carriers.keys() {
            if written.iter().any(|write| write.meets_row(&read.table, read.iid)) { touched.insert(ReadKey::Carriers(read.clone())); }
        }
        for read in self.shown.keys() {
            if written.iter().any(|write| write.meets_row(&read.table, read.iid)) { touched.insert(ReadKey::Shown(read.clone())); }
        }
    }

    fn touched_keys(&self, written: &[&ReadFootprint], touched: &mut BTreeSet<ReadKey>) {
        for (table, spans) in &self.keys {
            for (SpanKey(lo, hi), held) in spans {
                if written.iter().any(|write| write.meets_keys(table, lo, hi, held)) {
                    touched.insert(ReadKey::Keys { table: table.clone(), lo: lo.clone(), hi: hi.clone() });
                }
            }
        }
    }

    fn touched_runs(&self, written: &[&ReadFootprint], touched: &mut BTreeSet<ReadKey>) {
        for (table, spans) in &self.ranges {
            for (SpanKey(lo, hi), held) in spans {
                if written.iter().any(|write| write.meets_range(table, lo, hi, held)) {
                    touched.insert(ReadKey::Range { table: table.clone(), lo: lo.clone(), hi: hi.clone() });
                }
            }
        }
        for (table, spans) in &self.seeks {
            for (SpanKey(lo, hi), held) in spans {
                if written.iter().any(|write| write.meets_range(table, lo, hi, held)) {
                    touched.insert(ReadKey::Seek { table: table.clone(), lo: lo.clone(), hi: hi.clone() });
                }
            }
        }
    }

    fn touched_tables(&self, written: &[&ReadFootprint], touched: &mut BTreeSet<ReadKey>) {
        for (table, range) in self.counts.keys() {
            if range.valid_at().is_none() || written.iter().any(|write| write.meets_table(table)) {
                touched.insert(ReadKey::Count { table: table.clone(), range: range.clone() });
            }
        }
        for TableCovKey(table, identity, generation) in self.coverages.keys() {
            if written.iter().any(|write| write.meets_table(table)) {
                touched.insert(ReadKey::Coverage { table: table.clone(), identity: *identity, generation: *generation });
            }
        }
    }

    /// The reads at the time of a cut, which every write moves.
    fn touched_times(&self, snapshot: u64, touched: &mut BTreeSet<ReadKey>) {
        for (anchor, namespace, key) in self.receipts.keys() {
            touched.insert(ReadKey::Receipt { anchor: *anchor, namespace: *namespace, key: key.clone() });
        }
        for pos in self.batch_times.keys().filter(|pos| **pos > snapshot) {
            touched.insert(ReadKey::BatchTime { pos: *pos });
        }
    }

    /// Advances the visibility instant of the sole prefetched receipt `(anchor, namespace, key)` in place
    /// when no intervening write touched its row. Returns `true` iff the receipt exists and remains absent.
    pub fn advance_untouched_receipt(
        &mut self,
        anchor: rtdb_storage_encoding::id::Place,
        namespace: Option<[u8; 32]>,
        key: &[u8],
        at: Cut,
    ) -> bool {
        if !step::is_sole(self.receipts.len()) {
            return false;
        }
        let Some(((a, ns, k), receipt)) = self.receipts.iter_mut().next() else {
            return false;
        };
        if !step::is_receipt(*a == anchor, *ns == namespace, k.as_slice() == key) {
            return false;
        }
        receipt.at = at.system_time;
        receipt.visible().is_none()
    }

    /// Brings a prefetched set forward over the ordered decisions above it, including decisions already acknowledged.
    /// The caller reads residuals at the new head: counts retain no per-row evidence, a newly nominated identity
    /// can have older tombstones without a put in the range, and catalog changes can replace the selected history.
    pub fn bring_forward(
        &mut self, touched: BTreeSet<ReadKey>, staged: &[&StagedWrite], at: Cut,
        erasures: &rtdb_fold_core::erasure::LineageErasures, admission: &mut Admission,
    ) -> Result<BTreeSet<ReadKey>> {
        if staged.iter().any(|write| changes_everything(write)) {
            return Ok(touched);
        }
        let mut events = WrittenEvents::new();
        for (table, selection) in self.event_selection(&touched) {
            let held = ForwardEvents::from_staged(&table, &selection, staged, erasures)?;
            events.insert(table, held);
        }
        let mut charge = Charge { admission, bytes: 0 };
        let mut residual = BTreeSet::new();
        for key in touched {
            if !self.forward_key(&key, &mut events, staged, at, &mut charge)? {
                residual.insert(key);
            }
        }
        self.account.charge(charge.bytes);
        Ok(residual)
    }

    fn forward_key(
        &mut self, key: &ReadKey, events: &mut WrittenEvents, staged: &[&StagedWrite], at: Cut, charge: &mut Charge<'_>,
    ) -> Result<bool> {
        match key {
            ReadKey::Point { table, iid } => self.forward_point(table, *iid, events, charge),
            ReadKey::Believed { table, iid, .. } => self.forward_believed(table, *iid, events, charge),
            ReadKey::Since { table, iid, since } => self.forward_since(table, *iid, *since, events, charge),
            ReadKey::Range { table, lo, hi } | ReadKey::Seek { table, lo, hi } => {
                self.forward_span(table, lo, hi, matches!(key, ReadKey::Seek { .. }), events, at, charge)
            }
            ReadKey::Receipt { anchor, namespace, key } => self.forward_receipt((*anchor, *namespace, key.clone()), events, at, charge),
            ReadKey::BatchTime { pos } => Ok(self.forward_batch_time(*pos, staged)),
            // A write can add a row, segment or file absent from the prefetched evidence.
            ReadKey::Carriers(_) | ReadKey::Shown(_) | ReadKey::Keys { .. } | ReadKey::Count { .. } | ReadKey::Coverage { .. } => Ok(false),
        }
    }

    fn forward_point(&mut self, table: &TableRef, iid: Iid, events: &mut WrittenEvents, charge: &mut Charge<'_>) -> Result<bool> {
        let (Some(Some(written)), Some(history)) = (events.get_mut(table), self.points.get_mut(table).and_then(|rows| rows.get_mut(&iid))) else {
            return Ok(false);
        };
        match written {
            ForwardEvents::Points(points) => {
                if let Some(mut rows) = points.remove(&iid) {
                    charge_all(&rows, charge)?;
                    history.append(&mut rows);
                }
            }
            ForwardEvents::Shared(all) => {
                for event in all.iter().filter(|event| event.iid == iid) {
                    charge.event(event)?;
                    history.push(event.clone());
                }
            }
        }
        newest_first(history);
        Ok(true)
    }

    fn forward_span(
        &mut self, table: &TableRef, lo: &[u8], hi: &[u8], is_seek: bool, events: &WrittenEvents, at: Cut, charge: &mut Charge<'_>,
    ) -> Result<bool> {
        let entries = if is_seek { &mut self.seeks } else { &mut self.ranges };
        let (Some(Some(ForwardEvents::Shared(written))), Some(entries)) =
            (events.get(table), entries.get_mut(table).and_then(|spans| spans.get_mut(&SpanRef(lo, hi) as &dyn SpanLike)))
        else {
            return Ok(false);
        };
        let seek = is_seek.then(|| SeekVersions::decided_on(table, at.system_time));
        bring_forward_range(Arc::make_mut(entries), written, (&self.points, &self.aside), table, lo, hi, seek, charge)
    }

    fn forward_receipt(
        &mut self, key: slot::Slot<rtdb_storage_encoding::id::Place>, events: &WrittenEvents, at: Cut, charge: &mut Charge<'_>,
    ) -> Result<bool> {
        let (Some(Some(ForwardEvents::Shared(written))), Some(receipt)) =
            (events.get(&receipts_table()), self.receipts.get_mut(&key))
        else {
            return Ok(false);
        };
        for event in written.iter().filter(|event| event.iid == receipt.iid) {
            charge.event(event)?;
            receipt.events.push(event.clone());
        }
        newest_first(&mut receipt.events);
        receipt.at = at.system_time;
        Ok(true)
    }

    /// Brings the believed versions of one row forward. `false` leaves them to a read at the new head.
    fn forward_believed(&mut self, table: &TableRef, iid: Iid, events: &WrittenEvents, charge: &mut Charge<'_>) -> Result<bool> {
        let (Some(Some(written)), Some(held)) = (events.get(table), self.believed.get_mut(table).and_then(|rows| rows.get_mut(&iid))) else { return Ok(false) };
        // A point precedes its believed versions in ReadKey order, so a held one is already brought forward.
        if let Some(whole) = self.points.get(table).and_then(|rows| rows.get(&iid)) {
            let standing = visible::believed(whole, held.from);
            charge_all(standing, charge)?;
            held.events = standing.to_vec();
            return Ok(true);
        }
        let rows = written.of(iid);
        charge_all(&rows, charge)?;
        let mut whole = std::mem::take(&mut held.events);
        let was_whole = visible::is_whole(&whole, held.from);
        whole.extend(rows);
        newest_first(&mut whole);
        held.events = visible::believed(&whole, held.from).to_vec();
        // A range that this row enters needs its whole history, which a row that nothing settled still gives.
        if step::gives_whole(was_whole, matches!(written, ForwardEvents::Shared(_))) {
            charge_all(&whole, charge)?;
            self.points.entry(table.clone()).or_default().insert(iid, whole);
        }
        Ok(true)
    }

    /// Brings the versions of one row since a basis forward. `false` leaves them to a read at the new head.
    fn forward_since(&mut self, table: &TableRef, iid: Iid, since: u64, events: &WrittenEvents, charge: &mut Charge<'_>) -> Result<bool> {
        let (Some(Some(written)), Some(held)) = (events.get(table), self.since.get_mut(table).and_then(|rows| rows.get_mut(&(iid, since)))) else {
            return Ok(false);
        };
        let mut rows = written.of(iid);
        charge_all(&rows, charge)?;
        held.append(&mut rows);
        newest_first(held);
        let count = visible::changed_since(held, since).len();
        held.truncate(count);
        Ok(true)
    }

    /// Reads the time at `pos` from the newest staged batch that stands there or before it.
    fn forward_batch_time(&mut self, pos: u64, staged: &[&StagedWrite]) -> bool {
        let Some(time) = self.batch_times.get_mut(&pos) else { return false };
        *time = staged.iter().rev().map(|write| write.tx_key())
            .find(|batch| step::stands_at(batch.tx_id.0, pos))
            .map(|batch| batch.system_time).or(*time);
        true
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
        }
        self.cut = at;
        self.merge(fresh)?;
        Ok(self)
    }
}

/// The rows that enter a range by the written events, each with its key and its prefetched history.
type Entrants<'p> = BTreeMap<Iid, (Vec<u8>, &'p Vec<StoredEvent>)>;

/// The key under which a written row enters the range `[lo, hi)`, or a seek of `range`. `None` where it stays out.
fn entering_key(event: &StoredEvent, table: &TableRef, lo: &[u8], hi: &[u8], range: Option<&TypedRange>) -> Result<Option<Vec<u8>>> {
    let StoredOperation::Put(cells) = &event.operation else { return Ok(None) };
    let Some(id) = cells.get("_id") else { return Ok(None) };
    if let Some(range) = range {
        let seek = KeySeek { range, reverse: false, wanted: None };
        return seek.nominee(table, id, event.iid)?.map(|(key, _)| EntityId::from_handle_bytes(&key).map(id_bytes)).transpose();
    }
    let key = index_key(id);
    let inside = key.map(|key| rtdb_storage_encoding::index_key::KeySpan::new(lo, hi).holds(key));
    match step::entering(inside, lo.len(), hi.len()) {
        Entering::Keyed => Ok(key.map(|key| key.to_vec())),
        Entering::Unkeyed => Ok(Some(event.iid.0.to_vec())),
        Entering::StaysOut => Ok(None),
        Entering::Refused => Err(unordered_id(table)),
    }
}

/// Collects the rows that enter `entries`. `false` where the history of one of them was not prefetched whole.
fn collect_entrants<'p>(
    enters: &mut Entrants<'p>, entries: &RangeEntries, written: &[StoredEvent],
    (points, aside): (&'p BTreeMap<TableRef, BTreeMap<Iid, Vec<StoredEvent>>>, &AsideCells),
    table: &TableRef, lo: &[u8], hi: &[u8], range: Option<&TypedRange>,
) -> Result<bool> {
    let held: BTreeSet<_> = entries.iter().filter_map(|(_, history)| history.first().map(|event| event.iid)).collect();
    let table_points = points.get(table);
    for event in written {
        if !step::is_unjudged(held.contains(&event.iid), enters.contains_key(&event.iid)) { continue; }
        let Some(key) = entering_key(event, table, lo, hi, range)? else { continue; };
        // Points precede ranges and seeks in ReadKey order. A held point already includes this suffix.
        let Some(history) = table_points.and_then(|rows| rows.get(&event.iid)) else { return Ok(false); };
        // A range holds whole rows alone. Its own read refuses this one by its name.
        if aside.whole(table, history).is_err() { return Ok(false); }
        enters.insert(event.iid, (key, history));
    }
    Ok(true)
}

/// Appends to each entity that a range holds what was written of it.
fn extend_held(entries: &mut RangeEntries, written: &[StoredEvent], seek: Option<SeekVersions>, charge: &mut Charge<'_>) -> Result<()> {
    for (_, history) in entries.iter_mut() {
        let Some(iid) = history.first().map(|event| event.iid) else { continue; };
        for event in written.iter().filter(|event| event.iid == iid) {
            charge.event(event)?;
            history.push(event.clone());
        }
        newest_first(history);
        if let Some(versions) = seek { *history = visible::seen(std::mem::take(history), versions.window()); }
    }
    Ok(())
}

/// Adds retained events to existing nominations, plus newly nominated entities whose base point history was prefetched.
/// A range holds every version of an entity, and a seek those that `seek` asks for at the new cut.
pub(super) fn bring_forward_range(
    entries: &mut RangeEntries, written: &[StoredEvent],
    prefetched: (&BTreeMap<TableRef, BTreeMap<Iid, Vec<StoredEvent>>>, &AsideCells),
    table: &TableRef, lo: &[u8], hi: &[u8], seek: Option<SeekVersions>, charge: &mut Charge<'_>,
) -> Result<bool> {
    let range = seek.map(|_| byte_range(lo, hi)).transpose()?;
    let mut enters = Entrants::new();
    if !collect_entrants(&mut enters, entries, written, prefetched, table, lo, hi, range.as_ref())? { return Ok(false); }
    extend_held(entries, written, seek, charge)?;
    for (_, (key, history)) in enters {
        let history = match seek {
            Some(versions) => visible::seen(history.clone(), versions.window()),
            None => history.clone(),
        };
        charge_all(&history, charge)?;
        entries.push((key, history));
    }
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(true)
}

#[cfg(test)]
#[test]
fn staged_event_selection_unions_points_and_receipts_and_widens_for_seeks() {
    let table = receipts_table();
    let anchor = rtdb_storage_encoding::id::Place::Home;
    let key = b"retry".to_vec();
    let mut reads = ReadSet::new(Cut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], 4), system_time: Timestamp(4) });
    reads.receipts.insert((anchor, None, key.clone()), ReceiptRead { iid: Iid([1; 16]), events: vec![], at: Timestamp(4) });
    let mut touched = BTreeSet::from([
        ReadKey::Receipt { anchor, namespace: None, key },
        ReadKey::Point { table: table.clone(), iid: Iid([2; 16]) },
    ]);
    let selected = reads.event_selection(&touched);
    assert!(selected[&table].contains(Iid([1; 16])));
    assert!(selected[&table].contains(Iid([2; 16])));
    assert!(!selected[&table].contains(Iid([3; 16])));
    touched.insert(ReadKey::Seek { table: table.clone(), lo: vec![], hi: vec![] });
    assert!(reads.event_selection(&touched)[&table].contains(Iid([3; 16])));
}
