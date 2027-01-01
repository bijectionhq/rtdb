//! A local root contains the shared fold's register sections, frozen Arrow batches and signed deltas.
//! A checkpoint must not preserve the transaction requests that supplied erased cells.
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bincode::Options;
use arrow_buffer::Buffer;
use rtdb_arrow_ipc::{reader::StreamDecoder, writer::StreamWriter};
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::erasure::{EventMask, LineageErasures};
use rtdb_fold_persisted::{
    BaseHead, HeadExtension, live::{FrozenLive, LiveTable, IndexBatch, StagedWrite, TableWrite, identical_types}, persisted::rebuild_census,
};
use rtdb_format::event::{EncodedEvent, PageEvent};
use crate::decision_log::Tip;
use rtdb_history::Entry;
use rtdb_index::section::IndexDelta;
use rtdb_storage_encoding::{
    coord::{TimedCut, Version}, hash::Digest, id::{PlacementClass, TableRef}, logical::{IntervalUnit, ListKind, LogicalType, ScalarType}, ordered::StructFields,
    position::TransactionKey, row_key::split_key, schema::Schema, time::EventOp, value::Value,
};
use rtdb_tx::{transact::TransactState, typed::{Index, places_key}};
use rtdb_value::{error::Result, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

use crate::{engine::{Engine, invalid}, erased::Erased, fold_step, limits_step::{self, PutLayout}};

/// A bound on the same bincode image that capture would produce. Only the installed
/// head owns it. A candidate shares the unchanged table layouts until the barrier.
#[derive(Clone)]
pub(crate) struct ImageBound {
    pub bytes: u64,
    registers_without_addresses: u64,
    /// A change copies the map's node. The names in it are shared, so that costs no copy of theirs.
    streams: Streams,
}

type Streams = imbl::OrdMap<Arc<TableRef>, StreamBound>;

#[derive(Clone)]
struct StreamBound {
    schema: arrow_schema::SchemaRef,
    fields: Arc<BTreeSet<String>>,
    put_fields: Arc<BTreeMap<String, arrow_schema::DataType>>,
    reserve: u64,
}

// DefaultOptions uses at most a tag and eight bytes for any integer or length.
const WORD: u64 = 9;

impl ImageBound {
    pub fn measured(db: &Engine, bytes: u64) -> Self {
        Self {
            bytes, streams: Default::default(),
            registers_without_addresses: db.head().meta.checkpoint_bytes_without_addresses().unwrap_or(0),
        }
    }

    pub fn measure(db: &Engine, tip: Tip) -> Result<Option<Self>> {
        let mut streams = Default::default();
        let snapshot = Image::capture_into(db, tip, &mut streams)?;
        let Ok(bytes) = bincode::DefaultOptions::new().serialized_size(&snapshot) else {
            return Ok(None);
        };
        Ok(Some(Self { streams, ..Self::measured(db, bytes) }))
    }

    /// The entry already contains the position and length-prefixed bodies.
    /// Allow both tip counters, the map count and the length of an existing answer list to widen.
    pub fn answers(mut self, body: u64) -> Option<Self> {
        self.bytes = self.bytes.checked_add(body)?.checked_add(4 * WORD)?;
        Some(self)
    }

    /// A witness changes only the tip and registers. A transaction can also append
    /// one signed address record, one digest, one live batch and its table writes.
    pub fn advance(mut self, db: &Engine, next: &Engine, write: Option<&StagedWrite>) -> Option<Self> {
        let head = next.head();
        if !limits_step::same_checkpoint_base(
            next.retained_floor() == db.retained_floor(),
            head.meta.index().addresses_signed_from() == db.head().meta.index().addresses_signed_from(),
            db.erases.ptr_eq(&next.erases), db.erased.ptr_eq(&next.erased),
            Arc::ptr_eq(db.head().snapshot().lineage_erasures(), head.snapshot().lineage_erasures()),
        ) {
            return None;
        }
        let registers = head.meta.checkpoint_bytes_without_addresses().ok()?;
        // The register vector length and both tip counters may widen.
        self.bytes = self.bytes.checked_sub(self.registers_without_addresses)?.checked_add(registers)?.checked_add(3 * WORD)?;
        self.registers_without_addresses = registers;
        let Some(write) = write else { return Some(self) };
        if !limits_step::incremental_write(next.redefined(), write.renews_tables()) { return None; }
        self.charge_addresses(next)?;
        self.charge_batch(db, next, write)?;
        self.charge_tables(db, next, write)?;
        Some(self)
    }

    fn charge_addresses(&mut self, next: &Engine) -> Option<()> {
        let head = next.head();
        let at = next.cut().basis.version();
        for record in head.meta.index().row_addresses(at..=at) {
            // RowAddressHistory repeats RowAddresses::to_proto verbatim. Allow a
            // protobuf key and length plus widening of the payload and section lengths.
            self.bytes = self.bytes.checked_add(record.encode().ok()?.len() as u64)?.checked_add(5 + 3 * 10)?;
        }
        Some(())
    }

    fn charge_batch(&mut self, db: &Engine, next: &Engine, write: &StagedWrite) -> Option<()> {
        let at = next.cut().basis.version();
        let batch = next.head().live().batches().get(&at.0)?;
        let commit = next.commits.get(&at.0)?;
        Self::check_delta(db, at, write.index())?;
        // Two map counts, followed by the new key/value pairs.
        let added = (at.0, commit, at.0, batch.t, &batch.labels, write.index());
        let size = bincode::DefaultOptions::new().serialized_size(&added).ok()?;
        self.bytes = self.bytes.checked_add(2 * WORD)?.checked_add(size)?;
        Some(())
    }

    // An index delta belongs wholly to this batch.
    // Never charge a section repair as a delta.
    fn check_delta(db: &Engine, at: Version, index: &IndexDelta) -> Option<()> {
        for (key, entries) in index {
            if entries.iter().any(|entry| entry.at != at.0) { return None; }
            let live = db.head().live();
            if live.head_sections(key).any(|s| !s.is_empty())
                && live.section_coverage(key, db.cut().basis.position()).0 == 0
            {
                return None;
            }
        }
        Some(())
    }

    fn charge_tables(&mut self, db: &Engine, next: &Engine, write: &StagedWrite) -> Option<()> {
        let head = next.head();
        for (name, change) in write.tables() {
            let before = db.head().live().tables().get(name)?;
            let after = head.live().tables().get(name)?;
            if !limits_step::same_table_layout(
                identical_types(before.column_types(), after.column_types()),
                before.declared_columns() == after.declared_columns(),
                db.head().snapshot().placement(name) == head.snapshot().placement(name),
            ) {
                return None;
            }
            if let Some(rows) = change.batch() {
                let growth = self.streams.get_mut(name)?.append(next, name, after, rows)?;
                self.bytes = self.bytes.checked_add(growth)?;
            }
        }
        Some(())
    }
}

fn put_struct_fields(schema: &arrow_schema::Schema) -> Option<&arrow_schema::Fields> {
    let op = schema.field_with_name("op").ok()?;
    let arrow_schema::DataType::Union(union_fields, _) = op.data_type() else { return None; };
    for (_, field) in union_fields.iter() {
        if field.name() == "put" {
            if let arrow_schema::DataType::Struct(fields) = field.data_type() {
                return Some(fields);
            }
        }
    }
    None
}

/// Conservative upper bound on `rtdb_format::page_limit::cell_bytes` for one
/// absent/null cell of `ty` materialized when unifying a subset batch into the
/// table's schema. Returns `None` for any non-additive or unexpected type so
/// callers fall back to exact `copy_page_events`.
fn absent_cell_bytes(ty: &LogicalType) -> Option<u64> {
    match ty {
        LogicalType::Nothing | LogicalType::Null => Some(0),
        LogicalType::Maybe(inner) => absent_cell_bytes(inner),
        LogicalType::Scalar(scalar) => 1u64.checked_add(scalar_slot_bytes(scalar)?),
        LogicalType::List { kind: ListKind::FixedSizeList(width), element } =>
            limits_step::absent_list_bytes(limits_step::slot_width(*width)?, absent_cell_bytes(element)?),
        LogicalType::List { kind: ListKind::List | ListKind::Set | ListKind::Map { .. } | ListKind::TimestampTzRange, .. } => Some(1 + 4),
        LogicalType::Struct(fields) => absent_struct_bytes(fields.values()),
        LogicalType::Union(legs) => absent_union_bytes(legs.iter()),
        LogicalType::RunEndEncoded { .. } => None,
    }
}

/// One validity mark and every field.
fn absent_struct_bytes<'a>(mut fields: impl Iterator<Item = &'a LogicalType>) -> Option<u64> {
    fields.try_fold(1u64, |sum, field| sum.checked_add(absent_cell_bytes(field)?))
}

/// One validity mark, one type tag, a dense offset of four bytes and the widest leg.
fn absent_union_bytes<'a>(mut legs: impl Iterator<Item = &'a LogicalType>) -> Option<u64> {
    6u64.checked_add(legs.try_fold(0u64, |widest, leg| Some(widest.max(absent_cell_bytes(leg)?)))?)
}

/// The value slot of one scalar beside its validity mark. A variable value has only its offset.
fn scalar_slot_bytes(scalar: &ScalarType) -> Option<u64> {
    match scalar {
        ScalarType::Time { bit_width, .. } => Some(u64::from(*bit_width).div_ceil(8)),
        ScalarType::Decimal { bit_width, .. } => Some(u64::from(*bit_width).div_ceil(8)),
        ScalarType::FixedSizeBinary(width) => limits_step::slot_width(*width),
        ScalarType::Interval(IntervalUnit::YearMonth) => Some(4),
        ScalarType::Interval(IntervalUnit::DayTime) => Some(8),
        ScalarType::Interval(IntervalUnit::MonthDayNano) => Some(16),
        _ => plain_slot_bytes(scalar),
    }
}

/// The slot of a scalar whose kind alone fixes its width.
fn plain_slot_bytes(scalar: &ScalarType) -> Option<u64> {
    match scalar {
        ScalarType::Bool | ScalarType::I8 | ScalarType::U8 => Some(1),
        ScalarType::I16 | ScalarType::U16 | ScalarType::F16 => Some(2),
        ScalarType::I32 | ScalarType::U32 | ScalarType::F32 | ScalarType::DateDay
        | ScalarType::Utf8 | ScalarType::Binary | ScalarType::Keyword | ScalarType::Uri
        | ScalarType::Oid | ScalarType::RegClass | ScalarType::RegProc => Some(4),
        ScalarType::I64 | ScalarType::U64 | ScalarType::F64 | ScalarType::DateMilli
        | ScalarType::Timestamp { .. } | ScalarType::Duration(_) => Some(8),
        ScalarType::IntervalMonthDayMicro | ScalarType::Uuid => Some(16),
        ScalarType::Time { .. } | ScalarType::Decimal { .. } | ScalarType::FixedSizeBinary(_) | ScalarType::Interval(_) => None,
    }
}

impl StreamBound {
    /// IPC V5 writes one uncompressed batch with 64-byte buffer alignment.
    /// Reserve a full validity bitmap even for all-valid arrays (the first null
    /// can materialise it), and a whole alignment unit per data or validity
    /// buffer. Pay this once after each exact measurement, including for children.
    fn layout(rows: &IndexBatch) -> Option<Self> {
        let schema = rows.arrow().schema();
        let fields = schema.fields().iter().map(|field| field.name().clone()).collect();
        let put_fields = put_struct_fields(schema.as_ref())
            .map(|fields| fields.iter().map(|f| (f.name().clone(), f.data_type().clone())).collect())
            .unwrap_or_default();
        let mut reserve = WORD; // bincode stream length
        for column in rows.arrow().columns() {
            let data = column.to_data();
            let mut pending = vec![&data];
            while let Some(node) = pending.pop() {
                let buffers = (node.buffers().len() as u64).checked_add(1)?;
                reserve = reserve.checked_add(buffers.checked_mul(64)?)?.checked_add(node.len().div_ceil(8) as u64)?;
                pending.extend(node.child_data());
            }
        }
        Some(Self { schema, fields: Arc::new(fields), put_fields: Arc::new(put_fields), reserve })
    }

    /// Extra bytes per `Put` event when `rows`'s `put` struct is a strict-type
    /// subset of `self.put_fields` (no column type widening), avoiding a full
    /// `IndexBatch::copy_page_events` repack on steady-state commits.
    fn subset_put_overhead(&self, rows: &IndexBatch, types: &StructFields<LogicalType>) -> Option<u64> {
        let Some(row_put_fields) = put_struct_fields(rows.arrow().schema_ref().as_ref()) else {
            return Some(0);
        };
        let contained = row_put_fields.iter().all(|field| self.put_fields.get(field.name()) == Some(field.data_type()));
        match limits_step::put_layout(!self.put_fields.is_empty(), contained, row_put_fields.len() == types.len()) {
            PutLayout::Unknown => return None,
            PutLayout::Whole => return Some(0),
            PutLayout::Missing => {}
        }
        let mut extra = 0u64;
        for (name, ty) in types {
            if row_put_fields.find(name).is_none() {
                extra = extra.checked_add(absent_cell_bytes(ty)?)?;
            }
        }
        Some(extra)
    }

    /// Only additive layouts. Copy just the staged events under the table's
    /// unified schema so absent cells and widened value slots cost their full width.
    fn append(&mut self, db: &Engine, name: &TableRef, table: &LiveTable, rows: &IndexBatch) -> Option<u64> {
        let types = table.column_types();
        if types.is_empty() || !types.values().all(additive) { return None; }
        let events = Self::retained_events(db, name, rows)?;
        if rows.arrow().schema_ref().as_ref() == self.schema.as_ref() {
            if !limits_step::same_stream_layout(rows.view().has_redacted_leg(), true) { return None; }
            return self.charge_page_events(&events, 0);
        }
        let top_known = rows.arrow().schema().fields().iter().all(|field| self.fields.contains(field.name()));
        if limits_step::same_stream_layout(rows.view().has_redacted_leg(), top_known)
            && let Some(extra_per_put) = self.subset_put_overhead(rows, types)
        {
            return self.charge_page_events(&events, extra_per_put);
        }
        let delta = IndexBatch::copy_page_events(&events, types, db.state.memory()).ok()?;
        // A new optional column or union leg would change the old rows' layout.
        let known = delta.arrow().schema().fields().iter().all(|field| self.fields.contains(field.name()));
        if !limits_step::same_stream_layout(delta.view().has_redacted_leg(), known) { return None; }
        self.charge_events(&delta)
    }

    fn retained_events(db: &Engine, name: &TableRef, rows: &IndexBatch) -> Option<Vec<PageEvent>> {
        let memory = db.state.memory();
        let events = rows.view().page_events().ok()?;
        let masks = db.head().snapshot().lineage_erasures();
        if !masks.is_empty() {
            for event in &events {
                if !matches!(rtdb_fold_persisted::erasure::page_event_mask(masks, name, event, memory).ok()?, EventMask::Retain) {
                    return None;
                }
            }
        }
        Some(events)
    }

    fn charge_events(&mut self, delta: &IndexBatch) -> Option<u64> {
        self.charge_page_events(&delta.view().page_events().ok()?, 0)
    }

    fn charge_page_events(&mut self, events: &[PageEvent], extra_per_put: u64) -> Option<u64> {
        // stored_bytes charges the document recursively, including validity,
        // offsets and dense union tags, plus both variable evidence payloads
        // and 160 bytes per event for all fixed and optional header columns.
        events.iter().try_fold(std::mem::take(&mut self.reserve), |sum, event| {
            limits_step::event_charge(sum, event.stored_bytes().ok()? as u64, extra_per_put, event.header().op == EventOp::Put)
        })
    }
}

fn additive(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Nothing | LogicalType::Null | LogicalType::Scalar(_) => true,
        LogicalType::Maybe(value) => additive(value),
        LogicalType::List {
            kind: ListKind::List | ListKind::Set | ListKind::Map { .. } | ListKind::FixedSizeList(_) | ListKind::TimestampTzRange,
            element,
        } => additive(element),
        LogicalType::Struct(fields) => fields.values().all(additive),
        LogicalType::Union(legs) => legs.iter().all(additive),
        LogicalType::RunEndEncoded { .. } => false,
    }
}

#[derive(Serialize, Deserialize)]
struct Table {
    /// A dropped name keeps it, so no definition tells it.
    placement: PlacementClass,
    types: StructFields<LogicalType>,
    declarations: StructFields<LogicalType>,
    stream: Option<Vec<u8>>,
}

#[derive(Serialize, Deserialize)]
struct Batch {
    time: Timestamp,
    labels: Vec<Vec<u8>>,
    index: IndexDelta,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Image {
    sequence: u64,
    ordinal: u32,
    registers: Vec<u8>,
    tables: BTreeMap<TableRef, Table>,
    batches: BTreeMap<u64, Batch>,
    commits: imbl::OrdMap<u64, (Timestamp, Digest)>,
    erases: imbl::OrdMap<[u8; 16], TimedCut>,
    erased: imbl::OrdMap<u64, Erased>,
    answers: BTreeMap<u64, Vec<Vec<u8>>>,
}

impl Image {
    pub fn capture(db: &Engine, tip: Tip) -> Result<Self> {
        Self::capture_into(db, tip, &mut Default::default())
    }

    fn capture_into(db: &Engine, tip: Tip, streams: &mut Streams) -> Result<Self> {
        let head = db.head();
        if !fold_step::matches_cut(true, head.cut().basis.position(), tip.version.0) { return Err(invalid()); }
        let registers = BaseHead.checkpoint(&head.meta, &BaseHead.inventory()?)?.encode()?;
        let mut tables = BTreeMap::new();
        let mut batches = BTreeMap::new();
        let memory = db.state.memory();
        let floor = db.retained_floor().0;
        if let Some(hi) = head.live().latest_completed_tx() {
            // An erase below the floor is told to nobody any more, so its rows lose their keys too.
            let settled = restore_masks(db.erased.range(..=floor), db.id().0);
            let frozen = head.live().seal_merged()?.freeze(hi)?
                .masking_erased(&settled, memory)?.keeping_keys(head.snapshot().lineage_erasures(), memory)?;
            let unnamed = Unnamed::of(&frozen, db.erased.range(..=floor).flat_map(|(_, erased)| erased.tables()), floor)?;
            capture_frozen(&frozen, db, &unnamed, &mut batches, &mut tables, streams)?;
        }
        let commits = db.commits.iter().filter(|(at, _)| fold_step::retained(**at, floor)).map(|(&at, &commit)| (at, commit)).collect();
        let answers = db.held.iter().filter(|(at, _)| fold_step::retained(**at, floor)).map(|(&at, bodies)| (at, bodies.clone())).collect();
        let erased = db.erased.iter().filter_map(|(&at, erased)| erased.in_image(at, floor).map(|kept| (at, kept))).collect();
        Ok(Self {
            sequence: tip.sequence, ordinal: tip.ordinal, registers, batches, tables, commits, erases: db.erases.clone(), erased, answers,
        })
    }

    /// Install on an empty store. The checkpoint carries no private row representation or query state.
    pub async fn install(self, db: &mut Engine, tip: Tip) -> Result<()> {
        if !fold_step::image_tip(self.sequence, self.ordinal, tip.sequence, tip.ordinal) { return Err(invalid()); }
        let sections = Entry::try_decode(&self.registers)?;
        let meta = BaseHead.open(&sections, &BaseHead.inventory()?, tip.version)?;
        let cut = meta.head();
        if !fold_step::matches_cut(cut.basis.database_id() == db.id().0, cut.basis.position(), tip.version.0) { return Err(invalid()); }
        let memory = db.state.memory().clone();
        let writes = table_writes(self.tables, tip.version, &memory)?;
        let staged = stage(self.batches, writes, tip)?;
        let mut head = db.head().recorded(&staged.iter().collect::<Vec<_>>(), Arc::new(meta))?.with_applied_version(tip.version);
        if let Some(floor) = head.meta.raised_floor() {
            let catalog = head.catalog().with_floor_raised(floor.time);
            head = head.with_catalog(Arc::new(catalog));
        }
        head = head.with_lineage_erasures(Arc::new(restore_masks(&self.erased, db.id().0)));
        if !fold_step::is_genesis(tip.version.0) {
            let mut census = rebuild_census(&head, db.buffers(), &memory, cut).await?;
            census.advance_moment_time(head.meta.census_fold().moment_time());
            head = head.with_census(census);
        }
        db.state = TransactState::new(head, memory);
        db.imaged = tip.version;
        db.erased = self.erased;
        db.commits = self.commits;
        db.erases = self.erases;
        db.checkpoint_floor = db.retained_floor();
        restore_held_answers(db, self.answers).await?;
        db.build_sections().await
    }
}

/// In-place volatile checkpoint compaction: masks erased rows and prunes
/// below-floor metadata directly on `db` without Arrow IPC encoding/decoding,
/// register serialization, or full transaction replay. Returns `Ok(false)` to
/// fall back to full `Image::capture` + `install` when sealed segments or
/// below-floor held answers are present.
pub(crate) async fn compact_volatile(db: &mut Engine, tip: Tip) -> Result<bool> {
    let head = db.head().clone();
    if !fold_step::matches_cut(true, head.cut().basis.position(), tip.version.0) {
        return Err(invalid());
    }
    let floor = db.retained_floor().0;
    let oldest_held = db.held.iter().next().map(|(&at, _)| at);
    if !fold_step::can_compact_volatile(head.live().sealed_is_empty(), oldest_held, floor) {
        return Ok(false);
    }
    let memory = db.state.memory().clone();
    let mut omitted = false;
    let live = if head.live().latest_completed_tx().is_some() {
        let settled = restore_masks(db.erased.range(..=floor), db.id().0);
        let Some(mut live) = head.live().mask_active_tables(&settled, head.snapshot().lineage_erasures(), &memory)? else {
            return Ok(false);
        };
        if db.erased.range(..=floor).next().is_some() {
            let unnamed = Unnamed::of_live(
                &live,
                db.erased.range(..=floor).flat_map(|(_, erased)| erased.tables()),
                floor,
            )?;
            if !unnamed.kept.is_empty() {
                let table_names: Vec<TableRef> = live.tables().keys().map(|t| (**t).clone()).collect();
                for name in table_names {
                    let Some(entries) = unnamed.of_index(&name) else { continue };
                    let Some(table) = live.tables().get(&name).cloned() else { continue };
                    if let Some(filtered) = live.filter_active_table(&name, |event| Ok(!entries.covers(&table, event)?), &memory)? {
                        live = filtered;
                        omitted = true;
                    }
                }
            }
        }
        Some(live)
    } else {
        None
    };
    let commits = db.commits.iter().filter(|(at, _)| fold_step::retained(**at, floor)).map(|(&at, &commit)| (at, commit)).collect();
    let erased: imbl::OrdMap<u64, Erased> = db.erased.iter().filter_map(|(&at, erased)| erased.in_image(at, floor).map(|kept| (at, kept))).collect();
    let mut next_head = match live {
        Some(live) => head.with_live(live),
        None => head,
    };
    if let Some(raised) = next_head.meta.raised_floor() {
        let catalog = next_head.catalog().with_floor_raised(raised.time);
        next_head = next_head.with_catalog(Arc::new(catalog));
    }
    next_head = next_head.with_lineage_erasures(Arc::new(restore_masks(&erased, db.id().0)));
    if fold_step::rebuild_after_compaction(omitted, tip.version.0) {
        let cut = next_head.meta.head();
        let mut census = rebuild_census(&next_head, db.buffers(), &memory, cut).await?;
        census.advance_moment_time(next_head.meta.census_fold().moment_time());
        next_head = next_head.with_census(census);
    }
    db.state = TransactState::new(next_head, memory);
    db.imaged = tip.version;
    db.erased = erased;
    db.commits = commits;
    db.checkpoint_floor = db.retained_floor();
    if omitted {
        db.build_sections().await?;
    }
    Ok(true)
}

async fn restore_held_answers(db: &mut Engine, answers: BTreeMap<u64, Vec<Vec<u8>>>) -> Result<()> {
    for (at, bodies) in answers {
        db.restore_answers(at, &bodies).await?;
        db.held.insert(at, bodies);
    }
    Ok(())
}

fn restore_masks<'a>(erases: impl IntoIterator<Item = (&'a u64, &'a Erased)>, issuer: [u8; 16]) -> LineageErasures {
    let mut masks = LineageErasures::default();
    for (&at, erased) in erases { erased.mask(&mut masks, issuer, at); }
    masks
}

/// The index entries that go with the rows that erases at or below the floor took. An entry spells the key of its row, or its
/// place, and nobody asks for an entry from below the floor of a row that has no version left.
struct Unnamed {
    floor: u64,
    /// The keys of the rows that stay in each table that such an erase reached, and the entry of each place they are at.
    kept: BTreeMap<TableRef, (BTreeSet<Vec<u8>>, BTreeSet<Vec<u8>>)>,
}

impl Unnamed {
    fn of<'a>(frozen: &FrozenLive, reached: impl Iterator<Item = &'a TableRef>, floor: u64) -> Result<Self> {
        let mut kept = BTreeMap::new();
        for name in reached.collect::<BTreeSet<_>>() {
            let (mut keys, mut places) = (BTreeSet::new(), BTreeSet::new());
            if let Some((_, table)) = frozen.tables().find(|(table, _)| *table == name) {
                Self::collect_table_keys(table, &mut keys, &mut places)?;
            }
            kept.insert(name.clone(), (keys, places));
        }
        Ok(Self { floor, kept })
    }

    fn of_live<'a>(
        live: &rtdb_fold_persisted::live::LiveIndex,
        reached: impl Iterator<Item = &'a TableRef>,
        floor: u64,
    ) -> Result<Self> {
        let mut kept = BTreeMap::new();
        for name in reached.collect::<BTreeSet<_>>() {
            let (mut keys, mut places) = (BTreeSet::new(), BTreeSet::new());
            if let Some(table) = live.tables().get(name) {
                Self::collect_table_keys(table, &mut keys, &mut places)?;
            }
            kept.insert(name.clone(), (keys, places));
        }
        Ok(Self { floor, kept })
    }

    fn collect_table_keys(
        table: &LiveTable,
        keys: &mut BTreeSet<Vec<u8>>,
        places: &mut BTreeSet<Vec<u8>>,
    ) -> Result<()> {
        for batch in table.batches() {
            if batch.is_compact() {
                for row in 0..batch.len() {
                    let Some(key) = batch.compact_binary_id(row) else { continue };
                    if let Some((place, _)) = split_key(key) { places.insert(places_key(&place)); }
                    keys.insert(key.to_vec());
                }
                continue;
            }
            for event in batch.view().page_events()? {
                let Some(key) = put_id(&event, table)? else { continue };
                if let Some((place, _)) = split_key(&key) { places.insert(places_key(&place)); }
                keys.insert(key);
            }
        }
        Ok(())
    }

    /// The entries that go of the index table `name`. None where such an erase did not reach the table that it indexes.
    fn of_index(&self, name: &TableRef) -> Option<UnnamedEntries<'_>> {
        if self.kept.is_empty() { return None; }
        let (kind, indexed) = Index::named(name)?;
        Some(UnnamedEntries { floor: self.floor, kind, reached: self.kept.get(&indexed.table_ref())? })
    }
}

/// What [`Unnamed`] takes from one index table.
struct UnnamedEntries<'a> {
    floor: u64,
    kind: Index,
    reached: &'a (BTreeSet<Vec<u8>>, BTreeSet<Vec<u8>>),
}

impl UnnamedEntries<'_> {
    fn covers(&self, index: &LiveTable, event: &PageEvent) -> Result<bool> {
        let at = event.header().version().transaction_version().0;
        let Some((keys, places)) = fold_step::index_candidate(Some(self.reached), at, self.floor) else { return Ok(false) };
        let survives = put_id(event, index)?.map(|entry| {
            let (survivors, target) = fold_step::index_target(keys, places, self.kind.row_of(&entry), entry);
            survivors.contains(&target)
        });
        Ok(fold_step::omit_index_entry(survives))
    }
}

/// The storage key that a put is stored under. A typed table and its indexes store it as bytes.
fn put_id(event: &PageEvent, table: &LiveTable) -> Result<Option<Vec<u8>>> {
    let header = event.header();
    let Some(ty) = fold_step::put_column(table.column_types().get("_id"), header.op == EventOp::Put) else { return Ok(None) };
    Ok(match event.put_cell("_id", ty)?.into_owned() { Value::Binary(key) => Some(key), _ => None })
}

impl Table {
    fn capture(
        name: &TableRef, table: &LiveTable, unnamed: &Unnamed, placement: PlacementClass, memory: &Arc<MemoryBudget>,
        streams: &mut Streams,
    ) -> Result<(Self, bool)> {
        // A table's physical batches can have different schemas. Unify their cells using the fold's own copier.
        let mut events = Vec::new();
        let unnamed = unnamed.of_index(name);
        for batch in table.batches() {
            for event in batch.view().page_events()? {
                let covered = match &unnamed { Some(entries) => entries.covers(table, &event)?, None => false };
                if !covered { events.push(event); }
            }
        }
        let omitted = events.len() != table.row_count() as usize;
        let stream = if !fold_step::checkpoint_stream(events.len()) {
            None
        } else {
            let rows = IndexBatch::copy_page_events(&events, table.column_types(), memory)?;
            if let Some(bound) = StreamBound::layout(&rows) { streams.insert(Arc::new(name.clone()), bound); }
            // Room for the rows at once: a vector that grew into them would keep up to twice as much.
            let mut bytes = Vec::with_capacity(rows.funded().retained_bytes());
            {
                let mut writer = StreamWriter::try_new(&mut bytes, &rows.arrow().schema()).map_err(|_| invalid())?;
                writer.write(rows.arrow()).map_err(|_| invalid())?;
                writer.finish().map_err(|_| invalid())?;
            }
            bytes.shrink_to_fit();
            Some(bytes)
        };
        Ok((Self {
            placement, types: table.column_types().clone(), declarations: table.declared_columns().clone(), stream,
        }, omitted))
    }
}

fn capture_frozen(
    frozen: &FrozenLive, db: &Engine, unnamed: &Unnamed, batches: &mut BTreeMap<u64, Batch>,
    tables: &mut BTreeMap<TableRef, Table>, streams: &mut Streams,
) -> Result<()> {
    let snapshot = db.head().snapshot();
    let memory = db.state.memory();
    for (&at, batch) in frozen.batches() {
        batches.insert(at, Batch { time: batch.t, labels: batch.labels.clone(), index: Default::default() });
    }
    let mut omitted = false;
    for (name, table) in frozen.tables() {
        let (captured, skipped) = Table::capture(name, table, unnamed, snapshot.placement(name).clone(), memory, streams)?;
        omitted |= skipped;
        tables.insert(name.clone(), captured);
        // A mask rewrite can change the put schema.
        if !db.head().live().tables().get(name).is_some_and(|live| Arc::ptr_eq(live, table)) {
            streams.remove(name);
        }
        capture_sections(frozen, name, batches)?;
    }
    // A surviving key can bring back old index events filtered by Unnamed in another table.
    if omitted { streams.clear(); }
    Ok(())
}

fn capture_sections(frozen: &FrozenLive, name: &TableRef, batches: &mut BTreeMap<u64, Batch>) -> Result<()> {
    for (key, section) in frozen.sections(name) {
        for entry in section.entries() {
            let batch = batches.get_mut(&entry.at).ok_or_else(invalid)?;
            batch.index.entry(key.clone()).or_default().push(entry.clone());
        }
    }
    Ok(())
}

/// Rows that lie together in one batch of a stream.
type Run = (Arc<IndexBatch>, std::ops::Range<usize>);

/// The batches of `stream`, whose columns are slices of it.
fn stream_batches(stream: Vec<u8>, memory: &Arc<MemoryBudget>) -> Result<Vec<Arc<IndexBatch>>> {
    let mut decoder = StreamDecoder::new();
    let mut rest = Buffer::from_vec(stream);
    let mut batches = Vec::new();
    while !rest.is_empty() {
        if let Some(batch) = decoder.decode(&mut rest).map_err(|_| invalid())? { batches.push(IndexBatch::new(batch, memory)?); }
    }
    decoder.finish().map_err(|_| invalid())?;
    Ok(batches)
}

/// The neighbouring rows of each transaction, in the order in which they lie.
fn version_runs(source: &IndexBatch) -> Vec<(u64, std::ops::Range<usize>)> {
    let version = |header: &rtdb_storage_encoding::time::EventHeader| header.version().transaction_version().0;
    let mut start = 0;
    source.headers().chunk_by(|a, b| version(a) == version(b)).filter_map(|run| {
        let rows = start..start + run.len();
        start = rows.end;
        run.first().map(|first| (version(first), rows))
    }).collect()
}

/// The rows of one transaction. Only rows that do not lie together are copied.
fn rows_of_version(runs: &[Run], types: &StructFields<LogicalType>, memory: &Arc<MemoryBudget>) -> Result<Option<Arc<IndexBatch>>> {
    match runs {
        [] => Ok(None),
        [(source, rows)] => source.slice(rows.clone(), memory).map(Some),
        _ => {
            let mut events = Vec::new();
            for (source, rows) in runs {
                let event = source.view().prepare_page_events()?;
                for row in rows.clone() { events.push(event(row)?); }
            }
            IndexBatch::copy_page_events(&events, types, memory).map(Some)
        }
    }
}

type TableWrites = BTreeMap<u64, BTreeMap<TableRef, TableWrite>>;

fn table_writes(tables: BTreeMap<TableRef, Table>, version: Version, memory: &Arc<MemoryBudget>) -> Result<TableWrites> {
    let mut writes: BTreeMap<u64, BTreeMap<TableRef, TableWrite>> = BTreeMap::new();
    for (name, table) in tables {
        let mut rows: BTreeMap<u64, Vec<Run>> = BTreeMap::new();
        if let Some(stream) = table.stream {
            for source in stream_batches(stream, memory)? {
                for (at, run) in version_runs(&source) { rows.entry(at).or_default().push((source.clone(), run)); }
            }
        } else {
            rows.insert(version.0, vec![]);
        }
        let declarations = Arc::new(table.declarations);
        // The rows of one stream batch share their types, and so do the writes of its transactions.
        let mut last: Option<TableWrite> = None;
        for (position, runs) in rows {
            let batch = rows_of_version(&runs, &table.types, memory)?;
            let shared = batch.as_ref().and_then(|rows| last.as_ref()?.with_rows_of_same_types(rows));
            let write = shared.unwrap_or_else(|| {
                TableWrite::new(table.types.clone(), batch).with_declarations(Arc::clone(&declarations))
                    .with_placement(table.placement.clone())
            });
            last = Some(write.clone());
            writes.entry(position).or_default().insert(name.clone(), write);
        }
    }
    Ok(writes)
}

fn stage(batches: BTreeMap<u64, Batch>, mut writes: TableWrites, tip: Tip) -> Result<Vec<StagedWrite>> {
    let mut staged = Vec::with_capacity(batches.len());
    let mut predecessor = None;
    for (position, batch) in batches {
        let key = TransactionKey::from_version(Version(position), batch.time).ok_or_else(invalid)?;
        let write = StagedWrite::new(key, predecessor, writes.remove(&position).unwrap_or_default())?
            .with_labels(batch.labels).with_index(batch.index);
        staged.push(write);
        predecessor = Some(key);
    }
    let last = predecessor.map(|key| key.tx_id.0 as u64);
    if !fold_step::complete_batches(!writes.is_empty(), last, tip.version.0) { return Err(invalid()); }
    Ok(staged)
}

#[cfg(test)]
mod tests {
    use crate::fold_step::{complete_batches, image_tip, index_candidate, matches_cut, omit_index_entry, retained};

    #[test]
    fn only_a_missing_target_in_a_reached_table_through_the_floor_is_omitted() {
        let omitted = |reached, at, survives| omit_index_entry(index_candidate(reached, at, 3).and(survives));
        assert!(omitted(Some(()), 2, Some(false)));
        assert!(omitted(Some(()), 3, Some(false)));
        assert!(!omitted(Some(()), 4, Some(false)));
        assert!(!omitted(Some(()), 3, Some(true)));
        assert!(!omitted(Some(()), 3, None));
        assert!(!omitted(None, 3, Some(false)));
    }

    #[test]
    fn a_checkpoint_needs_the_entire_tip_and_all_table_writes() {
        assert!(image_tip(3, 2, 3, 2));
        assert!(!image_tip(3, 1, 3, 2));
        assert!(!matches_cut(false, 3, 3));
        assert!(complete_batches(false, None, 0));
        assert!(!complete_batches(false, None, 1));
        assert!(!complete_batches(true, Some(3), 3));
        assert!(retained(3, 3));
    }

    #[test]
    fn compact_volatile_matches_full_image_capture_and_install_after_erase_and_reclaim() {
        use crate::{engine::{Decision, Engine, inline}, local::DEFAULT_IMAGE_LIMIT};
        use rtdb_domain::{retry_identity::RetryIdentity, scope::{DecisionScope, ScopeFilter}};
        use rtdb_read::{filter::{Predicate, ValidSelect}, query::{Projection, Query, Shape}};
        use rtdb_schema::model::{ColumnDef, ColumnType, IndexDef, IndexKind, PrimaryKey, TableDef, TableName, Value};
        use rtdb_storage_encoding::{coord::{DatabaseId, LogId}, schema::Schema};
        use rtdb_submit::submit::{EraseScope, Mutation, PutRow, Submit, Term};
        use rtdb_value::timestamp::Timestamp;

        let id = DatabaseId([0x42; 16]);
        let key = [0x11; 32];
        let ports = rtdb_effects::system::effects();
        let mut db_compact = Engine::open(id.0, key.into(), &ports, DEFAULT_IMAGE_LIMIT).unwrap();
        let table = TableName::new("app", "items").unwrap();
        let scope = DecisionScope::unrestricted();
        let submit_on = |db: &mut Engine, tag: u8, ops: Vec<Mutation>, at: i64| {
            let req = Submit {
                blinding: None,
                database_id: LogId::of(id).bytes(),
                retry_key: RetryIdentity::perpetual([tag; 16]).unwrap(),
                guards: vec![],
                within: None,
                ops,
            };
            let prepared = inline(db.prepare(&req, [9; 32], &scope, Timestamp(at))).unwrap();
            let Decision::Append { next, .. } = prepared else {
                panic!("expected append for tag {tag}");
            };
            *db = *next;
        };
        let put = |suffix: u8, unit: &[u8], body: &str| Mutation::Put {
            table: table.clone(),
            row: PutRow {
                key: PrimaryKey { prefix: b"p1".to_vec(), suffix: vec![suffix] },
                units: [unit.to_vec()].into(),
                valid_from: None,
                valid_to: None,
                expires: None,
                columns: [("body".into(), Term::Value(Value::Utf8(body.into())))].into(),
            },
        };
        submit_on(
            &mut db_compact,
            1,
            vec![
                Mutation::Define(TableDef {
                    table: table.clone(),
                    columns: vec![ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
                    indexes: vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }],
                    valid_mode: false.into(),
                    expires: false,
                    primary_key: vec!["_id".into()],
                    partition_by: None,
                }),
                put(1, b"u/erased", "gone"),
                put(2, b"u/kept", "stay"),
            ],
            10,
        );
        submit_on(
            &mut db_compact,
            2,
            vec![Mutation::Erase(EraseScope {
                scope_keys: [b"u/erased".to_vec()].into(),
            })],
            20,
        );

        let mut db_full = db_compact.clone();
        let tip = super::Tip { sequence: 2, ordinal: 0, version: db_compact.cut().basis.version() };

        // 1. Pre-floor compaction: active erase keeps keys until floor advances.
        let image = super::Image::capture(&db_full, tip).unwrap();
        let mut rebuilt = Engine::open(id.0, key.into(), &ports, DEFAULT_IMAGE_LIMIT).unwrap();
        inline(image.install(&mut rebuilt, tip)).unwrap();
        db_full = rebuilt;
        assert!(inline(super::compact_volatile(&mut db_compact, tip)).unwrap());

        let query = Query {
            predicate: Predicate {
                table: table.clone(),
                partition_in: [b"p1".to_vec()].into(),
                partition_prefixes: Default::default(),
                valid: ValidSelect::All,
                filter: None,
            },
            shape: Shape::Rows { project: Projection::All, order: vec![], limit: 100, after: None },
            staged: Default::default(),
            section_after: None,
        };
        let read_rows = |db: &Engine| {
            let page = crate::run_inline(db.read_with_options(
                &[query.clone()],
                None,
                &ScopeFilter::Database,
                1 << 20,
                Default::default(),
                Timestamp(30),
                None,
            ))
            .unwrap()
            .unwrap();
            let answers: Vec<_> = page.result.answers.into_iter().map(|a| a.answer).collect();
            (page.cut, answers)
        };
        assert_eq!(read_rows(&db_compact), read_rows(&db_full));
        assert_eq!(db_compact.head().meta.census_fold().aggregate(), db_full.head().meta.census_fold().aggregate());
        assert_eq!(db_compact.erased.len(), db_full.erased.len());

        // 2. Post-floor compaction: raise floor past erase so settled masks + Unnamed index filtering fire.
        let raise = rtdb_fold_persisted::sections::HistoryFloorRaised {
            position: db_compact.cut().basis.version(),
            time: db_compact.cut().system_time.0,
        };
        let section = rtdb_storage_encoding::schema::Framed::encode(&raise).unwrap();
        let bytes = rtdb_history::Entry::new(vec![section]).unwrap().encode().unwrap();
        db_compact.register(Timestamp(30), &bytes).unwrap();
        db_full.register(Timestamp(30), &bytes).unwrap();
        let tip2 = super::Tip { sequence: 3, ordinal: 0, version: db_compact.cut().basis.version() };

        let image2 = super::Image::capture(&db_full, tip2).unwrap();
        let mut rebuilt2 = Engine::open(id.0, key.into(), &ports, DEFAULT_IMAGE_LIMIT).unwrap();
        inline(image2.install(&mut rebuilt2, tip2)).unwrap();
        db_full = rebuilt2;
        assert!(inline(super::compact_volatile(&mut db_compact, tip2)).unwrap());

        assert_eq!(read_rows(&db_compact), read_rows(&db_full));
        assert_eq!(db_compact.head().meta.census_fold().aggregate(), db_full.head().meta.census_fold().aggregate());
        assert_eq!(db_compact.erased.len(), db_full.erased.len());
        assert_eq!(db_compact.commits.len(), db_full.commits.len());
        assert_eq!(db_compact.checkpoint_floor, db_full.checkpoint_floor);
    }
}
