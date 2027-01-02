//! A local root contains the shared fold's register sections, frozen Arrow batches and signed deltas.
//! A checkpoint must not preserve the transaction requests that supplied erased cells.
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bincode::Options;
use arrow_buffer::Buffer;
use rtdb_arrow_ipc::{reader::StreamDecoder, writer::StreamWriter};
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::erasure::{EventMask, LineageErasures};
use rtdb_fold_persisted::{
    BaseHead, HeadExtension, live::{FrozenLive, LiveTable, IndexBatch, StagedWrite, TableWrite, identical_types},
    persisted::{rebuild_census, rebuild_census_tables},
};
use rtdb_format::event::{EncodedEvent, PageEvent};
use crate::{checkpoint_step::{self, CompactCharge, StreamCharge}, decision_log::Tip};
use rtdb_fold_persisted::{HeadState, live::LiveIndex};
use rtdb_history::Entry;
use rtdb_index::section::IndexDelta;
use rtdb_storage_encoding::{
    coord::{TimedCut, Version}, hash::Digest, id::{PlacementClass, TableRef}, logical::{IntervalUnit, ListKind, LogicalType, ScalarType}, ordered::StructFields,
    position::TransactionKey, row_key::split_key, schema::Schema, time::EventOp, value::Value,
};
use rtdb_tx::{transact::TransactState, typed::{Index, places_key}};
use rtdb_value::{error::Result, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

use crate::{engine::{AnswerBodies, Engine, invalid}, erased::Erased, fold_step, limits_step::{self, PutLayout}};

/// A bound on the same bincode image that capture would produce. Only the installed
/// head owns it. A candidate shares the unchanged table layouts until the barrier.
#[derive(Clone)]
pub(crate) struct ImageBound {
    pub bytes: u64,
    registers_without_addresses: u64,
    /// A change copies the map's node. The names in it are shared, so that costs no copy of theirs.
    streams: Streams,
}

pub(crate) type Streams = imbl::OrdMap<Arc<TableRef>, StreamBound>;

#[derive(Clone)]
pub(crate) struct StreamBound {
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

    pub fn from_captured(db: &Engine, bytes: u64, streams: Streams) -> Self {
        Self { streams, ..Self::measured(db, bytes) }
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
        self.replace_registers(next)?;
        let Some(write) = write else { return Some(self) };
        self.charge_write(db, next, write)?;
        Some(self)
    }

    fn replace_registers(&mut self, next: &Engine) -> Option<()> {
        let registers = next.head().meta.checkpoint_bytes_without_addresses().ok()?;
        // The register vector length and both tip counters may widen.
        self.bytes = self.bytes.checked_sub(self.registers_without_addresses)?.checked_add(registers)?.checked_add(3 * WORD)?;
        self.registers_without_addresses = registers;
        Some(())
    }

    fn charge_write(&mut self, db: &Engine, next: &Engine, write: &StagedWrite) -> Option<()> {
        if !limits_step::incremental_write(next.redefined(), write.renews_tables()) { return None; }
        self.charge_addresses(next)?;
        self.charge_batch(db, next, write)?;
        self.charge_tables(db, next, write)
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
        let live = db.head().live();
        index.iter().all(|(key, entries)| {
            let current = entries.iter().all(|entry| entry.at == at.0);
            Self::section_delta(live, key, db.cut().basis.position(), current)
        }).then_some(())
    }

    fn section_delta(live: &LiveIndex, key: &rtdb_index::section::SectionKey, cut: u64, current: bool) -> bool {
        let sections = live.head_sections(key).any(|s| !s.is_empty());
        checkpoint_step::batch_delta(current, sections, sections && live.section_coverage(key, cut).0 != 0)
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
    let Ok(op) = schema.field_with_name("op") else { return None };
    let arrow_schema::DataType::Union(union_fields, _) = op.data_type() else { return None; };
    union_fields.iter().find_map(|(_, field)| put_leg(field))
}

fn put_leg(field: &arrow_schema::Field) -> Option<&arrow_schema::Fields> {
    if field.name() != "put" { return None; }
    let arrow_schema::DataType::Struct(fields) = field.data_type() else { return None };
    Some(fields)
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
        LogicalType::List { kind, element } => list_cell_bytes(kind, element),
        LogicalType::Struct(_) | LogicalType::Union(_) | LogicalType::RunEndEncoded { .. } => composite_cell_bytes(ty),
    }
}

fn list_cell_bytes(kind: &ListKind, element: &LogicalType) -> Option<u64> {
    match kind {
        ListKind::FixedSizeList(width) =>
            limits_step::absent_list_bytes(limits_step::slot_width(*width)?, absent_cell_bytes(element)?),
        ListKind::List | ListKind::Set | ListKind::Map { .. } | ListKind::TimestampTzRange => Some(5),
    }
}

fn composite_cell_bytes(ty: &LogicalType) -> Option<u64> {
    match ty {
        LogicalType::Struct(fields) => absent_struct_bytes(fields.values()),
        LogicalType::Union(legs) => absent_union_bytes(legs.iter()),
        LogicalType::Nothing | LogicalType::Null | LogicalType::Maybe(_) | LogicalType::Scalar(_)
        | LogicalType::List { .. } | LogicalType::RunEndEncoded { .. } => None,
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
        ScalarType::Time { bit_width, .. } => Some(checkpoint_step::byte_width(u16::from(*bit_width))),
        ScalarType::Decimal { bit_width, .. } => Some(checkpoint_step::byte_width(*bit_width)),
        ScalarType::FixedSizeBinary(width) => limits_step::slot_width(*width),
        _ => plain_slot_bytes(scalar),
    }
}

fn interval_bytes(unit: &IntervalUnit) -> u64 {
    match unit {
        IntervalUnit::YearMonth => 4,
        IntervalUnit::DayTime => 8,
        IntervalUnit::MonthDayNano => 16,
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
        _ => wide_slot_bytes(scalar),
    }
}

fn wide_slot_bytes(scalar: &ScalarType) -> Option<u64> {
    match scalar {
        ScalarType::I64 | ScalarType::U64 | ScalarType::F64 | ScalarType::DateMilli
        | ScalarType::Timestamp { .. } | ScalarType::Duration(_) => Some(8),
        ScalarType::IntervalMonthDayMicro | ScalarType::Uuid => Some(16),
        ScalarType::Interval(unit) => Some(interval_bytes(unit)),
        ScalarType::Time { .. } | ScalarType::Decimal { .. } | ScalarType::FixedSizeBinary(_)
        | ScalarType::Bool | ScalarType::I8 | ScalarType::U8 | ScalarType::I16 | ScalarType::U16 | ScalarType::F16
        | ScalarType::I32 | ScalarType::U32 | ScalarType::F32 | ScalarType::DateDay | ScalarType::Utf8 | ScalarType::Binary
        | ScalarType::Keyword | ScalarType::Uri | ScalarType::Oid | ScalarType::RegClass | ScalarType::RegProc => None,
    }
}

fn additive(types: &StructFields<LogicalType>) -> bool {
    checkpoint_step::additive(types.len(), types.values().all(LogicalType::is_unencoded))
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
        let reserve = Self::reserve_bytes(rows)?;
        Some(Self { schema, fields: Arc::new(fields), put_fields: Arc::new(put_fields), reserve })
    }

    fn reserve_bytes(rows: &IndexBatch) -> Option<u64> {
        let mut reserve = WORD; // bincode stream length
        for column in rows.arrow().columns() {
            let data = column.to_data();
            let mut pending = vec![&data];
            while let Some(node) = pending.pop() {
                reserve = checkpoint_step::reserve_node(reserve, node.buffers().len() as u64, node.len() as u64)?;
                pending.extend(node.child_data());
            }
        }
        Some(reserve)
    }

    /// Extra bytes per `Put` event when `rows`'s `put` struct is a strict-type
    /// subset of `self.put_fields` (no column type widening), avoiding a full
    /// `IndexBatch::copy_page_events` repack on steady-state commits.
    fn subset_put_overhead(&self, rows: &IndexBatch, types: &StructFields<LogicalType>) -> Option<u64> {
        let Some(row_put_fields) = put_struct_fields(rows.schema_ref().as_ref()) else {
            return Some(0);
        };
        match self.put_layout(row_put_fields, types.len()) {
            PutLayout::Unknown => None,
            PutLayout::Whole => Some(0),
            PutLayout::Missing => Self::missing_bytes(types, row_put_fields),
        }
    }

    fn missing_bytes(types: &StructFields<LogicalType>, fields: &arrow_schema::Fields) -> Option<u64> {
        types.into_iter().filter(|(name, _)| fields.find(name).is_none())
            .try_fold(0u64, |sum, (_, ty)| sum.checked_add(absent_cell_bytes(ty)?))
    }

    fn put_layout(&self, fields: &arrow_schema::Fields, columns: usize) -> PutLayout {
        let contained = fields.iter().all(|field| self.put_fields.get(field.name()) == Some(field.data_type()));
        limits_step::put_layout(!self.put_fields.is_empty(), contained, fields.len() == columns)
    }

    /// Only additive layouts. Copy just the staged events under the table's
    /// unified schema so absent cells and widened value slots cost their full width.
    fn append(&mut self, db: &Engine, name: &TableRef, table: &LiveTable, rows: &IndexBatch) -> Option<u64> {
        let types = table.column_types();
        if !additive(types) { return None; }
        let row_schema = rows.schema_ref();
        let same = Arc::ptr_eq(row_schema, &self.schema) || row_schema.as_ref() == self.schema.as_ref();
        let known = same || row_schema.fields().iter().all(|field| self.fields.contains(field.name()));
        let charge = checkpoint_step::stream_charge(same, rows.has_redacted_leg(), known);
        if rows.is_compact() {
            if let Some(charged) = self.try_append_compact(db, name, rows, types, &charge) {
                return charged;
            }
        }
        let events = Self::retained_events(db, name, rows)?;
        self.charge_stream(charge, rows, types, events, db)
    }

    /// Zero-Arrow fast path for [`StreamBound::append`] on `CompactPuts` batches:
    /// checks erasure retention and computes exact `stored_bytes` directly from compact cells.
    /// Returns `None` to fall back to the Arrow `PageEvent` path when a schema copy is required.
    fn try_append_compact(
        &mut self,
        db: &Engine,
        name: &TableRef,
        rows: &IndexBatch,
        types: &StructFields<LogicalType>,
        charge: &StreamCharge,
    ) -> Option<Option<u64>> {
        let overhead = if matches!(charge, StreamCharge::Subset) {
            self.subset_put_overhead(rows, types)
        } else { None };
        let extra = match checkpoint_step::compact_charge(charge, overhead) {
            CompactCharge::Reject => return Some(None),
            CompactCharge::Count(bytes) => bytes,
            CompactCharge::Copy => return None,
        };
        let masks = db.head().snapshot().lineage_erasures();
        if !masks.is_empty() {
            for row in 0..rows.len() {
                if !matches!(
                    rtdb_fold_persisted::erasure::compact_event_mask(masks, name, rows, row),
                    Ok(EventMask::Retain)
                ) {
                    return Some(None);
                }
            }
        }
        let mut total = self.reserve;
        for row in 0..rows.len() {
            let stored = rows.compact_stored_bytes(row)? as u64;
            total = limits_step::event_charge(total, stored, extra, true)?;
        }
        self.reserve = 0;
        Some(Some(total))
    }

    fn charge_stream(&mut self, charge: StreamCharge, rows: &IndexBatch, types: &StructFields<LogicalType>,
        events: Vec<PageEvent>, db: &Engine) -> Option<u64> {
        match charge {
            StreamCharge::Reject => None,
            StreamCharge::Direct => self.charge_page_events(&events, 0),
            StreamCharge::Subset => match self.subset_put_overhead(rows, types) {
                Some(extra) => self.charge_page_events(&events, extra),
                None => self.copy_charge(events, types, db),
            },
            StreamCharge::Copy => self.copy_charge(events, types, db),
        }
    }

    fn copy_charge(&mut self, events: Vec<PageEvent>, types: &StructFields<LogicalType>, db: &Engine) -> Option<u64> {
        let delta = IndexBatch::copy_page_events(&events, types, db.state.memory()).ok()?;
        // A new optional column or union leg would change the old rows' layout.
        let known = delta.arrow().schema().fields().iter().all(|field| self.fields.contains(field.name()));
        if !limits_step::same_stream_layout(delta.view().has_redacted_leg(), known) { return None; }
        self.charge_events(&delta)
    }

    fn retained_events(db: &Engine, name: &TableRef, rows: &IndexBatch) -> Option<Vec<PageEvent>> {
        let memory = db.state.memory();
        let Ok(events) = rows.view().page_events() else { return None };
        let masks = db.head().snapshot().lineage_erasures();
        if masks.is_empty() { return Some(events); }
        Self::all_retained(events, masks, name, memory)
    }

    fn all_retained(events: Vec<PageEvent>, masks: &LineageErasures, name: &TableRef, memory: &Arc<MemoryBudget>) -> Option<Vec<PageEvent>> {
        events.iter().all(|event| matches!(
            rtdb_fold_persisted::erasure::page_event_mask(masks, name, event, memory), Ok(EventMask::Retain)
        )).then_some(events)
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
    answers: BTreeMap<u64, AnswerBodies>,
}

impl Image {
    pub fn capture(db: &Engine, tip: Tip) -> Result<Self> {
        Self::capture_into(db, tip, &mut Default::default())
    }

    pub fn capture_with_streams(db: &Engine, tip: Tip) -> Result<(Self, Streams)> {
        let mut streams = Default::default();
        let image = Self::capture_into(db, tip, &mut streams)?;
        Ok((image, streams))
    }

    fn capture_into(db: &Engine, tip: Tip, streams: &mut Streams) -> Result<Self> {
        let head = db.head();
        if !fold_step::matches_cut(true, head.cut().basis.position(), tip.version.0) { return Err(invalid()); }
        let registers = BaseHead.checkpoint(&head.meta, &BaseHead.inventory()?)?.encode()?;
        let mut tables = BTreeMap::new();
        let mut batches = BTreeMap::new();
        let floor = db.retained_floor().0;
        if let Some(hi) = head.live().latest_completed_tx() {
            let frozen = freeze_at(db, hi, floor)?;
            let unnamed = Unnamed::of(&frozen, db.erased.range(..=floor).flat_map(|(_, erased)| erased.tables()), floor)?;
            capture_frozen(&frozen, db, &unnamed, &mut batches, &mut tables, streams)?;
        }
        let commits = retained_commits(db, floor);
        let answers = db.held.range(floor..).map(|(&at, bodies)| (at, bodies.clone())).collect();
        let erased = retained_erasures(db, floor);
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
        let head = db.head().recorded(&staged.iter().collect::<Vec<_>>(), Arc::new(meta))?.with_applied_version(tip.version);
        let head = restore_floor(head, &self.erased, db.id().0);
        let head = refresh_census(db, head, cut, !fold_step::is_genesis(tip.version.0)).await?;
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

fn freeze_at(db: &Engine, hi: TransactionKey, floor: u64) -> Result<FrozenLive> {
    let head = db.head();
    let memory = db.state.memory();
    let settled = restore_masks(db.erased.range(..=floor), db.id().0);
    head.live().seal_merged()?.freeze(hi)?
        .masking_erased(&settled, memory)?.keeping_keys(head.snapshot().lineage_erasures(), memory)
}

fn retained_erasures(db: &Engine, floor: u64) -> imbl::OrdMap<u64, Erased> {
    db.erased.iter().filter_map(|(&at, erased)| erased.in_image(at, floor).map(|kept| (at, kept))).collect()
}

fn retained_commits(db: &Engine, floor: u64) -> imbl::OrdMap<u64, (Timestamp, Digest)> {
    db.commits.iter().filter(|(at, _)| fold_step::retained(**at, floor)).map(|(&at, &commit)| (at, commit)).collect()
}

fn restore_floor(mut head: HeadState, erased: &imbl::OrdMap<u64, Erased>, id: [u8; 16]) -> HeadState {
    if let Some(raised) = head.meta.raised_floor() {
        let catalog = head.catalog().with_floor_raised(raised.time);
        head = head.with_catalog(Arc::new(catalog));
    }
    head.with_lineage_erasures(Arc::new(restore_masks(erased, id)))
}

async fn refresh_census(db: &Engine, head: HeadState, cut: TimedCut, rebuild: bool) -> Result<HeadState> {
    if !rebuild { return Ok(head); }
    let mut census = rebuild_census(&head, db.buffers(), db.state.memory(), cut).await?;
    census.advance_moment_time(head.meta.census_fold().moment_time());
    Ok(head.with_census(census))
}

/// Outcome of in-place checkpoint compaction.
pub(crate) enum CompactOutcome {
    /// Compacted in place without full Arrow decode/replay; `rebuilt` is true when
    /// omitted index rows triggered a census/section rebuild that may alter the
    /// serialized image bound.
    InPlace { rebuilt: bool },
    /// Sealed segments or below-floor held answers require full `Image::install`.
    Fallback,
}

/// In-place checkpoint compaction: masks erased rows and prunes
/// below-floor metadata directly on `db` without Arrow IPC encoding/decoding,
/// register serialization, or full transaction replay. Returns `Fallback` to
/// fall back to full `Image::capture` + `install` when sealed segments or
/// below-floor held answers are present.
pub(crate) async fn compact_in_place(db: &mut Engine, tip: Tip) -> Result<CompactOutcome> {
    let head = db.head().clone();
    if !fold_step::matches_cut(true, head.cut().basis.position(), tip.version.0) {
        return Err(invalid());
    }
    let floor = db.retained_floor().0;
    let Some((head, omitted_tables)) = compact_candidate(db, head, floor)? else {
        return Ok(CompactOutcome::Fallback);
    };
    let rebuilt = !omitted_tables.is_empty();
    install_compacted(db, head, floor, tip, &omitted_tables).await?;
    Ok(CompactOutcome::InPlace { rebuilt })
}

#[cfg(test)]
pub(crate) async fn compact_volatile(db: &mut Engine, tip: Tip) -> Result<bool> {
    Ok(matches!(compact_in_place(db, tip).await?, CompactOutcome::InPlace { .. }))
}

fn compact_candidate(db: &Engine, head: HeadState, floor: u64) -> Result<Option<(HeadState, Vec<TableRef>)>> {
    let oldest_held = db.held.keys().next().copied();
    if !fold_step::can_compact_volatile(head.live().sealed_is_empty(), oldest_held, floor) {
        return Ok(None);
    }
    masked_head(db, head, floor)
}

fn masked_head(db: &Engine, head: HeadState, floor: u64) -> Result<Option<(HeadState, Vec<TableRef>)>> {
    if head.live().latest_completed_tx().is_none() { return Ok(Some((head, Vec::new()))); }
    let settled = restore_masks(db.erased.range(..=floor), db.id().0);
    let Some(mut live) = head.live().mask_active_tables(&settled, head.snapshot().lineage_erasures(), db.state.memory())?
        else { return Ok(None) };
    let omitted_tables = filter_unnamed(db, &mut live, floor)?;
    Ok(Some((head.with_live(live), omitted_tables)))
}

fn filter_unnamed(db: &Engine, live: &mut LiveIndex, floor: u64) -> Result<Vec<TableRef>> {
    if db.erased.range(..=floor).next().is_none() { return Ok(Vec::new()); }
    let unnamed = Unnamed::of_live(live, db.erased.range(..=floor).flat_map(|(_, erased)| erased.tables()), floor)?;
    if unnamed.kept.is_empty() { return Ok(Vec::new()); }
    unnamed.filter_tables(live, db.state.memory())
}

async fn install_compacted(db: &mut Engine, head: HeadState, floor: u64, tip: Tip, omitted_tables: &[TableRef]) -> Result<()> {
    let commits = retained_commits(db, floor);
    let erased = retained_erasures(db, floor);
    let head = restore_floor(head, &erased, db.id().0);
    let cut = head.meta.head();
    let omitted = !omitted_tables.is_empty();
    let head = if fold_step::rebuild_after_compaction(omitted, tip.version.0) {
        let mut census = rebuild_census_tables(&head, db.buffers(), db.state.memory(), cut, omitted_tables).await?;
        census.advance_moment_time(head.meta.census_fold().moment_time());
        head.with_census(census)
    } else {
        head
    };
    db.state = TransactState::new(head, db.state.memory().clone());
    db.imaged = tip.version;
    db.erased = erased;
    db.commits = commits;
    db.checkpoint_floor = db.retained_floor();
    if omitted { db.build_sections().await?; }
    Ok(())
}

async fn restore_held_answers(db: &mut Engine, answers: BTreeMap<u64, AnswerBodies>) -> Result<()> {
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

    fn filter_tables(&self, live: &mut LiveIndex, memory: &Arc<MemoryBudget>) -> Result<Vec<TableRef>> {
        if self.kept.is_empty() {
            return Ok(Vec::new());
        }
        let names: Vec<TableRef> = live.tables().keys()
            .filter(|t| self.of_index(t).is_some())
            .map(|t| (**t).clone())
            .collect();
        let mut omitted = Vec::new();
        for name in names {
            let Some(entries) = self.of_index(&name) else { continue };
            let filtered = entries.filter_table(live, &name, memory)?;
            if let Some(next) = filtered {
                *live = next;
                omitted.push(name);
            }
        }
        Ok(omitted)
    }

    fn collect_table_keys(
        table: &LiveTable,
        keys: &mut BTreeSet<Vec<u8>>,
        places: &mut BTreeSet<Vec<u8>>,
    ) -> Result<()> {
        for batch in table.batches() {
            if batch.is_compact() {
                Self::compact_keys(batch, keys, places);
            } else {
                Self::page_keys(table, &batch.view().page_events()?, keys, places)?;
            }
        }
        Ok(())
    }

    fn compact_keys(batch: &IndexBatch, keys: &mut BTreeSet<Vec<u8>>, places: &mut BTreeSet<Vec<u8>>) {
        for key in (0..batch.len()).filter_map(|row| batch.compact_binary_id(row)) {
            Self::keep_key(key.to_vec(), keys, places);
        }
    }

    fn page_keys(table: &LiveTable, events: &[PageEvent], keys: &mut BTreeSet<Vec<u8>>, places: &mut BTreeSet<Vec<u8>>) -> Result<()> {
        for event in events {
            if let Some(key) = put_id(event, table)? { Self::keep_key(key, keys, places); }
        }
        Ok(())
    }

    fn keep_key(key: Vec<u8>, keys: &mut BTreeSet<Vec<u8>>, places: &mut BTreeSet<Vec<u8>>) {
        if let Some((place, _)) = split_key(&key) { places.insert(places_key(&place)); }
        keys.insert(key);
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
    fn filter_table(&self, live: &LiveIndex, name: &TableRef, memory: &Arc<MemoryBudget>) -> Result<Option<LiveIndex>> {
        let Some(table) = live.tables().get(name) else { return Ok(None) };
        live.filter_active_table_rows(
            name,
            Some(|batch: &IndexBatch, row: usize| Ok(!self.covers_compact(table, batch, row)?)),
            |event| Ok(!self.covers(table, event)?),
            memory,
        )
    }

    fn covers_compact(&self, index: &LiveTable, batch: &IndexBatch, row: usize) -> Result<bool> {
        let header = batch.header(row)?;
        let at = header.version().transaction_version().0;
        let Some((keys, places)) = fold_step::index_candidate(Some(self.reached), at, self.floor) else { return Ok(false) };
        let survives = if fold_step::put_column(index.column_types().get("_id"), header.op == EventOp::Put).is_some() {
            batch.compact_binary_id(row).map(|entry| {
                let (survivors, target) = fold_step::index_target(keys, places, self.kind.row_of(entry), entry.to_vec());
                survivors.contains(&target)
            })
        } else {
            None
        };
        Ok(fold_step::omit_index_entry(survives))
    }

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
    fn visible_events(table: &LiveTable, unnamed: Option<UnnamedEntries<'_>>) -> Result<Vec<PageEvent>> {
        let mut events = Vec::new();
        for batch in table.batches() {
            for event in batch.view().page_events()? {
                let covered = unnamed.as_ref().map_or(Ok(false), |entries| entries.covers(table, &event))?;
                if !covered { events.push(event); }
            }
        }
        Ok(events)
    }

    fn capture(
        name: &TableRef, table: &LiveTable, unnamed: &Unnamed, placement: PlacementClass, memory: &Arc<MemoryBudget>,
        streams: &mut Streams,
    ) -> Result<(Self, bool)> {
        // A table's physical batches can have different schemas. Unify their cells using the fold's own copier.
        let events = Self::visible_events(table, unnamed.of_index(name))?;
        let omitted = checkpoint_step::omitted_rows(events.len(), table.row_count() as usize);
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
    batches.extend(frozen.batches().iter().map(|(&at, batch)| (at, Batch {
        time: batch.t, labels: batch.labels.clone(), index: Default::default(),
    })));
    let mut omitted = false;
    for (name, table) in frozen.tables() {
        let (captured, skipped) = Table::capture(name, table, unnamed, snapshot.placement(name).clone(), memory, streams)?;
        omitted = checkpoint_step::any_omission(omitted, skipped);
        tables.insert(name.clone(), captured);
        // A mask rewrite can change the put schema.
        discard_rewritten(db, name, table, streams);
        capture_sections(frozen, name, batches)?;
    }
    // A surviving key can bring back old index events filtered by Unnamed in another table.
    if omitted { streams.clear(); }
    Ok(())
}

fn discard_rewritten(db: &Engine, name: &TableRef, table: &Arc<LiveTable>, streams: &mut Streams) {
    if !db.head().live().tables().get(name).is_some_and(|live| Arc::ptr_eq(live, table)) {
        streams.remove(name);
    }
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
        [_, _, ..] => IndexBatch::copy_page_events(&run_events(runs)?, types, memory).map(Some),
    }
}

fn run_events(runs: &[Run]) -> Result<Vec<PageEvent>> {
    let mut events = Vec::new();
    for (source, rows) in runs {
        let event = source.view().prepare_page_events()?;
        for row in rows.clone() { events.push(event(row)?); }
    }
    Ok(events)
}

type TableWrites = BTreeMap<u64, BTreeMap<TableRef, TableWrite>>;

fn stream_runs(stream: Option<Vec<u8>>, version: Version, memory: &Arc<MemoryBudget>) -> Result<BTreeMap<u64, Vec<Run>>> {
    let mut rows: BTreeMap<u64, Vec<Run>> = checkpoint_step::declaration_at(stream.is_some(), version.0)
        .into_iter().map(|at| (at, Vec::new())).collect();
    if let Some(stream) = stream {
        for source in stream_batches(stream, memory)? {
            for (at, run) in version_runs(&source) {
                rows.entry(at).or_default().push((source.clone(), run));
            }
        }
    }
    Ok(rows)
}

fn table_writes(tables: BTreeMap<TableRef, Table>, version: Version, memory: &Arc<MemoryBudget>) -> Result<TableWrites> {
    let mut writes: BTreeMap<u64, BTreeMap<TableRef, TableWrite>> = BTreeMap::new();
    for (name, table) in tables {
        let rows = stream_runs(table.stream, version, memory)?;
        let declarations = Arc::new(table.declarations);
        // The rows of one stream batch share their types, and so do the writes of its transactions.
        let mut last: Option<TableWrite> = None;
        for (position, runs) in rows {
            let batch = rows_of_version(&runs, &table.types, memory)?;
            let shared = batch.as_ref().and_then(|rows| last.as_ref()?.with_rows_of_same_types(rows));
            let write = match shared {
                Some(shared) => shared,
                None => TableWrite::new(table.types.clone(), batch).with_declarations(Arc::clone(&declarations))
                    .with_placement(table.placement.clone()),
            };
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
    validate_batches(predecessor, &writes, tip)?;
    Ok(staged)
}

fn validate_batches(predecessor: Option<TransactionKey>, writes: &TableWrites, tip: Tip) -> Result<()> {
    let last = predecessor.map(|key| key.tx_id.0 as u64);
    if !fold_step::complete_batches(!writes.is_empty(), last, tip.version.0) { return Err(invalid()); }
    Ok(())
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
