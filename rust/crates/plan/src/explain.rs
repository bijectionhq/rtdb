#[cfg(verus_keep_ghost)]
use vstd::prelude::{View, verus_spec};
use rtdb_storage_encoding::ordered::StructFields;
use rtdb_storage_encoding::byte_sum::ByteSum;
use std::{alloc::Layout, cell::RefCell, collections::{BTreeMap, BTreeSet}, mem::size_of, sync::Arc};
use rtdb_budget::{memory::{MemoryBudget, MemoryReservation}, paid::PaidVec};
use crate::explain_step::{
    self, AdmitStep, BetweenOpTag, GrowthStep, JsonEscape, ListViewStep, PublishStep, SinkGrowth, WorkPhase,
};
use crate::{AggregateFunction, BinaryOp, ColumnId, Expr, Field, JoinKind, PhysicalNode, PhysicalOperator as Op, Scan, ScanPath, Schema, TableSource, UnaryOp};
use {rtdb_storage_encoding::{id::Keyword, list_value::ListView, logical::{ListKind, LogicalType, ScalarType}, order::PredicateOrder, ordered::StructFieldsIter, value::Value}, rtdb_value::error::Result};

use serde::{Deserialize, Serialize};
use rtdb_storage_encoding::logical::TimeUnit;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExplainMode { Plan, Analyze }

/// Result fields for measured execution; durations use microseconds and pushdowns use typed structs.
pub fn explain_analyze_schema() -> Result<Schema> {
    let duration = LogicalType::Scalar(ScalarType::Duration(TimeUnit::Microsecond));
    let int = LogicalType::Scalar(ScalarType::I64);
    let string = LogicalType::Scalar(ScalarType::Utf8);
    let attributes = LogicalType::Struct(StructFields::from([
        ("scan_db".into(), string.clone()), ("scan_source".into(), string.clone()),
        ("scan_access_path".into(), string.clone().maybe()),
        ("scan_files_pruned".into(), int.clone()), ("scan_files_used".into(), int.clone()),
        ("scan_pages_pruned".into(), int.clone()), ("scan_pages_used".into(), int.clone()), ("scan_rows_read".into(), int.clone()),
    ])).maybe();
    let pushdown_entry = LogicalType::Struct(StructFields::from([
        ("column".into(), string.clone()),
        ("bloom_filter".into(), LogicalType::Struct(StructFields::from([("cardinality".into(), int.clone())])).maybe()),
        ("iids".into(), LogicalType::Struct(StructFields::from([("count".into(), int.clone())])).maybe()),
    ]));
    let pushdowns = LogicalType::List { kind: ListKind::List, element: Box::new(pushdown_entry) }.maybe();
    Schema::new(vec![
        ("depth", string), ("op", LogicalType::Scalar(ScalarType::Keyword)), ("attributes", attributes),
        ("total_time", duration.clone()), ("self_time", duration.clone()), ("time_to_first_page", duration.maybe()),
        ("page_count", int.clone()), ("row_count", int.clone()), ("pushdowns", pushdowns),
        ("peak_memory_bytes", int.clone()), ("query_peak_memory_bytes", int),
    ].into_iter().enumerate().map(|(index, (name, data_type))| Field { id: ColumnId(index as u32), name: name.into(), qualifier: None, qualified_only: false, unnamed: false, data_type }).collect())
}

pub struct ExplainPlan { pub schema: Schema, rows: Arc<Vec<Vec<Value>>>, retained_bytes: usize, _reservation: Arc<MemoryReservation> }
impl ExplainPlan {
    pub fn new(physical: &PhysicalNode, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::with_access(physical, physical, memory)
    }

    /// Keep the prepared SQL expressions and their report schema. Claim selection
    /// preserves the input edges but can replace a join with a parameterized apply.
    pub fn with_access(physical: &PhysicalNode, access: &PhysicalNode, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let relation_bound = crate::relation_allocation_bound(physical.logical())?;
        let base = explain_step::explain_base_bound(relation_bound, depth_bound(physical, 0)?).ok_or_else(size_error)?;
        with_work(memory, base, |work| {
            let descriptor = describe_access(physical, access, work)?;
            let mut rows = WorkRows::new(work);
            descriptor.rows(0, &mut rows)?;
            let explanation = LogicalType::join_all(&rows.rows.iter()
                .map(|row| row.get(2).map(Value::logical_type).ok_or_else(size_error)).collect::<Result<Vec<_>>>()?);
            let schema = Schema::new(vec![("depth", LogicalType::Scalar(ScalarType::Utf8)), ("op", LogicalType::Scalar(ScalarType::Keyword)), ("explain", explanation)]
                .into_iter().enumerate().map(|(index, (name, data_type))| Field { id: ColumnId(index as u32), name: name.into(), data_type, qualifier: None, qualified_only: false, unnamed: false }).collect())?;
            let retained_bytes = rows.rows.iter().try_fold(4096usize, |bytes, row| row.iter().try_fold(bytes, |bytes, value| bytes.checked_add(value.retained_bytes()?).ok_or_else(size_error)))?;
            rows.publish(schema, retained_bytes)
        })
    }
    pub fn copy_bound(&self) -> Result<usize> { explain_step::explain_copy_bound(self.retained_bytes, self.rows.len()).ok_or_else(size_error) }
    pub fn rows(&self) -> &[Vec<Value>] { &self.rows }
    pub fn recharged(&self, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let reservation = memory.reserve(self._reservation.bytes())?;
        Ok(Arc::new(Self { schema: self.schema.clone(), rows: Arc::clone(&self.rows), retained_bytes: self.retained_bytes, _reservation: reservation }))
    }

}
fn invalid(code: rtdb_value::error::Code, message: impl rtdb_value::error::Wording) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(code, message)
}
fn size_error() -> rtdb_value::error::Anomaly { invalid(crate::errors::EXPLAIN_SIZE, "Plan description exceeds addressable memory") }
fn region_error() -> rtdb_value::error::Anomaly { invalid(crate::errors::EXPLAIN_REGION, "Plan description belongs to a different construction region") }
fn allocation_error() -> rtdb_value::error::Anomaly { rtdb_value::error::Anomaly::from_code(rtdb_budget::errors::RTDB_ALLOCATION_OVERFLOW, "Execution vector allocation bound exceeds usize") }
fn add(left: usize, right: usize) -> Result<usize> { ByteSum::of(left).plus(right).bytes_or(size_error) }
fn array_bytes<T>(capacity: usize) -> Result<usize> { Ok(Layout::array::<T>(capacity).map_err(|_| size_error())?.size()) }
fn map_node_bytes<K, V>() -> Result<usize> { ByteSum::of(size_of::<(K, V)>()).times(16).plus(256).bytes_or(size_error) }

enum WorkState {
    Building { reservation: Arc<MemoryReservation>, base_bytes: usize, cumulative_buffers: usize },
    Published,
}
struct ExplainWork { memory: Arc<MemoryBudget>, state: RefCell<WorkState> }
fn with_work(memory: &Arc<MemoryBudget>, base: usize, body: impl for<'work> FnOnce(&'work ExplainWork) -> Result<Arc<ExplainPlan>>) -> Result<Arc<ExplainPlan>> {
    let reservation = memory.reserve(base)?;
    let work = ExplainWork { memory: Arc::clone(memory), state: RefCell::new(WorkState::Building { reservation, base_bytes: base, cumulative_buffers: 0 }) };
    body(&work)
}
impl ExplainWork {
    fn admit(&self, bytes: usize) -> Result<()> {
        let mut state = self.state.borrow_mut();
        let WorkState::Building { reservation, base_bytes, cumulative_buffers } = &mut *state else { return Err(region_error()); };
        match explain_step::work_admit_step(WorkPhase::Building, *base_bytes, *cumulative_buffers, bytes) {
            AdmitStep::Admit { next_cumulative, cover_bytes } => {
                Arc::get_mut(reservation).ok_or_else(region_error)?.cover(cover_bytes)?;
                *cumulative_buffers = next_cumulative;
                Ok(())
            }
            AdmitStep::RegionClosed => Err(region_error()),
            AdmitStep::SizeOverflow => Err(size_error()),
        }
    }
    fn check(&self, other: &Self) -> Result<()> { if std::ptr::eq(self, other) { Ok(()) } else { Err(region_error()) } }
    fn pieces<'work>(&'work self, pieces: &[RenderPiece<'_, 'work>]) -> Result<WorkText<'work>> {
        self.check_pieces(pieces)?;
        let mut count = CountSink { bytes: 0 };
        write_pieces(pieces, &mut count)?;
        self.admit(count.bytes)?;
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(count.bytes).map_err(|_| allocation_error())?;
        let mut sink = FillSink { bytes: &mut bytes, limit: count.bytes };
        write_pieces(pieces, &mut sink)?;
        if bytes.len() != count.bytes { return Err(size_error()); }
        Ok(WorkText { text: String::from_utf8(bytes).map_err(|_| size_error())?, work: self })
    }
    fn copy_text<'work>(&'work self, source: &str) -> Result<WorkText<'work>> { self.pieces(&[RenderPiece::Text(source)]) }
    fn check_pieces(&self, pieces: &[RenderPiece<'_, '_>]) -> Result<()> {
        for piece in pieces { if let RenderPiece::Join(values, _) = piece { for value in *values { self.check(value.work)?; } } }
        Ok(())
    }
    fn text<'work>(&'work self, text: WorkText<'work>) -> Result<WorkValue<'work>> {
        self.check(text.work)?;
        let final_buffers = text.text.capacity();
        Ok(WorkValue { value: Value::Utf8(text.text), final_buffers, work: self })
    }
    fn keyword<'work>(&'work self, text: WorkText<'work>) -> Result<WorkValue<'work>> {
        self.check(text.work)?;
        let final_buffers = text.text.capacity();
        Ok(WorkValue { value: Value::Keyword(Keyword::from_name(text.text)), final_buffers, work: self })
    }
    fn null(&self) -> WorkValue<'_> { WorkValue { value: Value::Null, final_buffers: 0, work: self } }
    fn count(&self, value: u64) -> WorkValue<'_> { WorkValue { value: Value::U64(value), final_buffers: 0, work: self } }
    fn boolean(&self, value: bool) -> WorkValue<'_> { WorkValue { value: Value::Bool(value), final_buffers: 0, work: self } }
    fn list<'work>(&'work self, mut values: ScratchVec<'work, WorkValue<'work>>) -> Result<WorkValue<'work>> {
        self.check(values.work)?;
        let mut result = Vec::new();
        self.admit(array_bytes::<Value>(values.values.len())?)?;
        result.try_reserve_exact(values.values.len()).map_err(|_| allocation_error())?;
        let mut final_buffers = array_bytes::<Value>(result.capacity())?;
        for value in values.values.drain() {
            self.check(value.work)?;
            final_buffers = add(final_buffers, value.final_buffers)?;
            result.push(value.value);
        }
        Ok(WorkValue { value: Value::list(result), final_buffers, work: self })
    }
    fn list_array<'work, const N: usize>(&'work self, values: [WorkValue<'work>; N]) -> Result<WorkValue<'work>> {
        let mut pending = ScratchVec::new(self);
        for value in values { pending.push(value)?; }
        self.list(pending)
    }
    fn push_output<T>(&self, values: &mut Vec<T>, value: T) -> Result<()> {
        match explain_step::output_vec_growth(values.len(), values.capacity()) {
            GrowthStep::Keep => {}
            GrowthStep::Overflow => return Err(size_error()),
            GrowthStep::Grow(capacity) => {
                self.admit(array_bytes::<T>(capacity)?)?;
                let mut replacement = Vec::new();
                replacement.try_reserve_exact(capacity).map_err(|_| allocation_error())?;
                replacement.append(values);
                *values = replacement;
            }
        }
        values.push(value);
        Ok(())
    }
}
struct WorkText<'work> { text: String, work: &'work ExplainWork }
impl WorkText<'_> { fn as_str(&self) -> &str { &self.text } }
struct WorkValue<'work> { value: Value, final_buffers: usize, work: &'work ExplainWork }
struct WorkRows<'work> { rows: Vec<Vec<Value>>, final_buffers: usize, work: &'work ExplainWork }
impl<'work> WorkRows<'work> {
    fn new(work: &'work ExplainWork) -> Self { Self { rows: Vec::new(), final_buffers: 0, work } }
    fn push(&mut self, values: [WorkValue<'work>; 3]) -> Result<()> {
        self.work.admit(array_bytes::<Value>(3)?)?;
        let mut row = Vec::new();
        row.try_reserve_exact(3).map_err(|_| allocation_error())?;
        let mut row_buffers = array_bytes::<Value>(row.capacity())?;
        for value in values {
            self.work.check(value.work)?;
            row_buffers = add(row_buffers, value.final_buffers)?;
            row.push(value.value);
        }
        let old_outer = array_bytes::<Vec<Value>>(self.rows.capacity())?;
        self.work.push_output(&mut self.rows, row)?;
        self.final_buffers = explain_step::work_rows_final_buffers(
            self.final_buffers, old_outer, array_bytes::<Vec<Value>>(self.rows.capacity())?, row_buffers,
        ).ok_or_else(size_error)?;
        Ok(())
    }
    fn publish(self, schema: Schema, retained_bytes: usize) -> Result<Arc<ExplainPlan>> {
        {
            let mut state = self.work.state.borrow_mut();
            let WorkState::Building { reservation, base_bytes, cumulative_buffers } = &mut *state else { return Err(region_error()); };
            let all_three = self.rows.iter().all(|row| row.len() == 3);
            let step = explain_step::work_publish_step(WorkPhase::Building, *base_bytes, *cumulative_buffers, self.final_buffers, all_three, schema.len(), retained_bytes);
            let target = publish_target(step)?;
            Arc::get_mut(reservation).ok_or_else(region_error)?.settle_to(target)?;
        }
        let WorkState::Building { reservation, .. } = self.work.state.replace(WorkState::Published) else { return Err(region_error()); };
        let plan = ExplainPlan { schema, rows: Arc::new(self.rows), retained_bytes, _reservation: reservation };
        Ok(Arc::new(plan))
    }
}

struct ScratchVec<'work, T> { values: PaidVec<T>, work: &'work ExplainWork }
impl<'work, T> ScratchVec<'work, T> {
    fn new(work: &'work ExplainWork) -> Self { Self { values: PaidVec::new(&work.memory), work } }
    fn push(&mut self, value: T) -> Result<()> { self.values.push(value) }
    fn pop(&mut self) -> Option<T> { self.values.pop() }
}
struct ScratchMap<'work, K, V> { values: BTreeMap<K, V>, work: &'work ExplainWork, reservation: Option<Arc<MemoryReservation>>, admitted: usize }
impl<'work, K: Ord, V> ScratchMap<'work, K, V> {
    fn new(work: &'work ExplainWork) -> Self { Self { values: BTreeMap::new(), work, reservation: None, admitted: 256 } }
    fn insert(&mut self, key: K, value: V) -> Result<()> {
        let next = add(self.admitted, map_node_bytes::<K, V>()?)?;
        match &mut self.reservation {
            Some(reservation) => Arc::get_mut(reservation).ok_or_else(region_error)?.cover(next)?,
            None => self.reservation = Some(self.work.memory.reserve(next)?),
        }
        self.admitted = next;
        self.values.insert(key, value);
        Ok(())
    }
}
/// Keeps fields in insertion order: each operator's explanation lists its keys in the reference's map-literal order.
struct WorkMap<'work> { fields: ScratchMap<'work, usize, (String, WorkValue<'work>)>, work: &'work ExplainWork }
impl<'work> WorkMap<'work> {
    fn new(work: &'work ExplainWork) -> Self { Self { fields: ScratchMap::new(work), work } }
    fn insert(&mut self, key: &str, value: WorkValue<'work>) -> Result<()> {
        self.work.check(value.work)?;
        if let Some((_, existing)) = self.fields.values.values_mut().find(|(name, _)| name == key) {
            *existing = value;
            return Ok(());
        }
        let key = self.work.copy_text(key)?;
        self.work.admit(map_node_bytes::<String, Value>()?)?;
        let position = self.fields.values.len();
        self.fields.insert(position, (key.text, value))
    }
    fn finish(mut self) -> Result<WorkValue<'work>> {
        let mut fields = StructFields::new();
        let mut final_buffers = 0;
        while let Some((_, (key, value))) = self.fields.values.pop_first() {
            self.work.check(value.work)?;
            final_buffers = add(final_buffers, add(map_node_bytes::<String, Value>()?, add(key.capacity(), value.final_buffers)?)?)?;
            fields.insert(key, value.value);
        }
        Ok(WorkValue { value: Value::Struct(fields), final_buffers, work: self.work })
    }
}

enum RenderPiece<'text, 'work> {
    Text(&'text str), Char(char), Bool(bool), I64(i64), U64(u64), HexU32(u32, usize), HexBytes(&'text [u8]), JsonText(&'text str),
    Join(&'text [WorkText<'work>], &'text str), RepeatStatic(&'static str, usize),
}
trait PieceSink { fn append(&mut self, bytes: &[u8]) -> Result<()>; }
struct CountSink { bytes: usize }
impl PieceSink for CountSink { fn append(&mut self, bytes: &[u8]) -> Result<()> { self.bytes = add(self.bytes, bytes.len())?; Ok(()) } }
struct FillSink<'bytes> { bytes: &'bytes mut Vec<u8>, limit: usize }
impl PieceSink for FillSink<'_> {
    fn append(&mut self, bytes: &[u8]) -> Result<()> {
        if !explain_step::fill_sink_can_append(self.bytes.len(), bytes.len(), self.limit) { return Err(size_error()); }
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }
}
fn unsigned(sink: &mut impl PieceSink, mut value: u64) -> Result<()> {
    let mut digits = [0u8; 20];
    let mut index = digits.len();
    for digit in digits.iter_mut().rev() { index -= 1; *digit = b'0' + (value % 10) as u8; value /= 10; if value == 0 { break; } }
    sink.append(digits.get(index..).ok_or_else(size_error)?)
}
fn hex(sink: &mut impl PieceSink, value: u32, width: usize) -> Result<()> {
    let skipped = explain_step::hex_skip_width(width).ok_or_else(size_error)?;
    let mut digits = [b'0'; 8];
    for (index, digit) in digits.iter_mut().enumerate() {
        let nibble = ((value >> ((7 - index) * 4)) & 15) as u8;
        *digit = explain_step::hex_nibble_ascii(nibble);
    }
    sink.append(digits.get(skipped..).ok_or_else(size_error)?)
}
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    class is Quote ==> out == Some([92u8, 34u8]),
    class is Backslash ==> out == Some([92u8, 92u8]),
    class is Newline ==> out == Some([92u8, 110u8]),
    class is CarriageReturn ==> out == Some([92u8, 114u8]),
    class is Tab ==> out == Some([92u8, 116u8]),
    class is Backspace ==> out == Some([92u8, 98u8]),
    class is FormFeed ==> out == Some([92u8, 102u8]),
    (class is ControlHex || class is Plain) ==> out is None,
))]
fn json_escape_bytes(class: JsonEscape) -> Option<[u8; 2]> {
    match class {
        JsonEscape::Quote => Some([b'\\', 34]),
        JsonEscape::Backslash => Some([b'\\', 92]),
        JsonEscape::Newline => Some([b'\\', 110]),
        JsonEscape::CarriageReturn => Some([b'\\', 114]),
        JsonEscape::Tab => Some([b'\\', 116]),
        JsonEscape::Backspace => Some([b'\\', 98]),
        JsonEscape::FormFeed => Some([b'\\', 102]),
        JsonEscape::ControlHex | JsonEscape::Plain => None,
    }
}
fn json_text(sink: &mut impl PieceSink, value: &str) -> Result<()> {
    sink.append(b"\"")?;
    let plain = |from: usize, to: usize| value.as_bytes().get(from..to).ok_or_else(size_error);
    let mut start = 0;
    for (index, byte) in value.bytes().enumerate() {
        let class = explain_step::json_escape_class(byte);
        if matches!(class, JsonEscape::Plain) { continue; }
        sink.append(plain(start, index)?)?;
        write_escape(class, byte, sink)?;
        start = index + 1;
    }
    sink.append(plain(start, value.len())?)?;
    sink.append(b"\"")
}
fn write_pieces(pieces: &[RenderPiece<'_, '_>], sink: &mut impl PieceSink) -> Result<()> {
    for piece in pieces { write_one_piece(piece, sink)?; }
    Ok(())
}
fn write_one_piece(piece: &RenderPiece<'_, '_>, sink: &mut impl PieceSink) -> Result<()> {
    match piece {
        RenderPiece::Text(value) => sink.append(value.as_bytes()),
        RenderPiece::Char(value) => { let mut bytes = [0u8; 4]; sink.append(value.encode_utf8(&mut bytes).as_bytes()) }
        RenderPiece::Bool(value) => sink.append(if *value { b"true" } else { b"false" }),
        _ => write_numeric_piece(piece, sink),
    }
}
fn write_compound_piece(piece: &RenderPiece<'_, '_>, sink: &mut impl PieceSink) -> Result<()> {
    match piece {
        RenderPiece::JsonText(value) => json_text(sink, value),
        RenderPiece::Join(values, separator) => write_joined_piece(values, separator, sink),
        RenderPiece::RepeatStatic(value, count) => (0..*count).try_for_each(|_| sink.append(value.as_bytes())),
        _ => Ok(()),
    }
}
fn write_joined_piece(values: &[WorkText<'_>], separator: &str, sink: &mut impl PieceSink) -> Result<()> {
    for (index, value) in values.iter().enumerate() {
        if index != 0 { sink.append(separator.as_bytes())?; }
        sink.append(value.as_str().as_bytes())?;
    }
    Ok(())
}
struct TextSink<'work> { bytes: Vec<u8>, work: &'work ExplainWork }
impl<'work> TextSink<'work> {
    fn new(work: &'work ExplainWork) -> Self { Self { bytes: Vec::new(), work } }
    fn append(&mut self, pieces: &[RenderPiece<'_, 'work>]) -> Result<()> {
        self.work.check_pieces(pieces)?;
        let mut count = CountSink { bytes: 0 };
        write_pieces(pieces, &mut count)?;
        let required = match explain_step::text_sink_growth(self.bytes.len(), self.bytes.capacity(), count.bytes) {
            SinkGrowth::Overflow => return Err(size_error()),
            SinkGrowth::Keep { required } => required,
            SinkGrowth::Grow { required, next_cap } => { self.grow_to(next_cap)?; required }
        };
        write_pieces(pieces, &mut FillSink { bytes: &mut self.bytes, limit: required })?;
        if self.bytes.len() != required { return Err(size_error()); }
        Ok(())
    }
    fn grow_to(&mut self, capacity: usize) -> Result<()> {
        self.work.admit(array_bytes::<u8>(capacity)?)?;
        let mut replacement = Vec::new();
        replacement.try_reserve_exact(capacity).map_err(|_| allocation_error())?;
        replacement.extend_from_slice(&self.bytes);
        self.bytes = replacement;
        Ok(())
    }
    fn finish(self) -> Result<WorkText<'work>> { Ok(WorkText { text: String::from_utf8(self.bytes).map_err(|_| size_error())?, work: self.work }) }
}
fn depth_bound(physical: &PhysicalNode, depth: usize) -> Result<usize> {
    let own = explain_step::depth_bound_own(depth).ok_or_else(size_error)?;
    physical.children().iter().try_fold(own, |bytes, child| bytes.checked_add(depth_bound(child, depth.checked_add(1).ok_or_else(size_error)?)?).ok_or_else(size_error))
}

type Columns<'work> = ScratchMap<'work, ColumnId, WorkText<'work>>;
struct Descriptor<'work> { op: &'static str, explanation: WorkValue<'work>, children: ScratchVec<'work, Descriptor<'work>>, columns: Columns<'work> }
impl<'work> Descriptor<'work> {
    fn rows(self, depth: usize, rows: &mut WorkRows<'work>) -> Result<()> {
        let Self { op, explanation, mut children, columns } = self;
        drop(columns);
        let work = rows.work;
        rows.push([
            work.text(work.pieces(&[RenderPiece::RepeatStatic("  ", depth), RenderPiece::Text("->")])?)?,
            work.keyword(work.copy_text(op)?)?,
            explanation,
        ])?;
        for child in children.values.drain() { child.rows(add(depth, 1)?, rows)?; }
        Ok(())
    }
}
fn column<'work>(id: ColumnId, columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    match columns.values.get(&id) {
        Some(name) => work.copy_text(name.as_str()),
        None => work.pieces(&[RenderPiece::Text("_column_"), RenderPiece::U64(u64::from(id.0))]),
    }
}
fn map<'work, const N: usize>(work: &'work ExplainWork, entries: [(&str, WorkValue<'work>); N]) -> Result<WorkValue<'work>> {
    let mut fields = WorkMap::new(work);
    for (name, value) in entries { fields.insert(name, value)?; }
    fields.finish()
}
fn strings<'work>(work: &'work ExplainWork, mut values: ScratchVec<'work, WorkText<'work>>) -> Result<WorkValue<'work>> {
    work.check(values.work)?;
    let mut output = ScratchVec::new(work);
    for value in values.values.drain() { output.push(work.text(value)?)?; }
    work.list(output)
}
fn joined<'work>(work: &'work ExplainWork, open: &str, values: &ScratchVec<'work, WorkText<'work>>, separator: &str, close: &str) -> Result<WorkText<'work>> {
    work.check(values.work)?;
    work.pieces(&[RenderPiece::Text(open), RenderPiece::Join(&values.values, separator), RenderPiece::Text(close)])
}
fn orders<'work>(orders: &[crate::SortExpr], columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    let mut values = ScratchVec::new(work);
    for order in orders {
        let expression = form(&order.expr, columns, work)?;
        values.push(work.pieces(&[
            RenderPiece::Text("["), RenderPiece::Text(expression.as_str()), RenderPiece::Text(" {:direction :"),
            RenderPiece::Text(if order.descending { "desc" } else { "asc" }), RenderPiece::Text(", :null-ordering :"),
            RenderPiece::Text(if order.nulls_first { "nulls-first" } else { "nulls-last" }), RenderPiece::Text("}]"),
        ])?)?;
    }
    joined(work, "[", &values, " ", "]")
}
fn arguments<'work>(arguments: &[(usize, Expr)], columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    let mut values = ScratchVec::new(work);
    for (index, expression) in arguments {
        let expression = form(expression, columns, work)?;
        values.push(work.pieces(&[RenderPiece::Text(expression.as_str()), RenderPiece::Text(" ?_"), RenderPiece::U64(u64::try_from(*index).map_err(|_| size_error())?)])?)?;
    }
    joined(work, "{", &values, ", ", "}")
}

fn join_conditions<'work>(
    condition: Option<&Expr>, left: &Schema, right: &Schema, columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkText<'work>> {
    let mut pending = ScratchVec::new(work);
    if let Some(condition) = condition { pending.push(condition)?; }
    let mut conditions = ScratchVec::new(work);
    while let Some(condition) = pending.pop() {
        if let Expr::Binary { op: BinaryOp::And, left, right } = condition {
            pending.push(right.as_ref())?;
            pending.push(left.as_ref())?;
            continue;
        }
        conditions.push(join_term(condition, left, right, columns, work)?)?;
    }
    joined(work, "[", &conditions, " ", "]")
}

fn scan_names<'work>(scan: &Scan, work: &'work ExplainWork) -> Result<WorkValue<'work>> {
    let predicate_columns: BTreeSet<_> = scan.predicates.iter().flat_map(Expr::referenced_columns).collect();
    let mut seen = BTreeSet::new();
    let mut result = ScratchVec::new(work);
    // The scan's reference form lists plain columns before columns with pushed predicates.
    let plain = scan.columns.iter().filter(|field| !predicate_columns.contains(&field.id));
    let filtered = scan.columns.iter().filter(|field| predicate_columns.contains(&field.id));
    for field in plain.chain(filtered).filter(|field| seen.insert(field.name.as_str())) {
        result.push(work.copy_text(field.name.as_str())?)?;
    }
    strings(work, result)
}

fn access_path(source: TableSource, path: ScanPath) -> &'static str {
    match source {
        TableSource::System(_) => "system",
        TableSource::External => "external",
        TableSource::Stored => path.name(),
    }
}

#[cfg(test)]
fn describe<'work>(physical: &PhysicalNode, work: &'work ExplainWork) -> Result<Descriptor<'work>> {
    describe_access(physical, physical, work)
}

fn claimed_access<'a>(physical: &PhysicalNode, access: &'a PhysicalNode) -> (&'a PhysicalNode, bool) {
    let projected = match (access.operator(), access.children()) {
        (Op::Project { .. }, [inner]) => Some((inner.as_ref(), matches!(inner.operator(), Op::Apply { .. }))),
        _ => None,
    };
    explain_step::access_step(matches!(physical.operator(), Op::Join { .. }), access, projected)
}

fn describe_access<'work>(
    physical: &PhysicalNode, access: &PhysicalNode, work: &'work ExplainWork,
) -> Result<Descriptor<'work>> {
    let (access, reversed) = claimed_access(physical, access);
    let children = describe_children(physical, access, reversed, work)?;
    let input_columns = collect_child_columns(&children, work)?;
    let operator = match (physical.operator(), access.operator()) {
        (Op::Scan { scan, source, .. }, Op::Scan { path, .. }) => Op::Scan { scan, source, path },
        (original, _) => original,
    };
    let (op, explanation) = match (operator, access.operator()) {
        // Keep the written condition, whose parameters are still SQL parameters.
        // Join strategy evidence belongs only to a surviving physical join.
        (Op::Join { condition, .. }, apply @ Op::Apply { .. }) =>
            (apply.name(), describe_join(physical, condition.as_ref(), None, &input_columns, work)?),
        _ => describe_operator(physical, operator, &input_columns, work)?,
    };
    let columns = describe_output_columns(physical, operator, &input_columns, work)?;
    Ok(Descriptor { op, explanation, children, columns })
}

fn collect_child_columns<'work>(children: &ScratchVec<'work, Descriptor<'work>>, work: &'work ExplainWork) -> Result<Columns<'work>> {
    let mut input_columns = Columns::new(work);
    for child in &children.values {
        for (id, name) in &child.columns.values { input_columns.insert(*id, work.copy_text(name.as_str())?)?; }
    }
    Ok(input_columns)
}

fn describe_output_columns<'work>(
    physical: &PhysicalNode, operator: Op<'_>, input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<Columns<'work>> {
    let mut columns = Columns::new(work);
    for field in physical.schema().fields() {
        let name = output_name(operator, field, input_columns, work)?;
        columns.insert(field.id, name)?;
    }
    Ok(columns)
}

fn describe_operator<'work>(
    physical: &PhysicalNode, operator: Op<'_>, input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<(&'static str, WorkValue<'work>)> {
    let op = operator.name();
    match operator {
        Op::Project { expressions, .. } | Op::Extend { expressions, .. } => {
            Ok((op, describe_project(expressions, matches!(operator, Op::Extend { .. }), input_columns, work)?))
        }
        Op::Rename { prefix, expressions, .. } => Ok((op, describe_rename(prefix, expressions, input_columns, work)?)),
        Op::Scan { scan, source, path } => Ok((op, describe_scan(scan, source, path, work)?)),
        _ => describe_restriction(physical, operator, input_columns, work),
    }
}

fn describe_restriction<'work>(
    physical: &PhysicalNode, operator: Op<'_>, input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<(&'static str, WorkValue<'work>)> {
    let op = operator.name();
    match operator {
        Op::Filter { predicate, row_number_limit } => Ok((op, describe_filter(predicate, row_number_limit.copied(), input_columns, work)?)),
        Op::SortLimit { order_by, offset, fetch, .. } => Ok((op, describe_sort_limit(order_by, offset.as_ref(), fetch.as_ref(), input_columns, work)?)),
        Op::PatchGaps { from, to, .. } => Ok((op, map(work, [
            ("valid-from", work.text(work_patch_endpoint(from, input_columns, work)?)?),
            ("valid-to", work.text(work_patch_endpoint(to, input_columns, work)?)?),
        ])?)),
        _ => describe_operator_rest(physical, operator, input_columns, work),
    }
}

fn describe_operator_rest<'work>(
    physical: &PhysicalNode, operator: Op<'_>, input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<(&'static str, WorkValue<'work>)> {
    let op = operator.name();
    match operator {
        Op::Effect { args, output, .. } => Ok((op, describe_effect(args, output, input_columns, work)?)),
        Op::Join { kind: JoinKind::Cross, .. } => Ok((op, work.null())),
        Op::Join { condition, evidence, .. } => Ok((op, describe_join(physical, condition.as_ref(), evidence.as_ref(), input_columns, work)?)),
        _ => describe_grouping(physical, operator, input_columns, work),
    }
}

fn describe_grouping<'work>(
    physical: &PhysicalNode, operator: Op<'_>, input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<(&'static str, WorkValue<'work>)> {
    let op = operator.name();
    match operator {
        Op::Aggregate { groups, aggregates, .. } => Ok((op, describe_aggregate(groups, aggregates, input_columns, work)?)),
        Op::Window { partition_by, order_by, expressions, input_order } => {
            Ok((op, describe_window(physical, partition_by, order_by, expressions, input_order, input_columns, work)?))
        }
        _ => describe_operator_tail(physical, operator, input_columns, work),
    }
}

fn describe_operator_tail<'work>(
    physical: &PhysicalNode, operator: Op<'_>, input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<(&'static str, WorkValue<'work>)> {
    let op = operator.name();
    match operator {
        Op::List { expr, element, .. } => Ok((op, describe_list(expr, element, input_columns, work)?)),
        Op::Ordinality { field, scope, .. } => Ok((op, describe_ordinality(field, scope, work)?)),
        Op::Unnest { expr, element, ordinality, .. } => Ok((op, describe_unnest(expr, element, ordinality.as_ref(), input_columns, work)?)),
        _ => describe_dependent(physical, operator, input_columns, work),
    }
}

fn describe_dependent<'work>(
    physical: &PhysicalNode, operator: Op<'_>, input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<(&'static str, WorkValue<'work>)> {
    let op = operator.name();
    match operator {
        Op::Mark { arguments: values, condition, comparison, output, .. } => {
            Ok((op, describe_mark(physical, values, condition.as_ref(), comparison, output, input_columns, work)?))
        }
        Op::Apply { arguments: values, .. } => Ok((op, map(work, [("columns", work.text(arguments(values, input_columns, work)?)?)])?)),
        Op::Set { operator, .. } => Ok((set_op_name(operator), work.null())),
        _ => Ok((op, work.null())),
    }
}

fn set_op_name(operator: crate::SetOperator) -> &'static str {
    match operator {
        crate::SetOperator::Union => "union-all",
        crate::SetOperator::Intersect => "intersect",
        crate::SetOperator::Except => "difference",
    }
}

fn describe_project<'work>(
    expressions: &[crate::NamedExpr], append: bool, input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkValue<'work>> {
    let mut values = ScratchVec::new(work);
    for named in expressions {
        let expression = form(&named.expr, input_columns, work)?;
        values.push(work.pieces(&[RenderPiece::Text("{"), RenderPiece::Text(&named.field.name), RenderPiece::Text(" "), RenderPiece::Text(expression.as_str()), RenderPiece::Text("}")])?)?;
    }
    map(work, [("project", work.text(joined(work, "[", &values, " ", "]")?)?), ("append?", work.boolean(append))])
}

fn rename_changes_columns(expressions: &[crate::NamedExpr], input_columns: &Columns<'_>) -> bool {
    expressions.iter().any(|named| match &named.expr {
        Expr::Column { id, .. } => input_columns.values.get(id).is_some_and(|old| old.as_str().rsplit('/').next() != Some(named.field.name.as_str())),
        _ => true,
    })
}

fn describe_rename<'work>(
    prefix: &str, expressions: &[crate::NamedExpr], input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkValue<'work>> {
    let mut fields = WorkMap::new(work);
    fields.insert("prefix", work.text(work.copy_text(prefix)?)?)?;
    if rename_changes_columns(expressions, input_columns) {
        let mut values = ScratchVec::new(work);
        for named in expressions {
            let expression = form(&named.expr, input_columns, work)?;
            values.push(work.pieces(&[RenderPiece::Text(&named.field.name), RenderPiece::Text(" "), RenderPiece::Text(expression.as_str())])?)?;
        }
        fields.insert("columns", work.text(joined(work, "{", &values, ", ", "}")?)?)?;
    } else {
        fields.insert("columns", work.null())?;
    }
    fields.finish()
}

fn describe_scan<'work>(scan: &Scan, source: TableSource, path: ScanPath, work: &'work ExplainWork) -> Result<WorkValue<'work>> {
    let mut columns = Columns::new(work);
    for field in &scan.columns { columns.insert(field.id, work.copy_text(&field.name)?)?; }
    let table = work.pieces(&[RenderPiece::Text(&scan.table.name.database), RenderPiece::Text("."), RenderPiece::Text(&scan.table.name.table.schema), RenderPiece::Text("."), RenderPiece::Text(&scan.table.name.table.table)])?;
    let mut predicates = ScratchVec::new(work);
    for predicate in &scan.predicates { predicates.push(form(predicate, &columns, work)?)?; }
    let mut fields = WorkMap::new(work);
    fields.insert("table", work.text(table)?)?;
    fields.insert("columns", scan_names(scan, work)?)?;
    fields.insert("predicates", strings(work, predicates)?)?;
    fields.insert("access-path", work.text(work.copy_text(access_path(source, path))?)?)?;
    insert_scan_backfilled(scan, &mut fields, work)?;
    fields.finish()
}

fn insert_scan_backfilled<'work>(scan: &Scan, fields: &mut WorkMap<'work>, work: &'work ExplainWork) -> Result<()> {
    let mut backfilled = ScratchVec::new(work);
    for field in scan.columns.iter().filter(|field| scan.table.backfilled().contains_key(&field.name)) {
        backfilled.push(work.copy_text(&field.name)?)?;
    }
    if !backfilled.values.is_empty() { fields.insert("backfilled", strings(work, backfilled)?)?; }
    Ok(())
}

fn describe_filter<'work>(
    predicate: &Expr, row_number_limit: Option<crate::WindowRowNumberLimit>, input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkValue<'work>> {
    let mut fields = WorkMap::new(work);
    fields.insert("predicate", work.text(form(predicate, input_columns, work)?)?)?;
    if let Some(limit) = row_number_limit {
        fields.insert("row-number-limit", work.count(limit.count as u64))?;
    }
    fields.finish()
}

fn describe_sort_limit<'work>(
    order_by: &[crate::SortExpr], offset: Option<&Expr>, fetch: Option<&Expr>, input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkValue<'work>> {
    let mut fields = WorkMap::new(work);
    if !order_by.is_empty() { fields.insert("order-specs", work.text(orders(order_by, input_columns, work)?)?)?; }
    if let Some(offset) = offset { fields.insert("skip", work.text(form(offset, input_columns, work)?)?)?; }
    if let Some(fetch) = fetch { fields.insert("limit", work.text(form(fetch, input_columns, work)?)?)?; }
    fields.finish()
}

fn describe_effect<'work>(
    args: &[Expr], output: &Field, input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkValue<'work>> {
    let mut rendered = ScratchVec::new(work);
    for arg in args { rendered.push(form(arg, input_columns, work)?)?; }
    map(work, [("output", work.text(field_symbol(output, work)?)?), ("args", strings(work, rendered)?)])
}

fn describe_join<'work>(
    physical: &PhysicalNode, condition: Option<&Expr>, evidence: Option<&crate::JoinPlanEvidence>,
    input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkValue<'work>> {
    let [left, right] = physical.children() else { return Err(invalid(crate::errors::INVALID_RELATION, "A join has two inputs")); };
    let mut fields = WorkMap::new(work);
    fields.insert("condition", work.text(join_conditions(condition, left.schema(), right.schema(), input_columns, work)?)?)?;
    if let Some(evidence) = evidence { fields.insert("join-evidence", describe_join_evidence(evidence, work)?)?; }
    fields.finish()
}

fn describe_join_evidence<'work>(evidence: &crate::JoinPlanEvidence, work: &'work ExplainWork) -> Result<WorkValue<'work>> {
    let rows = |count: Option<u64>| count.map_or_else(|| work.null(), |count| work.count(count));
    let side = if evidence.build_left { "left" } else { "right" };
    map(work, [
        ("build-side", work.text(work.copy_text(side)?)?),
        ("build-rows", rows(evidence.build_rows)),
        ("probe-rows", rows(evidence.probe_rows)),
        ("reason", work.text(work.copy_text(evidence.reason.as_str())?)?),
    ])
}

fn describe_aggregate<'work>(
    groups: &[crate::NamedExpr], aggregates: &[crate::AggregateExpr], input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkValue<'work>> {
    let mut group_values = ScratchVec::new(work);
    for group in groups { group_values.push(form(&group.expr, input_columns, work)?)?; }
    let mut aggregate_values = ScratchVec::new(work);
    for aggregate in aggregates {
        aggregate_values.push(work.list_array([
            work.text(work.copy_text(&aggregate.field.name)?)?,
            work.text(aggregate_form(aggregate, input_columns, work)?)?,
        ])?)?;
    }
    map(work, [("group-by", strings(work, group_values)?), ("aggregates", work.list(aggregate_values)?)])
}

fn describe_window<'work>(
    physical: &PhysicalNode, partition_by: &[ColumnId], order_by: &[crate::SortExpr],
    expressions: &[crate::WindowExpr], input_order: Option<&crate::WindowInputOrder>,
    input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkValue<'work>> {
    let mut partitions = ScratchVec::new(work);
    for id in partition_by { partitions.push(column(*id, input_columns, work)?)?; }
    let mut windows = ScratchVec::new(work);
    for window in expressions { windows.push(describe_window_expr(window, input_columns, work)?)?; }
    let mut fields = WorkMap::new(work);
    fields.insert("partition-by", strings(work, partitions)?)?;
    fields.insert("order-by", work.text(orders(order_by, input_columns, work)?)?)?;
    fields.insert("window-functions", work.list(windows)?)?;
    if let Some(input_order) = input_order {
        fields.insert("input-order", describe_window_input_order(physical, input_order, input_columns, work)?)?;
    }
    fields.finish()
}

fn describe_window_expr<'work>(
    window: &crate::WindowExpr, input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkValue<'work>> {
    let function = match window.function {
        crate::WindowFunction::RowNumber => work.copy_text("[:nullary {:f row-number}]")?,
        crate::WindowFunction::Lead { column: id, offset } | crate::WindowFunction::Lag { column: id, offset } => {
            let name = if matches!(window.function, crate::WindowFunction::Lead { .. }) { "lead" } else { "lag" };
            let symbol = column(id, input_columns, work)?;
            work.pieces(&[
                RenderPiece::Text("[:unary-with-offset {:f "), RenderPiece::Text(name),
                RenderPiece::Text(", :from-column "), RenderPiece::Text(symbol.as_str()),
                RenderPiece::Text(", :offset "), RenderPiece::U64(offset), RenderPiece::Text("}]"),
            ])?
        }
    };
    work.list_array([work.text(work.copy_text(&window.field.name)?)?, work.text(function)?])
}

fn describe_window_input_order<'work>(
    physical: &PhysicalNode, input_order: &crate::WindowInputOrder, input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkValue<'work>> {
    let input = physical.children().first()
        .ok_or_else(|| invalid(crate::errors::INVALID_RELATION, "A window has one input"))?;
    let mut keys = ScratchVec::new(work);
    for &(position, _) in &input_order.keys {
        let key = input.schema().fields().get(position)
            .ok_or_else(|| invalid(crate::errors::INVALID_RELATION, "A window's input order names a column that its input lacks"))?;
        keys.push(column(key.id, input_columns, work)?)?;
    }
    strings(work, keys)
}

fn describe_list<'work>(
    expr: &Expr, element: &Field, input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkValue<'work>> {
    let expression = form(expr, input_columns, work)?;
    let element = field_symbol(element, work)?;
    map(work, [("columns", work.text(work.pieces(&[RenderPiece::Text("{"), RenderPiece::Text(element.as_str()), RenderPiece::Text(" "), RenderPiece::Text(expression.as_str()), RenderPiece::Text("}")])?)?)])
}

fn describe_ordinality<'work>(field: &Field, scope: crate::OrdinalityScope, work: &'work ExplainWork) -> Result<WorkValue<'work>> {
    let namespace = field.qualifier.as_ref().and_then(|qualifier| qualifier.scope_symbol());
    let prefix = match namespace {
        Some(symbol) => work.pieces(&[RenderPiece::Text("[#:"), RenderPiece::Text(symbol), RenderPiece::Text("{")])?,
        None => work.copy_text("[{")?,
    };
    let row_number = match scope {
        crate::OrdinalityScope::Page => " (local-row-number)}]",
        crate::OrdinalityScope::Relation => " (row-number)}]",
    };
    map(work, [
        ("project", work.text(work.pieces(&[RenderPiece::Text(prefix.as_str()), RenderPiece::Text(&field.name), RenderPiece::Text(row_number)])?)?),
        ("append?", work.boolean(true)),
    ])
}

fn describe_unnest<'work>(
    expr: &Expr, element: &Field, ordinality: Option<&Field>, input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkValue<'work>> {
    let mut fields = WorkMap::new(work);
    fields.insert("from", work.text(form(expr, input_columns, work)?)?)?;
    fields.insert("to", work.text(field_symbol(element, work)?)?)?;
    let ordinality = match ordinality { Some(field) => work.text(field_symbol(field, work)?)?, None => work.null() };
    fields.insert("ordinality", ordinality)?;
    fields.finish()
}

fn describe_mark<'work>(
    physical: &PhysicalNode, values: &[(usize, Expr)], condition: Option<&Expr>, comparison: &Expr,
    output: &Field, input_columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkValue<'work>> {
    if values.is_empty() {
        let [input, dependent] = physical.children() else { return Err(invalid(crate::errors::INVALID_RELATION, "A mark has two inputs")); };
        let comparison = form(comparison, input_columns, work)?;
        let condition = join_conditions(condition, input.schema(), dependent.schema(), input_columns, work)?;
        return map(work, [
            ("condition", work.text(condition)?),
            ("mark", work.text(work.pieces(&[RenderPiece::Text("(and "), RenderPiece::Text(comparison.as_str()), RenderPiece::Text(")")])?)?),
        ]);
    }
    let arguments = arguments(values, input_columns, work)?;
    let comparison = form(comparison, input_columns, work)?;
    map(work, [
        ("columns", work.text(arguments)?),
        ("mark-spec", work.text(work.pieces(&[RenderPiece::Text("{"), RenderPiece::Text(&output.name), RenderPiece::Text(" ["), RenderPiece::Text(comparison.as_str()), RenderPiece::Text("]}")])?)?),
    ])
}

fn field_symbol<'work>(field: &Field, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    match field.qualifier.as_ref().and_then(|qualifier| qualifier.scope_symbol()) {
        Some(symbol) => work.pieces(&[RenderPiece::Text(symbol), RenderPiece::Text("/"), RenderPiece::Text(&field.name)]),
        None => work.copy_text(&field.name),
    }
}
fn aggregate_form<'work>(aggregate: &crate::AggregateExpr, columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    let argument = aggregate.argument.as_ref().map(|arg| form(arg, columns, work)).transpose()?;
    let name = work.pieces(&[RenderPiece::Text(aggregate.function.name()), RenderPiece::Text(if aggregate.distinct { "_distinct" } else { "" })])?;
    let mut parts = ScratchVec::new(work);
    parts.push(name)?;
    push_aggregate_argument(&aggregate.function, argument, &mut parts, work)?;
    if let Some(options) = aggregate_options(aggregate, columns, work)? { parts.push(options)?; }
    joined(work, "(", &parts, " ", ")")
}
fn push_aggregate_argument<'work>(
    function: &AggregateFunction, argument: Option<WorkText<'work>>, parts: &mut ScratchVec<'work, WorkText<'work>>, work: &'work ExplainWork,
) -> Result<()> {
    match (function, argument) {
        (AggregateFunction::Percentile { fraction, descending, .. }, Some(argument)) => {
            parts.push(percentile_fraction_text(fraction, work)?)?;
            parts.push(work.pieces(&[RenderPiece::Text("["), RenderPiece::Text(argument.as_str()), RenderPiece::Text(" {:direction :"), RenderPiece::Text(if *descending { "desc" } else { "asc" }), RenderPiece::Text("}]")])?)
        }
        (_, Some(argument)) => parts.push(argument),
        (_, None) => Ok(()),
    }
}
fn percentile_fraction_text<'work>(fraction: &crate::PercentileFraction, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    match fraction {
        crate::PercentileFraction::Integer(value) => work.pieces(&[RenderPiece::I64(*value)]),
        crate::PercentileFraction::Literal(value) => {
            let _reservation = work.memory.reserve(Value::F64(*value).text_allocation_bound()?)?;
            work.copy_text(&rtdb_scalar::float_text::java_f64_text(*value))
        }
        crate::PercentileFraction::Parameter { index } => work.pieces(&[RenderPiece::Text("?_"), RenderPiece::U64(u64::try_from(*index).map_err(|_| size_error())?)]),
    }
}
fn aggregate_options<'work>(aggregate: &crate::AggregateExpr, columns: &Columns<'work>, work: &'work ExplainWork) -> Result<Option<WorkText<'work>>> {
    let mut options = ScratchVec::new(work);
    if let Some(filter) = &aggregate.filter {
        let filter = form(filter, columns, work)?;
        options.push(work.pieces(&[RenderPiece::Text(":filter "), RenderPiece::Text(filter.as_str())])?)?;
    }
    if !aggregate.order_by.is_empty() {
        let orders = orders(&aggregate.order_by, columns, work)?;
        options.push(work.pieces(&[RenderPiece::Text(":order-specs "), RenderPiece::Text(orders.as_str())])?)?;
    }
    if options.values.is_empty() { Ok(None) } else { joined(work, "{", &options, ", ", "}").map(Some) }
}
fn work_patch_endpoint<'work>(endpoint: crate::PatchEndpoint, columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    match endpoint {
        crate::PatchEndpoint::Default => work.copy_text("nil"),
        crate::PatchEndpoint::CurrentTime => work.copy_text("[:now (current-timestamp)]"),
        crate::PatchEndpoint::At(dt) => {
            let rendered = form(&dt.to_expr()?, columns, work)?;
            work.pieces(&[RenderPiece::Text("[:literal "), RenderPiece::Text(rendered.as_str()), RenderPiece::Text("]")])
        }
        crate::PatchEndpoint::Parameter(index) => {
            let rendered = form(&Expr::Parameter { index: index.0, data_type: rtdb_storage_encoding::logical::LogicalType::Nothing }, columns, work)?;
            work.pieces(&[RenderPiece::Text("[:param "), RenderPiece::Text(rendered.as_str()), RenderPiece::Text("]")])
        }
    }
}
fn call<'work>(work: &'work ExplainWork, name: &str, args: &ScratchVec<'work, WorkText<'work>>) -> Result<WorkText<'work>> {
    if args.values.is_empty() { work.pieces(&[RenderPiece::Text("("), RenderPiece::Text(name), RenderPiece::Text(")")]) }
    else { work.pieces(&[RenderPiece::Text("("), RenderPiece::Text(name), RenderPiece::Text(" "), RenderPiece::Join(&args.values, " "), RenderPiece::Text(")")]) }
}
fn call_array<'work, const N: usize>(work: &'work ExplainWork, name: &str, args: [WorkText<'work>; N]) -> Result<WorkText<'work>> {
    let mut values = ScratchVec::new(work);
    for arg in args { values.push(arg)?; }
    call(work, name, &values)
}
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    op is Negate ==> out@ == "-"@,
    op is Not ==> out@ == "not"@,
    op is BitNot ==> out@ == "bit-not"@,
    op is IsNull ==> out@ == "nil?"@,
    op is IsUnknown ==> out@ == "nil?"@,
    op is IsNotNull ==> out@ == "some?"@,
    op is IsTrue ==> out@ == "true?"@,
    op is IsFalse ==> out@ == "false?"@,
))]
fn unary_op_name(op: UnaryOp) -> &'static str {
    match op {
        UnaryOp::Negate => "-",
        UnaryOp::Not => "not",
        UnaryOp::BitNot => "bit-not",
        UnaryOp::IsNull | UnaryOp::IsUnknown => "nil?",
        UnaryOp::IsNotNull => "some?",
        UnaryOp::IsTrue => "true?",
        UnaryOp::IsFalse => "false?",
    }
}
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    op is Add ==> out@ == "+"@,
    op is Subtract ==> out@ == "-"@,
    op is Multiply ==> out@ == "*"@,
    op is Divide ==> out@ == "/"@,
    op is Modulo ==> out@ == "mod"@,
    op is Eq ==> out@ == "=="@,
    op is NotEq ==> out@ == "<>"@,
    op is Lt ==> out@ == "<"@,
    op is LtEq ==> out@ == "<="@,
    op is Gt ==> out@ == ">"@,
    op is GtEq ==> out@ == ">="@,
    op is IsDistinctFrom ==> out@ == "distinct-from"@,
    op is IsNotDistinctFrom ==> out@ == "not-distinct-from"@,
    op is And ==> out@ == "and"@,
    op is Or ==> out@ == "or"@,
    op is Concat ==> out@ == "concat"@,
    op is BitAnd ==> out@ == "bit-and"@,
    op is BitOr ==> out@ == "bit-or"@,
    op is BitXor ==> out@ == "bit-xor"@,
    op is ShiftLeft ==> out@ == "bit-shift-left"@,
    op is ShiftRight ==> out@ == "bit-shift-right"@,
))]
fn binary_op_name(op: BinaryOp) -> &'static str {
    match op {
        BinaryOp::Add => "+",
        BinaryOp::Subtract => "-",
        BinaryOp::Multiply => "*",
        BinaryOp::Divide => "/",
        BinaryOp::Modulo => "mod",
        BinaryOp::Eq => "==",
        BinaryOp::NotEq => "<>",
        _ => binary_op_name_rest(op),
    }
}
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires op is Lt || op is LtEq || op is Gt || op is GtEq || op is IsDistinctFrom || op is IsNotDistinctFrom || op is And || op is Or || op is Concat || op is BitAnd || op is BitOr || op is BitXor || op is ShiftLeft || op is ShiftRight,
    ensures
    op is Lt ==> out@ == "<"@,
    op is LtEq ==> out@ == "<="@,
    op is Gt ==> out@ == ">"@,
    op is GtEq ==> out@ == ">="@,
    op is IsDistinctFrom ==> out@ == "distinct-from"@,
    op is IsNotDistinctFrom ==> out@ == "not-distinct-from"@,
    op is And ==> out@ == "and"@,
    op is Or ==> out@ == "or"@,
    op is Concat ==> out@ == "concat"@,
    op is BitAnd ==> out@ == "bit-and"@,
    op is BitOr ==> out@ == "bit-or"@,
    op is BitXor ==> out@ == "bit-xor"@,
    op is ShiftLeft ==> out@ == "bit-shift-left"@,
    op is ShiftRight ==> out@ == "bit-shift-right"@,
))]
fn binary_op_name_rest(op: BinaryOp) -> &'static str {
    match op {
        BinaryOp::Lt => "<",
        BinaryOp::LtEq => "<=",
        BinaryOp::Gt => ">",
        BinaryOp::GtEq => ">=",
        BinaryOp::IsDistinctFrom => "distinct-from",
        BinaryOp::IsNotDistinctFrom => "not-distinct-from",
        BinaryOp::And => "and",
        _ => binary_op_name_tail(op),
    }
}
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires op is Or || op is Concat || op is BitAnd || op is BitOr || op is BitXor || op is ShiftLeft || op is ShiftRight,
    ensures
    op is Or ==> out@ == "or"@,
    op is Concat ==> out@ == "concat"@,
    op is BitAnd ==> out@ == "bit-and"@,
    op is BitOr ==> out@ == "bit-or"@,
    op is BitXor ==> out@ == "bit-xor"@,
    op is ShiftLeft ==> out@ == "bit-shift-left"@,
    op is ShiftRight ==> out@ == "bit-shift-right"@,
))]
fn binary_op_name_tail(op: BinaryOp) -> &'static str {
    match op {
        BinaryOp::Or => "or",
        BinaryOp::Concat => "concat",
        BinaryOp::BitAnd => "bit-and",
        BinaryOp::BitOr => "bit-or",
        BinaryOp::BitXor => "bit-xor",
        BinaryOp::ShiftLeft => "bit-shift-left",
        _ => "bit-shift-right",
    }
}
fn between_op_name(order: PredicateOrder, symmetric: bool) -> &'static str {
    match explain_step::between_op_tag(matches!(order, PredicateOrder::Sql), symmetric) {
        BetweenOpTag::Shared => "between",
        BetweenOpTag::SharedSymmetric => "between-symmetric",
        BetweenOpTag::Sql => "_sql_between",
        BetweenOpTag::SqlSymmetric => "_sql_between-symmetric",
    }
}
fn form<'work>(expr: &Expr, columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    match expr {
        Expr::Literal(value) => literal(value, work),
        Expr::DurationLiteral(value) => {
            work.admit(rtdb_storage_encoding::temporal_text::DurationLiteral::MAX_TEXT_LEN)?;
            work.pieces(&[RenderPiece::Text("#time/duration "), RenderPiece::JsonText(&value.to_iso_string())])
        }
        Expr::Column { id, .. } | Expr::Correlated { id, .. } => column(*id, columns, work),
        _ => form_operation(expr, columns, work),
    }
}

fn form_operation<'work>(expr: &Expr, columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    match expr {
        Expr::Parameter { index, .. } => work.pieces(&[RenderPiece::Text("?_"), RenderPiece::U64(u64::try_from(*index).map_err(|_| size_error())?)]),
        Expr::Unary { op, expr } => call_array(work, unary_op_name(*op), [form(expr, columns, work)?]),
        Expr::Binary { op, left, right } => call_array(work, binary_op_name(*op), [form(left, columns, work)?, form(right, columns, work)?]),
        _ => form_compound(expr, columns, work),
    }
}
fn form_compound<'work>(expr: &Expr, columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    match expr {
        Expr::Call { dispatch, args, .. } => form_call_args(dispatch.scalar_id().canonical_name(), args, columns, work),
        Expr::Coalesce(args) => form_call_args("coalesce", args, columns, work),
        Expr::Cast { expr, plan } => form_cast(expr, plan, columns, work),
        _ => form_conditional(expr, columns, work),
    }
}

fn form_conditional<'work>(expr: &Expr, columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    match expr {
        Expr::Between { operand, low, high, symmetric, order } => {
            call_array(work, between_op_name(*order, *symmetric), [form(operand, columns, work)?, form(low, columns, work)?, form(high, columns, work)?])
        }
        Expr::SimpleCase { operand, branches, otherwise } => form_simple_case(operand, branches, otherwise, columns, work),
        Expr::Case { branches, otherwise } => form_searched_case(branches, otherwise, columns, work),
        _ => form_access_or_predicate(expr, columns, work),
    }
}
fn form_access_or_predicate<'work>(expr: &Expr, columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    match expr {
        Expr::Field { expr, name, .. } => call_array(work, ".", [form(expr, columns, work)?, work.copy_text(name)?]),
        Expr::Subscript { expr, index, base, .. } => form_subscript(expr, index, *base, columns, work),
        _ => form_collection(expr, columns, work),
    }
}

fn form_collection<'work>(expr: &Expr, columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    match expr {
        Expr::List(values) => form_list(values, columns, work),
        Expr::Struct(fields) => form_struct(fields, columns, work),
        Expr::RowCopy(fields) => form_row_copy(fields, columns, work),
        _ => form_predicate(expr, columns, work),
    }
}

fn form_predicate<'work>(expr: &Expr, columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    match expr {
        Expr::In { expr, values, negated } => form_in(expr, values, *negated, columns, work),
        Expr::Like { expr, pattern, escape, case_insensitive, negated } => form_like(expr, pattern, *escape, *case_insensitive, *negated, columns, work),
        _ => Err(region_error()),
    }
}
fn form_call_args<'work>(name: &str, args: &[Expr], columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    let mut values = ScratchVec::new(work);
    for arg in args { values.push(form(arg, columns, work)?)?; }
    call(work, name, &values)
}
fn form_cast<'work>(expr: &Expr, plan: &rtdb_lang::CastPlan, columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    let mut args = ScratchVec::new(work);
    args.push(form(expr, columns, work)?)?;
    args.push(work.copy_text(&plan.result_type().to_edn()?)?)?;
    if let Some(options) = cast_options(&plan.target, work)? { args.push(options)?; }
    call(work, "cast", &args)
}
fn form_simple_case<'work>(
    operand: &Expr, branches: &[(Expr, Expr)], otherwise: &Expr, columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkText<'work>> {
    let mut args = ScratchVec::new(work);
    args.push(form(operand, columns, work)?)?;
    for (candidate, value) in branches { args.push(form(candidate, columns, work)?)?; args.push(form(value, columns, work)?)?; }
    args.push(form(otherwise, columns, work)?)?;
    call(work, "case", &args)
}
fn form_searched_case<'work>(
    branches: &[(Expr, Expr)], otherwise: &Expr, columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkText<'work>> {
    let mut args = ScratchVec::new(work);
    for (test, value) in branches { args.push(form(test, columns, work)?)?; args.push(form(value, columns, work)?)?; }
    args.push(form(otherwise, columns, work)?)?;
    call(work, "cond", &args)
}
fn form_subscript<'work>(
    expr: &Expr, index: &Expr, base: crate::SubscriptBase, columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkText<'work>> {
    let index = form(index, columns, work)?;
    let index = match base {
        crate::SubscriptBase::Zero => index,
        crate::SubscriptBase::One => call_array(work, "-", [index, literal(&Value::I64(1), work)?])?,
    };
    call_array(work, "nth", [form(expr, columns, work)?, index])
}
fn form_list<'work>(values: &[Expr], columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    let mut args = ScratchVec::new(work);
    for value in values { args.push(form(value, columns, work)?)?; }
    joined(work, "[", &args, " ", "]")
}
fn form_struct<'work>(fields: &[(String, Expr)], columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    let mut args = ScratchVec::new(work);
    for (name, value) in fields {
        let value = form(value, columns, work)?;
        args.push(work.pieces(&[RenderPiece::Text(":"), RenderPiece::Text(name), RenderPiece::Text(" "), RenderPiece::Text(value.as_str())])?)?;
    }
    joined(work, "{", &args, ", ", "}")
}
fn form_row_copy<'work>(fields: &[Field], columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    let mut args = ScratchVec::new(work);
    for field in fields {
        let value = form(&field.expression(), columns, work)?;
        args.push(work.pieces(&[RenderPiece::Text(":"), RenderPiece::Text(&field.name), RenderPiece::Text(" "), RenderPiece::Text(value.as_str())])?)?;
    }
    joined(work, "{", &args, ", ", "}")
}
fn form_in<'work>(expr: &Expr, values: &[Expr], negated: bool, columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    let expression = form(expr, columns, work)?;
    let mut args = ScratchVec::new(work);
    for value in values { args.push(form(value, columns, work)?)?; }
    let value = call_array(work, "in", [expression, joined(work, "[", &args, " ", "]")?])?;
    if negated { call_array(work, "not", [value]) } else { Ok(value) }
}
fn form_like<'work>(
    expr: &Expr, pattern: &Expr, escape: Option<char>, case_insensitive: bool, negated: bool,
    columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkText<'work>> {
    let mut args = ScratchVec::new(work);
    args.push(form(expr, columns, work)?)?;
    args.push(form(pattern, columns, work)?)?;
    if let Some(escape) = escape {
        let mut bytes = [0u8; 4];
        args.push(work.pieces(&[RenderPiece::JsonText(escape.encode_utf8(&mut bytes))])?)?;
    }
    let value = call(work, if case_insensitive { "ilike" } else { "like" }, &args)?;
    if negated { call_array(work, "not", [value]) } else { Ok(value) }
}
fn cast_options<'work>(target: &crate::CastTarget, work: &'work ExplainWork) -> Result<Option<WorkText<'work>>> {
    Ok(match target {
        crate::CastTarget::Timestamp { precision: Some(precision), .. }
        | crate::CastTarget::Time { precision: Some(precision), .. }
        | crate::CastTarget::Duration { precision: Some(precision), .. } => Some(precision_option(*precision, work)?),
        crate::CastTarget::SqlTemporal { digits, .. } => Some(precision_option(i64::from(*digits), work)?),
        crate::CastTarget::Interval(target) => Some(interval_cast_options(target, work)?),
        crate::CastTarget::List(target) => cast_options(target, work)?,
        _ => None,
    })
}
fn precision_option<'work>(precision: i64, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    work.pieces(&[RenderPiece::Text("{:precision "), RenderPiece::I64(precision), RenderPiece::Text("}")])
}
fn interval_cast_options<'work>(target: &crate::IntervalQualifier, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    let mut values = ScratchVec::new(work);
    values.push(work.pieces(&[RenderPiece::Text(":start-field \""), RenderPiece::Text(target.start.name()), RenderPiece::Text("\"")])?)?;
    if let Some(end) = target.end { values.push(work.pieces(&[RenderPiece::Text(":end-field \""), RenderPiece::Text(end.name()), RenderPiece::Text("\"")])?)?; }
    if let Some(leading) = target.leading_precision { values.push(work.pieces(&[RenderPiece::Text(":leading-precision "), RenderPiece::I64(leading)])?)?; }
    if let Some(fractional) = target.fractional_precision { values.push(work.pieces(&[RenderPiece::Text(":fractional-precision "), RenderPiece::I64(fractional)])?)?; }
    joined(work, "{", &values, ", ", "}")
}

enum RenderFrame<'source> {
    Literal(&'source Value), Text(&'static str),
    ListView { view: ListView<'source>, index: usize, first: bool, close: &'static str },
    Cursor(RenderCursor<'source>),
}

enum RenderCursor<'source> {
    Values { values: std::slice::Iter<'source, Value>, first: bool, close: &'static str },
    ValuePairs { entries: std::slice::Iter<'source, (Value, Value)>, first: bool },
    Fields { fields: StructFieldsIter<'source, Value>, first: bool },
}
fn literal<'work>(value: &Value, work: &'work ExplainWork) -> Result<WorkText<'work>> { render(RenderFrame::Literal(value), work) }
fn render_scalar(value: &Value, sink: &mut TextSink<'_>) -> Result<()> {
    match value {
        Value::Utf8(text) => sink.append(&[RenderPiece::JsonText(text)]),
        Value::Keyword(keyword) => sink.append(&[RenderPiece::Text(":"), RenderPiece::Text(keyword.as_str())]),
        other => render_leaf(other, sink),
    }
}
fn render<'work>(first: RenderFrame<'_>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    let mut sink = TextSink::new(work);
    let mut frames = ScratchVec::new(work);
    frames.push(first)?;
    while let Some(frame) = frames.pop() {
        render_one_frame(frame, &mut frames, &mut sink)?;
    }
    sink.finish()
}
fn render_one_frame<'source, 'work>(
    frame: RenderFrame<'source>, frames: &mut ScratchVec<'work, RenderFrame<'source>>, sink: &mut TextSink<'work>,
) -> Result<()> {
    match frame {
        RenderFrame::Text(value) => sink.append(&[RenderPiece::Text(value)]),
        RenderFrame::Literal(value) => render_literal_frame(value, frames, sink),
        RenderFrame::ListView { view, index, first, close } => render_list_view_frame(view, index, first, close, frames, sink),
        RenderFrame::Cursor(cursor) => render_cursor(cursor, frames, sink),
    }
}

fn render_cursor<'source, 'work>(
    frame: RenderCursor<'source>, frames: &mut ScratchVec<'work, RenderFrame<'source>>, sink: &mut TextSink<'work>,
) -> Result<()> {
    match frame {
        RenderCursor::Values { values, first, close } => render_values_frame(values, first, close, frames, sink),
        RenderCursor::ValuePairs { entries, first } => render_pairs_frame(entries, first, frames, sink),
        RenderCursor::Fields { fields, first } => render_fields_frame(fields, first, frames, sink),
    }
}
fn render_literal_frame<'source, 'work>(
    value: &'source Value, frames: &mut ScratchVec<'work, RenderFrame<'source>>, sink: &mut TextSink<'work>,
) -> Result<()> {
    match value {
        Value::Utf8(text) => sink.append(&[RenderPiece::JsonText(text)]),
        Value::Keyword(keyword) => sink.append(&[RenderPiece::Text(":"), RenderPiece::Text(keyword.as_str())]),
        Value::List(values) | Value::FixedSizeList(values) => {
            sink.append(&[RenderPiece::Text("[")])?;
            frames.push(RenderFrame::ListView { view: values.view(), index: 0, first: true, close: "]" })
        }
        _ => render_collection_frame(value, frames, sink),
    }
}

fn render_collection_frame<'source, 'work>(
    value: &'source Value, frames: &mut ScratchVec<'work, RenderFrame<'source>>, sink: &mut TextSink<'work>,
) -> Result<()> {
    match value {
        Value::Set(values) => {
            sink.append(&[RenderPiece::Text("#{")])?;
            frames.push(RenderFrame::Cursor(RenderCursor::Values { values: values.iter(), first: true, close: "}" }))
        }
        Value::Map { entries, .. } => { sink.append(&[RenderPiece::Text("{")])?; frames.push(RenderFrame::Cursor(RenderCursor::ValuePairs { entries: entries.iter(), first: true })) }
        Value::Struct(fields) => { sink.append(&[RenderPiece::Text("{")])?; frames.push(RenderFrame::Cursor(RenderCursor::Fields { fields: fields.iter(), first: true })) }
        other => render_leaf(other, sink),
    }
}
fn render_list_view_frame<'source, 'work>(
    view: ListView<'source>, index: usize, first: bool, close: &'static str,
    frames: &mut ScratchVec<'work, RenderFrame<'source>>, sink: &mut TextSink<'work>,
) -> Result<()> {
    let ListViewStep::Emit { next_index, emit_space } = explain_step::list_view_step(index, view.len(), first) else {
        return sink.append(&[RenderPiece::Text(close)]);
    };
    if emit_space { sink.append(&[RenderPiece::Text(" ")])?; }
    frames.push(RenderFrame::ListView { view, index: next_index, first: false, close })?;
    render_list_item(view, index, frames, sink)
}

fn render_list_item<'source, 'work>(
    view: ListView<'source>, index: usize, frames: &mut ScratchVec<'work, RenderFrame<'source>>, sink: &mut TextSink<'work>,
) -> Result<()> {
    let missing = || invalid(crate::errors::EXPLAIN_LITERAL, "A list literal lacks one of its own elements");
    if view.is_float() {
        render_float(view.typed_float(index).ok_or_else(missing)?, sink)
    } else if let ListView::Values(items) = view {
        frames.push(RenderFrame::Literal(items.get(index).ok_or_else(missing)?))
    } else {
        render_scalar(view.get(index).ok_or_else(missing)?.as_ref(), sink)
    }
}
fn render_values_frame<'source, 'work>(
    mut values: std::slice::Iter<'source, Value>, first: bool, close: &'static str,
    frames: &mut ScratchVec<'work, RenderFrame<'source>>, sink: &mut TextSink<'work>,
) -> Result<()> {
    let Some(value) = values.next() else { return sink.append(&[RenderPiece::Text(close)]); };
    if !first { sink.append(&[RenderPiece::Text(" ")])?; }
    frames.push(RenderFrame::Cursor(RenderCursor::Values { values, first: false, close }))?;
    frames.push(RenderFrame::Literal(value))
}
fn render_pairs_frame<'source, 'work>(
    mut entries: std::slice::Iter<'source, (Value, Value)>, first: bool,
    frames: &mut ScratchVec<'work, RenderFrame<'source>>, sink: &mut TextSink<'work>,
) -> Result<()> {
    let Some((key, value)) = entries.next() else { return sink.append(&[RenderPiece::Text("}")]); };
    if !first { sink.append(&[RenderPiece::Text(", ")])?; }
    frames.push(RenderFrame::Cursor(RenderCursor::ValuePairs { entries, first: false }))?;
    frames.push(RenderFrame::Literal(value))?;
    frames.push(RenderFrame::Text(" "))?;
    frames.push(RenderFrame::Literal(key))
}
fn render_fields_frame<'source, 'work>(
    mut fields: StructFieldsIter<'source, Value>, first: bool,
    frames: &mut ScratchVec<'work, RenderFrame<'source>>, sink: &mut TextSink<'work>,
) -> Result<()> {
    let Some((name, value)) = fields.next() else { return sink.append(&[RenderPiece::Text("}")]); };
    if !first { sink.append(&[RenderPiece::Text(", ")])?; }
    sink.append(&[RenderPiece::Text(":"), RenderPiece::Text(name), RenderPiece::Text(" ")])?;
    frames.push(RenderFrame::Cursor(RenderCursor::Fields { fields, first: false }))?;
    frames.push(RenderFrame::Literal(value))
}
fn render_float(value: rtdb_storage_encoding::list_value::FloatComponent, sink: &mut TextSink<'_>) -> Result<()> {
    use rtdb_storage_encoding::list_value::FloatComponent;
    const FLOAT_SAMPLE: Value = Value::F64(0.0);
    let work = sink.work;
    let scratch = || -> Result<Arc<MemoryReservation>> { work.memory.reserve(FLOAT_SAMPLE.text_allocation_bound()?) };
    let (_reservation, text) = match value {
        FloatComponent::Null => return sink.append(&[RenderPiece::Text("nil")]),
        FloatComponent::F32(value) => (scratch()?, rtdb_scalar::float_text::java_f32_text(value)),
        FloatComponent::F64(value) => (scratch()?, rtdb_scalar::float_text::java_f64_text(value)),
    };
    sink.append(&[RenderPiece::Text(&text)])
}

fn render_leaf(value: &Value, sink: &mut TextSink<'_>) -> Result<()> {
    match value {
        Value::Null | Value::Undefined => sink.append(&[RenderPiece::Text("nil")]),
        Value::Bool(value) => sink.append(&[RenderPiece::Bool(*value)]),
        Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::Oid(_) | Value::RegClass(_) | Value::RegProc(_) | Value::I64(_) => render_signed_leaf(value, sink),
        Value::U8(_) | Value::U16(_) | Value::F16(_) | Value::U32(_) | Value::U64(_) => render_unsigned_leaf(value, sink),
        _ => render_float_or_tag(value, sink),
    }
}

fn render_float_or_tag(value: &Value, sink: &mut TextSink<'_>) -> Result<()> {
    match value {
        Value::F32(value) => render_float(rtdb_storage_encoding::list_value::FloatComponent::F32(*value), sink),
        Value::F64(value) => render_float(rtdb_storage_encoding::list_value::FloatComponent::F64(*value), sink),
        _ => render_tagged_leaf(value, sink),
    }
}
fn render_signed_leaf(value: &Value, sink: &mut TextSink<'_>) -> Result<()> {
    let number = match value {
        Value::I8(v) => i64::from(*v),
        Value::I16(v) => i64::from(*v),
        Value::I32(v) | Value::Oid(v) | Value::RegClass(v) | Value::RegProc(v) => i64::from(*v),
        Value::I64(v) => *v,
        _ => return Err(region_error()),
    };
    sink.append(&[RenderPiece::I64(number)])
}
fn render_unsigned_leaf(value: &Value, sink: &mut TextSink<'_>) -> Result<()> {
    let number = match value {
        Value::U8(v) => u64::from(*v),
        Value::U16(v) | Value::F16(v) => u64::from(*v),
        Value::U32(v) => u64::from(*v),
        Value::U64(v) => *v,
        _ => return Err(region_error()),
    };
    sink.append(&[RenderPiece::U64(number)])
}
fn render_tagged_leaf(value: &Value, sink: &mut TextSink<'_>) -> Result<()> {
    match value {
        Value::Uuid(bytes) => sink.append(&[
            RenderPiece::Text("#uuid \""), RenderPiece::HexBytes(&bytes[..4]), RenderPiece::Text("-"), RenderPiece::HexBytes(&bytes[4..6]),
            RenderPiece::Text("-"), RenderPiece::HexBytes(&bytes[6..8]), RenderPiece::Text("-"), RenderPiece::HexBytes(&bytes[8..10]),
            RenderPiece::Text("-"), RenderPiece::HexBytes(&bytes[10..]), RenderPiece::Text("\""),
        ]),
        Value::Binary(bytes) | Value::FixedSizeBinary(bytes) => sink.append(&[RenderPiece::Text("#bytes \""), RenderPiece::HexBytes(bytes), RenderPiece::Text("\"")]),
        _ => render_scalar_tag(value, sink),
    }
}

fn render_scalar_tag(value: &Value, sink: &mut TextSink<'_>) -> Result<()> {
    match value {
        Value::Decimal(decimal) => render_decimal_leaf(value, decimal, sink),
        Value::Uri(text) => render_uri_leaf(text, sink),
        Value::Utf8(_) | Value::Keyword(_) | Value::List(_) | Value::Set(_) | Value::Map { .. } | Value::FixedSizeList(_) | Value::Struct(_) => Err(region_error()),
        other => render_temporal_leaf(other, sink),
    }
}
fn render_decimal_leaf(value: &Value, decimal: &rtdb_storage_encoding::decimal_text::DecimalValue, sink: &mut TextSink<'_>) -> Result<()> {
    let _reservation = sink.work.memory.reserve(value.text_allocation_bound()?)?;
    let text = rtdb_storage_encoding::decimal_text::decimal_text(decimal);
    sink.append(&[RenderPiece::Text(&text), RenderPiece::Text("M")])
}
fn render_uri_leaf(text: &str, sink: &mut TextSink<'_>) -> Result<()> {
    let uri = rtdb_storage_encoding::uri::UriParts::parse(text)?;
    let _reservation = sink.work.memory.reserve(uri.ascii_allocation_bound()?)?;
    sink.append(&[RenderPiece::Text("#xt/uri "), RenderPiece::JsonText(&uri.to_ascii_string())])
}
fn render_temporal_leaf(other: &Value, sink: &mut TextSink<'_>) -> Result<()> {
    let _reservation = sink.work.memory.reserve(other.text_allocation_bound()?)?;
    let text = temporal_literal_text(other)?;
    sink.append(&[RenderPiece::Text("#"), RenderPiece::Text(temporal_tag(other)), RenderPiece::Text(" "), RenderPiece::JsonText(&text)])
}
fn temporal_tag(value: &Value) -> &'static str {
    match value {
        Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => "time/date",
        Value::Time { .. } => "time/time",
        Value::Timestamp { timezone: None, .. } => "time/date-time",
        Value::Timestamp { .. } => "time/zoned-date-time",
        _ => interval_tag(value),
    }
}

fn interval_tag(value: &Value) -> &'static str {
    match value {
        Value::Duration { .. } => "time/duration",
        Value::TimestampTzRange(_) => "xt/tstz-range",
        _ => "xt/interval",
    }
}

fn temporal_literal_text(value: &Value) -> Result<String> {
    use rtdb_storage_encoding::temporal_text::date;

    match value {
        Value::Date(value) => Ok(value.date().to_string()),
        Value::DateDay(days) => date(i64::from(*days)),
        Value::DateMilli(millis) => date(millis.div_euclid(rtdb_storage_encoding::calendar::MILLIS_PER_DAY)),
        _ => clock_literal_text(value),
    }
}

fn clock_literal_text(value: &Value) -> Result<String> {
    use rtdb_storage_encoding::temporal_text::{duration, nanos, time, timestamp, timestamp_range};

    match value {
        Value::Time { value, unit, .. } => time(nanos(*value, *unit)),
        Value::Timestamp { value, unit, timezone, .. } => timestamp(nanos(*value, *unit), timezone.as_deref()),
        Value::Duration { value, unit } => duration(nanos(*value, *unit)),
        Value::TimestampTzRange(period) => timestamp_range(period.lower(), period.upper()),
        other => interval_literal_text(other),
    }
}
fn interval_literal_text(value: &Value) -> Result<String> {
    use rtdb_storage_encoding::temporal_text::interval;
    match value {
        Value::IntervalYearMonth(months) => Ok(interval(*months, 0, 0)),
        Value::IntervalDayTime { days, milliseconds } => Ok(interval(0, *days, i64::from(*milliseconds) * 1_000_000)),
        Value::IntervalMonthDayNano { months, days, nanoseconds }
        | Value::IntervalMonthDayMicro { months, days, nanoseconds } => Ok(interval(*months, *days, *nanoseconds)),
        _ => Err(invalid(crate::errors::EXPLAIN_LITERAL, "Expected a temporal literal")),
    }
}

#[cfg(test)]
fn patch_endpoint(endpoint: crate::PatchEndpoint) -> Result<String> {
    let memory = MemoryBudget::new(1 << 20);
    let reservation = memory.reserve(0)?;
    let work = ExplainWork { memory, state: RefCell::new(WorkState::Building { reservation, base_bytes: 0, cumulative_buffers: 0 }) };
    let columns = Columns::new(&work);
    let result = work_patch_endpoint(endpoint, &columns, &work)?;
    Ok(result.as_str().to_owned())
}

#[cfg(test)]
mod patch_endpoint_tests {
    use super::*;
    #[test]
    fn patch_explanation_retains_conformed_endpoint_tags() {
        assert_eq!(patch_endpoint(crate::PatchEndpoint::CurrentTime).unwrap(), "[:now (current-timestamp)]");
        assert_eq!(patch_endpoint(crate::PatchEndpoint::Default).unwrap(), "nil");
        assert_eq!(
            patch_endpoint(crate::PatchEndpoint::at_timestamp(rtdb_value::timestamp::Timestamp(0))).unwrap(),
            "[:literal #time/zoned-date-time \"1970-01-01T00:00Z[UTC]\"]",
        );
        assert_eq!(patch_endpoint(crate::PatchEndpoint::parameter(0)).unwrap(), "[:param ?_0]");
    }
}

#[cfg(test)]
mod rendering_tests {
    use super::*;
    use crate::{Relation, RelationNode};
    use rtdb_storage_encoding::calendar::{CalendarDate, CivilDate, DateUnit};
    use rtdb_storage_encoding::{decimal_text::DecimalValue, logical::TimeUnit, period_relation::Period};

    fn work(memory: &Arc<MemoryBudget>) -> ExplainWork {
        ExplainWork { memory: Arc::clone(memory), state: RefCell::new(WorkState::Building { reservation: memory.reserve(0).unwrap(), base_bytes: 0, cumulative_buffers: 0 }) }
    }
    fn lower(relation: impl Into<Arc<Relation>>) -> Arc<PhysicalNode> {
        PhysicalNode::lower(relation.into())
    }

    fn output(value: &Value) -> String {
        let memory = MemoryBudget::new(1 << 20);
        let work = work(&memory);
        let text = literal(value, &work).unwrap();
        text.as_str().into()
    }

    #[test]
    fn explain_uses_the_lowered_scan_access() {
        use crate::ScanAccess;
        let table = crate::QualifiedTable {
            database: "xtdb".into(),
            table: rtdb_storage_encoding::id::TableRef::new("public", "docs"),
        };
        let scan = crate::Scan {
            table: crate::TableBinding::new(table, None, Default::default()),
            columns: vec![],
            valid_time: crate::TemporalFilter::Default,
            system_time: crate::TemporalFilter::Default,
            clamp_valid_time: false,
            access: ScanAccess::default(),
            predicates: vec![],
            nullness: Default::default(),
            includes_expired: false,
        };
        let memory = MemoryBudget::new(1 << 20);
        for (schema, table, access, expected) in [
            ("public", "docs", ScanAccess::default(), "table-scan"),
            ("public", "docs", ScanAccess::from_points(Some(Default::default())), "points"),
            ("public", "docs", ScanAccess::Full {
                claim: Some(Box::new(crate::AccessClaim {
                    kind: rtdb_schema_vocab::index_declaration::KindId::literal("search"),
                    declaration_name: "docs_body".into(),
                    declaration_generation: 1,
                    shape: crate::ClaimShape::Narrow,
                    cost: 10,
                    payload: vec![],
                })),
            }, "side-index"),
            ("pg_catalog", "pg_type", ScanAccess::default(), "system"),
        ] {
            let table = crate::TableBinding::new(crate::QualifiedTable {
                database: "xtdb".into(), table: rtdb_storage_encoding::id::TableRef::new(schema, table),
            }, None, Default::default());
            let scan = Arc::new(Relation::scan(crate::Scan { access, table, ..scan.clone() }).unwrap());
            let node = PhysicalNode::lower(scan);
            let report = ExplainPlan::new(&node, &memory).unwrap();
            let Value::Struct(attributes) = &report.rows()[0][2] else { panic!("Expected scan attributes") };
            assert_eq!(attributes["access-path"], Value::Utf8(expected.into()));
        }

        let relation = Arc::new(Relation::scan(scan).unwrap());
        let node = PhysicalNode::lower_with_scan_paths(relation, &|_| ScanPath::Points);
        assert!(matches!(node.operator(), Op::Scan { path: ScanPath::Points, .. }));
        let report = ExplainPlan::new(&node, &memory).unwrap();
        let Value::Struct(attributes) = &report.rows()[0][2] else { panic!("Expected scan attributes") };
        assert_eq!(attributes["access-path"], Value::Utf8("points".into()));
    }

    #[test]
    fn explain_renders_join_keys_as_maps_and_keeps_residual_predicates_separate() {
        let memory = MemoryBudget::new(1 << 20);
        let work = work(&memory);
        let field = |id, name: &str| Field {
            id: ColumnId(id), name: name.into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        };
        let (a, b) = (field(0, "a"), field(1, "b"));
        let values = |field: &Field| Arc::new(Relation::new(Schema::new(vec![field.clone()]).unwrap(),
            RelationNode::Values { rows: vec![vec![Expr::Literal(Value::I64(1))]] }).unwrap());
        let (left, right) = (values(&a), values(&b));
        let condition = Expr::binary(BinaryOp::And,
            Expr::binary(BinaryOp::Gt, b.expression(), a.expression()),
            Expr::binary(BinaryOp::And,
                Expr::binary(BinaryOp::Eq, b.expression(), a.expression()),
                Expr::binary(BinaryOp::Eq, a.expression(), Expr::Literal(Value::I64(1)))));

        let join = Relation::join(Arc::clone(&left), Arc::clone(&right), JoinKind::Inner, Some(condition.clone())).unwrap();
        let mark = Field { data_type: LogicalType::Scalar(ScalarType::Bool).maybe(), ..field(2, "mark") };
        let mark_schema = left.schema().concat(&Schema::new(vec![mark.clone()]).unwrap()).unwrap();
        let marked = Relation::new(mark_schema, RelationNode::Mark {
            input: Arc::clone(&left), dependent: Arc::clone(&right), arguments: Vec::new(),
            condition: Some(condition), comparison: Expr::Literal(Value::Bool(true)), output: mark,
        }).unwrap();
        for relation in [join, marked] {
            let descriptor = describe(&lower(relation), &work).unwrap();
            let Value::Struct(explanation) = descriptor.explanation.value else { panic!("Expected join metadata"); };
            assert_eq!(explanation["condition"], Value::Utf8("[(> b a) {a b} (== a 1)]".into()));
        }

        let cross = Relation::join(left, right, JoinKind::Cross, None).unwrap();
        let descriptor = describe(&lower(cross), &work).unwrap();
        assert_eq!(descriptor.op, "cross-join");
        assert_eq!(descriptor.explanation.value, Value::Null);
    }

    #[test]
    fn explain_renders_join_evidence_and_window_strategies_when_planned() {
        let memory = MemoryBudget::new(1 << 20);
        let work = work(&memory);
        let field = |id, name: &str| Field {
            id: ColumnId(id), name: name.into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        };
        let (part, ordered, rank) = (field(0, "p"), field(1, "o"), field(2, "rn"));
        let values = |field: &Field| Arc::new(Relation::new(Schema::new(vec![field.clone()]).unwrap(),
            RelationNode::Values { rows: vec![vec![Expr::Literal(Value::I64(1))]] }).unwrap());
        let left = values(&part);
        let right = values(&ordered);
        let condition = Expr::binary(BinaryOp::Eq, part.expression(), ordered.expression());
        let join = Arc::new(Relation::join(left, right, JoinKind::Inner, Some(condition.clone())).unwrap());
        let children = join.children().into_iter().map(|child| lower(Arc::clone(child))).collect();
        let physical = PhysicalNode::with_inputs(join, children, &|_| ScanPath::Full, Some(crate::JoinPlanEvidence {
            build_left: false, build_rows: Some(1), probe_rows: None, reason: crate::JoinBuildReason::KnownInput,
        }));
        let Value::Struct(fields) = describe(&physical, &work).unwrap().explanation.value else { panic!("Expected join attributes") };
        let Value::Struct(evidence) = &fields["join-evidence"] else { panic!("Expected join evidence") };
        assert_eq!(evidence["build-side"], Value::Utf8("right".into()));
        assert_eq!(evidence["build-rows"], Value::U64(1));
        assert_eq!(evidence["probe-rows"], Value::Null);
        assert_eq!(evidence["reason"], Value::Utf8("known-input".into()));

        for (drive, probe) in [(&part, &ordered), (&ordered, &part)] {
            let input = values(drive);
            let dependent = values(probe);
            let schema = input.schema().concat(dependent.schema()).unwrap();
            let apply = Arc::new(Relation::new(schema, RelationNode::Apply {
                input, dependent, arguments: vec![], kind: crate::ApplyKind::Inner, output: None,
            }).unwrap());
            let access = if drive.id == ordered.id {
                lower(apply.project([&part, &ordered].map(|field| crate::NamedExpr {
                    field: field.clone(), expr: field.expression(),
                }).into()).unwrap())
            } else { lower(apply) };
            let descriptor = describe_access(&physical, &access, &work).unwrap();
            assert_eq!(descriptor.op, "apply-cross-join");
            let Value::Struct(attributes) = &descriptor.explanation.value else { panic!("Expected Apply attributes") };
            assert!(attributes.get("join-evidence").is_none());
            assert_eq!(attributes["condition"], fields["condition"]);
            assert!(descriptor.children.values[0].columns.values.contains_key(&drive.id));
            assert!(descriptor.children.values[1].columns.values.contains_key(&probe.id));
        }

        let right_rel = Arc::new(Relation::join(
            values(&part), values(&ordered), JoinKind::Right, Some(condition),
        ).unwrap());
        let right_children = right_rel.children().into_iter().map(|child| lower(Arc::clone(child))).collect();
        let right_join = PhysicalNode::with_inputs(right_rel, right_children, &|_| ScanPath::Full, Some(crate::JoinPlanEvidence {
            build_left: true, build_rows: Some(1), probe_rows: None, reason: crate::JoinBuildReason::KnownInput,
        }));
        let right_apply = Arc::new(Relation::new(
            crate::ApplyKind::Left.result_schema(values(&ordered).schema(), values(&part).schema(), None).unwrap(),
            RelationNode::Apply {
                input: values(&ordered), dependent: values(&part), arguments: vec![],
                kind: crate::ApplyKind::Left, output: None,
            },
        ).unwrap());
        let right_access = lower(right_apply.project(right_join.schema().fields().iter().map(|field| crate::NamedExpr {
            field: field.clone(), expr: field.expression(),
        }).collect()).unwrap());
        let descriptor = describe_access(&right_join, &right_access, &work).unwrap();
        assert_eq!(descriptor.op, "apply-left-join");
        let Value::Struct(attributes) = &descriptor.explanation.value else { panic!("Expected Apply attributes") };
        assert!(attributes.get("join-evidence").is_none());
        assert_eq!(attributes["condition"], fields["condition"]);
        assert!(descriptor.children.values[0].columns.values.contains_key(&ordered.id));
        assert!(descriptor.children.values[1].columns.values.contains_key(&part.id));

        let input = Arc::new(Relation::new(Schema::new(vec![part.clone(), ordered.clone()]).unwrap(),
            RelationNode::Values { rows: vec![vec![Expr::Literal(Value::I64(1)), Expr::Literal(Value::I64(2))]] }).unwrap());
        let schema = input.schema().concat(&Schema::new(vec![rank.clone()]).unwrap()).unwrap();
        let order = |field: &Field| crate::SortExpr { expr: field.expression(), descending: false, nulls_first: false };
        let window = |input| Arc::new(Relation::new(schema.clone(), RelationNode::Window {
            input, partition_by: vec![part.id], order_by: vec![order(&ordered)],
            expressions: vec![crate::WindowExpr { field: rank.clone(), function: crate::WindowFunction::RowNumber }],
        }).unwrap());
        let bounded = window(Arc::clone(&input)).filter(Expr::binary(BinaryOp::Lt, rank.expression(), Expr::Literal(Value::I64(5)))).unwrap();
        let Value::Struct(fields) = describe(&lower(bounded), &work).unwrap().explanation.value else { panic!("Expected filter attributes") };
        assert_eq!(fields["row-number-limit"], Value::U64(4));

        let sorted = Arc::new(input.sort(vec![order(&part), order(&ordered)]).unwrap());
        let Value::Struct(fields) = describe(&lower(window(sorted)), &work).unwrap().explanation.value else { panic!("Expected window attributes") };
        assert_eq!(fields["input-order"], Value::list(vec![Value::Utf8("p".into()), Value::Utf8("o".into())]));
    }

    #[test]
    fn explain_unnest_includes_the_ordinality_field_when_absent() {
        let memory = MemoryBudget::new(1 << 20);
        let work = work(&memory);
        let field = |id, name: &str, data_type| Field {
            id: ColumnId(id), name: name.into(), qualifier: None, qualified_only: false, unnamed: false, data_type,
        };
        let int = LogicalType::Scalar(ScalarType::I64);
        let list = field(0, "items", LogicalType::list(int.clone()));
        let input = Arc::new(Relation::empty(Schema::new(vec![list.clone()]).unwrap()));
        let element = field(1, "item", int);
        let relation = Relation::new(Schema::new(vec![list.clone(), element.clone()]).unwrap(),
            RelationNode::Unnest { input, expr: list.expression(), element, ordinality: None, outer: false }).unwrap();
        let descriptor = describe(&lower(relation), &work).unwrap();
        let Value::Struct(explanation) = descriptor.explanation.value else { panic!("Expected UNNEST metadata"); };
        assert_eq!(explanation["ordinality"], Value::Null);
    }

    #[test]
    fn explain_reads_packed_float_leaves_at_their_original_width() {
        let vector = Value::FixedSizeList(vec![Value::F32(0.1), Value::Null, Value::F64(-0.0), Value::F64(f64::NAN)].into());
        assert_eq!(output(&vector), "[0.1 nil -0.0 NaN]");
    }

    #[test]
    fn all_forty_one_physical_renderers_keep_exact_wire_spelling() {
        let cases = vec![
            (Value::Undefined, "nil"), (Value::Null, "nil"), (Value::Bool(true), "true"),
            (Value::I8(-8), "-8"), (Value::I16(-16), "-16"), (Value::I32(-32), "-32"), (Value::I64(i64::MIN), "-9223372036854775808"),
            (Value::U8(8), "8"), (Value::U16(16), "16"), (Value::U32(32), "32"), (Value::U64(u64::MAX), "18446744073709551615"),
            (Value::F16(0x8000), "32768"), (Value::F32(-0.0), "-0.0"), (Value::F64(f64::INFINITY), "Infinity"),
            (Value::Utf8("é😀\n\0".into()), r#""é😀\n\u0000""#),
            (Value::Binary(vec![0, 255]), r#"#bytes "00ff""#), (Value::FixedSizeBinary(vec![9]), r#"#bytes "09""#),
            (Value::Decimal(DecimalValue { unscaled: vec![123], precision: 3, scale: 2, bit_width: 16 }), "1.23M"),
            (Value::Date(CalendarDate::new(CivilDate::from_ymd(2000, 1, 2).unwrap(), DateUnit::Day)), r#"#time/date "2000-01-02""#),
            (Value::DateDay(0), r#"#time/date "1970-01-01""#), (Value::DateMilli(0), r#"#time/date "1970-01-01""#),
            (Value::Time { value: 0, unit: TimeUnit::Second, bit_width: 32 }, r#"#time/time "00:00""#),
            (Value::timestamp(0, TimeUnit::Second, None).unwrap(), r#"#time/date-time "1970-01-01T00:00""#),
            (Value::instant(0, TimeUnit::Second, "UTC"), r#"#time/zoned-date-time "1970-01-01T00:00Z[UTC]""#),
            (Value::Duration { value: 0, unit: TimeUnit::Second }, r#"#time/duration "PT0S""#),
            (Value::IntervalYearMonth(0), r#"#xt/interval "P""#), (Value::IntervalDayTime { days: 0, milliseconds: 0 }, r#"#xt/interval "P""#),
            (Value::IntervalMonthDayNano { months: 0, days: 0, nanoseconds: 0 }, r#"#xt/interval "P""#),
            (Value::IntervalMonthDayMicro { months: 0, days: 0, nanoseconds: 0 }, r#"#xt/interval "P""#),
            (Value::Keyword(Keyword::from_name("plain/name")), ":plain/name"),
            (Value::Uuid([0; 16]), r#"#uuid "00000000-0000-0000-0000-000000000000""#),
            (Value::Uri("https://example.test/é".into()), r#"#xt/uri "https://example.test/%C3%A9""#),
            (Value::Oid(-1), "-1"), (Value::RegClass(2), "2"), (Value::RegProc(3), "3"),
            (Value::list(vec![Value::I64(1)]), "[1]"), (Value::Set(vec![Value::Null]), "#{nil}"),
            (Value::Map { entries: vec![(Value::Keyword(Keyword::from_name("k")), Value::Bool(true))], sorted: true }, "{:k true}"),
            (Value::FixedSizeList(vec![Value::Bool(false)].into()), "[false]"),
            (Value::TimestampTzRange(Period::new(Some(0), Some(60_000_000)).unwrap()), r#"#xt/tstz-range "[#time/zoned-date-time \"1970-01-01T00:00Z[UTC]\" #time/zoned-date-time \"1970-01-01T00:01Z[UTC]\"]""#),
            (Value::Struct(StructFields::from([("z".into(), Value::Bool(false)), ("a".into(), Value::I64(1))])), "{:z false, :a 1}"),
        ];
        assert_eq!(cases.len(), 41);
        for (value, expected) in cases { assert_eq!(output(&value), expected); }
    }

    #[test]
    fn exact_and_one_byte_short_text_admission_cover_the_owned_result() {
        let memory = MemoryBudget::new(3);
        {
            let work = work(&memory);
            let text = work.copy_text("abc").unwrap();
            assert_eq!(text.as_str(), "abc");
            assert_eq!(memory.used_bytes(), 3);
            drop(text);
            assert_eq!(memory.used_bytes(), 3);
        }
        assert_eq!(memory.used_bytes(), 0);
        let memory = MemoryBudget::new(2);
        let work = work(&memory);
        assert_eq!(work.copy_text("abc").err().unwrap().code.name, "rtdb/memory-budget-exceeded");
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn sealed_piece_vocabulary_preserves_digits_json_escapes_and_borrowed_joins() {
        let memory = MemoryBudget::new(1 << 20);
        let work = work(&memory);
        let words = [work.copy_text("one").unwrap(), work.copy_text("two").unwrap()];
        let text = work.pieces(&[
            RenderPiece::Text("x"), RenderPiece::Char('😀'), RenderPiece::Bool(false),
            RenderPiece::I64(i64::MIN), RenderPiece::U64(u64::MAX), RenderPiece::HexU32(0xab, 4), RenderPiece::HexBytes(&[0, 255]),
            RenderPiece::JsonText("\"\\\n\r\t\u{8}\u{c}\u{1}é😀"), RenderPiece::Join(&words, "/"), RenderPiece::RepeatStatic("..", 3),
        ]).unwrap();
        assert_eq!(text.as_str(), concat!("x😀false-92233720368547758081844674407370955161500ab00ff", r#""\"\\\n\r\t\b\f\u0001é😀""#, "one/two......"));
    }

    #[test]
    fn failed_old_and_new_text_growth_preserves_the_original_prefix() {
        let memory = MemoryBudget::new(23);
        {
            let work = work(&memory);
            let mut sink = TextSink::new(&work);
            sink.append(&[RenderPiece::Text("12345678")]).unwrap();
            assert_eq!(sink.append(&[RenderPiece::Text("9")]).unwrap_err().code.name, "rtdb/memory-budget-exceeded");
            assert_eq!(sink.bytes.as_slice(), b"12345678");
            assert_eq!(memory.used_bytes(), 8);
            assert_eq!(memory.peak_bytes(), 8);
        }
        assert_eq!(memory.used_bytes(), 0);
        let memory = MemoryBudget::new(24);
        let work = work(&memory);
        let mut sink = TextSink::new(&work);
        sink.append(&[RenderPiece::Text("12345678")]).unwrap();
        sink.append(&[RenderPiece::Text("9")]).unwrap();
        assert_eq!(sink.finish().unwrap().as_str(), "123456789");
        assert_eq!(memory.used_bytes(), 24);
    }

    #[test]
    fn concrete_leaf_scratch_overlaps_the_admitted_destination() {
        for value in [Value::Uri("https://example.test/é".into()), Value::Decimal(DecimalValue { unscaled: vec![123], precision: 3, scale: 2, bit_width: 16 }), Value::Time { value: 0, unit: TimeUnit::Second, bit_width: 32 }] {
            let bound = match &value { Value::Uri(text) => rtdb_storage_encoding::uri::UriParts::parse(text).unwrap().ascii_allocation_bound().unwrap(), _ => value.text_allocation_bound().unwrap() };
            let memory = MemoryBudget::new(1 << 20);
            {
                let work = work(&memory);
                let mut sink = TextSink::new(&work);
                render_leaf(&value, &mut sink).unwrap();
                let text = sink.finish().unwrap();
                assert!(!text.as_str().is_empty());
                assert!(memory.peak_bytes() >= bound + memory.used_bytes());
            }
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn sealed_pieces_reuse_eager_semantic_results_without_repeating_operations() {
        let memory = MemoryBudget::new(1 << 20);
        let work = work(&memory);
        for index in 0..3 {
            let mut operations = 0;
            let value = match index { 0 => Value::Uri("https://example.test/é".into()), 1 => Value::Decimal(DecimalValue { unscaled: vec![123], precision: 3, scale: 2, bit_width: 16 }), _ => Value::Time { value: 0, unit: TimeUnit::Second, bit_width: 32 } };
            let uri = match &value { Value::Uri(text) => Some(rtdb_storage_encoding::uri::UriParts::parse(text).unwrap()), _ => None };
            let bound = match &uri { Some(uri) => uri.ascii_allocation_bound().unwrap(), None => value.text_allocation_bound().unwrap() };
            let _reservation = memory.reserve(bound).unwrap();
            operations += 1;
            let text = match &value {
                Value::Uri(_) => uri.as_ref().unwrap().to_ascii_string(),
                Value::Decimal(value) => rtdb_storage_encoding::decimal_text::decimal_text(value),
                value => temporal_literal_text(value).unwrap(),
            };
            let pieces = [RenderPiece::JsonText(&text)];
            let first = work.pieces(&pieces).unwrap();
            let second = work.pieces(&pieces).unwrap();
            assert_eq!(first.as_str(), second.as_str());
            assert_eq!(operations, 1);
        }
    }

    #[test]
    fn physical_leaf_semantic_errors_follow_actual_left_to_right_demand() {
        for (values, expected) in [
            (vec![Value::Time { value: -1, unit: TimeUnit::Nanosecond, bit_width: 64 }, Value::Uri("%".into())], "rtdb.format/temporal-text"),
            (vec![Value::Uri("%".into()), Value::Time { value: -1, unit: TimeUnit::Nanosecond, bit_width: 64 }], "rtdb.value/invalid-uri"),
        ] {
            let memory = MemoryBudget::new(1 << 20);
            {
                let work = work(&memory);
                let source = Value::list(values);
                assert_eq!(literal(&source, &work).err().unwrap().code.name, expected);
            }
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn consuming_output_factories_reject_a_foreign_work_region() {
        let first_memory = MemoryBudget::new(1 << 20);
        let second_memory = MemoryBudget::new(1 << 20);
        let first = work(&first_memory);
        let second = work(&second_memory);
        let text = first.copy_text("source").unwrap();
        assert_eq!(second.text(text).err().unwrap().code.name, "rtdb.query/explain-region");
        assert_eq!(strings(&second, ScratchVec::new(&first)).err().unwrap().code.name, "rtdb.query/explain-region");
        assert_eq!(joined(&second, "[", &ScratchVec::new(&first), " ", "]").err().unwrap().code.name, "rtdb.query/explain-region");
        assert_eq!(first_memory.used_bytes(), 6);
        assert_eq!(second_memory.used_bytes(), 0);
    }

    #[test]
    fn public_plan_owns_final_rows_after_work_exit_until_the_last_clone_drops() {
        let element = Field { id: ColumnId(0), name: "value".into(), data_type: LogicalType::Scalar(ScalarType::I64), qualifier: None, qualified_only: false, unnamed: false };
        let column_table = Relation::new(Schema::new(vec![element.clone()]).unwrap(), RelationNode::ColumnTable { expr: Expr::Literal(Value::Uri("%".into())), element }).unwrap();
        for source in [Relation::unit(), column_table] {
            let memory = MemoryBudget::new(1 << 20);
            let plan = ExplainPlan::new(&lower(source), &memory).unwrap();
            assert_eq!(plan.rows[0], [Value::Utf8("->".into()), Value::Keyword(Keyword::from_name("table")), Value::Null]);
            assert_eq!(plan.schema.len(), 3);
            let retained = memory.used_bytes();
            assert!(retained >= plan.retained_bytes);
            assert!(plan.copy_bound().unwrap() >= plan.retained_bytes);
            let clone = Arc::clone(&plan);
            drop(plan);
            assert_eq!(memory.used_bytes(), retained);
            assert_eq!(clone.rows[0][0], Value::Utf8("->".into()));
            drop(clone);
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn catalog_independent_explain_recharge_retains_the_same_report_rows() {
        let preparation = MemoryBudget::new(1 << 20);
        let execution = MemoryBudget::new(1 << 20);
        let plan = ExplainPlan::new(&lower(Relation::unit()), &preparation).unwrap();
        let recharged = plan.recharged(&execution).unwrap();
        assert!(std::ptr::eq(plan.rows().as_ptr(), recharged.rows().as_ptr()));
        assert_eq!(preparation.used_bytes(), execution.used_bytes());
        drop(plan);
        assert_eq!(preparation.used_bytes(), 0);
        assert_eq!(recharged.rows()[0][0], Value::Utf8("->".into()));
        drop(recharged);
        assert_eq!(execution.used_bytes(), 0);
    }

    #[test]
    fn failed_publication_keeps_the_unique_building_lease_through_row_cleanup() {
        let memory = MemoryBudget::new(1 << 20);
        {
            let work = work(&memory);
            let mut rows = WorkRows::new(&work);
            rows.push([work.text(work.copy_text("->").unwrap()).unwrap(), work.keyword(work.copy_text("table").unwrap()).unwrap(), work.null()]).unwrap();
            let before = memory.used_bytes();
            let schema = Schema::new((0..3).map(|index| Field { id: ColumnId(index), name: "field".into(), data_type: LogicalType::Nothing, qualifier: None, qualified_only: false, unnamed: false }).collect()).unwrap();
            assert_eq!(rows.publish(schema, usize::MAX).err().unwrap().code.name, "rtdb.query/explain-size");
            assert!(matches!(*work.state.borrow(), WorkState::Building { .. }));
            assert_eq!(memory.used_bytes(), before);
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn overwritten_output_fields_keep_cumulative_admission_until_finalization() {
        let memory = MemoryBudget::new(1 << 20);
        let work = work(&memory);
        let mut fields = WorkMap::new(&work);
        fields.insert("field", work.text(work.copy_text("discarded").unwrap()).unwrap()).unwrap();
        fields.insert("field", work.text(work.copy_text("ok").unwrap()).unwrap()).unwrap();
        let output = fields.finish().unwrap();
        assert_eq!(output.value, Value::Struct(StructFields::from([("field".into(), Value::Utf8("ok".into()))])));
        let state = work.state.borrow();
        let WorkState::Building { cumulative_buffers, .. } = &*state else { panic!() };
        assert!(output.final_buffers < *cumulative_buffers);
    }

    #[test]
    fn physical_map_keys_keep_container_shapes_order_and_duplicates() {
        let value = Value::Map { entries: vec![
            (Value::list(vec![Value::Keyword(Keyword::from_name("x"))]), Value::Struct(StructFields::from([("nested".into(), Value::Set(vec![Value::I64(1), Value::I64(2)]))]))),
            (Value::list(vec![Value::Keyword(Keyword::from_name("x"))]), Value::I64(3)),
        ], sorted: true };
        assert_eq!(output(&value), "{[:x] {:nested #{1 2}}, [:x] 3}");
    }

    #[test]
    fn twenty_thousand_physical_levels_render_without_recursive_children() {
        const DEPTH: usize = 20_000;
        let memory = MemoryBudget::new(128 << 20);
        struct NestedLists(Option<Value>);
        impl Drop for NestedLists {
            fn drop(&mut self) {
                let mut value = self.0.take();
                while let Some(Value::List(children)) = value { value = children.into_values().pop(); }
            }
        }
        let mut value = Value::I64(7);
        for _ in 0..DEPTH { value = Value::list(vec![value]); }
        let source = NestedLists(Some(value));
        {
            let work = work(&memory);
            let text = literal(source.0.as_ref().unwrap(), &work).unwrap();
            assert_eq!(text.as_str().bytes().filter(|byte| *byte == b'[').count(), DEPTH);
            assert_eq!(text.as_str().bytes().filter(|byte| *byte == b']').count(), DEPTH);
            assert_eq!(text.as_str().len(), DEPTH * 2 + 1);
            assert_eq!(text.as_str().as_bytes()[DEPTH], b'7');
        }
        assert_eq!(memory.used_bytes(), 0);
    }
}

fn write_escape(class: JsonEscape, byte: u8, sink: &mut impl PieceSink) -> Result<()> {
    match json_escape_bytes(class) {
        Some(escaped) => sink.append(&escaped),
        None => {
            sink.append(b"\\u00")?;
            hex(sink, u32::from(byte), 2)
        }
    }
}

fn write_numeric_piece(piece: &RenderPiece<'_, '_>, sink: &mut impl PieceSink) -> Result<()> {
    match piece {
        RenderPiece::I64(value) => write_signed_piece(*value, sink),
        RenderPiece::U64(value) => unsigned(sink, *value),
        RenderPiece::HexU32(value, width) => hex(sink, *value, *width),
        RenderPiece::HexBytes(bytes) => bytes.iter().try_for_each(|byte| hex(sink, u32::from(*byte), 2)),
        _ => write_compound_piece(piece, sink),
    }
}

fn write_signed_piece(value: i64, sink: &mut impl PieceSink) -> Result<()> {
    let (negative, magnitude) = explain_step::signed_parts(value);
    if negative { sink.append(b"-")?; }
    unsigned(sink, magnitude)
}

fn join_term<'work>(
    condition: &Expr, left: &Schema, right: &Schema, columns: &Columns<'work>, work: &'work ExplainWork,
) -> Result<WorkText<'work>> {
    let Expr::Binary { left: first, right: second, .. } = condition else { return form(condition, columns, work); };
    let Some(side) = crate::key_side_of(condition, left, right) else { return form(condition, columns, work); };
    let (left, right) = explain_step::explain_key_order(matches!(side, crate::KeySide::Right), first, second);
    let left = form(left, columns, work)?;
    let right = form(right, columns, work)?;
    work.pieces(&[
        RenderPiece::Text("{"), RenderPiece::Text(left.as_str()), RenderPiece::Text(" "),
        RenderPiece::Text(right.as_str()), RenderPiece::Text("}"),
    ])
}

fn describe_children<'work>(
    physical: &PhysicalNode, access: &PhysicalNode, reversed: bool, work: &'work ExplainWork,
) -> Result<ScratchVec<'work, Descriptor<'work>>> {
    let paths = access.children();
    let mismatch = || invalid(crate::errors::INVALID_RELATION, "Claim selection changed the number of inputs");
    if physical.children().len() != paths.len() { return Err(mismatch()); }
    let mut children = ScratchVec::new(work);
    for (index, path) in paths.iter().enumerate() {
        let slot = explain_step::access_index_step(index, paths.len(), reversed);
        children.push(describe_access(physical.children().get(slot).ok_or_else(mismatch)?, path, work)?)?;
    }
    Ok(children)
}

fn output_name<'work>(operator: Op<'_>, field: &Field, input_columns: &Columns<'work>, work: &'work ExplainWork) -> Result<WorkText<'work>> {
    match operator {
        Op::Rename { prefix, .. } => work.pieces(&[RenderPiece::Text(prefix), RenderPiece::Text("/"), RenderPiece::Text(&field.name)]),
        Op::Scan { .. } | Op::Values { .. } | Op::Project { .. } | Op::Aggregate { .. } | Op::Reference { .. } => work.copy_text(&field.name),
        _ => match input_columns.values.get(&field.id) {
            Some(name) => work.copy_text(name.as_str()),
            None => field_symbol(field, work),
        },
    }
}

fn publish_target(step: PublishStep) -> Result<usize> {
    match step {
        PublishStep::Publish { settle_target } => Ok(settle_target),
        PublishStep::RegionClosed => Err(region_error()),
        PublishStep::InvalidShape => Err(size_error()),
        PublishStep::ExceedsBound => Err(invalid(crate::errors::EXPLAIN_SIZE, "Plan description exceeds its allocation bound")),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn explanation_tokens_preserve_sign_escaping_and_key_order() {
    assert_eq!(explain_step::signed_parts(i64::MIN), (true, 1u64 << 63));
    assert_eq!(json_escape_bytes(JsonEscape::Newline), Some(*b"\\n"));
    assert_eq!(explain_step::explain_key_order(true, 1, 2), (2, 1));
    assert_eq!(binary_op_name(BinaryOp::ShiftRight), "bit-shift-right");
    assert_eq!(unary_op_name(UnaryOp::IsUnknown), "nil?");
}
