//! Event model: coordinates, stored/page/borrowed events, and written-basis access.

use std::sync::Arc;

use rtdb_storage_encoding::field;
use arrow_array::{Array, BinaryArray, StructArray};
use arrow_schema::{DataType, Field};
use rtdb_budget::memory::MemoryBudget;
use rtdb_storage_encoding::{
    coord::Cut as Basis,
    id::Iid,
    schema::{Schema, SchemaId},
    time::{EventHeader, EventOp, EventOrigin, EventPosition},
};
use {rtdb_value::{
    error::{Anomaly, Result},
    time::Interval,
    timestamp::Timestamp,
}, rtdb_storage_encoding::{
    id::TableRef,
    logical::LogicalType,
    ordered::StructFields,
    value::Value,
}};

pub use crate::event_columns::{
    DELETE_UNITS_FIELD, ENTITY_KEY_FIELD, EVENT_ORIGIN_FIELD, EVENT_POSITION_FIELD, RETRY_HORIZON_FIELD,
};
pub(crate) use crate::event_columns::COMMIT_POSITION_FIELD;

/// The columns that an erase empties in the rows that it leaves. A page keeps room for the nulls that they gain.
pub const EVIDENCE_FIELDS: [&str; 1] = rtdb_ipc::canonical::PATCHED_COLUMNS;

pub fn entity_key_field() -> Field {
    Field::new(ENTITY_KEY_FIELD, DataType::Binary, false)
}

pub fn commit_position_field() -> Field {
    Field::new(COMMIT_POSITION_FIELD, DataType::UInt32, false)
}

pub fn event_origin_field() -> Field {
    Field::new(EVENT_ORIGIN_FIELD, DataType::FixedSizeBinary(EventOrigin::WIDTH), true)
}

pub fn event_position_field() -> Field {
    Field::new(EVENT_POSITION_FIELD, DataType::FixedSizeBinary(EventPosition::WIDTH), false)
}


pub fn delete_units_field() -> Field {
    Field::new(DELETE_UNITS_FIELD, DataType::Binary, true)
}

pub fn retry_horizon_field() -> Field {
    Field::new(RETRY_HORIZON_FIELD, DataType::Int64, true)
}

/// How an event segment stores assigned positions across all its pages.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EventPositionLayout {
    Unpositioned,
    Positioned,
    Mixed,
}

impl EventPositionLayout {
    pub fn from_schema(schema: &arrow_schema::Schema) -> Self {
        match schema.field_with_name(EVENT_POSITION_FIELD) {
            Ok(field) if field.is_nullable() => Self::Mixed,
            Ok(_) => Self::Positioned,
            Err(_) => Self::Unpositioned,
        }
    }

    pub fn field(self) -> Option<Field> {
        match self {
            Self::Unpositioned => None,
            Self::Positioned => Some(event_position_field()),
            Self::Mixed => Some(event_position_field().with_nullable(true)),
        }
    }
}

/// Reads the written-basis cut carried by a put event's protected written-basis column, if present.
pub fn written_basis(event: &StoredEvent) -> Option<Basis> {
    let StoredOperation::Put(cells) = &event.operation else { return None; };
    let bytes = match cells.get(rtdb_schema_vocab::SystemColumn::WrittenBasis.name())? {
        Value::Binary(bytes) | Value::FixedSizeBinary(bytes) => bytes.as_slice(),
        _ => return None,
    };
    Basis::from_bytes(bytes).ok()
}

/// The order of typed change events and their erase repairs within one commit.
pub enum ChangeEventOrder {
    /// A new definition or a drop of the table.
    Schema,
    Ledger,
    Writer(u64),
    RangeErase,
    RangeImage,
    ExactImage,
}

pub fn is_writer_change_key(key: &[u8; 32]) -> bool { event_step::is_writer_phase(key[0]) }

pub fn is_exact_image_change_key(key: &[u8; 32]) -> bool { event_step::is_exact_image_phase(key[0]) }

/// The receipt identity shared by an event's stored images and its durable address.
pub fn writer_change_key(table: &TableRef, header: EventHeader) -> [u8; 32] {
    change_event_key(table, ChangeEventOrder::Writer(header.ordinal()), &[&header.iid.0])
}

/// The receipt of the one schema event that a commit has for `table`. It goes before each row event of the commit.
pub fn schema_change_key(table: &TableRef) -> [u8; 32] { change_event_key(table, ChangeEventOrder::Schema, &[b"schema"]) }

fn change_event_order_prefix(order: ChangeEventOrder) -> (u8, u64, usize) {
    match order {
        ChangeEventOrder::Schema => (0, 0, 17),
        ChangeEventOrder::Ledger => (0, 0, 9),
        ChangeEventOrder::Writer(ordinal) => (event_step::WRITER_CHANGE_PHASE, ordinal, 9),
        ChangeEventOrder::RangeErase => (2, 0, 9),
        ChangeEventOrder::RangeImage => (3, 0, 9),
        ChangeEventOrder::ExactImage => (event_step::EXACT_IMAGE_CHANGE_PHASE, 0, 9),
    }
}

/// The opaque change identity under a writer receipt. Its byte order is the event order.
pub fn change_event_key(table: &TableRef, order: ChangeEventOrder, fields: &[&[u8]]) -> [u8; 32] {
    use sha2::{Digest, Sha256};

    // The phases of the row events are signed, so a schema event goes before phase zero by eight more zero bytes.
    // A ledger receipt goes first only if its digest starts with as many.
    let (phase, ordinal, digest) = change_event_order_prefix(order);
    let mut hash = Sha256::new();
    hash.update(b"rtdb.data.v1/change-event/v1\0");
    for field in [table.schema.as_bytes(), table.table.as_bytes()].into_iter().chain(fields.iter().copied()) {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field);
    }
    let mut key = [0; 32];
    key[0] = phase;
    key[1..9].copy_from_slice(&ordinal.to_be_bytes());
    // The key keeps as much of the digest as fits.
    let copy_len = event_step::digest_copy_len(digest);
    for (to, from) in key.iter_mut().skip(digest).take(copy_len).zip(hash.finalize()) { *to = from; }
    key
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod event_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operation;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored_op;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unit_set;
pub use operation::Operation;

/// A decoded event has document fields and erasure dependencies on deletes.
pub type StoredOperation = Operation<StructFields<Value>, DeleteUnits>;

impl StoredOperation {
    /// A delete that depends on nothing, which is also what a masked delete reads as.
    pub const DELETE: Self = Self::Delete(DeleteUnits::NONE);
}

/// The erasure units a delete depends on, in their stored encoding: each unit after its big-endian length, ascending.
/// They are evidence of the delete. Masking drops them and keeps the delete.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct DeleteUnits(Option<Arc<[u8]>>);

impl DeleteUnits {
    pub const NONE: Self = Self(None);

    /// Refuses an empty unit, as [`Self::from_encoded`] does.
    pub fn of<'u>(units: impl IntoIterator<Item = &'u [u8]>) -> Result<Self> {
        let units: Vec<&[u8]> = units.into_iter().collect::<std::collections::BTreeSet<_>>().into_iter().collect();
        if units.is_empty() { return Ok(Self::NONE); }
        let bytes = unit_set::encode(&units).ok_or_else(|| invalid("A delete names an empty or oversized unit"))?;
        Ok(Self(Some(Arc::from(bytes))))
    }

    pub fn from_encoded(bytes: &[u8]) -> Result<Self> {
        if !unit_set::admits(bytes) { return Err(invalid("Delete units are not a nonempty ascending set")); }
        Ok(Self(Some(Arc::from(bytes))))
    }

    pub fn encoded(&self) -> Option<&[u8]> { self.0.as_deref() }

    pub fn is_empty(&self) -> bool { self.0.is_none() }

    pub fn iter(&self) -> impl Iterator<Item = &[u8]> { encoded_units(self.0.as_deref().unwrap_or_default()) }
}

impl std::fmt::Debug for DeleteUnits {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("DeleteUnits").field("units", &self.iter().count()).finish()
    }
}

/// The units of a validated [`DeleteUnits`] encoding.
pub fn encoded_units(mut bytes: &[u8]) -> impl Iterator<Item = &[u8]> {
    std::iter::from_fn(move || field::prefixed(&mut bytes))
}

/// What a decision's signed commitment binds besides its outcome (`rtdb_submit::submit::decision::Binding`): a random salt,
/// then the digest of the request. The frame header keeps the commitment after the record is erased, so these bytes live
/// only where erasure reaches: the record and its receipt row.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct DecisionBinding(pub [u8; 64]);

impl Schema for DecisionBinding {
    const NAME: &'static str = "rtdb.format.DecisionBinding";
    // SHA-256 of `rtdb.format.DecisionBinding/v1\0salt32,request32`.
    const ID: SchemaId = SchemaId(*b"\xd4\x9c\x18\x88\x22\x44\xef\xd4\x87\xc9\x4e\x8d\xab\xf1\x5d\x95\xcb\x0c\xcf\x46\x0d\x91\xe5\xe7\xe9\x5d\x1f\x7d\x5d\x50\x3c\xa2");

    fn encode(&self) -> Result<Vec<u8>> { Ok(self.0.to_vec()) }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        if !event_step::decision_binding_len_valid(bytes.len()) {
            return Err(invalid("A decision binding is 64 bytes"));
        }
        bytes.try_into().map(Self).map_err(|_| invalid("A decision binding is 64 bytes"))
    }
}

impl std::fmt::Debug for DecisionBinding {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { out.write_str("DecisionBinding") }
}

#[derive(Clone, Debug, PartialEq)]
pub struct StoredEvent {
    pub position: Option<EventPosition>,
    pub origin: Option<EventOrigin>,
    /// Canonical complete identity for governed data. IID stays a physical route.
    pub entity_key: Option<Arc<[u8]>>,
    pub iid: Iid,
    pub system_from: Timestamp,
    /// Zero for writes outside an ordered Proposal landing.
    pub commit_position: u32,
    pub valid_time: Interval,
    pub operation: StoredOperation,
    pub recency: Option<Timestamp>,
}

impl StoredEvent {
    pub fn header(&self) -> EventHeader {
        EventHeader { position: self.position, commit_position: self.commit_position, iid: self.iid, system_from: self.system_from, valid_time: self.valid_time, op: stored_op::told(&self.operation) }
    }

    /// Commits the original fact and its coordinates independently of Arrow
    /// field order and compaction's physical recency annotation.
    #[cfg(test)]
    pub(crate) fn history_fingerprint(mut self) -> Result<[u8; 32]> {
        let header = self.header();
        let units = self.delete_units().map(<[u8]>::to_vec);
        let document = match &mut self.operation {
            StoredOperation::Put(document) => {
                order_document(document);
                Some(document)
            }
            StoredOperation::Delete(_) | StoredOperation::Erase | StoredOperation::Redacted => None,
        };
        history_fingerprint(header, self.origin, self.entity_key.as_deref(), document,
            units.as_deref())
    }

    pub fn retained_history_fingerprint(&self) -> Result<[u8; 32]> {
        let document = match &self.operation {
            StoredOperation::Put(document) => Some(FingerprintDocument(document)),
            StoredOperation::Delete(_) | StoredOperation::Erase | StoredOperation::Redacted => None,
        };
        history_fingerprint(self.header(), self.origin, self.entity_key.as_deref(), document, self.delete_units())
    }
}

/// A document without its null fields. A page holds one set of columns for all its rows, so a field that a row never had
/// reads back as null once a merge puts the row beside one that has it.
struct FingerprintDocument<'a>(&'a StructFields<Value>);

impl serde::Serialize for FingerprintDocument<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;

        let mut map = serializer.serialize_map(None)?;
        for (name, value) in self.0.sorted() {
            match value {
                Value::Undefined | Value::Null => (),
                Value::Struct(_) | Value::List(_) | Value::FixedSizeList(_) | Value::Set(_) | Value::Map { .. } => {
                    let mut value = value.clone();
                    order_document_fields(&mut value);
                    map.serialize_entry(name, &value)?;
                }
                _ => map.serialize_entry(name, value)?,
            }
        }
        map.end()
    }
}

pub(crate) fn history_fingerprint(
    header: EventHeader, origin: Option<EventOrigin>, entity_key: Option<&[u8]>, document: Option<impl serde::Serialize>,
    units: Option<&[u8]>,
) -> Result<[u8; 32]> {
    use sha2::{Digest, Sha256};

    struct HashWriter(Sha256);
    impl std::io::Write for HashWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.update(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
    }

    let mut writer = HashWriter(Sha256::new());
    let origin = origin.map(|origin| origin.0);
    if let Some(units) = units {
        writer.0.update(b"rtdb/positioned-fact-event/v4\0");
        serde_json::to_writer(&mut writer, &(header, origin, entity_key, document, units)).map_err(invalid)?;
    } else {
        writer.0.update(b"rtdb/positioned-fact-event/v1\0");
        serde_json::to_writer(&mut writer, &(header, origin, entity_key, document)).map_err(invalid)?;
    }
    Ok(writer.0.finalize().into())
}

fn order_document(document: &mut StructFields<Value>) {
    document.retain(|_, value| !matches!(value, Value::Undefined | Value::Null));
    document.sort_keys();
    document.values_mut().for_each(order_document_fields);
}

fn order_document_fields(value: &mut Value) {
    match value {
        Value::Struct(document) => order_document(document),
        Value::List(items) | Value::FixedSizeList(items) => {
            if let Some(items) = items.values_mut() { items.iter_mut().for_each(order_document_fields); }
        }
        Value::Set(items) => items.iter_mut().for_each(order_document_fields),
        Value::Map { entries, .. } => {
            for (key, value) in entries {
                order_document_fields(key);
                order_document_fields(value);
            }
        }
        _ => {}
    }
}

/// An event an event batch encodes: its header and recency, and the cells of its put document.
pub trait EncodedEvent {
    fn header(&self) -> EventHeader;
    fn recency(&self) -> Option<Timestamp>;
    fn entity_key(&self) -> Option<&[u8]> { None }
    fn origin(&self) -> Option<EventOrigin> { None }
    /// The encoded units a delete depends on, where it carries any.
    fn delete_units(&self) -> Option<&[u8]> { None }
    /// The bounded retry horizon carried by a receipt row, preserved across redaction.
    fn retry_horizon(&self) -> Option<Timestamp> { None }
    /// Whether every column the event's put document holds is among `fields`.
    fn put_within(&self, fields: &StructFields<LogicalType>) -> bool;
    /// The put document's `name` cell under the column type `ty`, as `struct_field_cell` takes it of the decoded document.
    fn put_cell(&self, name: &str, ty: &LogicalType) -> Result<std::borrow::Cow<'_, Value>>;
    #[inline]
    fn put_cell_at(&self, _index: usize, name: &str, ty: &LogicalType) -> Result<std::borrow::Cow<'_, Value>> {
        self.put_cell(name, ty)
    }
    /// Where the put document's `name` column is stored, for an event read in place from an encoded page.
    fn put_column(&self, _name: &str) -> Option<PutColumn<'_>> { None }
}

/// A put document's column as its page stores it.
pub enum PutColumn<'a> {
    /// The column's field and array in the page's put leg, and the document's row in it.
    Stored(&'a Field, &'a dyn Array, usize),
    /// The page's put leg has no such column.
    Absent,
}

impl EncodedEvent for StoredEvent {
    fn header(&self) -> EventHeader { StoredEvent::header(self) }
    fn recency(&self) -> Option<Timestamp> { self.recency }
    fn entity_key(&self) -> Option<&[u8]> { self.entity_key.as_deref() }
    fn origin(&self) -> Option<EventOrigin> { self.origin }
    fn delete_units(&self) -> Option<&[u8]> {
        match &self.operation { StoredOperation::Delete(units) => units.encoded(), _ => None }
    }
    fn put_within(&self, fields: &StructFields<LogicalType>) -> bool {
        match &self.operation {
            StoredOperation::Put(document) => {
                if document.len() == fields.len()
                    && document.keys().zip(fields.keys()).all(|(a, b)| a == b)
                {
                    return true;
                }
                document.keys().all(|name| fields.contains_key(name))
            }
            _ => true,
        }
    }
    fn put_cell(&self, name: &str, ty: &LogicalType) -> Result<std::borrow::Cow<'_, Value>> {
        match &self.operation {
            StoredOperation::Put(document) => Ok(std::borrow::Cow::Borrowed(rtdb_columnar::struct_field_cell(document, name, ty))),
            _ => Err(invalid("Only a put event has document cells")),
        }
    }
    #[inline]
    fn put_cell_at(&self, index: usize, name: &str, ty: &LogicalType) -> Result<std::borrow::Cow<'_, Value>> {
        match &self.operation {
            StoredOperation::Put(document) => Ok(std::borrow::Cow::Borrowed(rtdb_columnar::struct_field_cell_at(document, index, name, ty))),
            _ => Err(invalid("Only a put event has document cells")),
        }
    }
}

/// An event read in place from its page: its header and recency, and the offset of its document in the page's put leg,
/// whose cells it reads only as an event batch encodes them.
#[derive(Clone, Debug)]
pub struct PageEvent {
    pub(crate) page: Arc<EventPage>,
    pub(crate) offset: usize,
    pub(crate) row: usize,
    pub iid: Iid,
    pub system_from: Timestamp,
    pub position: Option<EventPosition>,
    pub commit_position: u32,
    pub valid_time: Interval,
    pub op: EventOp,
    pub recency: Option<Timestamp>,
    pub(crate) origin: Option<EventOrigin>,
    /// The bounded retry horizon carried by a receipt row, preserved across redaction.
    pub retry_horizon: Option<Timestamp>,
    /// Whether the event still shows its protected evidence: a delete's units and its entity key.
    pub(crate) retains_admission: bool,
    /// Whether the event shows its `_id` alone of its document ([`Self::keep_key`]).
    pub(crate) keyed_only: bool,
    /// `document_bytes`, once asked for, since compaction charges an event's document at each stage it passes.
    pub(crate) bytes: std::sync::OnceLock<usize>,
}

pub(crate) struct EventPage {
    pub(crate) put: Option<(StructArray, Arc<[LogicalType]>)>,
    pub(crate) keys: Option<BinaryArray>,
    pub(crate) units: Option<BinaryArray>,
}

impl std::fmt::Debug for EventPage {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("EventPage").finish_non_exhaustive()
    }
}

#[derive(Clone, Copy)]
pub(crate) struct PutRef<'a> {
    pub(crate) array: &'a StructArray,
    pub(crate) types: PutFieldTypes<'a>,
    pub(crate) offset: usize,
}

#[derive(Clone, Copy)]
pub(crate) enum PutFieldTypes<'a> {
    Ordered(&'a [LogicalType]),
    Named(&'a StructFields<LogicalType>),
}

impl<'a> PutRef<'a> {
    pub(crate) fn field_type(self, index: usize) -> Result<&'a LogicalType> {
        let ty = match self.types {
            PutFieldTypes::Ordered(types) => types.get(index),
            PutFieldTypes::Named(types) => self.array.fields().get(index).and_then(|field| types.get(field.name())),
        };
        ty.ok_or_else(|| invalid("Put column has no logical type"))
    }

    fn column(self, name: &str) -> PutColumn<'a> {
        match self.stored(name) {
            Some((_, field, array)) => PutColumn::Stored(field, array.as_ref(), self.offset),
            None => PutColumn::Absent,
        }
    }
    pub(crate) fn value(self, name: &str, ty: &LogicalType) -> Result<Value> {
        match self.stored(name) {
            Some((index, field, array)) => match self.field_type(index)? {
                LogicalType::Nothing => Ok(Value::Undefined),
                stored => rtdb_columnar::read_value_as(stored, field, array.as_ref(), self.offset),
            },
            None => Ok(absent(ty)),
        }
    }
    pub(crate) fn position(self, name: &str) -> Option<usize> { self.stored(name).map(|(position, ..)| position) }
    /// The column of a name with its place among the columns.
    fn stored(self, name: &str) -> Option<(usize, &'a arrow_schema::FieldRef, &'a arrow_array::ArrayRef)> {
        self.array.fields().iter().zip(self.array.columns()).enumerate()
            .find(|(_, (field, _))| field.name() == name).map(|(position, (field, array))| (position, field, array))
    }
    pub(crate) fn column_at(self, position: usize) -> Result<(&'a arrow_schema::FieldRef, &'a arrow_array::ArrayRef)> {
        self.array.fields().get(position).zip(self.array.columns().get(position))
            .ok_or_else(|| invalid("Put document has no such column"))
    }
    fn within(self, fields: &StructFields<LogicalType>) -> bool {
        self.array.fields().iter().all(|column| fields.contains_key(column.name()))
    }
}

/// What a document tells of a column that it does not have.
fn absent(ty: &LogicalType) -> Value {
    match event_step::absent_cell(matches!(ty, LogicalType::Nothing)) {
        event_step::AbsentCell::Undefined => Value::Undefined,
        event_step::AbsentCell::Null => Value::Null,
    }
}

/// A borrowed event with its document addressed within an Arrow batch.
pub struct EventRef<'a> {
    pub(crate) header: EventHeader,
    pub(crate) recency: Option<Timestamp>,
    pub(crate) put: Option<PutRef<'a>>,
    pub(crate) entity_key: Option<&'a [u8]>,
    pub(crate) origin: Option<EventOrigin>,
    pub(crate) units: Option<&'a [u8]>,
    pub(crate) retry_horizon: Option<Timestamp>,
}

pub use rtdb_columnar::TextCell as PutText;

impl<'a> EventRef<'a> {
    /// Returns the event's header (`op`, `iid`, `system_from`, `valid_time`).
    pub fn header(&self) -> EventHeader {
        self.header
    }

    /// Whether `PageEvent::keep_key` would apply to this put row and whether it would drop any cell beside `_id`.
    /// Returns `None` when the row is not a put with a stored `_id` column, `Some(false)` when all other columns
    /// are already null/absent, and `Some(true)` when at least one non-`_id` column is still valid.
    pub fn keep_key_would_change(&self) -> Option<bool> {
        let put = self.put?;
        put.stored("_id")?;
        let more = put.array.fields().iter().enumerate().any(|(index, field)| {
            field.name() != "_id" && put.array.column(index).is_valid(put.offset)
        });
        Some(more)
    }

    /// Borrows a named column cell (`field`, `array`, `row_offset`) from a put document, if present.
    pub fn put_column(&self, name: &str) -> Option<(&'a arrow_schema::FieldRef, &'a dyn Array, usize)> {
        let (field, array, row) = self.shared_put_column(name)?;
        Some((field, array.as_ref(), row))
    }

    /// Retain the source array and offset when assembling a projection across events.
    pub fn shared_put_column(&self, name: &str) -> Option<(&'a arrow_schema::FieldRef, &'a arrow_array::ArrayRef, usize)> {
        let put = self.put?;
        let (_, field, array) = put.stored(name)?;
        Some((field, array, put.offset))
    }

    pub fn validate_document(&self, memory: &Arc<MemoryBudget>) -> Result<()> {
        let Some(put) = self.put else { return Ok(()); };
        for (index, field) in put.array.fields().iter().enumerate() {
            let logical = put.field_type(index)?;
            if *logical != LogicalType::Nothing {
                rtdb_columnar::validate_readable_cell(field, put.array.column(index).as_ref(), logical, put.offset, memory)?;
            }
        }
        Ok(())
    }

    /// Borrows ordinary UTF-8 cells from a validated put document.
    #[cfg(test)]
    pub fn put_text(&self, name: &str) -> Result<PutText<'a>> {

        let Some(put) = self.put else { return Ok(PutText::Missing); };
        let Some((position, field, array)) = put.stored(name) else { return Ok(PutText::Missing); };
        let logical = put.field_type(position)?;
        rtdb_columnar::text_cell(logical, field, array.as_ref(), put.offset)
    }

    pub fn document_allocation_bound(&self) -> Result<usize> {
        let Some(put) = self.put else { return Ok(0); };
        put.array.fields().iter().enumerate().try_fold(4096usize, |bytes, (index, field)| {
            let cell = rtdb_columnar::estimate_read_cell_bytes(field, put.array.column(index).as_ref(), put.offset)?;
            event_step::document_allocation_step(bytes, cell, field.name().len()).ok_or_else(event_size)
        })
    }

    pub fn physical_entity_key(&self) -> Option<&'a [u8]> { self.entity_key }

    #[cfg(test)]
    pub fn history_fingerprint_without_document(&self) -> Option<Result<[u8; 32]>> {
        self.put.is_none().then(|| history_fingerprint(self.header, self.origin, self.entity_key,
            None::<&StructFields<Value>>, self.units))
    }

    pub fn put_identity(&self) -> Result<Option<rtdb_columnar::EntityIdRef<'a>>> {
        let stored = match self.put.map(|put| put.column("_id")) {
            Some(PutColumn::Stored(field, array, row)) => Some((field, array, row)),
            _ => None,
        };
        match (event_step::put_identity_mode(stored.is_some(), self.entity_key().is_some()), stored) {
            (event_step::PutIdentityMode::OwnedEntityKey, Some((field, array, row))) =>
                rtdb_columnar::read_owned_entity_id(field, array, row).map(Some),
            (event_step::PutIdentityMode::PlainEntityId, Some((field, array, row))) =>
                rtdb_columnar::read_entity_id(field, array, row).map(Some),
            _ => Ok(None),
        }
    }
}

impl EncodedEvent for EventRef<'_> {
    fn header(&self) -> EventHeader { self.header }
    fn recency(&self) -> Option<Timestamp> { self.recency }
    fn entity_key(&self) -> Option<&[u8]> { self.entity_key }
    fn origin(&self) -> Option<EventOrigin> { self.origin }
    fn delete_units(&self) -> Option<&[u8]> { self.units }
    fn retry_horizon(&self) -> Option<Timestamp> { self.retry_horizon }
    fn put_within(&self, fields: &StructFields<LogicalType>) -> bool { self.put.is_none_or(|put| put.within(fields)) }
    fn put_cell(&self, name: &str, ty: &LogicalType) -> Result<std::borrow::Cow<'_, Value>> {
        let put = self.put.ok_or_else(|| invalid("Only a put event has document cells"))?;
        put.value(name, ty).map(std::borrow::Cow::Owned)
    }
    fn put_column(&self, name: &str) -> Option<PutColumn<'_>> { self.put.map(|put| put.column(name)) }
}

impl PageEvent {
    pub fn page_ordinal(&self) -> usize { self.row }

    /// Identifies a legacy event by its original address in the authenticated input.
    pub fn identify_legacy(&mut self, data_digest: [u8; 32], page: usize) {
        if self.position.is_none() && self.origin.is_none() {
            use sha2::{Digest, Sha256};

            self.origin = Some(EventOrigin(Sha256::new()
                .chain_update(b"rtdb/legacy-redaction-origin/v1")
                .chain_update(data_digest)
                .chain_update((page as u64).to_be_bytes())
                .chain_update((self.row as u64).to_be_bytes())
                .finalize().into()));
        }
    }

    /// Marks a closed assertion while retaining its event identity.
    pub fn redact(&mut self, data_digest: [u8; 32], page: usize) {
        self.identify_legacy(data_digest, page);
        self.op = EventOp::Redacted;
        self.retains_admission = false;
    }

    pub fn mask_as(&mut self, op: EventOp) {
        self.retains_admission = false;
        self.op = op;
    }

    /// Leaves an erased put its `_id` alone, and says whether it showed another cell before. `None` where it names no row by one.
    pub fn keep_key(&mut self) -> Option<bool> {
        let put = self.put_ref()?;
        put.stored("_id")?;
        let more = !self.keyed_only && put.array.fields().iter().enumerate().any(|(index, field)| {
            field.name() != "_id" && put.array.column(index).is_valid(put.offset)
        });
        Some(event_step::keep_key_step(&mut self.keyed_only, &mut self.retains_admission, more))
    }

    pub fn is_keyed_only(&self) -> bool { self.keyed_only }

    /// The bytes the event's document decodes to at most, which encoding its cells may hold at once.
    pub fn document_bytes(&self) -> Result<usize> {
        if let Some(bytes) = self.bytes.get() { return Ok(*bytes); }
        let bytes = match (&self.page.put, event_step::event_has_put_document(self.page.put.is_some(), self.op == EventOp::Put)) {
            (Some((array, _)), true) => array.fields().iter().enumerate().try_fold(0usize, |bytes, (index, field)| {
                let cell = rtdb_columnar::estimate_read_cell_bytes(field, array.column(index).as_ref(), self.offset)?;
                event_step::document_bytes_step(bytes, cell).ok_or_else(event_size)
            })?,
            _ => 0,
        };
        Ok(*self.bytes.get_or_init(|| bytes))
    }
    /// The bytes that the event takes on a page.
    pub fn stored_bytes(&self) -> Result<usize> {
        let document = match (&self.page.put, self.op) {
            (Some((array, _)), EventOp::Put) => crate::page_limit::cell_bytes(array, self.offset)?,
            _ => 0,
        };
        let beside: usize = [self.entity_key(), self.delete_units()].into_iter().flatten().map(<[u8]>::len).sum();
        event_step::stored_event_bytes(document, crate::page_limit::HEADER_BYTES, beside).ok_or_else(event_size)
    }
    /// The first column of the event's document that no reader decodes. A check that could not be made is an error, and says
    /// nothing of the column.
    pub fn unread_column(&self, memory: &Arc<MemoryBudget>) -> Result<Option<&str>> {
        let Some(put) = self.put_ref() else { return Ok(None) };
        for (index, field) in put.array.fields().iter().enumerate() {
            let logical = put.field_type(index)?;
            if *logical == LogicalType::Nothing { continue; }
            let array = put.array.column(index).as_ref();
            let Err(refused) = rtdb_columnar::validate_readable_cell(field, array, logical, put.offset, memory) else { continue };
            // The check can lack memory. The read takes none from the budget, so it tells damage apart.
            if rtdb_columnar::read_value_as(logical, field, array, put.offset).is_ok() { return Err(refused); }
            return Ok(Some(field.name()));
        }
        Ok(None)
    }

    fn shows(&self, name: &str) -> bool { event_step::shows_put_cell(self.keyed_only, name == "_id") }

    fn put_ref(&self) -> Option<PutRef<'_>> {
        let (Some((array, types)), EventOp::Put) = (&self.page.put, self.op) else { return None; };
        Some(PutRef { array, types: PutFieldTypes::Ordered(types), offset: self.offset })
    }
}

impl EncodedEvent for PageEvent {
    fn header(&self) -> EventHeader { EventHeader { position: self.position, commit_position: self.commit_position, iid: self.iid, system_from: self.system_from, valid_time: self.valid_time, op: self.op } }
    fn recency(&self) -> Option<Timestamp> { self.recency }
    /// A masked row shows an empty key, as a slot does: the key names what the mask took, and a page has a key for each row.
    fn entity_key(&self) -> Option<&[u8]> {
        self.page.keys.as_ref().map(|keys| if self.retains_admission { keys.value(self.row) } else { &[] })
    }
    fn origin(&self) -> Option<EventOrigin> { self.origin }
    fn delete_units(&self) -> Option<&[u8]> {
        self.page.units.as_ref().filter(|units| event_step::shows_delete_units(self.op == EventOp::Delete, self.retains_admission, units.is_valid(self.row)))
            .map(|units| units.value(self.row))
    }
    fn retry_horizon(&self) -> Option<Timestamp> { self.retry_horizon }
    fn put_within(&self, fields: &StructFields<LogicalType>) -> bool {
        self.put_ref().is_none_or(|put| if self.keyed_only { fields.contains_key("_id") } else { put.within(fields) })
    }
    fn put_cell(&self, name: &str, ty: &LogicalType) -> Result<std::borrow::Cow<'_, Value>> {
        let put = self.put_ref().ok_or_else(|| invalid("Only a put event has document cells"))?;
        if !self.shows(name) { return Ok(std::borrow::Cow::Owned(absent(ty))); }
        put.value(name, ty).map(std::borrow::Cow::Owned)
    }
    fn put_column(&self, name: &str) -> Option<PutColumn<'_>> {
        self.put_ref().map(|put| if self.shows(name) { put.column(name) } else { PutColumn::Absent })
    }
}


pub(crate) fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_schema_vocab::errors::INVALID_EVENT_DATA, error.to_string())
}

pub(crate) fn event_size() -> Anomaly { invalid("Event batch allocation exceeds addressable memory") }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_missing_nothing_column_is_undefined() {
        assert!(matches!(absent(&LogicalType::Nothing), Value::Undefined));
        assert!(matches!(absent(&LogicalType::Null), Value::Null));
    }

    #[test]
    fn keeping_the_key_revokes_admission_and_reports_other_cells_once() {
        let (mut keyed_only, mut admission) = (false, true);
        assert!(event_step::shows_put_cell(keyed_only, false));
        assert!(event_step::keep_key_step(&mut keyed_only, &mut admission, true));
        assert!(!admission);
        assert!(event_step::shows_put_cell(keyed_only, true));
        assert!(!event_step::shows_put_cell(keyed_only, false));
        assert!(!event_step::keep_key_step(&mut keyed_only, &mut admission, true));
    }

    #[test]
    fn a_file_keeps_room_in_the_columns_that_an_erase_empties() {
        use crate::event_columns::DELETE_UNITS_FIELD;
        assert_eq!(EVIDENCE_FIELDS, [DELETE_UNITS_FIELD]);
    }

    #[test]
    fn a_schema_event_goes_before_each_row_event_of_its_commit() {
        let (table, iid) = (TableRef::new("public", "orders"), Iid([7; 16]));
        for order in [ChangeEventOrder::Ledger, ChangeEventOrder::Writer(0), ChangeEventOrder::RangeErase, ChangeEventOrder::ExactImage] {
            assert!(schema_change_key(&table) < change_event_key(&table, order, &[&iid.0]));
        }
        assert_ne!(schema_change_key(&table), schema_change_key(&TableRef::new("app", "other")));
    }

    #[test]
    fn written_basis_reads_the_protected_system_column() {
        let basis = Basis::new([7; 16], 42);
        let put = StoredEvent {
            position: None,
            origin: None,
            entity_key: None,
            iid: Iid([1; 16]),
            system_from: Timestamp(10),
            commit_position: 0,
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([(
                rtdb_schema_vocab::SystemColumn::WrittenBasis.name().into(),
                Value::Binary(basis.to_bytes().to_vec()),
            )])),
            recency: None,
        };
        assert_eq!(written_basis(&put), Some(basis));
        let delete = StoredEvent { operation: StoredOperation::DELETE, ..put };
        assert_eq!(written_basis(&delete), None);
    }
}
