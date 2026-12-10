//! Event model: coordinates, stored/page/borrowed events, and written-basis access.

use std::{cmp::Reverse, sync::Arc};

use arrow_array::{Array, BinaryArray, RecordBatch, StructArray, TimestampMicrosecondArray, UInt64Array};
use arrow_schema::{DataType, Field};
use {rtdb_value::coord::Coord, rtdb_budget::memory::MemoryBudget};
use rtdb_value::{
    coord::Cut as Basis,
    error::{Anomaly, Result},
    id::{Iid, TableRef},
    logical::LogicalType,
    ordered::StructFields,
    time::{EventHeader, EventOp, EventOrigin, EventPosition, Interval},
    timestamp::Timestamp,
    value::Value,
};

pub const ENTITY_KEY_FIELD: &str = "_entity_key";
pub(crate) const COMMIT_POSITION_FIELD: &str = "_commit_position";
pub const EVENT_ORIGIN_FIELD: &str = "_event_origin";
pub const EVENT_POSITION_FIELD: &str = "_event_position";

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

/// Reads the written-basis cut carried by a put event's protected written-basis column, if present.
pub fn written_basis(event: &StoredEvent) -> Option<Basis> {
    let StoredOperation::Put(cells) = &event.operation else { return None; };
    let bytes = match cells.get(crate::SystemColumn::WrittenBasis.name())? {
        Value::Binary(bytes) | Value::FixedSizeBinary(bytes) => bytes.as_slice(),
        _ => return None,
    };
    Basis::from_bytes(bytes).ok()
}

/// The order of typed change events and their erase repairs within one commit.
pub enum ChangeEventOrder {
    Ledger,
    Writer(u64),
    RangeErase,
    RangeImage,
    ExactImage,
}

/// The receipt identity shared by an event's stored images and its durable address.
pub fn writer_change_key(table: &TableRef, header: EventHeader) -> [u8; 32] {
    change_event_key(table, ChangeEventOrder::Writer(header.ordinal()), &[&header.iid.0])
}

/// The opaque change identity under a writer receipt. Its byte order is the event order.
pub fn change_event_key(table: &TableRef, order: ChangeEventOrder, fields: &[&[u8]]) -> [u8; 32] {
    use sha2::{Digest, Sha256};

    let (phase, ordinal) = match order {
        ChangeEventOrder::Ledger => (0, 0),
        ChangeEventOrder::Writer(ordinal) => (1, ordinal),
        ChangeEventOrder::RangeErase => (2, 0),
        ChangeEventOrder::RangeImage => (3, 0),
        ChangeEventOrder::ExactImage => (4, 0),
    };
    let mut hash = Sha256::new();
    hash.update(b"rtdb.data.v1/change-event/v1\0");
    for field in [table.schema.as_bytes(), table.table.as_bytes()].into_iter().chain(fields.iter().copied()) {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field);
    }
    let mut key = [0; 32];
    key[0] = phase;
    key[1..9].copy_from_slice(&ordinal.to_be_bytes());
    key[9..].copy_from_slice(&hash.finalize()[..23]);
    key
}

/// Orders physical pieces by IID, descending event precedence and valid start.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PieceKey(Iid, Reverse<Coord>, Timestamp);

impl PieceKey {
    pub const fn new(iid: Iid, precedence: Coord, valid_from: Timestamp) -> Self {
        Self(iid, Reverse(precedence), valid_from)
    }
}

pub const EVENT_ORDINAL_FIELD: &str = "_event_ordinal";

pub fn event_ordinal_field() -> Field {
    Field::new(EVENT_ORDINAL_FIELD, DataType::UInt64, false)
}

/// A coordinate view of an event page whose bytes the caller authenticates.
/// The constructor checks the required coordinate columns and rejects retired position fields.
pub struct EventCoordinates<'a> {
    system_from: &'a TimestampMicrosecondArray,
    ordinals: &'a UInt64Array,
}

impl<'a> EventCoordinates<'a> {
    pub fn new(batch: &'a RecordBatch) -> Result<Self> {
        let schema = batch.schema_ref();
        if schema.index_of(EVENT_POSITION_FIELD).is_ok()
            || schema.index_of(COMMIT_POSITION_FIELD).is_ok()
        {
            return Err(invalid("Event page uses a retired coordinate column"));
        }
        let column = |name: &str| {
            let mut matching = schema
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, field)| field.name().as_str() == name);
            match (matching.next(), matching.next()) {
                (Some((index, field)), None)
                    if !field.is_nullable() && batch.column(index).null_count() == 0 =>
                {
                    Ok(batch.column(index).as_ref())
                }
                _ => Err(invalid(format!(
                    "Event coordinates require one non-null {name} column"
                ))),
            }
        };
        let system_from = column("_system_from")?
            .as_any()
            .downcast_ref()
            .ok_or_else(|| invalid("Event system time requires microsecond timestamps"))?;
        let ordinals = column(EVENT_ORDINAL_FIELD)?
            .as_any()
            .downcast_ref()
            .ok_or_else(|| invalid("Event ordinals require a UInt64 column"))?;
        Ok(Self {
            system_from,
            ordinals,
        })
    }

    pub fn at(&self, row: usize) -> Result<Coord> {
        if row >= self.ordinals.len() {
            return Err(invalid("Event coordinate row exceeds batch length"));
        }
        Ok(Coord {
            t: Timestamp(self.system_from.value(row)),
            ord: self.ordinals.value(row),
        })
    }

    pub fn piece_key(&self, row: usize, iid: Iid, valid_from: Timestamp) -> Result<PieceKey> {
        Ok(PieceKey::new(iid, self.at(row)?, valid_from))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum StoredOperation {
    Put(StructFields<Value>),
    Delete,
    Erase,
    Redacted,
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
        EventHeader { position: self.position, commit_position: self.commit_position, iid: self.iid, system_from: self.system_from, valid_time: self.valid_time, op: match &self.operation {
            StoredOperation::Put(_) => EventOp::Put, StoredOperation::Delete => EventOp::Delete, StoredOperation::Erase => EventOp::Erase,
            StoredOperation::Redacted => EventOp::Redacted,
        } }
    }

    /// Commits the original fact and its coordinates independently of Arrow
    /// field order and compaction's physical recency annotation.
    pub(crate) fn history_fingerprint(mut self) -> Result<[u8; 32]> {
        let header = self.header();
        let document = match &mut self.operation {
            StoredOperation::Put(document) => {
                order_document(document);
                Some(document)
            }
            StoredOperation::Delete | StoredOperation::Erase | StoredOperation::Redacted => None,
        };
        history_fingerprint(header, self.origin, self.entity_key.as_deref(), document)
    }

    pub fn retained_history_fingerprint(&self) -> Result<[u8; 32]> {
        let document = match &self.operation {
            StoredOperation::Put(document) => Some(FingerprintDocument(document)),
            StoredOperation::Delete | StoredOperation::Erase | StoredOperation::Redacted => None,
        };
        history_fingerprint(self.header(), self.origin, self.entity_key.as_deref(), document)
    }
}

struct FingerprintDocument<'a>(&'a StructFields<Value>);

impl serde::Serialize for FingerprintDocument<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;

        let mut map = serializer.serialize_map(None)?;
        for (name, value) in self.0.sorted() {
            match value {
                Value::Undefined => (),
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
    writer.0.update(b"rtdb/positioned-fact-event/v1\0");
    serde_json::to_writer(&mut writer, &(header, origin.map(|origin| origin.0), entity_key, document))
        .map_err(invalid)?;
    Ok(writer.0.finalize().into())
}

fn order_document(document: &mut StructFields<Value>) {
    document.retain(|_, value| !matches!(value, Value::Undefined));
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
    /// Whether every column the event's put document holds is among `fields`.
    fn put_within(&self, fields: &StructFields<LogicalType>) -> bool;
    /// The put document's `name` cell under the column type `ty`, as `struct_field_cell` takes it of the decoded document.
    fn put_cell(&self, name: &str, ty: &LogicalType) -> Result<std::borrow::Cow<'_, Value>>;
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
    fn put_within(&self, fields: &StructFields<LogicalType>) -> bool {
        match &self.operation { StoredOperation::Put(document) => document.keys().all(|name| fields.contains_key(name)), _ => true }
    }
    fn put_cell(&self, name: &str, ty: &LogicalType) -> Result<std::borrow::Cow<'_, Value>> {
        match &self.operation {
            StoredOperation::Put(document) => Ok(std::borrow::Cow::Borrowed(rtdb_columnar::struct_field_cell(document, name, ty))),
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
    /// `document_bytes`, once asked for, since compaction charges an event's document at each stage it passes.
    pub(crate) bytes: std::sync::OnceLock<usize>,
}

/// A page event paired with its required persisted coordinate.
#[derive(Clone, Debug)]
pub struct CanonicalPageEvent {
    pub(crate) event: PageEvent,
    pub(crate) coordinate: Coord,
}

impl CanonicalPageEvent {
    pub fn coordinate(&self) -> Coord {
        self.coordinate
    }

    pub fn piece_key(&self) -> PieceKey {
        PieceKey::new(self.event.iid, self.coordinate, self.event.valid_time.lower())
    }

    pub fn header(&self) -> EventHeader {
        self.event.header()
    }
}

pub(crate) struct CompactionEventRef<'a>(pub(crate) &'a PageEvent);

impl EncodedEvent for CompactionEventRef<'_> {
    fn header(&self) -> EventHeader { self.0.header() }
    fn recency(&self) -> Option<Timestamp> { self.0.recency() }
    fn entity_key(&self) -> Option<&[u8]> { self.0.entity_key() }
    fn origin(&self) -> Option<EventOrigin> { self.0.origin() }
    fn put_within(&self, fields: &StructFields<LogicalType>) -> bool { self.0.put_within(fields) }
    fn put_cell(&self, name: &str, ty: &LogicalType) -> Result<std::borrow::Cow<'_, Value>> { self.0.put_cell(name, ty) }
    fn put_column(&self, name: &str) -> Option<PutColumn<'_>> { self.0.put_column(name) }
}

#[derive(Debug)]
pub(crate) struct EventPage {
    pub(crate) put: Option<(StructArray, Vec<LogicalType>)>,
    pub(crate) keys: Option<BinaryArray>,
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
            PutFieldTypes::Named(types) => types.get(self.array.fields()[index].name()),
        };
        ty.ok_or_else(|| invalid("Put column has no logical type"))
    }

    fn column(self, name: &str) -> PutColumn<'a> {
        match self.position(name) {
            Some(index) => PutColumn::Stored(&self.array.fields()[index], self.array.column(index).as_ref(), self.offset),
            None => PutColumn::Absent,
        }
    }
    pub(crate) fn value(self, name: &str, ty: &LogicalType) -> Result<Value> {
        match self.position(name) {
            Some(index) => match self.field_type(index)? {
                LogicalType::Nothing => Ok(Value::Undefined),
                stored => rtdb_columnar::read_value_as(stored, &self.array.fields()[index], self.array.column(index).as_ref(), self.offset),
            },
            None => Ok(match ty { LogicalType::Nothing => Value::Undefined, _ => Value::Null }),
        }
    }
    pub(crate) fn position(self, name: &str) -> Option<usize> { self.array.fields().iter().position(|field| field.name() == name) }
    fn within(self, fields: &StructFields<LogicalType>) -> bool {
        self.array.fields().iter().all(|column| fields.contains_key(column.name()))
    }
}

/// A borrowed event with its document addressed within an Arrow batch.
pub struct EventRef<'a> {
    pub(crate) header: EventHeader,
    pub(crate) recency: Option<Timestamp>,
    pub(crate) put: Option<PutRef<'a>>,
    pub(crate) entity_key: Option<&'a [u8]>,
    pub(crate) origin: Option<EventOrigin>,
}

pub use rtdb_columnar::TextCell as PutText;

impl<'a> EventRef<'a> {
    /// Returns the event's header (`op`, `iid`, `system_from`, `valid_time`).
    pub fn header(&self) -> EventHeader {
        self.header
    }

    /// Borrows a named column cell (`field`, `array`, `row_offset`) from a put document, if present.
    pub fn put_column(&self, name: &str) -> Option<(&'a arrow_schema::FieldRef, &'a dyn Array, usize)> {
        let put = self.put?;
        let pos = put.position(name)?;
        Some((&put.array.fields()[pos], put.array.column(pos).as_ref(), put.offset))
    }

    /// Clears any physical recency annotation before rebuilding the event.
    pub fn without_recency(mut self) -> Self {
        self.recency = None;
        self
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
    pub fn put_text(&self, name: &str) -> Result<PutText<'a>> {

        let Some(put) = self.put else { return Ok(PutText::Missing); };
        let Some(position) = put.position(name) else { return Ok(PutText::Missing); };
        let logical = put.field_type(position)?;
        let field = &put.array.fields()[position];
        let array = put.array.column(position).as_ref();
        rtdb_columnar::text_cell(logical, field, array, put.offset)
    }

    pub fn document_allocation_bound(&self) -> Result<usize> {
        let Some(put) = self.put else { return Ok(0); };
        put.array.fields().iter().enumerate().try_fold(4096usize, |bytes, (index, field)| {
            let cell = rtdb_columnar::estimate_read_cell_bytes(field, put.array.column(index).as_ref(), put.offset)?;
            cell.checked_mul(4).and_then(|cell| cell.checked_add(field.name().len()))
                .and_then(|cell| cell.checked_add(512)).and_then(|cell| bytes.checked_add(cell)).ok_or_else(event_size)
        })
    }

    pub fn physical_entity_key(&self) -> Option<&'a [u8]> { self.entity_key }

    pub fn history_fingerprint_without_document(&self) -> Option<Result<[u8; 32]>> {
        self.put.is_none().then(|| history_fingerprint(self.header, self.origin, self.entity_key, None::<&StructFields<Value>>))
    }

    pub fn put_identity(&self) -> Result<Option<rtdb_columnar::EntityIdRef<'a>>> {
        match self.put.map(|put| put.column("_id")) {
            Some(PutColumn::Stored(field, array, row)) if self.entity_key().is_some() =>
                rtdb_columnar::read_owned_entity_id(field, array, row).map(Some),
            Some(PutColumn::Stored(field, array, row)) => rtdb_columnar::read_entity_id(field, array, row).map(Some),
            _ => Ok(None),
        }
    }
}

impl EncodedEvent for EventRef<'_> {
    fn header(&self) -> EventHeader { self.header }
    fn recency(&self) -> Option<Timestamp> { self.recency }
    fn entity_key(&self) -> Option<&[u8]> { self.entity_key }
    fn origin(&self) -> Option<EventOrigin> { self.origin }
    fn put_within(&self, fields: &StructFields<LogicalType>) -> bool { self.put.is_none_or(|put| put.within(fields)) }
    fn put_cell(&self, name: &str, ty: &LogicalType) -> Result<std::borrow::Cow<'_, Value>> {
        let put = self.put.ok_or_else(|| invalid("Only a put event has document cells"))?;
        put.value(name, ty).map(std::borrow::Cow::Owned)
    }
    fn put_column(&self, name: &str) -> Option<PutColumn<'_>> { self.put.map(|put| put.column(name)) }
}

impl PageEvent {
    pub fn page_ordinal(&self) -> usize { self.row }

    pub fn put_offset(&self) -> Option<usize> { self.put_ref().map(|put| put.offset) }

    /// The bytes the event's document decodes to at most, which encoding its cells may hold at once.
    pub fn document_bytes(&self) -> Result<usize> {
        if let Some(bytes) = self.bytes.get() { return Ok(*bytes); }
        let bytes = match (&self.page.put, self.op) {
            (Some((array, _)), EventOp::Put) => array.fields().iter().enumerate().try_fold(0usize, |bytes, (index, field)| {
                bytes.checked_add(rtdb_columnar::estimate_read_cell_bytes(field, array.column(index).as_ref(), self.offset)?).ok_or_else(event_size)
            })?,
            _ => 0,
        };
        Ok(*self.bytes.get_or_init(|| bytes))
    }
    fn put_ref(&self) -> Option<PutRef<'_>> {
        let (Some((array, types)), EventOp::Put) = (&self.page.put, self.op) else { return None; };
        Some(PutRef { array, types: PutFieldTypes::Ordered(types), offset: self.offset })
    }
}

impl EncodedEvent for PageEvent {
    fn header(&self) -> EventHeader { EventHeader { position: self.position, commit_position: self.commit_position, iid: self.iid, system_from: self.system_from, valid_time: self.valid_time, op: self.op } }
    fn recency(&self) -> Option<Timestamp> { self.recency }
    fn entity_key(&self) -> Option<&[u8]> { self.page.keys.as_ref().map(|keys| keys.value(self.row)) }
    fn origin(&self) -> Option<EventOrigin> { self.origin }
    fn put_within(&self, fields: &StructFields<LogicalType>) -> bool {
        self.put_ref().is_none_or(|put| put.within(fields))
    }
    fn put_cell(&self, name: &str, ty: &LogicalType) -> Result<std::borrow::Cow<'_, Value>> {
        let put = self.put_ref().ok_or_else(|| invalid("Only a put event has document cells"))?;
        put.value(name, ty).map(std::borrow::Cow::Owned)
    }
    fn put_column(&self, name: &str) -> Option<PutColumn<'_>> {
        self.put_ref().map(|put| put.column(name))
    }
}


pub(crate) fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_EVENT_DATA, error.to_string())
}

pub(crate) fn event_size() -> Anomaly { invalid("Event batch allocation exceeds addressable memory") }

#[cfg(test)]
mod tests {
    use super::*;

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
                crate::SystemColumn::WrittenBasis.name().into(),
                Value::Binary(basis.to_bytes().to_vec()),
            )])),
            recency: None,
        };
        assert_eq!(written_basis(&put), Some(basis));
        let delete = StoredEvent { operation: StoredOperation::Delete, ..put };
        assert_eq!(written_basis(&delete), None);
    }
}
